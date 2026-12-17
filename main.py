import os
import time
import json
import logging
import threading
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import requests
from flask import Flask

# ==========================================
# CONFIGURATION ET LOGS
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# Nettoyage des variables Telegram
TELEGRAM_TOKEN = os.environ.get(
    "TELEGRAM_TOKEN",
    ""
).strip()

TELEGRAM_CHANNEL_ID = os.environ.get(
    "TELEGRAM_CHANNEL_ID",
    ""
).strip()

TELEGRAM_OWNER_ID = os.environ.get(
    "TELEGRAM_OWNER_ID",
    "5459538739"
).strip()

# Les 4 actifs surveillés
SYMBOLS = [
    "BTCUSD",
    "XAUUSD",
    "EURUSD",
    "GBPUSD"
]

# Paramètres stratégie Liquidité + Elliott + Fibonacci (H1 -> M15 -> M5)
ELLIOTT_STRUCTURE_TF = os.environ.get("ELLIOTT_STRUCTURE_TF", "1h").strip()
ELLIOTT_CONFIRM_TF = os.environ.get("ELLIOTT_CONFIRM_TF", "15m").strip()
ELLIOTT_TRIGGER_TF = os.environ.get("ELLIOTT_TRIGGER_TF", "5m").strip()
USE_M15_FILTER = os.environ.get("USE_M15_FILTER", "true").strip().lower() == "true"

ZIGZAG_DEPTH = int(os.environ.get("ZIGZAG_DEPTH", "12"))
ZIGZAG_DEVIATION_PCT = float(os.environ.get("ZIGZAG_DEVIATION_PCT", "0.35"))
ZIGZAG_ATR_MULT = float(os.environ.get("ZIGZAG_ATR_MULT", "1.5"))
FIB_TOLERANCE = float(os.environ.get("FIB_TOLERANCE", "0.025"))
SWEEP_LOOKBACK_CANDLES = int(os.environ.get("SWEEP_LOOKBACK_CANDLES", "4"))
MAX_TP1_PROGRESS_RATIO = float(os.environ.get("MAX_TP1_PROGRESS_RATIO", "0.30"))
USE_KILLZONE_12_17_UTC = os.environ.get("USE_KILLZONE_12_17_UTC", "false").strip().lower() == "true"
ENFORCE_SESSION_WINDOWS = os.environ.get("ENFORCE_SESSION_WINDOWS", "false").strip().lower() == "true"

# Profils spécifiques par actif (Fibonacci + Sessions GMT)
SYMBOL_PROFILES = {
    "EURUSD": {
        "w2_retracements": (0.50, 0.618),
        "w4_retracements": (0.236, 0.382),
        "w3_tp1": 1.618,
        "w3_tp2": 2.00,
        "w3_tp3": 2.618,
        "fib_tol": 0.025,
        "sessions_gmt": [(8, 12), (13, 17)],
    },
    "GBPUSD": {
        "w2_retracements": (0.618, 0.786),
        "w4_retracements": (0.382,),
        "w3_tp1": 1.618,
        "w3_tp2": 2.00,
        "w3_tp3": 2.618,
        "fib_tol": 0.030,
        "sessions_gmt": [(8, 12), (13, 17)],
    },
    "XAUUSD": {
        "w2_retracements": (0.618, 0.786),
        "w4_retracements": (0.236, 0.382),
        "w3_tp1": 1.618,
        "w3_tp2": 2.618,
        "w3_tp3": 3.618,
        "fib_tol": 0.030,
        "sessions_gmt": [(8, 12), (13, 17)],
    },
    "BTCUSD": {
        "w2_retracements": (0.382, 0.50, 0.786),
        "w4_retracements": (0.236, 0.382),
        "w3_tp1": 2.00,
        "w3_tp2": 2.618,
        "w3_tp3": 3.618,
        "fib_tol": 0.030,
        "sessions_gmt": [(13, 18)],
    },
}

# Surcharges spécifiques lorsque l'exécution est réglée sur M5
M5_OVERRIDE_PROFILES = {
    "EURUSD": {"w2_retracements": (0.618, 0.786), "fib_tol": 0.025},
    "GBPUSD": {"w2_retracements": (0.786,), "fib_tol": 0.030},
    "XAUUSD": {"w2_retracements": (0.618, 0.786), "fib_tol": 0.030},
    "BTCUSD": {"w2_retracements": (0.50, 0.618), "fib_tol": 0.030},
}

DEFAULT_SYMBOL_PROFILE = {
    "w2_retracements": (0.50, 0.618, 0.786),
    "w4_retracements": (0.236, 0.382),
    "w3_tp1": 1.618,
    "w3_tp2": 2.618,
    "w3_tp3": 3.618,
    "fib_tol": FIB_TOLERANCE,
    "sessions_gmt": [],
}

# Répertoire de persistance et fichiers locaux
DATA_DIR = os.environ.get("DATA_DIR", ".").strip() or "."
os.makedirs(DATA_DIR, exist_ok=True)


def data_path(filename: str) -> str:
    return os.path.join(DATA_DIR, filename)


TRADES_FILE = data_path("active_trades.json")
SIGNALS_FILE = data_path("processed_signals.json")
TRADE_HISTORY_FILE = data_path("trade_history.json")
WEEKLY_REPORTS_FILE = data_path("weekly_reports.json")

# Opportunités structurelles en attente de traitement
OPPORTUNITIES_FILE = data_path("pending_opportunities.json")
OPPORTUNITY_TTL_MINUTES = int(os.environ.get("OPPORTUNITY_TTL_MINUTES", "90"))

# API BiQuote
BIQUOTE_BASE_URL = "https://biquote.io/api"

# ==========================================
# ÉTAT DES THREADS ET VERROUS
# ==========================================

_threads_started = False
_threads_lock = threading.Lock()
_json_lock = threading.Lock()


def format_price(symbol, value):
    try:
        num = float(value)
    except (TypeError, ValueError):
        return str(value)
    digits = 2 if str(symbol or "").upper() in ("BTCUSD", "XAUUSD") else 5
    return f"{num:.{digits}f}"


def is_m5_trigger_tf(tf=ELLIOTT_TRIGGER_TF):
    return str(tf or "").strip().lower() in ("5m", "m5")


def get_symbol_profile(symbol):
    base = dict(SYMBOL_PROFILES.get(str(symbol or "").upper(), DEFAULT_SYMBOL_PROFILE))
    if is_m5_trigger_tf():
        override = M5_OVERRIDE_PROFILES.get(str(symbol or "").upper())
        if override:
            base.update(override)
    return base


# ==========================================
# TELEGRAM — DIAGNOSTIC CONFIGURATION
# ==========================================

def telegram_configuration_diagnostic():
    """
    Diagnostic sécurisé de la configuration Telegram.
    """
    token_present = bool(TELEGRAM_TOKEN)
    channel_id_present = bool(TELEGRAM_CHANNEL_ID)
    token_length = len(TELEGRAM_TOKEN)
    token_has_colon = (TELEGRAM_TOKEN.count(":") == 1)
    token_has_whitespace = any(character.isspace() for character in TELEGRAM_TOKEN)
    token_has_bot_prefix = TELEGRAM_TOKEN.lower().startswith("bot")

    token_structure_ok = (
        token_present
        and token_has_colon
        and not token_has_whitespace
        and not token_has_bot_prefix
    )

    channel_id_numeric = False
    if channel_id_present:
        try:
            int(TELEGRAM_CHANNEL_ID)
            channel_id_numeric = True
        except (ValueError, TypeError):
            channel_id_numeric = False

    logging.info("========== DIAGNOSTIC TELEGRAM ==========")
    logging.info(f"TELEGRAM_TOKEN présent : {'OUI' if token_present else 'NON'}")
    logging.info(f"TELEGRAM_TOKEN longueur : {token_length}")
    logging.info(f"TELEGRAM_TOKEN contient ':' : {'OUI' if token_has_colon else 'NON'}")
    logging.info(f"TELEGRAM_TOKEN contient des espaces : {'OUI' if token_has_whitespace else 'NON'}")
    logging.info(f"TELEGRAM_TOKEN commence par 'bot' : {'OUI' if token_has_bot_prefix else 'NON'}")
    logging.info(f"Structure générale du token : {'OK' if token_structure_ok else 'INATTENDUE'}")
    logging.info(f"TELEGRAM_CHANNEL_ID présent : {'OUI' if channel_id_present else 'NON'}")
    logging.info(f"TELEGRAM_CHANNEL_ID numérique : {'OUI' if channel_id_numeric else 'NON'}")
    logging.info("==========================================")

    return {
        "token_present": token_present,
        "token_length": token_length,
        "token_has_colon": token_has_colon,
        "token_has_whitespace": token_has_whitespace,
        "token_has_bot_prefix": token_has_bot_prefix,
        "token_structure_ok": token_structure_ok,
        "channel_id_present": channel_id_present,
        "channel_id_numeric": channel_id_numeric
    }


# ==========================================
# TELEGRAM
# ==========================================

def telegram_is_configured():
    return bool(TELEGRAM_TOKEN and TELEGRAM_CHANNEL_ID)


def telegram_owner_is_configured():
    return bool(TELEGRAM_TOKEN and TELEGRAM_OWNER_ID)


def telegram_api_url(method):
    return f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/{method}"


def telegram_validate_and_prepare():
    telegram_configuration_diagnostic()

    if not TELEGRAM_TOKEN:
        logging.warning("Telegram non configuré : TELEGRAM_TOKEN manquant.")
        return False

    try:
        response = requests.get(telegram_api_url("getMe"), timeout=10)
        if response.status_code != 200:
            logging.error(f"Telegram getMe HTTP {response.status_code}: {response.text}")
            return False

        data = response.json()
        if not data.get("ok", False):
            logging.error(f"Token Telegram refusé : {data}")
            return False

        bot = data.get("result", {})
        logging.info(f"Telegram connecté : @{bot.get('username', 'inconnu')} (id={bot.get('id', 'inconnu')})")

        delete_response = requests.post(
            telegram_api_url("deleteWebhook"),
            json={"drop_pending_updates": False},
            timeout=10
        )
        if delete_response.status_code == 200 and delete_response.json().get("ok", False):
            logging.info("Telegram polling préparé : webhook supprimé.")
        else:
            logging.warning(f"Telegram deleteWebhook inattendu : {delete_response.text}")

        return True

    except Exception as e:
        logging.error(f"Erreur préparation Telegram : {e}")
        return False


def send_telegram_message(message, reply_markup=None):
    if not telegram_is_configured():
        logging.warning("Telegram non configuré : TELEGRAM_TOKEN ou TELEGRAM_CHANNEL_ID manquant.")
        return False

    payload = {"chat_id": TELEGRAM_CHANNEL_ID, "text": str(message)}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup

    try:
        response = requests.post(telegram_api_url("sendMessage"), json=payload, timeout=10)
        if response.status_code != 200:
            logging.error(f"Erreur Telegram HTTP {response.status_code}: {response.text}")
            return False
        data = response.json()
        if not data.get("ok", False):
            logging.error(f"Telegram a refusé le message : {data}")
            return False
        logging.info(f"Message Telegram envoyé avec succès vers {TELEGRAM_CHANNEL_ID}.")
        return True
    except Exception as e:
        logging.error(f"Erreur envoi Telegram : {e}")
        return False


def send_telegram_owner_message(message, reply_markup=None):
    if not telegram_owner_is_configured():
        logging.warning("Interface propriétaire Telegram non configurée.")
        return False

    payload = {"chat_id": TELEGRAM_OWNER_ID, "text": str(message)}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup

    try:
        response = requests.post(telegram_api_url("sendMessage"), json=payload, timeout=10)
        if response.status_code != 200:
            logging.error(f"Erreur Telegram propriétaire HTTP {response.status_code}: {response.text}")
            return False
        data = response.json()
        if not data.get("ok", False):
            logging.error(f"Telegram a refusé le message propriétaire : {data}")
            return False
        return True
    except Exception as e:
        logging.error(f"Erreur envoi Telegram propriétaire : {e}")
        return False


def telegram_owner_id():
    return str(TELEGRAM_OWNER_ID).strip()


def is_telegram_owner(chat_id):
    return telegram_owner_is_configured() and str(chat_id).strip() == telegram_owner_id()


def telegram_menu_keyboard():
    return {
        "inline_keyboard": [
            [{"text": "📊 Signaux actifs", "callback_data": "active_signals"}],
            [{"text": "📈 Paires surveillées", "callback_data": "watched_pairs"}],
            [{"text": "📊 Statistiques", "callback_data": "stats"}],
            [{"text": "🤖 État du bot", "callback_data": "bot_status"}],
            [{"text": "🔄 Actualiser", "callback_data": "refresh"}]
        ]
    }


def send_telegram_menu():
    message = "🤖 *NOVA TRADE*\n\nMenu propriétaire.\nChoisissez une action :"
    return send_telegram_owner_message(message, reply_markup=telegram_menu_keyboard())


def telegram_answer_callback(callback_query_id):
    if not TELEGRAM_TOKEN:
        return False
    try:
        response = requests.post(
            telegram_api_url("answerCallbackQuery"),
            json={"callback_query_id": callback_query_id},
            timeout=10
        )
        return response.status_code == 200 and response.json().get("ok", False)
    except Exception as e:
        logging.error(f"Erreur answerCallbackQuery Telegram : {e}")
        return False


def telegram_edit_message(chat_id, message_id, text):
    if not telegram_owner_is_configured():
        return False
    payload = {
        "chat_id": TELEGRAM_OWNER_ID,
        "message_id": message_id,
        "text": str(text),
        "reply_markup": telegram_menu_keyboard()
    }
    try:
        response = requests.post(telegram_api_url("editMessageText"), json=payload, timeout=10)
        return response.status_code == 200 and response.json().get("ok", False)
    except Exception as e:
        logging.error(f"Erreur édition message Telegram : {e}")
        return False


# ==========================================
# INFORMATIONS TELEGRAM
# ==========================================

def get_active_signals_message():
    active_trades = load_json(TRADES_FILE)
    if not active_trades:
        return "📊 *SIGNAUX ACTIFS*\n\nAucun signal actif actuellement."

    lines = ["📊 *SIGNAUX ACTIFS*", ""]
    count = 0
    for trade_id, trade in active_trades.items():
        try:
            symbol = trade.get("symbol", "INCONNU")
            direction = trade.get("direction", "INCONNUE")
            entry = float(trade.get("entry_price", 0))
            current_sl = float(trade.get("current_sl", 0))
            tp1 = float(trade.get("tp1", 0))
            tp2 = float(trade.get("tp2", 0))
            tp3 = float(trade.get("tp3", 0))
            status = trade.get("status", "ACTIVE")

            lines.append(
                f"*{symbol}* — {direction}\n"
                f"Entrée : `{format_price(symbol, entry)}`\n"
                f"SL actuel : `{format_price(symbol, current_sl)}`\n"
                f"TP1 : `{format_price(symbol, tp1)}`\n"
                f"TP2 : `{format_price(symbol, tp2)}`\n"
                f"TP3 : `{format_price(symbol, tp3)}`\n"
                f"Statut : `{status}`\n"
            )
            count += 1
        except Exception as e:
            logging.error(f"Erreur lecture signal {trade_id}: {e}")

    if count == 0:
        lines.append("Aucun signal actif actuellement.")
    return "\n".join(lines)


def get_watched_pairs_message():
    lines = ["📈 *PAIRES SURVEILLÉES*", ""]
    for symbol in SYMBOLS:
        lines.append(f"✅ {symbol}")

    lines.extend([
        "",
        f"Structure : {ELLIOTT_STRUCTURE_TF.upper()}",
        f"Pont intermédiaire : {ELLIOTT_CONFIRM_TF.upper()} ({'actif' if USE_M15_FILTER else 'inactif'})",
        f"Déclenchement : {ELLIOTT_TRIGGER_TF.upper()}",
        "Stratégie : Liquidité + Vagues d'Elliott + Fibonacci",
        "Momentum : RSI14 / MACD"
    ])
    return "\n".join(lines)


def get_bot_status_message():
    active_trades = load_json(TRADES_FILE)
    telegram_status = "🟢 Connecté" if telegram_is_configured() else "🔴 Non configuré"

    lines = [
        "🤖 *ÉTAT DU BOT*",
        "",
        "🟢 Application : opérationnelle",
        "🟢 BiQuote : configuré",
        f"📨 Telegram : {telegram_status}",
        "🟢 Surveillance : active",
        "",
        f"📊 Signaux actifs : {len(active_trades)}",
        f"📈 Paires surveillées : {len(SYMBOLS)}",
        "",
        f"🌊 Stratégie : {ELLIOTT_STRUCTURE_TF.upper()} → {ELLIOTT_CONFIRM_TF.upper()} → {ELLIOTT_TRIGGER_TF.upper()}",
        "📐 Profils Fibonacci calibrés par actif + Prise de liquidité + RSI14/MACD",
        ""
    ]
    for symbol in SYMBOLS:
        lines.append(f"• {symbol}")
    return "\n".join(lines)


# ==========================================
# HISTORIQUE ET STATISTIQUES
# ==========================================

def utc_now_iso():
    return datetime.now(timezone.utc).isoformat()


def get_pip_size(symbol):
    symbol = str(symbol or "").upper()
    if symbol in ("EURUSD", "GBPUSD"):
        return 0.0001
    if symbol == "XAUUSD":
        return 0.01
    if symbol == "BTCUSD":
        return 1.0
    return 0.0001


def calculate_pips(symbol, direction, entry_price, exit_price):
    try:
        entry_price = float(entry_price)
        exit_price = float(exit_price)
        pip_size = get_pip_size(symbol)
        if pip_size <= 0:
            return 0.0
        move = exit_price - entry_price
        if str(direction).upper() == "SELL":
            move = -move
        return round(move / pip_size, 2)
    except (TypeError, ValueError):
        return 0.0


def format_pips(value):
    value = float(value or 0.0)
    return f"{value:+.2f} pips"


def parse_utc_datetime(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def ensure_trade_history_record(trade_id, trade):
    history = load_json(TRADE_HISTORY_FILE)
    if trade_id in history:
        return

    history[trade_id] = {
        "trade_id": trade_id,
        "symbol": trade.get("symbol", "INCONNU"),
        "direction": trade.get("direction", "INCONNUE"),
        "entry_price": trade.get("entry_price"),
        "initial_sl": trade.get("initial_sl"),
        "current_sl": trade.get("current_sl"),
        "tp1": trade.get("tp1"),
        "tp2": trade.get("tp2"),
        "tp3": trade.get("tp3"),
        "pattern": trade.get("pattern"),
        "setup_type": trade.get("setup_type"),
        "fib_context": trade.get("fib_context", {}),
        "created_at": trade.get("created_at", utc_now_iso()),
        "status": "ACTIVE",
        "result": None,
        "closed_at": None,
        "close_price": None,
        "pip_size": get_pip_size(trade.get("symbol")),
        "pips_result": None,
        "events": []
    }
    save_json(TRADE_HISTORY_FILE, history)


def record_trade_event(trade_id, event, price=None):
    history = load_json(TRADE_HISTORY_FILE)
    if trade_id not in history:
        return

    event_data = {"event": event, "timestamp": utc_now_iso()}
    if price is not None:
        event_data["price"] = price
        event_trade = history[trade_id]
        event_data["pips_from_entry"] = calculate_pips(
            event_trade.get("symbol"),
            event_trade.get("direction"),
            event_trade.get("entry_price"),
            price
        )

    history[trade_id].setdefault("events", []).append(event_data)
    save_json(TRADE_HISTORY_FILE, history)


def close_trade_in_history(trade_id, result, close_price):
    history = load_json(TRADE_HISTORY_FILE)
    if trade_id not in history:
        logging.warning(f"Historique absent pour le trade {trade_id}.")
        return

    closed_trade = history[trade_id]
    pips_result = calculate_pips(
        closed_trade.get("symbol"),
        closed_trade.get("direction"),
        closed_trade.get("entry_price"),
        close_price
    )
    if result in ("SL", "STOP_LOSS", "BREAK_EVEN", "BE"):
        if abs(pips_result) < 0.005:
            result = "BREAK_EVEN"
            pips_result = 0.0
        elif pips_result > 0:
            result = "PROFIT_LOCKED"
        else:
            result = "SL"

    closed_trade["status"] = "CLOSED"
    closed_trade["result"] = result
    closed_trade["close_price"] = close_price
    closed_trade["closed_at"] = utc_now_iso()
    closed_trade["pip_size"] = get_pip_size(closed_trade.get("symbol"))
    closed_trade["pips_result"] = pips_result
    closed_trade.setdefault("events", []).append({
        "event": result,
        "timestamp": utc_now_iso(),
        "price": close_price,
        "pips_from_entry": pips_result
    })
    save_json(TRADE_HISTORY_FILE, history)


def get_statistics(start_datetime=None, end_datetime=None):
    history = load_json(TRADE_HISTORY_FILE)
    statistics = {
        "signals_generated": 0,
        "buy_signals": 0,
        "sell_signals": 0,
        "tp1_hits": 0,
        "tp2_hits": 0,
        "tp3_hits": 0,
        "break_even": 0,
        "closed_tp3": 0,
        "closed_sl": 0,
        "closed_other": 0,
        "still_active": 0,
        "total_pips_gained": 0.0,
        "total_pips_lost": 0.0,
        "net_pips": 0.0,
        "pips_by_symbol": {},
        "symbols": {},
        "trades": []
    }

    start_bound = (
        start_datetime.replace(tzinfo=timezone.utc)
        if start_datetime is not None and start_datetime.tzinfo is None
        else start_datetime
    )
    end_bound = (
        end_datetime.replace(tzinfo=timezone.utc)
        if end_datetime is not None and end_datetime.tzinfo is None
        else end_datetime
    )

    for trade_id, trade in history.items():
        try:
            created_at = trade.get("created_at")
            closed_at = trade.get("closed_at")
            created_dt = parse_utc_datetime(created_at)
            closed_dt = parse_utc_datetime(closed_at)

            created_in_period = True
            if start_datetime is not None:
                created_in_period = created_dt is not None and created_dt >= start_bound
            if end_datetime is not None:
                created_in_period = created_in_period and created_dt is not None and created_dt < end_bound

            closed_in_period = True
            if start_datetime is not None:
                closed_in_period = closed_dt is not None and closed_dt >= start_bound
            if end_datetime is not None:
                closed_in_period = closed_in_period and closed_dt is not None and closed_dt < end_bound

            if created_in_period:
                statistics["signals_generated"] += 1
                direction = trade.get("direction")
                if direction == "BUY":
                    statistics["buy_signals"] += 1
                elif direction == "SELL":
                    statistics["sell_signals"] += 1

                symbol = trade.get("symbol", "INCONNU")
                statistics["symbols"][symbol] = statistics["symbols"].get(symbol, 0) + 1

            for event in trade.get("events", []):
                event_name = event.get("event")
                event_dt = parse_utc_datetime(event.get("timestamp"))
                in_period = True
                if start_datetime is not None:
                    in_period = event_dt is not None and event_dt >= start_bound
                if end_datetime is not None:
                    in_period = in_period and event_dt is not None and event_dt < end_bound
                if not in_period:
                    continue
                if event_name == "TP1_HIT":
                    statistics["tp1_hits"] += 1
                elif event_name == "TP2_HIT":
                    statistics["tp2_hits"] += 1
                elif event_name == "TP3_HIT":
                    statistics["tp3_hits"] += 1
                elif event_name == "BREAK_EVEN":
                    statistics["break_even"] += 1

            if trade.get("status") == "CLOSED":
                if not closed_in_period:
                    continue
                result = trade.get("result")
                pips_result = trade.get("pips_result")
                if pips_result is None:
                    pips_result = calculate_pips(
                        trade.get("symbol"),
                        trade.get("direction"),
                        trade.get("entry_price"),
                        trade.get("close_price")
                    )
                pips_result = float(pips_result or 0.0)
                if pips_result > 0:
                    statistics["total_pips_gained"] += pips_result
                elif pips_result < 0:
                    statistics["total_pips_lost"] += abs(pips_result)
                statistics["net_pips"] += pips_result

                symbol = trade.get("symbol", "INCONNU")
                sp = statistics["pips_by_symbol"].setdefault(symbol, {"gained": 0.0, "lost": 0.0, "net": 0.0})
                if pips_result > 0:
                    sp["gained"] += pips_result
                elif pips_result < 0:
                    sp["lost"] += abs(pips_result)
                sp["net"] += pips_result

                if result == "TP3":
                    statistics["closed_tp3"] += 1
                elif result == "SL":
                    statistics["closed_sl"] += 1
                elif result != "BREAK_EVEN":
                    statistics["closed_other"] += 1
            elif created_in_period:
                statistics["still_active"] += 1

            statistics["trades"].append({
                "trade_id": trade_id,
                "symbol": trade.get("symbol", "INCONNU"),
                "direction": trade.get("direction", "INCONNUE"),
                "created_at": created_at,
                "closed_at": closed_at,
                "result": trade.get("result"),
                "pips_result": trade.get("pips_result")
            })
        except Exception as e:
            logging.error(f"Erreur calcul statistiques du trade {trade_id}: {e}")

    total_closed = (
        statistics["closed_tp3"]
        + statistics["closed_sl"]
        + statistics["closed_other"]
        + statistics["break_even"]
    )
    if total_closed > 0:
        statistics["tp3_rate"] = statistics["closed_tp3"] / total_closed * 100
        statistics["sl_rate"] = statistics["closed_sl"] / total_closed * 100
    else:
        statistics["tp3_rate"] = 0
        statistics["sl_rate"] = 0

    return statistics


def format_statistics_message(statistics, title="📊 STATISTIQUES NOVA TRADE"):
    lines = [
        f"*{title}*",
        "",
        "📡 *SIGNAUX*",
        f"• Signaux générés : {statistics['signals_generated']}",
        f"• BUY : {statistics['buy_signals']}",
        f"• SELL : {statistics['sell_signals']}",
        "",
        "🎯 *RÉSULTATS*",
        f"• TP3 : {statistics['closed_tp3']}",
        f"• SL : {statistics['closed_sl']}",
        f"• Autres clôtures : {statistics['closed_other']}",
        f"• Encore actifs : {statistics['still_active']}",
        "",
        "💹 *BILAN EN PIPS (TRADES CLÔTURÉS)*",
        f"• Pips gagnés : +{statistics['total_pips_gained']:.2f}",
        f"• Pips perdus : -{statistics['total_pips_lost']:.2f}",
        f"• Résultat net : {format_pips(statistics['net_pips'])}",
    ]
    return "\n".join(lines)


def get_all_time_statistics_message():
    return format_statistics_message(get_statistics(), title="📊 STATISTIQUES NOVA TRADE")


def generate_weekly_report():
    now = datetime.now(timezone.utc)
    monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    saturday = monday + timedelta(days=5)

    if now.weekday() != 5 or now.hour != 0 or now.minute != 0:
        return False

    report_key = saturday.strftime("%Y-%m-%d")
    weekly_reports = load_json(WEEKLY_REPORTS_FILE)
    if report_key in weekly_reports:
        return False

    statistics = get_statistics(start_datetime=monday, end_datetime=saturday)
    period_text = f"{monday.strftime('%d/%m/%Y')} → {(saturday - timedelta(seconds=1)).strftime('%d/%m/%Y')}"
    net_pips = float(statistics.get("net_pips", 0.0))
    if net_pips > 0:
        weekly_verdict = f"🏆 BILAN : SEMAINE GAGNANTE de {net_pips:.2f} pips."
    elif net_pips < 0:
        weekly_verdict = f"📉 BILAN : SEMAINE PERDANTE de {abs(net_pips):.2f} pips."
    else:
        weekly_verdict = "⚖️ BILAN : SEMAINE À L'ÉQUILIBRE (0.00 pip net)."

    report_message = (
        "📊 *RAPPORT HEBDOMADAIRE NOVA TRADE*\n\n"
        f"Période : {period_text} UTC\n\n"
        f"{weekly_verdict}\n\n"
        + format_statistics_message(statistics, title="📊 RÉSULTATS DE LA SEMAINE")
    )
    if not send_telegram_message(report_message):
        return False

    weekly_reports[report_key] = {
        "period_start": monday.isoformat(),
        "period_end": saturday.isoformat(),
        "generated_at": now.isoformat(),
        "statistics": statistics
    }
    save_json(WEEKLY_REPORTS_FILE, weekly_reports)
    return True


def handle_telegram_callback(callback_query):
    try:
        callback_id = callback_query.get("id")
        message = callback_query.get("message", {})
        chat_id = message.get("chat", {}).get("id")
        message_id = message.get("message_id")
        data = callback_query.get("data", "")

        if not is_telegram_owner(chat_id):
            telegram_answer_callback(callback_id)
            return

        telegram_answer_callback(callback_id)
        if data == "active_signals":
            text = get_active_signals_message()
        elif data == "watched_pairs":
            text = get_watched_pairs_message()
        elif data == "stats":
            text = get_all_time_statistics_message()
        elif data == "bot_status":
            text = get_bot_status_message()
        elif data == "refresh":
            text = get_bot_status_message() + "\n\n" + get_active_signals_message()
        else:
            return

        if message_id is not None:
            telegram_edit_message(chat_id, message_id, text)
    except Exception as e:
        logging.exception(f"Erreur traitement bouton Telegram : {e}")


def telegram_polling_loop():
    telegram_configuration_diagnostic()
    if not telegram_owner_is_configured() or not telegram_validate_and_prepare():
        return

    logging.info("Thread de contrôle Telegram démarré.")
    offset = None
    while True:
        try:
            params = {"timeout": 20}
            if offset is not None:
                params["offset"] = offset
            response = requests.get(telegram_api_url("getUpdates"), params=params, timeout=30)
            if response.status_code != 200:
                time.sleep(5)
                continue
            data = response.json()
            if not data.get("ok", False):
                time.sleep(5)
                continue

            for update in data.get("result", []):
                update_id = update.get("update_id")
                if update_id is not None:
                    offset = update_id + 1
                if "callback_query" in update:
                    handle_telegram_callback(update["callback_query"])
                    continue
                message = update.get("message")
                if not message:
                    continue
                chat_id = message.get("chat", {}).get("id")
                text = message.get("text", "")
                if not is_telegram_owner(chat_id):
                    continue
                if text in ["/start", "/menu"]:
                    send_telegram_menu()
                elif text == "/stats":
                    send_telegram_owner_message(get_all_time_statistics_message(), reply_markup=telegram_menu_keyboard())
        except Exception as e:
            logging.error(f"Erreur boucle Telegram : {e}")
            time.sleep(5)


# ==========================================
# PERSISTANCE JSON (VERROU + ÉCRITURE ATOMIQUE)
# ==========================================

def load_json(filename):
    with _json_lock:
        if not os.path.exists(filename):
            return {}
        try:
            with open(filename, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception as e:
            logging.error(f"Impossible de charger {filename}: {e}")
        return {}


def save_json(filename, data):
    tmp_path = f"{filename}.tmp"
    with _json_lock:
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=4, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, filename)
        except Exception as e:
            logging.error(f"Impossible de sauvegarder {filename}: {e}")
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass


# ==========================================
# BIQUOTE — OHLC & PRIX LIVE
# ==========================================

def fetch_biquote_ohlcv(symbol, timeframe="1h", count=180):
    url = f"{BIQUOTE_BASE_URL}/{symbol}/ohlc"
    params = {"interval": timeframe, "limit": count}
    try:
        response = requests.get(url, params=params, timeout=15)
        if response.status_code != 200:
            logging.error(f"Erreur API BiQuote ({response.status_code}) pour {symbol} {timeframe}: {response.text}")
            return pd.DataFrame()

        bars = response.json().get("bars")
        if not isinstance(bars, list) or not bars:
            return pd.DataFrame()

        df = pd.DataFrame(bars)
        if "openTime" in df.columns:
            df["timestamp"] = df["openTime"]

        required = ["timestamp", "open", "high", "low", "close"]
        if any(col not in df.columns for col in required):
            return pd.DataFrame()

        for col in ["open", "high", "low", "close"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
        df = df.dropna(subset=required).sort_values("timestamp").reset_index(drop=True)
        return df
    except Exception as e:
        logging.error(f"Erreur récupération OHLC BiQuote {symbol} {timeframe}: {e}")
        return pd.DataFrame()


def fetch_biquote_live_price(symbol):
    url = f"{BIQUOTE_BASE_URL}/{symbol}"
    try:
        response = requests.get(url, timeout=10)
        if response.status_code != 200:
            return None
        mid = response.json().get("mid")
        return float(mid) if mid is not None else None
    except Exception as e:
        logging.error(f"Erreur prix live BiQuote {symbol}: {e}")
        return None


# ==========================================
# STRATÉGIE : LIQUIDITÉ + ELLIOTT + FIBONACCI
# ==========================================

def is_in_killzone_utc(now_utc=None):
    if not USE_KILLZONE_12_17_UTC:
        return True
    dt = now_utc or datetime.now(timezone.utc)
    return 12 <= dt.hour < 17


def is_in_symbol_session_gmt(symbol, now_utc=None):
    if not ENFORCE_SESSION_WINDOWS:
        return True
    dt = now_utc or datetime.now(timezone.utc)
    profile = get_symbol_profile(symbol)
    windows = profile.get("sessions_gmt", [])
    if not windows:
        return True
    return any(start_h <= dt.hour < end_h for start_h, end_h in windows)


def compute_atr_series(df, period=14):
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    prev_close = df["close"].astype(float).shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs()
    ], axis=1).max(axis=1)
    return tr.rolling(period, min_periods=period).mean()


def detect_zigzag_pivots(df, depth=ZIGZAG_DEPTH, deviation_pct=ZIGZAG_DEVIATION_PCT, atr_mult=ZIGZAG_ATR_MULT):
    """
    Extrait les pivots alternés (H / L) uniquement sur des zones confirmées
    (en limitant le repeint des bougies récentes) avec un seuil adaptatif
    basé sur l'ATR et la déviation minimale en pourcentage.
    """
    if df is None or len(df) < max(depth * 2 + 3, 25):
        return []

    highs = df["high"].astype(float).values
    lows = df["low"].astype(float).values
    atr_series = compute_atr_series(df, period=14)
    n = len(df)
    last_confirmed_idx = max(depth + 1, n - depth - 1)
    raw_pivots = []

    for i in range(depth, last_confirmed_idx):
        win_h = highs[max(0, i - depth):min(n, i + depth + 1)]
        win_l = lows[max(0, i - depth):min(n, i + depth + 1)]
        if highs[i] == np.max(win_h):
            raw_pivots.append({"index": i, "type": "H", "price": float(highs[i]), "timestamp": df["timestamp"].iloc[i]})
        if lows[i] == np.min(win_l):
            raw_pivots.append({"index": i, "type": "L", "price": float(lows[i]), "timestamp": df["timestamp"].iloc[i]})

    if not raw_pivots:
        return []

    alternating = []
    for p in raw_pivots:
        atr_val = atr_series.iloc[p["index"]]
        min_move_atr = float(atr_val) * atr_mult if pd.notna(atr_val) and atr_val > 0 else 0.0

        if not alternating:
            alternating.append(p)
            continue

        last = alternating[-1]
        if p["type"] == last["type"]:
            if p["type"] == "H" and p["price"] >= last["price"]:
                alternating[-1] = p
            elif p["type"] == "L" and p["price"] <= last["price"]:
                alternating[-1] = p
        else:
            price_diff = abs(p["price"] - last["price"])
            pct_move = price_diff / max(abs(last["price"]), 1e-9) * 100.0
            atr_ok = (price_diff >= min_move_atr) if min_move_atr > 0 else (pct_move >= deviation_pct)
            if atr_ok and pct_move >= (deviation_pct * 0.5):
                alternating.append(p)

    return alternating


def near_fib_ratio(actual_ratio, target_ratio, tol):
    return abs(actual_ratio - target_ratio) <= tol


def compute_momentum_confirmation(df, direction):
    """
    Vérifie la confirmation de momentum (RSI14 / MACD) sur la dernière bougie clôturée.
    """
    if df is None or len(df) < 35:
        return False, {}

    close = df["close"].astype(float)
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    avg_loss = loss.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = (100 - (100 / (1 + rs))).iloc[-2]

    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    macd = ema12 - ema26
    signal_line = macd.ewm(span=9, adjust=False).mean()
    hist_prev = float((macd - signal_line).iloc[-3])
    hist_curr = float((macd - signal_line).iloc[-2])

    rsi_val = float(rsi) if pd.notna(rsi) else 50.0
    if direction == "BUY":
        ok = (rsi_val <= 45.0 or rsi_val >= 50.0) and (hist_curr > hist_prev or macd.iloc[-2] > signal_line.iloc[-2])
    else:
        ok = (rsi_val >= 55.0 or rsi_val <= 50.0) and (hist_curr < hist_prev or macd.iloc[-2] < signal_line.iloc[-2])

    return ok, {"rsi14": round(rsi_val, 2), "macd_hist": round(hist_curr, 6)}


def detect_liquidity_sweep(df, direction, lookback=24, sweep_window=SWEEP_LOOKBACK_CANDLES):
    """
    Recherche un balayage de liquidité (sweep + réintégration) dans les `sweep_window`
    dernières bougies clôturées.
    """
    if df is None or len(df) < lookback + sweep_window + 2:
        return False, None

    end_idx = len(df) - 1
    start_idx = end_idx - sweep_window
    prior = df.iloc[max(0, start_idx - lookback):start_idx]
    if prior.empty:
        return False, None

    recent_candles = df.iloc[start_idx:end_idx]
    if direction == "BUY":
        liq_level = float(prior["low"].min())
        for _, c in recent_candles.iterrows():
            if float(c["low"]) < liq_level and float(c["close"]) > liq_level and float(c["close"]) > float(c["open"]):
                return True, liq_level
        return False, None
    else:
        liq_level = float(prior["high"].max())
        for _, c in recent_candles.iterrows():
            if float(c["high"]) > liq_level and float(c["close"]) < liq_level and float(c["close"]) < float(c["open"]):
                return True, liq_level
        return False, None


def has_m5_structure_break(df_trig, direction):
    """
    Vérifie qu'une bougie clôturée récente sur M5 a cassé le dernier petit
    sommet (BUY) ou creux (SELL) local après le repli.
    """
    if df_trig is None or len(df_trig) < 8:
        return False

    closed = df_trig.iloc[-2]
    prior = df_trig.iloc[-7:-2]
    c_close = float(closed["close"])
    c_open = float(closed["open"])

    if direction == "BUY":
        local_high = float(prior["high"].max())
        return c_close > local_high and c_close > c_open
    else:
        local_low = float(prior["low"].min())
        return c_close < local_low and c_close < c_open


def m15_aligns_with_direction(df_m15, direction):
    """
    Pont intermédiaire (Règle des 3 écrans H1 -> M15 -> M5) : vérifie l'alignement
    de tendance sur M15 (EMA20 vs EMA50) pour filtrer le bruit de scalping M5.
    """
    if not USE_M15_FILTER:
        return True
    if df_m15 is None or len(df_m15) < 55:
        return False

    close = df_m15["close"].astype(float)
    ema20 = float(close.ewm(span=20, adjust=False).mean().iloc[-2])
    ema50 = float(close.ewm(span=50, adjust=False).mean().iloc[-2])
    last_close = float(close.iloc[-2])

    if direction == "BUY":
        return ema20 >= ema50 and last_close >= ema50
    else:
        return ema20 <= ema50 and last_close <= ema50


def is_setup_timing_valid(direction, current_close, entry_price, tp1_price, max_ratio=MAX_TP1_PROGRESS_RATIO):
    """
    Vérifie que l'entrée n'a pas déjà consommé plus de `max_ratio` (30 % par défaut)
    de la distance entre `entry_price` et `tp1_price`.
    """
    total_move = abs(float(tp1_price) - float(entry_price))
    if total_move <= 0:
        return False
    if direction == "BUY":
        already_moved = float(current_close) - float(entry_price)
    else:
        already_moved = float(entry_price) - float(current_close)
    return (already_moved / total_move) <= max_ratio


def confirm_trigger_conditions(df_trig, df_m15, direction):
    """
    Valide la prise de liquidité, l'alignement M15 (en mode 3 écrans),
    la cassure de structure locale si exécution M5 et le momentum RSI14/MACD.
    """
    swept, liq_lvl = detect_liquidity_sweep(df_trig, direction)
    if not swept:
        return False, {}

    if is_m5_trigger_tf():
        if not m15_aligns_with_direction(df_m15, direction):
            return False, {}
        if not has_m5_structure_break(df_trig, direction):
            return False, {}

    mom_ok, mom_info = compute_momentum_confirmation(df_trig, direction)
    if not mom_ok:
        return False, {}

    return True, {
        "liquidity_swept": liq_lvl,
        "momentum": mom_info,
        "m15_filter_used": USE_M15_FILTER if is_m5_trigger_tf() else False,
        "m5_bos_used": is_m5_trigger_tf()
    }


def evaluate_elliott_fib_liquidity_setup(df_struct, df_trig, symbol, df_m15=None):
    """
    Évalue les structures d'Elliott (Vague 2 -> Vague 3 et Vague 4 -> Vague 5)
    selon le profil Fibonacci de l'actif, la routine H1 -> M15 -> M5,
    la prise de liquidité, le momentum et la validité du timing (<= 30 % vers TP1).
    """
    if not is_in_killzone_utc() or not is_in_symbol_session_gmt(symbol):
        return None

    profile = get_symbol_profile(symbol)
    w2_ratios = profile["w2_retracements"]
    w4_ratios = profile["w4_retracements"]
    tp1_ext = profile["w3_tp1"]
    tp2_ext = profile["w3_tp2"]
    tp3_ext = profile["w3_tp3"]
    fib_tol = profile["fib_tol"]

    pivots = detect_zigzag_pivots(df_struct, depth=ZIGZAG_DEPTH, deviation_pct=ZIGZAG_DEVIATION_PCT, atr_mult=ZIGZAG_ATR_MULT)
    if len(pivots) < 3:
        return None

    current_close = float(df_trig["close"].iloc[-2])

    # --- CAS A : Armement fin de Vague 2 pour capturer Vague 3 ---
    p0, p1, p2 = pivots[-3], pivots[-2], pivots[-1]

    # BUY: L0 -> H1 -> L2
    if p0["type"] == "L" and p1["type"] == "H" and p2["type"] == "L":
        w1_start, w1_top, w2_low = p0["price"], p1["price"], p2["price"]
        w1_len = w1_top - w1_start
        if w1_len > 0 and w2_low > w1_start:
            retr = (w1_top - w2_low) / w1_len
            if any(near_fib_ratio(retr, r, fib_tol) for r in w2_ratios):
                trig_ok, trig_info = confirm_trigger_conditions(df_trig, df_m15, "BUY")
                if trig_ok:
                    liq_lvl = trig_info.get("liquidity_swept")
                    entry = current_close
                    sl = min(w2_low, float(liq_lvl or w2_low)) - (w1_len * 0.05)
                    tp1 = w2_low + tp1_ext * w1_len
                    tp2 = w2_low + tp2_ext * w1_len
                    tp3 = w2_low + tp3_ext * w1_len
                    if tp1 > entry > sl and is_setup_timing_valid("BUY", current_close, entry, tp1):
                        return {
                            "direction": "BUY",
                            "pattern": f"ELLIOTT_W2_TO_W3_FIB_{retr:.3f}",
                            "setup_type": "LIQUIDITE_ELLIOTT_FIB_W3",
                            "entry_price": entry,
                            "sl": sl,
                            "tp1": tp1,
                            "tp2": tp2,
                            "tp3": tp3,
                            "fib_context": {
                                "wave_target": "W3",
                                "retracement": round(retr, 4),
                                **trig_info
                            }
                        }

    # SELL: H0 -> L1 -> H2
    if p0["type"] == "H" and p1["type"] == "L" and p2["type"] == "H":
        w1_start, w1_bot, w2_high = p0["price"], p1["price"], p2["price"]
        w1_len = w1_start - w1_bot
        if w1_len > 0 and w2_high < w1_start:
            retr = (w2_high - w1_bot) / w1_len
            if any(near_fib_ratio(retr, r, fib_tol) for r in w2_ratios):
                trig_ok, trig_info = confirm_trigger_conditions(df_trig, df_m15, "SELL")
                if trig_ok:
                    liq_lvl = trig_info.get("liquidity_swept")
                    entry = current_close
                    sl = max(w2_high, float(liq_lvl or w2_high)) + (w1_len * 0.05)
                    tp1 = w2_high - tp1_ext * w1_len
                    tp2 = w2_high - tp2_ext * w1_len
                    tp3 = w2_high - tp3_ext * w1_len
                    if tp1 < entry < sl and is_setup_timing_valid("SELL", current_close, entry, tp1):
                        return {
                            "direction": "SELL",
                            "pattern": f"ELLIOTT_W2_TO_W3_FIB_{retr:.3f}",
                            "setup_type": "LIQUIDITE_ELLIOTT_FIB_W3",
                            "entry_price": entry,
                            "sl": sl,
                            "tp1": tp1,
                            "tp2": tp2,
                            "tp3": tp3,
                            "fib_context": {
                                "wave_target": "W3",
                                "retracement": round(retr, 4),
                                **trig_info
                            }
                        }

    # --- CAS B : Armement fin de Vague 4 pour capturer Vague 5 ---
    if len(pivots) >= 5:
        q0, q1, q2, q3, q4 = pivots[-5], pivots[-4], pivots[-3], pivots[-2], pivots[-1]

        # BUY: L0 -> H1 -> L2 -> H3 -> L4
        if (
            q0["type"] == "L" and q1["type"] == "H"
            and q2["type"] == "L" and q3["type"] == "H" and q4["type"] == "L"
        ):
            w1_len = q1["price"] - q0["price"]
            w3_len = q3["price"] - q2["price"]
            w4_low = q4["price"]
            if w1_len > 0 and w3_len >= w1_len and w4_low > q1["price"]:
                retr4 = (q3["price"] - w4_low) / w3_len
                if any(near_fib_ratio(retr4, r, fib_tol) for r in w4_ratios):
                    trig_ok, trig_info = confirm_trigger_conditions(df_trig, df_m15, "BUY")
                    if trig_ok:
                        liq_lvl = trig_info.get("liquidity_swept")
                        entry = current_close
                        sl = min(w4_low, float(liq_lvl or w4_low)) - (w1_len * 0.05)
                        tp1 = w4_low + 0.618 * w1_len
                        tp2 = w4_low + 1.00 * w1_len
                        tp3 = max(q3["price"], w4_low + tp1_ext * w1_len)
                        if tp1 > entry > sl and is_setup_timing_valid("BUY", current_close, entry, tp1):
                            return {
                                "direction": "BUY",
                                "pattern": f"ELLIOTT_W4_TO_W5_FIB_{retr4:.3f}",
                                "setup_type": "LIQUIDITE_ELLIOTT_FIB_W5",
                                "entry_price": entry,
                                "sl": sl,
                                "tp1": tp1,
                                "tp2": tp2,
                                "tp3": tp3,
                                "fib_context": {
                                    "wave_target": "W5",
                                    "retracement_w4": round(retr4, 4),
                                    **trig_info
                                }
                            }

        # SELL: H0 -> L1 -> H2 -> L3 -> H4
        if (
            q0["type"] == "H" and q1["type"] == "L"
            and q2["type"] == "H" and q3["type"] == "L" and q4["type"] == "H"
        ):
            w1_len = q0["price"] - q1["price"]
            w3_len = q2["price"] - q3["price"]
            w4_high = q4["price"]
            if w1_len > 0 and w3_len >= w1_len and w4_high < q1["price"]:
                retr4 = (w4_high - q3["price"]) / w3_len
                if any(near_fib_ratio(retr4, r, fib_tol) for r in w4_ratios):
                    trig_ok, trig_info = confirm_trigger_conditions(df_trig, df_m15, "SELL")
                    if trig_ok:
                        liq_lvl = trig_info.get("liquidity_swept")
                        entry = current_close
                        sl = max(w4_high, float(liq_lvl or w4_high)) + (w1_len * 0.05)
                        tp1 = w4_high - 0.618 * w1_len
                        tp2 = w4_high - 1.00 * w1_len
                        tp3 = min(q3["price"], w4_high - tp1_ext * w1_len)
                        if tp1 < entry < sl and is_setup_timing_valid("SELL", current_close, entry, tp1):
                            return {
                                "direction": "SELL",
                                "pattern": f"ELLIOTT_W4_TO_W5_FIB_{retr4:.3f}",
                                "setup_type": "LIQUIDITE_ELLIOTT_FIB_W5",
                                "entry_price": entry,
                                "sl": sl,
                                "tp1": tp1,
                                "tp2": tp2,
                                "tp3": tp3,
                                "fib_context": {
                                    "wave_target": "W5",
                                    "retracement_w4": round(retr4, 4),
                                    **trig_info
                                }
                            }

    return None


# ==========================================
# CRÉATION & FINALISATION DES SIGNAUX
# ==========================================

def create_pending_opportunity(symbol, setup, candle_id):
    opportunities = load_json(OPPORTUNITIES_FILE)
    now_utc = datetime.now(timezone.utc)
    expires_at = (now_utc + timedelta(minutes=OPPORTUNITY_TTL_MINUTES)).isoformat()
    direction = setup["direction"]
    candidate_id = f"OPP_{direction}_{symbol}_{int(now_utc.timestamp())}"

    opportunities[candidate_id] = {
        "candidate_id": candidate_id,
        "symbol": symbol,
        "direction": direction,
        "pattern": setup["pattern"],
        "setup_type": setup["setup_type"],
        "entry_price": setup["entry_price"],
        "initial_sl": setup["sl"],
        "current_sl": setup["sl"],
        "tp1": setup["tp1"],
        "tp2": setup["tp2"],
        "tp3": setup["tp3"],
        "fib_context": setup.get("fib_context", {}),
        "candle_id": candle_id,
        "created_at": now_utc.isoformat(),
        "expires_at": expires_at,
        "status": "READY"
    }
    save_json(OPPORTUNITIES_FILE, opportunities)
    return candidate_id


def finalize_pending_opportunity(candidate_id, opportunity):
    opportunities = load_json(OPPORTUNITIES_FILE)
    active_trades = load_json(TRADES_FILE)

    if candidate_id not in opportunities:
        return False

    direction = opportunity.get("direction")
    symbol = opportunity.get("symbol")
    entry = float(opportunity.get("entry_price"))
    sl = float(opportunity.get("initial_sl"))
    tp1 = float(opportunity.get("tp1"))
    tp2 = float(opportunity.get("tp2"))
    tp3 = float(opportunity.get("tp3"))
    pattern = opportunity.get("pattern")
    setup_type = opportunity.get("setup_type")

    sent_at = datetime.now(timezone.utc)
    signal_id = f"NOVA-{sent_at.strftime('%y%m%d-%H%M%S')}-{symbol}-{int(time.time() * 1000) % 10000:04d}"
    sent_at_text = sent_at.strftime("%Y-%m-%d %H:%M:%S UTC")

    active_trades[signal_id] = {
        "signal_id": signal_id,
        "symbol": symbol,
        "direction": direction,
        "entry_price": entry,
        "initial_sl": sl,
        "current_sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "status": "ACTIVE",
        "pattern": pattern,
        "setup_type": setup_type,
        "fib_context": opportunity.get("fib_context", {}),
        "created_at": sent_at.isoformat(),
        "sent_at": sent_at_text,
    }
    save_json(TRADES_FILE, active_trades)
    ensure_trade_history_record(signal_id, active_trades[signal_id])

    is_buy = direction == "BUY"
    direction_label = "ACHAT (BUY)" if is_buy else "VENTE (SELL)"
    direction_icon = "🟢" if is_buy else "🔴"

    message = (
        f"{direction_icon} NOVA TRADE — SIGNAL {direction_label}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 Signal : {signal_id}\n"
        f"🕐 Envoyé le : {sent_at_text}\n"
        f"💹 Actif : {symbol}\n"
        f"🌊 Stratégie : {ELLIOTT_STRUCTURE_TF.upper()} → {ELLIOTT_CONFIRM_TF.upper()} → {ELLIOTT_TRIGGER_TF.upper()}\n"
        f"🔎 Structure : {pattern}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🎯 Entrée : {format_price(symbol, entry)}\n"
        f"🛑 Stop-loss (SL) : {format_price(symbol, sl)}\n"
        f"🥉 TP1 : {format_price(symbol, tp1)}\n"
        f"🥈 TP2 : {format_price(symbol, tp2)}\n"
        f"🥇 TP3 : {format_price(symbol, tp3)}\n"
        f"📏 Risque initial : {format_pips(calculate_pips(symbol, direction, entry, sl))}\n"
        f"📏 TP1 distance : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
        f"📏 TP2 distance : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
        f"📏 TP3 distance : {format_pips(calculate_pips(symbol, direction, entry, tp3))}"
    )

    if not send_telegram_message(message):
        logging.error(f"Le signal {signal_id} n'a pas été envoyé sur Telegram.")

    opportunities.pop(candidate_id, None)
    save_json(OPPORTUNITIES_FILE, opportunities)
    return True


def scan_market_structure(symbol):
    logging.info(f"Analyse {ELLIOTT_STRUCTURE_TF}/{ELLIOTT_CONFIRM_TF}/{ELLIOTT_TRIGGER_TF} pour {symbol}...")
    try:
        df_struct = fetch_biquote_ohlcv(symbol, timeframe=ELLIOTT_STRUCTURE_TF, count=180)
        df_trig = fetch_biquote_ohlcv(symbol, timeframe=ELLIOTT_TRIGGER_TF, count=140)
        df_m15 = (
            fetch_biquote_ohlcv(symbol, timeframe=ELLIOTT_CONFIRM_TF, count=100)
            if (is_m5_trigger_tf() and USE_M15_FILTER)
            else None
        )

        if df_struct.empty or df_trig.empty or len(df_struct) < 40 or len(df_trig) < 35:
            logging.warning(f"Données insuffisantes pour {symbol}.")
            return

        last_candle = df_trig.iloc[-2]
        candle_id = f"{symbol}_{ELLIOTT_TRIGGER_TF}_{last_candle['timestamp']}"
        processed_signals = load_json(SIGNALS_FILE)
        if candle_id in processed_signals:
            return

        setup = evaluate_elliott_fib_liquidity_setup(df_struct, df_trig, symbol, df_m15=df_m15)
        if not setup:
            return

        candidate_id = create_pending_opportunity(symbol, setup, candle_id)
        processed_signals[candle_id] = candidate_id
        save_json(SIGNALS_FILE, processed_signals)
        logging.info(f"Setup {setup['pattern']} détecté pour {symbol}: {candidate_id}")
    except Exception as e:
        logging.exception(f"Erreur scan_market_structure {symbol}: {e}")


def process_pending_opportunities():
    opportunities = load_json(OPPORTUNITIES_FILE)
    if not opportunities:
        return

    now_utc = datetime.now(timezone.utc)
    to_delete = []

    for candidate_id, opportunity in list(opportunities.items()):
        try:
            expires_dt = parse_utc_datetime(opportunity.get("expires_at"))
            if expires_dt is not None and now_utc >= expires_dt:
                to_delete.append(candidate_id)
                continue

            finalize_pending_opportunity(candidate_id, opportunity)
            to_delete.append(candidate_id)
        except Exception as e:
            logging.exception(f"Erreur traitement opportunité {candidate_id}: {e}")

    for cid in to_delete:
        opportunities.pop(cid, None)
    save_json(OPPORTUNITIES_FILE, opportunities)


# ==========================================
# SUIVI DES TRADES
# ==========================================

def track_active_trades():
    logging.info("Thread de suivi des trades démarré.")

    while True:
        try:
            generate_weekly_report()
            active_trades = load_json(TRADES_FILE)
            if not active_trades:
                time.sleep(10)
                continue

            symbols_in_trades = {t.get("symbol") for t in active_trades.values() if t.get("symbol")}
            prices = {sym: fetch_biquote_live_price(sym) for sym in symbols_in_trades}
            trades_to_delete = []

            for t_id, trade in list(active_trades.items()):
                try:
                    symbol = trade.get("symbol")
                    current_price = prices.get(symbol)
                    if not symbol or current_price is None:
                        continue

                    direction = trade["direction"]
                    entry = float(trade["entry_price"])
                    current_sl = float(trade["current_sl"])
                    tp1 = float(trade["tp1"])
                    tp2 = float(trade["tp2"])
                    tp3 = float(trade["tp3"])
                    status = trade.get("status", "ACTIVE")

                    if direction == "BUY":
                        if current_price <= current_sl:
                            stop_pips = calculate_pips(symbol, direction, entry, current_sl)
                            if abs(stop_pips) < 0.005:
                                close_label, close_icon, stop_pips = "Trade clôturé à break-even (BE)", "⚖️", 0.0
                            elif stop_pips > 0:
                                close_label, close_icon = "Stop de protection bénéficiaire touché", "🔒"
                            else:
                                close_label, close_icon = "Stop-loss touché", "❌"

                            send_telegram_message(
                                f"{close_icon} *{close_label}* sur {symbol}.\n"
                                f"Prix de clôture estimé : {format_price(symbol, current_sl)}.\n"
                                f"💹 Résultat : {format_pips(stop_pips)}"
                            )
                            close_trade_in_history(t_id, "SL", current_sl)
                            trades_to_delete.append(t_id)

                        elif current_price >= tp1 and status == "ACTIVE":
                            trade["status"] = "TP1_HIT"
                            trade["current_sl"] = entry
                            record_trade_event(t_id, "TP1_HIT", tp1)
                            record_trade_event(t_id, "BREAK_EVEN", entry)
                            send_telegram_message(
                                f"🎯 *TP1 Atteint* sur {symbol} ({format_price(symbol, tp1)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
                                f"🛡️ SL déplacé au Break-Even."
                            )

                        elif current_price >= tp2 and status == "TP1_HIT":
                            trade["status"] = "TP2_HIT"
                            trade["current_sl"] = tp1
                            record_trade_event(t_id, "TP2_HIT", tp2)
                            send_telegram_message(
                                f"🎯🎯 *TP2 Atteint* sur {symbol} ({format_price(symbol, tp2)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
                                f"🔒 SL déplacé au niveau du TP1."
                            )

                        elif current_price >= tp3:
                            record_trade_event(t_id, "TP3_HIT", tp3)
                            close_trade_in_history(t_id, "TP3", current_price)
                            send_telegram_message(
                                f"🏆 *TP3 Atteint* sur {symbol} ({format_price(symbol, tp3)}).\n"
                                f"💰 Résultat : {format_pips(calculate_pips(symbol, direction, entry, current_price))}\n"
                                f"Trade terminé."
                            )
                            trades_to_delete.append(t_id)

                    elif direction == "SELL":
                        if current_price >= current_sl:
                            stop_pips = calculate_pips(symbol, direction, entry, current_sl)
                            if abs(stop_pips) < 0.005:
                                close_label, close_icon, stop_pips = "Trade clôturé à break-even (BE)", "⚖️", 0.0
                            elif stop_pips > 0:
                                close_label, close_icon = "Stop de protection bénéficiaire touché", "🔒"
                            else:
                                close_label, close_icon = "Stop-loss touché", "❌"

                            send_telegram_message(
                                f"{close_icon} *{close_label}* sur {symbol}.\n"
                                f"Prix de clôture estimé : {format_price(symbol, current_sl)}.\n"
                                f"💹 Résultat : {format_pips(stop_pips)}"
                            )
                            close_trade_in_history(t_id, "SL", current_sl)
                            trades_to_delete.append(t_id)

                        elif current_price <= tp1 and status == "ACTIVE":
                            trade["status"] = "TP1_HIT"
                            trade["current_sl"] = entry
                            record_trade_event(t_id, "TP1_HIT", tp1)
                            record_trade_event(t_id, "BREAK_EVEN", entry)
                            send_telegram_message(
                                f"🎯 *TP1 Atteint* (Short) sur {symbol} ({format_price(symbol, tp1)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
                                f"🛡️ SL déplacé au Break-Even."
                            )

                        elif current_price <= tp2 and status == "TP1_HIT":
                            trade["status"] = "TP2_HIT"
                            trade["current_sl"] = tp1
                            record_trade_event(t_id, "TP2_HIT", tp2)
                            send_telegram_message(
                                f"🎯🎯 *TP2 Atteint* (Short) sur {symbol} ({format_price(symbol, tp2)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
                                f"🔒 SL déplacé au niveau du TP1."
                            )

                        elif current_price <= tp3:
                            record_trade_event(t_id, "TP3_HIT", tp3)
                            close_trade_in_history(t_id, "TP3", current_price)
                            send_telegram_message(
                                f"🏆 *TP3 Atteint* sur {symbol} ({format_price(symbol, tp3)}).\n"
                                f"💰 Résultat : {format_pips(calculate_pips(symbol, direction, entry, current_price))}\n"
                                f"Trade terminé."
                            )
                            trades_to_delete.append(t_id)

                except Exception as e:
                    logging.error(f"Erreur traitement trade {t_id}: {e}")

            for t_id in trades_to_delete:
                active_trades.pop(t_id, None)
            save_json(TRADES_FILE, active_trades)
        except Exception as e:
            logging.exception(f"Erreur dans le suivi temps réel : {e}")

        time.sleep(10)


# ==========================================
# PLANIFICATEUR MULTI-TIMEFRAME (UTC)
# ==========================================

def main_scheduler():
    step_minutes = 5 if is_m5_trigger_tf() else 15
    logging.info(f"Thread scheduler {ELLIOTT_STRUCTURE_TF}/{ELLIOTT_CONFIRM_TF}/{ELLIOTT_TRIGGER_TF} démarré (pas={step_minutes}m, UTC).")
    last_slot = None

    while True:
        try:
            now = datetime.now(timezone.utc)
            slot = now.replace(minute=(now.minute // step_minutes) * step_minutes, second=0, microsecond=0)

            if now.second >= 5 and slot != last_slot:
                for symbol in SYMBOLS:
                    scan_market_structure(symbol)
                process_pending_opportunities()
                last_slot = slot

            time.sleep(1)
        except Exception as e:
            logging.exception(f"Erreur scheduler : {e}")
            time.sleep(10)


# ==========================================
# FLASK
# ==========================================

app = Flask(__name__)


def start_trading_threads():
    global _threads_started
    with _threads_lock:
        if _threads_started:
            return
        _threads_started = True

        threading.Thread(target=track_active_trades, name="trade-tracker", daemon=True).start()
        threading.Thread(target=main_scheduler, name="market-scheduler", daemon=True).start()
        threading.Thread(target=telegram_polling_loop, name="telegram-controller", daemon=True).start()
        logging.info("Threads de trading et Telegram démarrés.")


@app.route("/")
@app.route("/health")
def health_check():
    return {
        "status": "healthy",
        "provider": "biquote",
        "symbols": SYMBOLS,
        "telegram_configured": telegram_is_configured(),
        "strategy": "liquidity_elliott_fibonacci",
        "structure_tf": ELLIOTT_STRUCTURE_TF,
        "confirm_tf": ELLIOTT_CONFIRM_TF,
        "trigger_tf": ELLIOTT_TRIGGER_TF,
        "use_m15_filter": USE_M15_FILTER,
        "enforce_session_windows": ENFORCE_SESSION_WINDOWS,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }, 200


start_trading_threads()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)