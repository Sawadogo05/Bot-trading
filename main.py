import os
import time
import json
import logging
import threading
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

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

# Les actifs surveillés (par défaut BTCUSD et XAUUSD)
_raw_symbols = os.environ.get(
    "WATCHED_SYMBOLS",
    "BTCUSD,XAUUSD"
).strip()
SYMBOLS = [
    s.strip().upper()
    for s in _raw_symbols.split(",")
    if s.strip()
] or ["BTCUSD", "XAUUSD"]

# Exécution en M5 + durée maximale d'un trade = 2 heures (120 min)
EXECUTION_TIMEFRAME = "5m"
MAX_TRADE_DURATION_MINUTES = int(os.environ.get("MAX_TRADE_DURATION_MINUTES", "120"))
SIGNAL_COOLDOWN_MINUTES = int(os.environ.get("SIGNAL_COOLDOWN_MINUTES", "25"))

# Répertoire de persistance et fichiers locaux
DATA_DIR = os.environ.get("DATA_DIR", ".").strip() or "."
os.makedirs(DATA_DIR, exist_ok=True)


def data_path(filename: str) -> str:
    return os.path.join(DATA_DIR, filename)


TRADES_FILE = data_path("active_trades.json")
SIGNALS_FILE = data_path("processed_signals.json")
TRADE_HISTORY_FILE = data_path("trade_history.json")
WEEKLY_REPORTS_FILE = data_path("weekly_reports.json")
NEWS_ALERTS_FILE = data_path("sent_news_alerts.json")
COOLDOWN_FILE = data_path("symbol_cooldowns.json")

# Configuration calendrier économique (NFP, PPI, etc.)
ECONOMIC_CALENDAR_URL = os.environ.get("ECONOMIC_CALENDAR_URL", "").strip()
ECONOMIC_EVENTS_JSON = os.environ.get("ECONOMIC_EVENTS_JSON", "").strip()
NEWS_ALERT_LEAD_MINUTES = int(os.environ.get("NEWS_ALERT_LEAD_MINUTES", "30"))
NEWS_BLACKOUT_BEFORE_MIN = int(os.environ.get("NEWS_BLACKOUT_BEFORE_MIN", "5"))
NEWS_BLACKOUT_AFTER_MIN = int(os.environ.get("NEWS_BLACKOUT_AFTER_MIN", "10"))
POST_NEWS_WINDOW_MINUTES = int(os.environ.get("POST_NEWS_WINDOW_MINUTES", "90"))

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


def get_zone_tolerance(symbol, atr):
    """Tolérance calibrée selon l'actif et l'ATR M5."""
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        return max(atr_val * 0.15, 20.0)
    if sym == "XAUUSD":
        return max(atr_val * 0.15, 0.35)
    return max(atr_val * 0.15, 0.00015)


def get_min_zone_size(symbol, atr):
    """Écarte les micro-zones pour garder des zones propres en M5."""
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        return max(atr_val * 0.25, 25.0)
    if sym == "XAUUSD":
        return max(atr_val * 0.25, 0.45)
    return max(atr_val * 0.25, 0.00018)


def get_min_tp1_distance(symbol, risk, atr):
    """Distance minimale de TP1 adaptée à une exécution M5 ≤ 2 heures."""
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    risk_val = max(float(risk or 0.0), 0.0)
    if sym == "BTCUSD":
        min_pts = max(90.0, atr_val * 0.70)
    elif sym == "XAUUSD":
        min_pts = max(1.20, atr_val * 0.70)
    else:
        min_pts = max(0.0010, atr_val * 0.70)
    return max(min_pts, risk_val * 1.0)


def is_symbol_in_cooldown(symbol, now_utc=None):
    """Vérifie si l'actif a déjà un trade actif ou est en cooldown."""
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    sym = str(symbol or "").upper()

    active_trades = load_json(TRADES_FILE)
    for tr in active_trades.values():
        if str(tr.get("symbol", "")).upper() == sym:
            return True

    cooldowns = load_json(COOLDOWN_FILE)
    last_iso = cooldowns.get(sym)
    if last_iso:
        last_dt = parse_utc_datetime(last_iso)
        if last_dt is not None:
            elapsed = (now_utc - last_dt).total_seconds()
            if elapsed < max(SIGNAL_COOLDOWN_MINUTES, 1) * 60:
                return True

    return False


def mark_symbol_cooldown(symbol, now_utc=None):
    """Enregistre l'horodatage du dernier signal M5 émis."""
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    sym = str(symbol or "").upper()
    cooldowns = load_json(COOLDOWN_FILE)
    cooldowns[sym] = now_utc.isoformat()
    save_json(COOLDOWN_FILE, cooldowns)


# ==========================================
# TELEGRAM — DIAGNOSTIC CONFIGURATION
# ==========================================

def telegram_configuration_diagnostic():
    token_present = bool(TELEGRAM_TOKEN)
    channel_id_present = bool(TELEGRAM_CHANNEL_ID)
    token_length = len(TELEGRAM_TOKEN)
    token_has_colon = TELEGRAM_TOKEN.count(":") == 1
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
        logging.info(f"Message Telegram de trading envoyé vers {TELEGRAM_CHANNEL_ID}.")
        return True
    except Exception as e:
        logging.error(f"Erreur envoi Telegram : {e}")
        return False


def send_telegram_owner_message(message, reply_markup=None):
    if not telegram_owner_is_configured():
        return False

    payload = {"chat_id": TELEGRAM_OWNER_ID, "text": str(message)}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup

    try:
        response = requests.post(telegram_api_url("sendMessage"), json=payload, timeout=10)
        if response.status_code != 200:
            return False
        return bool(response.json().get("ok", False))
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
    message = (
        "🤖 *NOVA TRADE*\n\n"
        "Menu propriétaire.\n"
        "Choisissez une action :"
    )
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
        return response.status_code == 200 and bool(response.json().get("ok", False))
    except Exception:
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
        return response.status_code == 200 and bool(response.json().get("ok", False))
    except Exception:
        return False


# ==========================================
# INFORMATIONS TELEGRAM
# ==========================================

def get_active_signals_message():
    active_trades = load_json(TRADES_FILE)
    if not active_trades:
        return "📊 *SIGNAUX ACTIFS*\n\nAucun signal actif actuellement."

    lines = ["📊 *SIGNAUX ACTIFS*", ""]
    for trade_id, trade in active_trades.items():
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
            f"Exécution : `{EXECUTION_TIMEFRAME.upper()}` | Durée max : `{MAX_TRADE_DURATION_MINUTES} min`\n"
            f"Entrée : `{format_price(symbol, entry)}`\n"
            f"SL actuel : `{format_price(symbol, current_sl)}`\n"
            f"TP1 : `{format_price(symbol, tp1)}`\n"
            f"TP2 : `{format_price(symbol, tp2)}`\n"
            f"TP3 : `{format_price(symbol, tp3)}`\n"
            f"Statut : `{status}`\n"
        )
    return "\n".join(lines)


def get_watched_pairs_message():
    lines = ["📈 *PAIRES SURVEILLÉES*", ""]
    for symbol in SYMBOLS:
        lines.append(f"✅ {symbol}")
    lines.extend([
        "",
        f"Exécution & signal : {EXECUTION_TIMEFRAME.upper()}",
        f"Durée max trade : {MAX_TRADE_DURATION_MINUTES} min (2h max)",
        f"Cooldown actif : {SIGNAL_COOLDOWN_MINUTES} min",
        "Stratégie : Tendance + Liquidité (BSL/SSL) + Polarité (OB cassé, IFVG, S↔R)",
        "Macro : Annonces NFP / PPI / USD (alerte + pause + filtre post-annonce)",
        "Sessions prioritaires : Londres / New York",
        "",
        "Indicateurs : EMA20/EMA50, RSI14, ATR14, ADX14",
        "Filtre : tendance + polarité + liquidité"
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
        f"⚡ Timeframe signal : {EXECUTION_TIMEFRAME.upper()}",
        f"⏳ Durée max trade : {MAX_TRADE_DURATION_MINUTES} min (2h)",
        f"⏱️ Cooldown signal : {SIGNAL_COOLDOWN_MINUTES} min",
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
        "timeframe": trade.get("timeframe", EXECUTION_TIMEFRAME.upper()),
        "max_duration_minutes": trade.get("max_duration_minutes", MAX_TRADE_DURATION_MINUTES),
        "entry_price": trade.get("entry_price"),
        "initial_sl": trade.get("initial_sl"),
        "current_sl": trade.get("current_sl"),
        "tp1": trade.get("tp1"),
        "tp2": trade.get("tp2"),
        "tp3": trade.get("tp3"),
        "pattern": trade.get("pattern"),
        "filter_score": trade.get("filter_score"),
        "indicators": trade.get("indicators", {}),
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
        "closed_time_limit": 0,
        "closed_other": 0,
        "still_active": 0,
        "total_pips_gained": 0.0,
        "total_pips_lost": 0.0,
        "net_pips": 0.0,
        "pips_by_symbol": {},
        "symbols": {},
        "trades": []
    }

    for trade_id, trade in history.items():
        try:
            created_at = trade.get("created_at")
            closed_at = trade.get("closed_at")
            created_dt = parse_utc_datetime(created_at)
            closed_dt = parse_utc_datetime(closed_at)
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

            events = trade.get("events", [])
            if created_in_period:
                statistics["signals_generated"] += 1
                direction = trade.get("direction")
                if direction == "BUY":
                    statistics["buy_signals"] += 1
                elif direction == "SELL":
                    statistics["sell_signals"] += 1
                symbol = trade.get("symbol", "INCONNU")
                statistics["symbols"][symbol] = statistics["symbols"].get(symbol, 0) + 1

            for event in events:
                event_name = event.get("event")
                event_timestamp = event.get("timestamp")
                event_datetime = parse_utc_datetime(event_timestamp) if event_timestamp else None
                event_in_period = True
                if start_datetime is not None:
                    event_in_period = event_datetime is not None and event_datetime >= start_bound
                if end_datetime is not None:
                    event_in_period = event_in_period and event_datetime is not None and event_datetime < end_bound
                if not event_in_period:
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
                symbol_pips = statistics["pips_by_symbol"].setdefault(
                    symbol, {"gained": 0.0, "lost": 0.0, "net": 0.0}
                )
                if pips_result > 0:
                    symbol_pips["gained"] += pips_result
                elif pips_result < 0:
                    symbol_pips["lost"] += abs(pips_result)
                symbol_pips["net"] += pips_result

                if result == "TP3":
                    statistics["closed_tp3"] += 1
                elif result == "SL":
                    statistics["closed_sl"] += 1
                elif result == "TIME_LIMIT_2H":
                    statistics["closed_time_limit"] += 1
                elif result == "BREAK_EVEN":
                    pass
                else:
                    statistics["closed_other"] += 1
            else:
                if created_in_period:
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
        + statistics["closed_time_limit"]
        + statistics["closed_other"]
        + statistics["break_even"]
    )
    statistics["tp3_rate"] = (statistics["closed_tp3"] / total_closed * 100) if total_closed > 0 else 0
    statistics["sl_rate"] = (statistics["closed_sl"] / total_closed * 100) if total_closed > 0 else 0
    return statistics


def format_statistics_message(statistics, title="📊 STATISTIQUES NOVA TRADE"):
    total_closed = (
        statistics["closed_tp3"]
        + statistics["closed_sl"]
        + statistics["closed_time_limit"]
        + statistics["closed_other"]
        + statistics["break_even"]
    )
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
        f"• Clôtures temps max ({MAX_TRADE_DURATION_MINUTES} min) : {statistics['closed_time_limit']}",
        f"• Autres clôtures : {statistics['closed_other']}",
        f"• Encore actifs : {statistics['still_active']}",
        "",
        "💹 *BILAN EN PIPS (TRADES CLÔTURÉS)*",
        f"• Pips gagnés : +{statistics['total_pips_gained']:.2f}",
        f"• Pips perdus : -{statistics['total_pips_lost']:.2f}",
        f"• Résultat net : {format_pips(statistics['net_pips'])}",
        "",
        "📋 *BILAN PAR ACTIF*",
    ]
    for symbol in SYMBOLS:
        symbol_result = statistics.get("pips_by_symbol", {}).get(symbol)
        if symbol_result:
            lines.append(
                f"• {symbol} : +{symbol_result['gained']:.2f} / "
                f"-{symbol_result['lost']:.2f} = {format_pips(symbol_result['net'])}"
            )

    lines.extend([
        "",
        "📈 *ÉTAPES ATTEINTES*",
        f"• TP1 : {statistics['tp1_hits']}",
        f"• TP2 : {statistics['tp2_hits']}",
        f"• TP3 : {statistics['tp3_hits']}",
        f"• Break-Even : {statistics['break_even']}",
        "",
        "📊 *TAUX DE CLÔTURE*",
        f"• Trades clôturés : {total_closed}",
        f"• TP3 : {statistics['tp3_rate']:.1f} %",
        f"• SL : {statistics['sl_rate']:.1f} %"
    ])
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
                    send_telegram_owner_message(
                        get_all_time_statistics_message(),
                        reply_markup=telegram_menu_keyboard()
                    )
        except Exception as e:
            logging.exception(f"Erreur boucle Telegram : {e}")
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

def fetch_biquote_ohlcv(symbol, timeframe="5m", count=140):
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

        required_columns = ["timestamp", "open", "high", "low", "close"]
        if any(col not in df.columns for col in required_columns):
            return pd.DataFrame()

        for col in ["open", "high", "low", "close"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
        df = df.dropna(subset=required_columns).sort_values("timestamp").reset_index(drop=True)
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
# ANNONCES ÉCONOMIQUES (NFP, PPI, ETC.)
# ==========================================

def load_economic_events():
    raw_events = []
    if ECONOMIC_EVENTS_JSON:
        try:
            parsed = json.loads(ECONOMIC_EVENTS_JSON)
            if isinstance(parsed, list):
                raw_events.extend(parsed)
        except Exception as e:
            logging.warning(f"ECONOMIC_EVENTS_JSON invalide : {e}")

    if ECONOMIC_CALENDAR_URL:
        try:
            resp = requests.get(ECONOMIC_CALENDAR_URL, timeout=10)
            if resp.status_code == 200:
                payload = resp.json()
                if isinstance(payload, list):
                    raw_events.extend(payload)
                elif isinstance(payload, dict) and isinstance(payload.get("events"), list):
                    raw_events.extend(payload["events"])
        except Exception as e:
            logging.warning(f"Calendrier économique distant indisponible : {e}")

    events = []
    for item in raw_events:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or item.get("event") or "Événement macro").strip()
        currency = str(item.get("currency") or "USD").strip().upper()
        impact = str(item.get("impact") or "HIGH").strip().upper()
        dt = parse_utc_datetime(item.get("time") or item.get("scheduled_at") or item.get("timestamp"))
        if dt is None or impact not in ("HIGH", "MEDIUM") or currency not in ("USD", "BTC", "ALL"):
            continue
        events.append({
            "id": str(item.get("id") or f"{title}_{dt.isoformat()}"),
            "title": title,
            "currency": currency,
            "impact": impact,
            "scheduled_at": dt
        })
    return events


def check_economic_news_alerts(now_utc=None):
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    events = load_economic_events()
    if not events:
        return

    sent_alerts = load_json(NEWS_ALERTS_FILE)
    lead_delta = timedelta(minutes=max(NEWS_ALERT_LEAD_MINUTES, 1))
    updated = False

    for ev in events:
        alert_key = f"{ev['id']}_{ev['scheduled_at'].isoformat()}"
        if alert_key in sent_alerts:
            continue
        delta = ev["scheduled_at"] - now_utc
        if timedelta(seconds=0) <= delta <= lead_delta:
            msg = (
                f"📰 *ANNONCE ÉCONOMIQUE À VENIR*\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"📌 Événement : {ev['title']} ({ev['currency']})\n"
                f"⚡ Impact : {ev['impact']}\n"
                f"🕒 Heure exacte : {ev['scheduled_at'].strftime('%Y-%m-%d %H:%M UTC')}\n"
                f"💹 Actifs ciblés : {', '.join(SYMBOLS)}\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"⏳ Mode prudence pendant la publication."
            )
            sent_channel = send_telegram_message(msg)
            if not telegram_is_configured():
                send_telegram_owner_message(msg)
            if sent_channel or telegram_owner_is_configured():
                sent_alerts[alert_key] = {
                    "title": ev["title"],
                    "scheduled_at": ev["scheduled_at"].isoformat(),
                    "sent_at": now_utc.isoformat()
                }
                updated = True

    if updated:
        save_json(NEWS_ALERTS_FILE, sent_alerts)


def get_economic_news_state(now_utc=None):
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    events = load_economic_events()
    before_delta = timedelta(minutes=max(NEWS_BLACKOUT_BEFORE_MIN, 0))
    after_delta = timedelta(minutes=max(NEWS_BLACKOUT_AFTER_MIN, 0))
    post_delta = timedelta(minutes=max(POST_NEWS_WINDOW_MINUTES, 15))

    for ev in events:
        if ev["impact"] != "HIGH":
            continue
        if ev["scheduled_at"] - before_delta <= now_utc <= ev["scheduled_at"] + after_delta:
            return {"in_blackout": True, "post_news_active": False, "event": ev}

    for ev in events:
        if ev["impact"] != "HIGH":
            continue
        if ev["scheduled_at"] + after_delta < now_utc <= ev["scheduled_at"] + post_delta:
            return {"in_blackout": False, "post_news_active": True, "event": ev}

    return {"in_blackout": False, "post_news_active": False, "event": None}


# ==========================================
# RECONNAISSANCE DES CHANDELIERS
# ==========================================

def detect_patterns(df):
    if len(df) < 4:
        return None
    try:
        c_open = float(df["open"].iloc[-2])
        c_close = float(df["close"].iloc[-2])
        c_high = float(df["high"].iloc[-2])
        c_low = float(df["low"].iloc[-2])
        p_open = float(df["open"].iloc[-3])
        p_close = float(df["close"].iloc[-3])
    except (ValueError, TypeError, KeyError):
        return None

    body = abs(c_close - c_open)
    if body <= 0:
        return None

    if p_close < p_open and c_close > c_open and c_close >= p_open and c_open <= p_close:
        return "AVALEMENT_HAUSSIER"
    if p_close > p_open and c_close < c_open and c_close <= p_open and c_open >= p_close:
        return "AVALEMENT_BAISSIER"

    lower_shadow = min(c_open, c_close) - c_low
    upper_shadow = c_high - max(c_open, c_close)
    if c_close > c_open and lower_shadow >= (2 * body) and upper_shadow < (0.5 * body):
        return "MARTEAU"
    if c_close < c_open and upper_shadow >= (2 * body) and lower_shadow < (0.5 * body):
        return "ETOILE_FILANTE"
    return None


# ==========================================
# TENDANCE, LIQUIDITÉ & POLARITÉ
# ==========================================

def determine_market_trend(df, market_filter):
    if df is None or len(df) < 30 or market_filter is None:
        return "NEUTRAL"

    candle = df.iloc[-2]
    close_price = float(candle["close"])
    ema20 = float(market_filter["ema20"])
    ema50 = float(market_filter["ema50"])
    adx14 = float(market_filter["adx14"])

    recent_highs = df["high"].iloc[-20:-2]
    recent_lows = df["low"].iloc[-20:-2]
    first_half_high = float(recent_highs.iloc[:len(recent_highs)//2].max())
    second_half_high = float(recent_highs.iloc[len(recent_highs)//2:].max())
    first_half_low = float(recent_lows.iloc[:len(recent_lows)//2].min())
    second_half_low = float(recent_lows.iloc[len(recent_lows)//2:].min())

    bull_struct = (second_half_high >= first_half_high) and (second_half_low >= first_half_low)
    bear_struct = (second_half_high <= first_half_high) and (second_half_low <= first_half_low)

    bull_score = int(bull_struct) + int(ema20 > ema50) + int(close_price > ema50)
    bear_score = int(bear_struct) + int(ema20 < ema50) + int(close_price < ema50)

    if bull_score >= 2 and adx14 >= 16:
        return "BULLISH"
    if bear_score >= 2 and adx14 >= 16:
        return "BEARISH"
    return "NEUTRAL"


def extract_liquidity_pools(symbol, df, atr):
    pools = []
    if df is None or len(df) < 15:
        return pools

    tol = get_zone_tolerance(symbol, atr)
    window = df.iloc[-60:-1]
    swing_highs = []
    swing_lows = []

    for i in range(2, len(window) - 2):
        h = float(window["high"].iloc[i])
        l = float(window["low"].iloc[i])
        if h >= float(window["high"].iloc[i-2:i+3].max()):
            swing_highs.append(h)
        if l <= float(window["low"].iloc[i-2:i+3].min()):
            swing_lows.append(l)

    for h in swing_highs:
        eq_count = sum(1 for other in swing_highs if abs(other - h) <= tol)
        pools.append({"side": "BSL", "level": h, "is_equal": eq_count >= 2, "tolerance": tol})

    for l in swing_lows:
        eq_count = sum(1 for other in swing_lows if abs(other - l) <= tol)
        pools.append({"side": "SSL", "level": l, "is_equal": eq_count >= 2, "tolerance": tol})

    return pools


def find_next_liquidity_target(symbol, pools, direction, entry_price, fallback_risk, atr):
    """Cibles calibrées pour une exécution M5 tenue maximum 2 heures."""
    min_tp1 = get_min_tp1_distance(symbol, fallback_risk, atr)
    step = max(fallback_risk * 0.75, atr * 0.55, min_tp1 * 0.65)

    bsl_above = sorted(p["level"] for p in pools if p["side"] == "BSL" and p["level"] >= (entry_price + min_tp1))
    ssl_below = sorted((p["level"] for p in pools if p["side"] == "SSL" and p["level"] <= (entry_price - min_tp1)), reverse=True)

    if direction == "BUY":
        tp1 = bsl_above[0] if bsl_above else entry_price + max(fallback_risk, min_tp1)
        tp2 = max(tp1 + step, entry_price + 1.8 * max(fallback_risk, min_tp1 * 0.75))
        tp3 = max(tp2 + step, entry_price + 2.6 * max(fallback_risk, min_tp1 * 0.75))
        return tp1, tp2, tp3

    tp1 = ssl_below[0] if ssl_below else entry_price - max(fallback_risk, min_tp1)
    tp2 = min(tp1 - step, entry_price - 1.8 * max(fallback_risk, min_tp1 * 0.75))
    tp3 = min(tp2 - step, entry_price - 2.6 * max(fallback_risk, min_tp1 * 0.75))
    return tp1, tp2, tp3


def detect_polarity_and_liquidity_setups(symbol, df, trend, market_filter):
    setups = []
    if df is None or len(df) < 35:
        return setups

    last = df.iloc[-2]
    c_open = float(last["open"])
    c_close = float(last["close"])
    c_high = float(last["high"])
    c_low = float(last["low"])

    atr = float(last.get("atr14", 0.0) or 0.0)
    if atr <= 0:
        atr = float((df["high"] - df["low"]).rolling(14).mean().iloc[-1] or 0.0)
    if atr <= 0:
        return setups

    tol = get_zone_tolerance(symbol, atr)
    min_zone = get_min_zone_size(symbol, atr)
    history = df.iloc[:-2]
    if len(history) < 25:
        return setups

    # 1 & 2 : Polarité S <-> R
    for i in range(3, len(history) - 3):
        l_val = float(history["low"].iloc[i])
        if l_val <= float(history["low"].iloc[i-3:i+4].min()):
            after = history.iloc[i+1:]
            if not after.empty and float(after["close"].min()) < (l_val - tol * 0.25):
                if trend != "BULLISH" and c_high >= (l_val - tol) and c_close <= (l_val + tol) and c_close < c_open:
                    setups.append({
                        "direction": "SELL",
                        "pattern": "SUPPORT_CASSE_RETEST_RESISTANCE",
                        "setup_type": "POLARITE_S_VERS_R",
                        "zone": {"level": l_val, "low_band": l_val - tol, "high_band": l_val + tol},
                        "score": market_filter["sell_score"]
                    })
                    break

        h_val = float(history["high"].iloc[i])
        if h_val >= float(history["high"].iloc[i-3:i+4].max()):
            after = history.iloc[i+1:]
            if not after.empty and float(after["close"].max()) > (h_val + tol * 0.25):
                if trend != "BEARISH" and c_low <= (h_val + tol) and c_close >= (h_val - tol) and c_close > c_open:
                    setups.append({
                        "direction": "BUY",
                        "pattern": "RESISTANCE_CASSEE_RETEST_SUPPORT",
                        "setup_type": "POLARITE_R_VERS_S",
                        "zone": {"level": h_val, "low_band": h_val - tol, "high_band": h_val + tol},
                        "score": market_filter["buy_score"]
                    })
                    break

    # 3 : Order Block cassé -> Retest
    for i in range(len(history) - 25, len(history) - 2):
        if i < 1:
            continue
        o_i = float(history["open"].iloc[i])
        c_i = float(history["close"].iloc[i])
        h_i = float(history["high"].iloc[i])
        l_i = float(history["low"].iloc[i])
        if abs(c_i - o_i) < min_zone * 0.5:
            continue
        after = history.iloc[i+1:]
        if after.empty:
            continue

        if c_i < o_i and float(after["close"].max()) > (h_i + tol * 0.25):
            if trend != "BEARISH" and c_low <= (h_i + tol) and c_close >= (l_i - tol) and c_close > c_open:
                setups.append({
                    "direction": "BUY",
                    "pattern": "OB_BAISSIER_CASSE_RETEST",
                    "setup_type": "BROKEN_OB",
                    "zone": {"level": (l_i + h_i) / 2.0, "low_band": l_i - tol, "high_band": h_i + tol},
                    "score": market_filter["buy_score"]
                })
                break

        if c_i > o_i and float(after["close"].min()) < (l_i - tol * 0.25):
            if trend != "BULLISH" and c_high >= (l_i - tol) and c_close <= (h_i + tol) and c_close < c_open:
                setups.append({
                    "direction": "SELL",
                    "pattern": "OB_HAUSSIER_CASSE_RETEST",
                    "setup_type": "BROKEN_OB",
                    "zone": {"level": (l_i + h_i) / 2.0, "low_band": l_i - tol, "high_band": h_i + tol},
                    "score": market_filter["sell_score"]
                })
                break

    # 4 : FVG traversé -> IFVG retesté
    for i in range(1, len(history) - 2):
        h_prev = float(history["high"].iloc[i - 1])
        l_prev = float(history["low"].iloc[i - 1])
        h_next = float(history["high"].iloc[i + 1])
        l_next = float(history["low"].iloc[i + 1])
        after = history.iloc[i+2:]
        if after.empty:
            continue

        if l_next > h_prev and (l_next - h_prev) >= min_zone:
            gap_low, gap_high = h_prev, l_next
            if float(after["close"].min()) < (gap_low - tol * 0.25):
                if trend != "BULLISH" and c_high >= (gap_low - tol) and c_close <= (gap_high + tol) and c_close < c_open:
                    setups.append({
                        "direction": "SELL",
                        "pattern": "FVG_TRAVERSE_IFVG_RETEST",
                        "setup_type": "IFVG",
                        "zone": {"level": (gap_low + gap_high) / 2.0, "low_band": gap_low - tol, "high_band": gap_high + tol},
                        "score": market_filter["sell_score"]
                    })
                    break

        if h_next < l_prev and (l_prev - h_next) >= min_zone:
            gap_low, gap_high = h_next, l_prev
            if float(after["close"].max()) > (gap_high + tol * 0.25):
                if trend != "BEARISH" and c_low <= (gap_high + tol) and c_close >= (gap_low - tol) and c_close > c_open:
                    setups.append({
                        "direction": "BUY",
                        "pattern": "FVG_TRAVERSE_IFVG_RETEST",
                        "setup_type": "IFVG",
                        "zone": {"level": (gap_low + gap_high) / 2.0, "low_band": gap_low - tol, "high_band": gap_high + tol},
                        "score": market_filter["buy_score"]
                    })
                    break

    # 5 : Balayage poche de liquidité (SSL / BSL)
    pools = extract_liquidity_pools(symbol, df, atr)
    for pool in pools:
        lvl = pool["level"]
        if pool["side"] == "SSL" and trend != "BEARISH":
            if c_low <= (lvl + tol * 0.25) and c_close > lvl and c_close > c_open:
                setups.append({
                    "direction": "BUY",
                    "pattern": "SWEEP_SSL_REACTION",
                    "setup_type": "LIQUIDITE_SSL",
                    "zone": {"level": lvl, "low_band": min(c_low, lvl - tol), "high_band": max(c_close, lvl + tol)},
                    "score": market_filter["buy_score"]
                })
                break

        if pool["side"] == "BSL" and trend != "BULLISH":
            if c_high >= (lvl - tol * 0.25) and c_close < lvl and c_close < c_open:
                setups.append({
                    "direction": "SELL",
                    "pattern": "SWEEP_BSL_REACTION",
                    "setup_type": "LIQUIDITE_BSL",
                    "zone": {"level": lvl, "low_band": min(c_close, lvl - tol), "high_band": max(c_high, lvl + tol)},
                    "score": market_filter["sell_score"]
                })
                break

    return setups


# ==========================================
# INDICATEURS ET FILTRE CONTEXTUEL
# ==========================================

def calculate_indicators(df):
    if df.empty or len(df) < 50:
        return df

    result = df.copy()
    close = result["close"]
    high = result["high"]
    low = result["low"]

    result["ema20"] = close.ewm(span=20, adjust=False, min_periods=20).mean()
    result["ema50"] = close.ewm(span=50, adjust=False, min_periods=50).mean()

    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    avg_loss = loss.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rs = avg_gain / avg_loss.replace(0, pd.NA)
    result["rsi14"] = 100 - (100 / (1 + rs))

    previous_close = close.shift(1)
    tr = pd.concat(
        [high - low, (high - previous_close).abs(), (low - previous_close).abs()],
        axis=1
    ).max(axis=1)
    result["atr14"] = tr.rolling(14, min_periods=14).mean()

    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = pd.Series(0.0, index=result.index)
    minus_dm = pd.Series(0.0, index=result.index)
    plus_dm.loc[(up_move > down_move) & (up_move > 0)] = up_move.loc[(up_move > down_move) & (up_move > 0)]
    minus_dm.loc[(down_move > up_move) & (down_move > 0)] = down_move.loc[(down_move > up_move) & (down_move > 0)]

    atr_wilder = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    plus_di = 100 * plus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean() / atr_wilder.replace(0, pd.NA)
    minus_di = 100 * minus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean() / atr_wilder.replace(0, pd.NA)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, pd.NA)
    result["adx14"] = dx.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    return result


def evaluate_market_filter(df):
    if df.empty or len(df) < 50:
        return None
    candle = df.iloc[-2]
    values = [candle.get("ema20"), candle.get("ema50"), candle.get("rsi14"), candle.get("atr14"), candle.get("adx14")]
    if any(pd.isna(v) for v in values):
        return None
    recent_atr = df["atr14"].dropna().tail(30)
    if recent_atr.empty:
        return None

    ema20 = float(candle["ema20"])
    ema50 = float(candle["ema50"])
    rsi14 = float(candle["rsi14"])
    atr14 = float(candle["atr14"])
    adx14 = float(candle["adx14"])
    atr_reference = float(recent_atr.median())

    buy_score = 0
    sell_score = 0
    buy_reasons = []
    sell_reasons = []

    if ema20 > ema50:
        buy_score += 1
        buy_reasons.append("EMA20 > EMA50")
    elif ema20 < ema50:
        sell_score += 1
        sell_reasons.append("EMA20 < EMA50")

    if 50 <= rsi14 <= 70:
        buy_score += 1
        buy_reasons.append("RSI14 favorable BUY")
    elif 30 <= rsi14 < 50:
        sell_score += 1
        sell_reasons.append("RSI14 favorable SELL")

    if adx14 >= 20:
        buy_score += 1
        sell_score += 1
        buy_reasons.append("ADX14 >= 20")
        sell_reasons.append("ADX14 >= 20")

    if atr_reference > 0 and atr14 >= (atr_reference * 0.80):
        buy_score += 1
        sell_score += 1
        buy_reasons.append("ATR14 actif")
        sell_reasons.append("ATR14 actif")

    return {
        "ema20": ema20,
        "ema50": ema50,
        "rsi14": rsi14,
        "atr14": atr14,
        "adx14": adx14,
        "atr_reference": atr_reference,
        "buy_score": min(buy_score, 4),
        "sell_score": min(sell_score, 4),
        "buy_reasons": buy_reasons,
        "sell_reasons": sell_reasons
    }


def get_trading_session():
    now_utc = datetime.now(timezone.utc)
    london = now_utc.astimezone(ZoneInfo("Europe/London"))
    new_york = now_utc.astimezone(ZoneInfo("America/New_York"))
    london_active = 8 <= london.hour < 17
    new_york_active = 8 <= new_york.hour < 17
    if london_active and new_york_active:
        return "LONDRES + NEW YORK", True
    if london_active:
        return "LONDRES", True
    if new_york_active:
        return "NEW YORK", True
    return "HORS SESSION PRIORITAIRE", False


# ==========================================
# EXÉCUTION DIRECTE EN M5 (MAX 2H)
# ==========================================

def emit_m5_signal(
    symbol,
    direction,
    pattern,
    setup_type,
    trend,
    session,
    entry,
    sl,
    tp1,
    tp2,
    tp3,
    filter_score,
    indicators,
    candle_id,
    now_utc
):
    active_trades = load_json(TRADES_FILE)
    if any(str(tr.get("symbol", "")).upper() == str(symbol).upper() for tr in active_trades.values()):
        logging.info(f"Signal M5 ignoré pour {symbol} : trade déjà actif.")
        return False

    sent_at_text = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    max_close_dt = now_utc + timedelta(minutes=MAX_TRADE_DURATION_MINUTES)
    signal_id = (
        f"VISION-{now_utc.strftime('%y%m%d-%H%M%S')}-"
        f"{symbol}-{int(time.time() * 1000) % 10000:04d}"
    )

    active_trades[signal_id] = {
        "signal_id": signal_id,
        "symbol": symbol,
        "direction": direction,
        "timeframe": EXECUTION_TIMEFRAME.upper(),
        "max_duration_minutes": MAX_TRADE_DURATION_MINUTES,
        "max_close_at": max_close_dt.isoformat(),
        "entry_price": entry,
        "initial_sl": sl,
        "current_sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "status": "ACTIVE",
        "pattern": pattern,
        "setup_type": setup_type,
        "trend": trend,
        "session": session,
        "filter_score": filter_score,
        "indicators": indicators,
        "candle_id": candle_id,
        "created_at": now_utc.isoformat(),
        "sent_at": sent_at_text,
    }
    save_json(TRADES_FILE, active_trades)
    mark_symbol_cooldown(symbol, now_utc)
    ensure_trade_history_record(signal_id, active_trades[signal_id])

    is_buy = direction == "BUY"
    direction_label = "ACHAT (BUY)" if is_buy else "VENTE (SELL)"
    direction_icon = "🟢" if is_buy else "🔴"

    message = (
        f"{direction_icon} VISION AI — SIGNAL {direction_label}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 Signal : {signal_id}\n"
        f"🕐 Envoyé le : {sent_at_text}\n"
        f"⏳ Durée max : {MAX_TRADE_DURATION_MINUTES} min (2h max)\n"
        f"💹 Actif : {symbol}\n"
        f"📊 Timeframe : {EXECUTION_TIMEFRAME.upper()}\n"
        f"🧭 Setup : {setup_type}\n"
        f"📈 Tendance : {trend}\n"
        f"🔎 Configuration : {pattern}\n"
        f"🌍 Session : {session}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🎯 Entrée : {format_price(symbol, entry)}\n"
        f"🛑 Stop-loss (SL) : {format_price(symbol, sl)}\n"
        f"🥉 TP1 : {format_price(symbol, tp1)}\n"
        f"🥈 TP2 : {format_price(symbol, tp2)}\n"
        f"🥇 TP3 : {format_price(symbol, tp3)}\n"
        f"📏 Risque initial : {format_pips(calculate_pips(symbol, direction, entry, sl))}\n"
        f"📏 TP1 distance : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
        f"📏 TP2 distance : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
        f"📏 TP3 distance : {format_pips(calculate_pips(symbol, direction, entry, tp3))}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📈 Score du filtre : {filter_score}/4"
    )

    if not send_telegram_message(message):
        logging.error(f"Le signal {signal_id} n'a pas été envoyé sur Telegram.")
    return True


def scan_market_m5(symbol):
    logging.info(f"Analyse & exécution M5 pour {symbol}...")
    try:
        now_utc = datetime.now(timezone.utc)
        if is_symbol_in_cooldown(symbol, now_utc):
            logging.info(f"{symbol}: cooldown actif ou trade déjà en cours.")
            return

        news_state = get_economic_news_state(now_utc)
        if news_state["in_blackout"]:
            ev_title = news_state["event"]["title"] if news_state.get("event") else "Annonce"
            logging.info(f"{symbol}: pause annonce économique en cours ({ev_title}).")
            return

        df_m5 = fetch_biquote_ohlcv(symbol, timeframe=EXECUTION_TIMEFRAME, count=140)
        if df_m5.empty or len(df_m5) < 50:
            logging.warning(f"Données M5 insuffisantes pour {symbol}.")
            return

        df_m5 = calculate_indicators(df_m5)
        market_filter = evaluate_market_filter(df_m5)
        if market_filter is None:
            logging.warning(f"Indicateurs M5 incomplets pour {symbol}.")
            return

        last_candle = df_m5.iloc[-2]
        candle_id = f"{symbol}_M5_{last_candle['timestamp']}"
        processed_signals = load_json(SIGNALS_FILE)
        if candle_id in processed_signals:
            return

        trend = determine_market_trend(df_m5, market_filter)
        session, priority_session = get_trading_session()
        raw_setups = detect_polarity_and_liquidity_setups(symbol, df_m5, trend, market_filter)

        candidates = []
        for item in raw_setups:
            direction = item["direction"]
            if direction == "BUY" and trend == "BEARISH":
                continue
            if direction == "SELL" and trend == "BULLISH":
                continue
            min_score = 2 if (priority_session or news_state["post_news_active"]) else 3
            if int(item.get("score", 0)) >= min_score:
                candidates.append(item)

        if not candidates:
            logging.info(f"Aucune opportunité M5 valide pour {symbol}.")
            return

        candidate = candidates[0]
        direction = candidate["direction"]
        entry = float(last_candle["close"])
        atr = float(last_candle.get("atr14", 0) or 0)
        if atr <= 0:
            atr = max(float(last_candle["high"]) - float(last_candle["low"]), entry * 0.001)

        tol = get_zone_tolerance(symbol, atr)
        pools = extract_liquidity_pools(symbol, df_m5, atr)

        if direction == "BUY":
            structural_low = min(float(last_candle["low"]), float(candidate["zone"].get("low_band", last_candle["low"])))
            sl = structural_low - max(atr * 0.25, tol * 0.75)
            risk = entry - sl
            if risk <= 0:
                return
            tp1, tp2, tp3 = find_next_liquidity_target(symbol, pools, "BUY", entry, risk, atr)
        else:
            structural_high = max(float(last_candle["high"]), float(candidate["zone"].get("high_band", last_candle["high"])))
            sl = structural_high + max(atr * 0.25, tol * 0.75)
            risk = sl - entry
            if risk <= 0:
                return
            tp1, tp2, tp3 = find_next_liquidity_target(symbol, pools, "SELL", entry, risk, atr)

        indicators = {k: market_filter[k] for k in ["ema20", "ema50", "rsi14", "atr14", "adx14"]}
        indicators["trend"] = trend
        if news_state["post_news_active"] and news_state.get("event"):
            indicators["post_news_event"] = news_state["event"]["title"]

        emitted = emit_m5_signal(
            symbol=symbol,
            direction=direction,
            pattern=candidate["pattern"],
            setup_type=candidate["setup_type"],
            trend=trend,
            session=session,
            entry=entry,
            sl=sl,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            filter_score=candidate["score"],
            indicators=indicators,
            candle_id=candle_id,
            now_utc=now_utc
        )
        if emitted:
            processed_signals[candle_id] = now_utc.isoformat()
            save_json(SIGNALS_FILE, processed_signals)

    except Exception as e:
        logging.exception(f"Erreur scan_market_m5 {symbol}: {e}")


# ==========================================
# SUIVI DES TRADES (SL / TP1-TP3 / LIMITE 2H)
# ==========================================

def track_active_trades():
    logging.info(f"Thread de suivi des trades démarré (durée max : {MAX_TRADE_DURATION_MINUTES} min).")

    while True:
        try:
            check_economic_news_alerts()
            generate_weekly_report()

            active_trades = load_json(TRADES_FILE)
            if not active_trades:
                time.sleep(10)
                continue

            now_utc = datetime.now(timezone.utc)
            symbols_in_trades = {str(tr.get("symbol")).upper() for tr in active_trades.values() if tr.get("symbol")}
            prices = {sym: fetch_biquote_live_price(sym) for sym in symbols_in_trades}
            trades_to_delete = []

            for t_id, trade in list(active_trades.items()):
                try:
                    symbol = str(trade.get("symbol", "")).upper()
                    if not symbol:
                        continue
                    current_price = prices.get(symbol)
                    if current_price is None:
                        continue

                    direction = trade["direction"]
                    entry = float(trade["entry_price"])
                    current_sl = float(trade["current_sl"])
                    tp1 = float(trade["tp1"])
                    tp2 = float(trade["tp2"])
                    tp3 = float(trade["tp3"])
                    status = trade.get("status", "ACTIVE")

                    created_dt = parse_utc_datetime(trade.get("created_at"))
                    max_close_dt = parse_utc_datetime(trade.get("max_close_at"))
                    if max_close_dt is None and created_dt is not None:
                        max_close_dt = created_dt + timedelta(minutes=MAX_TRADE_DURATION_MINUTES)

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
                            continue

                        if current_price >= tp1 and status == "ACTIVE":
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
                            continue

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
                            continue

                        if current_price <= tp1 and status == "ACTIVE":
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
                            continue

                    # Clôture automatique si la durée de vie atteint 2 heures maximum
                    if max_close_dt is not None and now_utc >= max_close_dt:
                        time_pips = calculate_pips(symbol, direction, entry, current_price)
                        close_trade_in_history(t_id, "TIME_LIMIT_2H", current_price)
                        send_telegram_message(
                            f"⏰ *Clôture automatique (Limite {MAX_TRADE_DURATION_MINUTES} min / 2h)* sur {symbol}.\n"
                            f"Prix de clôture : {format_price(symbol, current_price)}.\n"
                            f"💹 Résultat : {format_pips(time_pips)}"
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
# PLANIFICATEUR M5 (UTC)
# ==========================================

def main_scheduler():
    logging.info("Thread scheduler M5 démarré (UTC).")
    last_m5_slot = None

    while True:
        try:
            now = datetime.now(timezone.utc)
            m5_slot = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)

            if now.second >= 5 and m5_slot != last_m5_slot:
                logging.info("Nouveau créneau M5 : analyse et exécution des signaux.")
                for symbol in SYMBOLS:
                    scan_market_m5(symbol)
                last_m5_slot = m5_slot

            time.sleep(1)
        except Exception as e:
            logging.exception(f"Erreur scheduler M5 : {e}")
            time.sleep(10)


# ==========================================
# FLASK
# ==========================================

app = Flask(__name__)

_threads_started = False
_threads_lock = threading.Lock()


def start_trading_threads():
    global _threads_started
    with _threads_lock:
        if _threads_started:
            return
        _threads_started = True
        threading.Thread(target=track_active_trades, name="trade-tracker", daemon=True).start()
        threading.Thread(target=main_scheduler, name="market-scheduler-m5", daemon=True).start()
        threading.Thread(target=telegram_polling_loop, name="telegram-controller", daemon=True).start()


@app.route("/")
@app.route("/health")
def health_check():
    return {
        "status": "healthy",
        "provider": "biquote",
        "timeframe": EXECUTION_TIMEFRAME,
        "max_trade_duration_minutes": MAX_TRADE_DURATION_MINUTES,
        "symbols": SYMBOLS,
        "telegram_configured": telegram_is_configured(),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }, 200


start_trading_threads()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)