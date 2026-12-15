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

# Les actifs surveillés (modifiable via WATCHED_SYMBOLS, ex: "BTCUSD,XAUUSD")
_raw_symbols = os.environ.get(
    "WATCHED_SYMBOLS",
    "BTCUSD,XAUUSD,EURUSD,GBPUSD"
).strip()
SYMBOLS = [
    s.strip().upper()
    for s in _raw_symbols.split(",")
    if s.strip()
] or ["BTCUSD", "XAUUSD"]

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

# Opportunités M15 en attente de confirmation M5
OPPORTUNITIES_FILE = data_path("pending_opportunities.json")
OPPORTUNITY_TTL_MINUTES = int(os.environ.get("OPPORTUNITY_TTL_MINUTES", "45"))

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
    """Tolérance calibrée au millimètre selon l'actif et l'ATR."""
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        base_tol = max(atr_val * 0.12, 15.0)
    elif sym == "XAUUSD":
        base_tol = max(atr_val * 0.12, 0.35)
    else:
        base_tol = max(atr_val * 0.12, 0.00015)
    return base_tol


# ==========================================
# TELEGRAM — DIAGNOSTIC CONFIGURATION
# ==========================================

def telegram_configuration_diagnostic():
    """
    Diagnostic sécurisé de la configuration Telegram.

    IMPORTANT :
    - Le token complet n'est jamais affiché.
    - Aucun secret Telegram n'est écrit dans les logs.
    - Ce diagnostic sert uniquement à vérifier ce que
      l'application reçoit depuis les variables d'environnement.
    """

    token_present = bool(TELEGRAM_TOKEN)
    channel_id_present = bool(TELEGRAM_CHANNEL_ID)

    token_length = len(TELEGRAM_TOKEN)

    token_has_colon = (
        TELEGRAM_TOKEN.count(":") == 1
    )

    token_has_whitespace = any(
        character.isspace()
        for character in TELEGRAM_TOKEN
    )

    token_has_bot_prefix = (
        TELEGRAM_TOKEN.lower().startswith("bot")
    )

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

    logging.info(
        "========== DIAGNOSTIC TELEGRAM =========="
    )

    logging.info(
        f"TELEGRAM_TOKEN présent : "
        f"{'OUI' if token_present else 'NON'}"
    )

    logging.info(
        f"TELEGRAM_TOKEN longueur : "
        f"{token_length}"
    )

    logging.info(
        f"TELEGRAM_TOKEN contient ':' : "
        f"{'OUI' if token_has_colon else 'NON'}"
    )

    logging.info(
        f"TELEGRAM_TOKEN contient des espaces : "
        f"{'OUI' if token_has_whitespace else 'NON'}"
    )

    logging.info(
        f"TELEGRAM_TOKEN commence par 'bot' : "
        f"{'OUI' if token_has_bot_prefix else 'NON'}"
    )

    logging.info(
        f"Structure générale du token : "
        f"{'OK' if token_structure_ok else 'INATTENDUE'}"
    )

    logging.info(
        f"TELEGRAM_CHANNEL_ID présent : "
        f"{'OUI' if channel_id_present else 'NON'}"
    )

    logging.info(
        f"TELEGRAM_CHANNEL_ID numérique : "
        f"{'OUI' if channel_id_numeric else 'NON'}"
    )

    logging.info(
        "=========================================="
    )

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
    return bool(
        TELEGRAM_TOKEN
        and TELEGRAM_CHANNEL_ID
    )

def telegram_owner_is_configured():
    return bool(
        TELEGRAM_TOKEN
        and TELEGRAM_OWNER_ID
    )

def telegram_api_url(method):
    return (
        f"https://api.telegram.org/"
        f"bot{TELEGRAM_TOKEN}/"
        f"{method}"
    )

def telegram_validate_and_prepare():
    """
    Vérifie le token Telegram et prépare le polling.

    getUpdates ne doit pas être utilisé avec un webhook actif.
    Le webhook est donc supprimé avant le démarrage du polling.
    """

    telegram_configuration_diagnostic()

    if not TELEGRAM_TOKEN:
        logging.warning(
            "Telegram non configuré : "
            "TELEGRAM_TOKEN manquant."
        )
        return False

    try:

        response = requests.get(
            telegram_api_url("getMe"),
            timeout=10
        )

        if response.status_code != 200:

            logging.error(
                f"Telegram getMe HTTP "
                f"{response.status_code}: "
                f"{response.text}"
            )

            return False

        data = response.json()

        if not data.get("ok", False):

            logging.error(
                f"Token Telegram refusé : {data}"
            )

            return False

        bot = data.get(
            "result",
            {}
        )

        logging.info(
            f"Telegram connecté : "
            f"@{bot.get('username', 'inconnu')} "
            f"(id={bot.get('id', 'inconnu')})"
        )

        delete_response = requests.post(
            telegram_api_url("deleteWebhook"),
            json={
                "drop_pending_updates": False
            },
            timeout=10
        )

        if delete_response.status_code != 200:

            logging.warning(
                f"Telegram deleteWebhook HTTP "
                f"{delete_response.status_code}: "
                f"{delete_response.text}"
            )

        else:

            delete_data = (
                delete_response.json()
            )

            if delete_data.get("ok", False):

                logging.info(
                    "Telegram polling préparé : "
                    "webhook supprimé."
                )

            else:

                logging.warning(
                    f"Telegram deleteWebhook refusé : "
                    f"{delete_data}"
                )

        return True

    except requests.RequestException as e:

        logging.error(
            f"Impossible de vérifier Telegram : {e}"
        )

    except ValueError as e:

        logging.error(
            f"Réponse Telegram invalide : {e}"
        )

    except Exception as e:

        logging.error(
            f"Erreur préparation Telegram : {e}"
        )

    return False

def send_telegram_message(
    message,
    reply_markup=None
):
    """Envoie un message de trading uniquement au canal/groupe Telegram."""

    if not telegram_is_configured():
        logging.warning(
            "Telegram non configuré : "
            "TELEGRAM_TOKEN ou TELEGRAM_CHANNEL_ID manquant."
        )
        return False

    payload = {
        "chat_id": TELEGRAM_CHANNEL_ID,
        "text": str(message)
    }

    if reply_markup is not None:
        payload["reply_markup"] = reply_markup

    try:
        response = requests.post(
            telegram_api_url("sendMessage"),
            json=payload,
            timeout=10
        )

        if response.status_code != 200:
            logging.error(
                f"Erreur Telegram HTTP {response.status_code}: {response.text}"
            )
            return False

        try:
            data = response.json()
        except ValueError as e:
            logging.error(
                f"Réponse Telegram invalide : {e}; corps={response.text}"
            )
            return False

        if not data.get("ok", False):
            logging.error(f"Telegram a refusé le message : {data}")
            return False

        logging.info(
            f"Message Telegram de trading envoyé avec succès vers {TELEGRAM_CHANNEL_ID}."
        )
        return True

    except requests.RequestException as e:
        logging.error(f"Erreur envoi Telegram : {e}")
    except Exception as e:
        logging.error(f"Erreur Telegram : {e}")

    return False

def send_telegram_owner_message(
    message,
    reply_markup=None
):
    """Envoie un message uniquement à l'interface personnelle du propriétaire."""

    if not telegram_owner_is_configured():
        logging.warning("Interface propriétaire Telegram non configurée : TELEGRAM_TOKEN manquant.")
        return False

    payload = {
        "chat_id": TELEGRAM_OWNER_ID,
        "text": str(message)
    }

    if reply_markup is not None:
        payload["reply_markup"] = reply_markup

    try:
        response = requests.post(
            telegram_api_url("sendMessage"),
            json=payload,
            timeout=10
        )

        if response.status_code != 200:
            logging.error(
                f"Erreur Telegram propriétaire HTTP {response.status_code}: {response.text}"
            )
            return False

        try:
            data = response.json()
        except ValueError as e:
            logging.error(
                f"Réponse Telegram propriétaire invalide : {e}; corps={response.text}"
            )
            return False

        if not data.get("ok", False):
            logging.error(f"Telegram a refusé le message propriétaire : {data}")
            return False

        logging.info("Message Telegram propriétaire envoyé avec succès.")
        return True

    except requests.RequestException as e:
        logging.error(f"Erreur envoi Telegram propriétaire : {e}")
    except Exception as e:
        logging.error(f"Erreur Telegram propriétaire : {e}")

    return False

def telegram_owner_id():
    """Retourne l'identifiant Telegram fixe du propriétaire."""
    return str(TELEGRAM_OWNER_ID).strip()

def is_telegram_owner(chat_id):
    """Vérifie que l'utilisateur est le propriétaire."""
    return (
        telegram_owner_is_configured()
        and str(chat_id).strip() == telegram_owner_id()
    )

def telegram_menu_keyboard():
    """
    Menu Telegram réservé au propriétaire.
    """

    return {
        "inline_keyboard": [
            [
                {
                    "text": "📊 Signaux actifs",
                    "callback_data": "active_signals"
                }
            ],
            [
                {
                    "text": "📈 Paires surveillées",
                    "callback_data": "watched_pairs"
                }
            ],
            [
                {
                    "text": "📊 Statistiques",
                    "callback_data": "stats"
                }
            ],
            [
                {
                    "text": "🤖 État du bot",
                    "callback_data": "bot_status"
                }
            ],
            [
                {
                    "text": "🔄 Actualiser",
                    "callback_data": "refresh"
                }
            ]
        ]
    }

def send_telegram_menu():
    """
    Affiche le menu propriétaire.
    """

    message = (
        "🤖 *NOVA TRADE*\n\n"
        "Menu propriétaire.\n"
        "Choisissez une action :"
    )

    return send_telegram_owner_message(
        message,
        reply_markup=telegram_menu_keyboard()
    )

def telegram_answer_callback(
    callback_query_id
):
    """
    Accuse réception d'un clic Telegram.
    """

    if not TELEGRAM_TOKEN:
        return False

    try:

        response = requests.post(
            telegram_api_url(
                "answerCallbackQuery"
            ),
            json={
                "callback_query_id":
                    callback_query_id
            },
            timeout=10
        )

        if response.status_code != 200:
            logging.error(
                f"Erreur Telegram answerCallbackQuery HTTP {response.status_code}: {response.text}"
            )
            return False

        try:
            data = response.json()
        except ValueError as e:
            logging.error(f"Réponse Telegram answerCallbackQuery invalide : {e}")
            return False

        if not data.get("ok", False):
            logging.error(f"Telegram a refusé answerCallbackQuery : {data}")
            return False

        return True

    except Exception as e:

        logging.error(
            f"Erreur answerCallbackQuery Telegram : {e}"
        )

        return False

def telegram_edit_message(
    chat_id,
    message_id,
    text
):
    """
    Modifie un message Telegram.
    """

    if not telegram_owner_is_configured():
        return False

    payload = {
        "chat_id": TELEGRAM_OWNER_ID,
        "message_id": message_id,
        "text": str(text),
        "reply_markup": telegram_menu_keyboard()
    }

    try:

        response = requests.post(
            telegram_api_url(
                "editMessageText"
            ),
            json=payload,
            timeout=10
        )

        if response.status_code != 200:

            logging.error(
                f"Erreur édition Telegram HTTP "
                f"{response.status_code}: "
                f"{response.text}"
            )

            return False

        try:
            data = response.json()
        except ValueError as e:
            logging.error(
                f"Réponse Telegram édition invalide : {e}; corps={response.text}"
            )
            return False

        if not data.get("ok", False):
            logging.error(f"Telegram a refusé l'édition du message : {data}")
            return False

        return True

    except Exception as e:

        logging.error(
            f"Erreur édition message Telegram : {e}"
        )

        return False

# ==========================================
# INFORMATIONS TELEGRAM
# ==========================================

def get_active_signals_message():
    """
    Affiche les signaux actuellement suivis.
    """

    active_trades = load_json(
        TRADES_FILE
    )

    if not active_trades:

        return (
            "📊 *SIGNAUX ACTIFS*\n\n"
            "Aucun signal actif actuellement."
        )

    lines = [
        "📊 *SIGNAUX ACTIFS*",
        ""
    ]

    count = 0

    for trade_id, trade in active_trades.items():

        try:

            symbol = trade.get(
                "symbol",
                "INCONNU"
            )

            direction = trade.get(
                "direction",
                "INCONNUE"
            )

            entry = float(
                trade.get(
                    "entry_price",
                    0
                )
            )

            current_sl = float(
                trade.get(
                    "current_sl",
                    0
                )
            )

            tp1 = float(
                trade.get(
                    "tp1",
                    0
                )
            )

            tp2 = float(
                trade.get(
                    "tp2",
                    0
                )
            )

            tp3 = float(
                trade.get(
                    "tp3",
                    0
                )
            )

            status = trade.get(
                "status",
                "ACTIVE"
            )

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

            logging.error(
                f"Erreur lecture signal "
                f"{trade_id}: {e}"
            )

    if count == 0:

        lines.append(
            "Aucun signal actif actuellement."
        )

    return "\n".join(lines)

def get_watched_pairs_message():
    """
    Affiche les actifs et la stratégie active.
    """

    lines = [
        "📈 *PAIRES SURVEILLÉES*",
        ""
    ]

    for symbol in SYMBOLS:

        lines.append(
            f"✅ {symbol}"
        )

    lines.extend([
        "",
        "Analyse : M15",
        "Confirmation : M5 (rejet + BOS/CHoCH)",
        "Stratégie : Tendance + Liquidité (BSL/SSL) + Polarité (OB cassé, IFVG, S↔R)",
        "Macro : Annonces NFP / PPI / USD (alerte + pause + filtre post-annonce)",
        "Sessions prioritaires : Londres / New York",
        "",
        "Indicateurs : EMA20/EMA50, RSI14, ATR14, ADX14",
        "Filtre : tendance + polarité + liquidité"
    ])

    return "\n".join(lines)

def get_bot_status_message():
    """
    Affiche l'état du bot.
    """

    active_trades = load_json(
        TRADES_FILE
    )

    telegram_status = (
        "🟢 Connecté"
        if telegram_is_configured()
        else
        "🔴 Non configuré"
    )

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
        "📐 EMA20 / EMA50",
        "📐 RSI14",
        "📐 ATR14",
        "📐 ADX14",
        "🧭 Tendance + Polarité (OB cassé, IFVG, S↔R) : actifs",
        "🕒 Timeframes actifs : M15 / M5",
        "💧 Poches de liquidité (BSL/SSL) : actives",
        "📰 Filtre annonces (NFP/PPI) : actif",
        ""
    ]

    for symbol in SYMBOLS:

        lines.append(
            f"• {symbol}"
        )

    return "\n".join(lines)

# ==========================================
# HISTORIQUE ET STATISTIQUES
# ==========================================

def utc_now_iso():
    """
    Retourne l'heure UTC actuelle au format ISO.
    """
    return datetime.now(timezone.utc).isoformat()


def get_pip_size(symbol):
    """Convention de calcul utilisée par les rapports du bot."""
    symbol = str(symbol or "").upper()
    if symbol in ("EURUSD", "GBPUSD"):
        return 0.0001
    if symbol == "XAUUSD":
        return 0.01
    if symbol == "BTCUSD":
        return 1.0
    return 0.0001


def calculate_pips(symbol, direction, entry_price, exit_price):
    """Calcule le résultat signé en pips selon la convention de l'actif."""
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

def ensure_trade_history_record(
    trade_id,
    trade
):
    """
    Enregistre un nouveau signal dans l'historique.

    L'historique est conservé même lorsque le trade
    est ensuite retiré de active_trades.json.
    """

    history = load_json(
        TRADE_HISTORY_FILE
    )

    if trade_id in history:
        return

    history[trade_id] = {
        "trade_id": trade_id,
        "symbol": trade.get(
            "symbol",
            "INCONNU"
        ),
        "direction": trade.get(
            "direction",
            "INCONNUE"
        ),
        "entry_price": trade.get(
            "entry_price"
        ),
        "initial_sl": trade.get(
            "initial_sl"
        ),
        "current_sl": trade.get(
            "current_sl"
        ),
        "tp1": trade.get(
            "tp1"
        ),
        "tp2": trade.get(
            "tp2"
        ),
        "tp3": trade.get(
            "tp3"
        ),
        "pattern": trade.get(
            "pattern"
        ),
        "filter_score": trade.get(
            "filter_score"
        ),
        "indicators": trade.get(
            "indicators",
            {}
        ),
        "created_at": trade.get(
            "created_at",
            utc_now_iso()
        ),
        "status": "ACTIVE",
        "result": None,
        "closed_at": None,
        "close_price": None,
        "pip_size": get_pip_size(trade.get("symbol")),
        "pips_result": None,
        "events": []
    }

    save_json(
        TRADE_HISTORY_FILE,
        history
    )

def record_trade_event(
    trade_id,
    event,
    price=None
):
    """
    Enregistre un événement du cycle de vie du signal.
    """

    history = load_json(
        TRADE_HISTORY_FILE
    )

    if trade_id not in history:
        return

    event_data = {
        "event": event,
        "timestamp": utc_now_iso()
    }

    if price is not None:
        event_data["price"] = price
        event_trade = history[trade_id]
        event_data["pips_from_entry"] = calculate_pips(
            event_trade.get("symbol"),
            event_trade.get("direction"),
            event_trade.get("entry_price"),
            price
        )

    history[trade_id].setdefault(
        "events",
        []
    )

    history[trade_id]["events"].append(
        event_data
    )

    save_json(
        TRADE_HISTORY_FILE,
        history
    )

def close_trade_in_history(
    trade_id,
    result,
    close_price
):
    """
    Enregistre définitivement le résultat d'un trade.
    """

    history = load_json(
        TRADE_HISTORY_FILE
    )

    if trade_id not in history:
        logging.warning(
            f"Historique absent pour "
            f"le trade {trade_id}."
        )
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

    closed_trade.setdefault(
        "events",
        []
    )

    closed_trade["events"].append({
        "event": result,
        "timestamp": utc_now_iso(),
        "price": close_price,
        "pips_from_entry": pips_result
    })

    save_json(
        TRADE_HISTORY_FILE,
        history
    )

def get_statistics(
    start_datetime=None,
    end_datetime=None
):
    """
    Calcule les statistiques sur l'historique.

    Les signaux générés sont comptés selon leur date
    de création.

    Les résultats TP/SL sont comptés selon leur date
    de clôture.
    """

    history = load_json(
        TRADE_HISTORY_FILE
    )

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

    for trade_id, trade in history.items():

        try:

            created_at = trade.get(
                "created_at"
            )

            closed_at = trade.get(
                "closed_at"
            )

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

                created_in_period = (
                    created_dt is not None
                    and
                    created_dt >= start_bound
                )

            if end_datetime is not None:

                created_in_period = (
                    created_in_period
                    and
                    created_dt is not None
                    and
                    created_dt < end_bound
                )

            closed_in_period = True

            if start_datetime is not None:

                closed_in_period = (
                    closed_dt is not None
                    and
                    closed_dt >= start_bound
                )

            if end_datetime is not None:

                closed_in_period = (
                    closed_in_period
                    and
                    closed_dt is not None
                    and
                    closed_dt < end_bound
                )

            events = trade.get(
                "events",
                []
            )

            if created_in_period:

                statistics[
                    "signals_generated"
                ] += 1

                direction = trade.get(
                    "direction"
                )

                if direction == "BUY":

                    statistics[
                        "buy_signals"
                    ] += 1

                elif direction == "SELL":

                    statistics[
                        "sell_signals"
                    ] += 1

                symbol = trade.get(
                    "symbol",
                    "INCONNU"
                )

                if symbol not in statistics[
                    "symbols"
                ]:

                    statistics[
                        "symbols"
                    ][symbol] = 0

                statistics[
                    "symbols"
                ][symbol] += 1

            for event in events:

                event_name = event.get(
                    "event"
                )

                event_datetime = None

                event_timestamp = event.get(
                    "timestamp"
                )

                if event_timestamp:

                    try:

                        event_datetime = parse_utc_datetime(event_timestamp)

                    except Exception:
                        event_datetime = None

                event_in_period = True

                if start_datetime is not None:

                    event_in_period = (
                        event_datetime is not None
                        and
                        event_datetime >= start_bound
                    )

                if end_datetime is not None:

                    event_in_period = (
                        event_in_period
                        and
                        event_datetime is not None
                        and
                        event_datetime < end_bound
                    )

                if not event_in_period:
                    continue

                if event_name == "TP1_HIT":

                    statistics[
                        "tp1_hits"
                    ] += 1

                elif event_name == "TP2_HIT":

                    statistics[
                        "tp2_hits"
                    ] += 1

                elif event_name == "TP3_HIT":

                    statistics[
                        "tp3_hits"
                    ] += 1

                elif event_name == "BREAK_EVEN":

                    statistics[
                        "break_even"
                    ] += 1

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

                    statistics[
                        "closed_tp3"
                    ] += 1

                elif result == "SL":

                    statistics[
                        "closed_sl"
                    ] += 1

                elif result == "BREAK_EVEN":

                    pass

                else:

                    statistics[
                        "closed_other"
                    ] += 1

            else:

                if created_in_period:

                    statistics[
                        "still_active"
                    ] += 1

            statistics[
                "trades"
            ].append({
                "trade_id": trade_id,
                "symbol": trade.get(
                    "symbol",
                    "INCONNU"
                ),
                "direction": trade.get(
                    "direction",
                    "INCONNUE"
                ),
                "created_at": created_at,
                "closed_at": closed_at,
                "result": trade.get("result"),
                "pips_result": trade.get("pips_result")
            })

        except Exception as e:

            logging.error(
                f"Erreur calcul statistiques "
                f"du trade {trade_id}: {e}"
            )

    total_closed = (
        statistics["closed_tp3"]
        + statistics["closed_sl"]
        + statistics["closed_other"]
        + statistics["break_even"]
    )

    if total_closed > 0:

        statistics["tp3_rate"] = (
            statistics["closed_tp3"]
            / total_closed
            * 100
        )

        statistics["sl_rate"] = (
            statistics["closed_sl"]
            / total_closed
            * 100
        )

    else:

        statistics["tp3_rate"] = 0
        statistics["sl_rate"] = 0

    return statistics

def format_statistics_message(
    statistics,
    title="📊 STATISTIQUES NOVA TRADE"
):
    """
    Formate les statistiques pour Telegram.
    """

    total_closed = (
        statistics["closed_tp3"]
        + statistics["closed_sl"]
        + statistics["closed_other"]
        + statistics["break_even"]
    )

    lines = [
        f"*{title}*",
        "",
        "📡 *SIGNAUX*",
        f"• Signaux générés : "
        f"{statistics['signals_generated']}",
        f"• BUY : "
        f"{statistics['buy_signals']}",
        f"• SELL : "
        f"{statistics['sell_signals']}",
        "",
        "🎯 *RÉSULTATS*",
        f"• TP3 : "
        f"{statistics['closed_tp3']}",
        f"• SL : "
        f"{statistics['closed_sl']}",
        f"• Autres clôtures : "
        f"{statistics['closed_other']}",
        f"• Encore actifs : "
        f"{statistics['still_active']}",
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
        f"• TP1 : "
        f"{statistics['tp1_hits']}",
        f"• TP2 : "
        f"{statistics['tp2_hits']}",
        f"• TP3 : "
        f"{statistics['tp3_hits']}",
        f"• Break-Even : "
        f"{statistics['break_even']}",
        "",
        "📊 *TAUX DE CLÔTURE*",
        f"• Trades clôturés : "
        f"{total_closed}",
        f"• TP3 : "
        f"{statistics['tp3_rate']:.1f} %",
        f"• SL : "
        f"{statistics['sl_rate']:.1f} %"
    ])

    if statistics["symbols"]:

        lines.extend([
            "",
            "📋 *PAR ACTIF*"
        ])

        for symbol in SYMBOLS:

            count = statistics[
                "symbols"
            ].get(
                symbol,
                0
            )

            lines.append(
                f"• {symbol} : {count}"
            )

    return "\n".join(lines)

def get_all_time_statistics_message():
    """
    Retourne les statistiques depuis le début
    de l'historique.
    """

    statistics = get_statistics()

    return format_statistics_message(
        statistics,
        title="📊 STATISTIQUES NOVA TRADE"
    )

def generate_weekly_report():
    """
    Génère et envoie le rapport de fin de semaine.

    Le rapport est exécuté le samedi à 00:00 UTC,
    correspondant à la fin de la semaine de trading
    vendredi 23:59.

    Période :
    lundi 00:00 -> samedi 00:00.
    """

    now = datetime.now(timezone.utc)

    monday = (
        now
        - timedelta(
            days=now.weekday()
        )
    ).replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0
    )

    saturday = monday + timedelta(
        days=5
    )

    if now.weekday() != 5:
        return False

    if now.hour != 0 or now.minute != 0:
        return False

    report_key = saturday.strftime(
        "%Y-%m-%d"
    )

    weekly_reports = load_json(
        WEEKLY_REPORTS_FILE
    )

    if report_key in weekly_reports:

        return False

    statistics = get_statistics(
        start_datetime=monday,
        end_datetime=saturday
    )

    period_text = (
        f"{monday.strftime('%d/%m/%Y')} "
        f"→ "
        f"{(saturday - timedelta(seconds=1)).strftime('%d/%m/%Y')}"
    )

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
        + format_statistics_message(
            statistics,
            title="📊 RÉSULTATS DE LA SEMAINE"
        )
    )

    sent = send_telegram_message(
        report_message
    )

    if not sent:

        logging.error(
            "Impossible d'envoyer le rapport "
            f"hebdomadaire {report_key}."
        )

        return False

    weekly_reports[report_key] = {
        "period_start": monday.isoformat(),
        "period_end": saturday.isoformat(),
        "generated_at": now.isoformat(),
        "statistics": statistics
    }

    save_json(
        WEEKLY_REPORTS_FILE,
        weekly_reports
    )

    logging.info(
        f"Rapport hebdomadaire envoyé : "
        f"{report_key}"
    )

    return True

def handle_telegram_callback(
    callback_query
):
    """
    Traite uniquement les boutons du propriétaire.
    """

    try:

        callback_id = callback_query.get(
            "id"
        )

        message = callback_query.get(
            "message",
            {}
        )

        chat = message.get(
            "chat",
            {}
        )

        chat_id = chat.get(
            "id"
        )

        message_id = message.get(
            "message_id"
        )

        data = callback_query.get(
            "data",
            ""
        )

        if not is_telegram_owner(
            chat_id
        ):

            telegram_answer_callback(
                callback_id
            )

            logging.warning(
                f"Accès Telegram refusé "
                f"pour chat_id={chat_id}"
            )

            return

        telegram_answer_callback(
            callback_id
        )

        if data == "active_signals":

            text = (
                get_active_signals_message()
            )

        elif data == "watched_pairs":

            text = (
                get_watched_pairs_message()
            )

        elif data == "stats":

            text = (
                get_all_time_statistics_message()
            )

        elif data == "bot_status":

            text = (
                get_bot_status_message()
            )

        elif data == "refresh":

            text = (
                get_bot_status_message()
                + "\n\n"
                + get_active_signals_message()
            )

        else:

            return

        if message_id is not None:

            telegram_edit_message(
                chat_id,
                message_id,
                text
            )

    except Exception as e:

        logging.exception(
            f"Erreur traitement bouton Telegram : {e}"
        )

def telegram_polling_loop():
    """
    Écoute les commandes et boutons Telegram.
    """

    telegram_configuration_diagnostic()

    if not telegram_owner_is_configured():

        logging.warning(
            "Thread Telegram non démarré : "
            "TELEGRAM_TOKEN manquant."
        )

        return

    if not telegram_validate_and_prepare():

        logging.error(
            "Thread Telegram arrêté : "
            "token Telegram invalide ou API inaccessible."
        )

        return

    logging.info(
        "Thread de contrôle Telegram démarré."
    )

    offset = None

    while True:

        try:

            params = {
                "timeout": 20
            }

            if offset is not None:

                params["offset"] = offset

            response = requests.get(
                telegram_api_url(
                    "getUpdates"
                ),
                params=params,
                timeout=30
            )

            if response.status_code != 200:

                logging.error(
                    f"Telegram getUpdates HTTP "
                    f"{response.status_code}: "
                    f"{response.text}"
                )

                time.sleep(5)
                continue

            data = response.json()

            if not data.get("ok", False):

                logging.error(
                    f"Telegram getUpdates invalide : "
                    f"{data}"
                )

                time.sleep(5)
                continue

            updates = data.get(
                "result",
                []
            )

            for update in updates:

                update_id = update.get(
                    "update_id"
                )

                if update_id is not None:

                    offset = update_id + 1

                if "callback_query" in update:

                    handle_telegram_callback(
                        update["callback_query"]
                    )

                    continue

                message = update.get(
                    "message"
                )

                if not message:
                    continue

                chat = message.get(
                    "chat",
                    {}
                )

                chat_id = chat.get(
                    "id"
                )

                text = message.get(
                    "text",
                    ""
                )

                if not is_telegram_owner(
                    chat_id
                ):

                    logging.warning(
                        f"Message Telegram ignoré : "
                        f"chat_id={chat_id}"
                    )

                    continue

                if text in [
                    "/start",
                    "/menu"
                ]:

                    send_telegram_menu()

                elif text == "/stats":

                    send_telegram_owner_message(
                        get_all_time_statistics_message(),
                        reply_markup=telegram_menu_keyboard()
                    )

        except requests.RequestException as e:

            logging.error(
                f"Erreur connexion Telegram polling : {e}"
            )

            time.sleep(5)

        except Exception as e:

            logging.exception(
                f"Erreur boucle Telegram : {e}"
            )

            time.sleep(5)

# ==========================================
# PERSISTANCE JSON (VERROU + ÉCRITURE ATOMIQUE)
# ==========================================

def load_json(filename):

    with _json_lock:

        if not os.path.exists(filename):

            return {}

        try

            with open(
                filename,
                "r",
                encoding="utf-8"
            ) as f:

                data = json.load(f)

            if isinstance(
                data,
                dict
            ):

                return data

            logging.warning(
                f"Le fichier {filename} ne contient "
                f"pas un objet JSON valide."
            )

        except Exception as e:

            logging.error(
                f"Impossible de charger {filename}: {e}"
            )

        return {}

def save_json(
    filename,
    data
):

    tmp_path = f"{filename}.tmp"

    with _json_lock:

        try

            with open(
                tmp_path,
                "w",
                encoding="utf-8"
            ) as f:

                json.dump(
                    data,
                    f,
                    indent=4,
                    ensure_ascii=False
                )
                f.flush()
                os.fsync(f.fileno())

            os.replace(tmp_path, filename)

        except Exception as e:

            logging.error(
                f"Impossible de sauvegarder "
                f"{filename}: {e}"
            )
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

# ==========================================
# BIQUOTE — OHLC
# ==========================================

def fetch_biquote_ohlcv(
    symbol,
    timeframe="15m",
    count=100
):
    """
    Récupère les bougies OHLC depuis BiQuote.
    """

    url = (
        f"{BIQUOTE_BASE_URL}/"
        f"{symbol}/ohlc"
    )

    params = {
        "interval": timeframe,
        "limit": count
    }

    try:

        response = requests.get(
            url,
            params=params,
            timeout=15
        )

        if response.status_code != 200:

            logging.error(
                f"Erreur API BiQuote "
                f"({response.status_code}) "
                f"pour {symbol} {timeframe}: "
                f"{response.text}"
            )

            return pd.DataFrame()

        data = response.json()

        bars = data.get(
            "bars"
        )

        if not isinstance(
            bars,
            list
        ):

            logging.error(
                f"Réponse BiQuote invalide pour "
                f"{symbol} {timeframe}: "
                f"clé 'bars' absente."
            )

            return pd.DataFrame()

        if not bars:

            logging.warning(
                f"BiQuote ne retourne aucune bougie "
                f"pour {symbol} {timeframe}."
            )

            return pd.DataFrame()

        df = pd.DataFrame(
            bars
        )

        if "openTime" in df.columns:

            df["timestamp"] = df[
                "openTime"
            ]

        required_columns = [
            "timestamp",
            "open",
            "high",
            "low",
            "close"
        ]

        missing = [
            column
            for column in required_columns
            if column not in df.columns
        ]

        if missing:

            logging.error(
                f"Colonnes manquantes dans "
                f"BiQuote {symbol} {timeframe}: "
                f"{missing}"
            )

            return pd.DataFrame()

        for column in [
            "open",
            "high",
            "low",
            "close"
        ]:

            df[column] = pd.to_numeric(
                df[column],
                errors="coerce"
            )

        df["timestamp"] = pd.to_datetime(
            df["timestamp"],
            errors="coerce",
            utc=True
        )

        df = df.dropna(
            subset=[
                "timestamp",
                "open",
                "high",
                "low",
                "close"
            ]
        )

        df = (
            df.sort_values(
                "timestamp"
            )
            .reset_index(
                drop=True
            )
        )

        return df

    except requests.RequestException as e:

        logging.error(
            f"Impossible de joindre "
            f"l'API BiQuote : {e}"
        )

    except ValueError as e:

        logging.error(
            f"Réponse JSON BiQuote invalide : {e}"
        )

    except Exception as e:

        logging.error(
            f"Erreur récupération OHLC BiQuote : {e}"
        )

    return pd.DataFrame()

# ==========================================
# BIQUOTE — PRIX LIVE
# ==========================================

def fetch_biquote_live_price(
    symbol
):
    """
    Récupère le prix mid actuel.
    """

    url = (
        f"{BIQUOTE_BASE_URL}/"
        f"{symbol}"
    )

    try:

        response = requests.get(
            url,
            timeout=10
        )

        if response.status_code != 200:

            logging.error(
                f"Erreur prix BiQuote HTTP "
                f"{response.status_code} "
                f"pour {symbol}: "
                f"{response.text}"
            )

            return None

        data = response.json()

        mid = data.get(
            "mid"
        )

        if mid is None:

            logging.error(
                f"BiQuote ne retourne pas "
                f"de 'mid' pour {symbol}."
            )

            return None

        return float(mid)

    except requests.RequestException as e:

        logging.error(
            f"Erreur connexion prix live "
            f"BiQuote {symbol} : {e}"
        )

    except (
        ValueError,
        TypeError
    ) as e:

        logging.error(
            f"Prix BiQuote invalide "
            f"pour {symbol}: {e}"
        )

    except Exception as e:

        logging.error(
            f"Erreur prix live BiQuote "
            f"{symbol}: {e}"
        )

    return None

# ==========================================
# ANNONCES ÉCONOMIQUES (NFP, PPI, ETC.)
# ==========================================

def load_economic_events():
    """
    Charge les événements économiques depuis ECONOMIC_EVENTS_JSON
    ou ECONOMIC_CALENDAR_URL. Ne bloque jamais le bot si absent.
    """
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
        if dt is None:
            continue
        if impact not in ("HIGH", "MEDIUM"):
            continue
        if currency not in ("USD", "BTC", "ALL"):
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
    """
    Envoie une notification avant une annonce économique importante
    (NFP, PPI, etc.) avec l'heure exacte, sans bloquer les autres modules.
    """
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
                f"⏳ Mode prudence pendant la publication, puis recherche d'opportunité "
                f"(tendance + liquidité + polarité) uniquement si les conditions sont réunies."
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
    """
    Retourne l'état macro autour des annonces :
    - in_blackout : True pendant la fenêtre de choc autour de la publication
    - post_news_active : True dans la fenêtre suivant l'annonce (recherche d'opportunité structurée)
    - active_event : événement concerné si applicable
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)

    events = load_economic_events()
    before_delta = timedelta(minutes=max(NEWS_BLACKOUT_BEFORE_MIN, 0))
    after_delta = timedelta(minutes=max(NEWS_BLACKOUT_AFTER_MIN, 0))
    post_delta = timedelta(minutes=max(POST_NEWS_WINDOW_MINUTES, 15))

    for ev in events:
        if ev["impact"] != "HIGH":
            continue
        start_blackout = ev["scheduled_at"] - before_delta
        end_blackout = ev["scheduled_at"] + after_delta
        if start_blackout <= now_utc <= end_blackout:
            return {
                "in_blackout": True,
                "post_news_active": False,
                "event": ev
            }

    for ev in events:
        if ev["impact"] != "HIGH":
            continue
        end_blackout = ev["scheduled_at"] + after_delta
        end_post = ev["scheduled_at"] + post_delta
        if end_blackout < now_utc <= end_post:
            return {
                "in_blackout": False,
                "post_news_active": True,
                "event": ev
            }

    return {
        "in_blackout": False,
        "post_news_active": False,
        "event": None
    }

# ==========================================
# RECONNAISSANCE DES CHANDELIERS
# ==========================================

def detect_patterns(
    df
):

    if len(df) < 4:
        return None

    try:

        c_open = float(
            df["open"].iloc[-2]
        )

        c_close = float(
            df["close"].iloc[-2]
        )

        c_high = float(
            df["high"].iloc[-2]
        )

        c_low = float(
            df["low"].iloc[-2]
        )

        p_open = float(
            df["open"].iloc[-3]
        )

        p_close = float(
            df["close"].iloc[-3]
        )

    except (
        ValueError,
        TypeError,
        KeyError
    ):

        return None

    body = abs(
        c_close - c_open
    )

    if body <= 0:
        return None

    if (
        p_close < p_open
        and c_close > c_open
        and c_close >= p_open
        and c_open <= p_close
    ):

        return "AVALEMENT_HAUSSIER"

    if (
        p_close > p_open
        and c_close < c_open
        and c_close <= p_open
        and c_open >= p_close
    ):

        return "AVALEMENT_BAISSIER"

    lower_shadow = (
        min(c_open, c_close)
        - c_low
    )

    upper_shadow = (
        c_high
        - max(c_open, c_close)
    )

    if (
        c_close > c_open
        and lower_shadow >= (2 * body)
        and upper_shadow < (0.5 * body)
    ):

        return "MARTEAU"

    if (
        c_close < c_open
        and upper_shadow >= (2 * body)
        and lower_shadow < (0.5 * body)
    ):

        return "ETOILE_FILANTE"

    return None

# ==========================================
# TENDANCE, LIQUIDITÉ & POLARITÉ
# (OB CASSÉ, IFVG, S↔R)
# ==========================================

def determine_market_trend(df, market_filter):
    """
    Détermine la tendance structurelle + indicateurs :
    - BULLISH : tendance haussière confirmée
    - BEARISH : tendance baissière confirmée
    - NEUTRAL : marché peu directionnel / range
    """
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
    """
    Cartographie les poches de liquidité :
    - BSL (Buy-Side Liquidity) au-dessus des sommets / Equal Highs
    - SSL (Sell-Side Liquidity) sous les creux / Equal Lows
    """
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
        pools.append({
            "side": "BSL",
            "level": h,
            "is_equal": eq_count >= 2,
            "tolerance": tol
        })

    for l in swing_lows:
        eq_count = sum(1 for other in swing_lows if abs(other - l) <= tol)
        pools.append({
            "side": "SSL",
            "level": l,
            "is_equal": eq_count >= 2,
            "tolerance": tol
        })

    return pools


def find_next_liquidity_target(pools, direction, entry_price, fallback_risk, atr):
    """
    Cible la prochaine poche de liquidité dans le sens du trade
    pour TP1 / TP2 / TP3, avec un repli propre basé sur le risque.
    """
    bsl_above = sorted(
        p["level"] for p in pools if p["side"] == "BSL" and p["level"] > entry_price
    )
    ssl_below = sorted(
        (p["level"] for p in pools if p["side"] == "SSL" and p["level"] < entry_price),
        reverse=True
    )

    if direction == "BUY":
        tp1 = bsl_above[0] if bsl_above else entry_price + fallback_risk
        tp2 = bsl_above[1] if len(bsl_above) > 1 else max(tp1 + atr * 0.5, entry_price + 2.0 * fallback_risk)
        tp3 = bsl_above[2] if len(bsl_above) > 2 else max(tp2 + atr * 0.5, entry_price + 3.0 * fallback_risk)
        return tp1, tp2, tp3

    tp1 = ssl_below[0] if ssl_below else entry_price - fallback_risk
    tp2 = ssl_below[1] if len(ssl_below) > 1 else min(tp1 - atr * 0.5, entry_price - 2.0 * fallback_risk)
    tp3 = ssl_below[2] if len(ssl_below) > 2 else min(tp2 - atr * 0.5, entry_price - 3.0 * fallback_risk)
    return tp1, tp2, tp3


def detect_polarity_and_liquidity_setups(symbol, df, trend, market_filter):
    """
    Détecte les opportunités alignées avec la tendance et la polarité :
    1. Support cassé -> Résistance retestée (SELL)
    2. Résistance cassée -> Support retesté (BUY)
    3. Order Block cassé -> Retest (BROKEN_OB)
    4. FVG traversé -> IFVG retesté (IFVG)
    5. Balayage de poche de liquidité (BSL/SSL) avec réaction dans la tendance
    """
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
    history = df.iloc[:-2]
    if len(history) < 25:
        return setups

    # --- 1 & 2 : Polarité Support <-> Résistance (cassure par clôture + retest) ---
    for i in range(3, len(history) - 3):
        # Support historique : creux local
        l_val = float(history["low"].iloc[i])
        if l_val <= float(history["low"].iloc[i-3:i+4].min()):
            after = history.iloc[i+1:]
            # Cassé à la baisse par clôture -> devient Résistance
            if not after.empty and float(after["close"].min()) < (l_val - tol * 0.25):
                # Retest par la bougie actuelle dans le sens SELL
                if trend != "BULLISH" and c_high >= (l_val - tol) and c_close <= (l_val + tol) and c_close < c_open:
                    setups.append({
                        "direction": "SELL",
                        "pattern": "SUPPORT_CASSE_RETEST_RESISTANCE",
                        "setup_type": "POLARITE_S_VERS_R",
                        "zone": {"level": l_val, "low_band": l_val - tol, "high_band": l_val + tol},
                        "score": market_filter["sell_score"]
                    })
                    break

        # Résistance historique : sommet local
        h_val = float(history["high"].iloc[i])
        if h_val >= float(history["high"].iloc[i-3:i+4].max()):
            after = history.iloc[i+1:]
            # Cassée à la hausse par clôture -> devient Support
            if not after.empty and float(after["close"].max()) > (h_val + tol * 0.25):
                # Retest par la bougie actuelle dans le sens BUY
                if trend != "BEARISH" and c_low <= (h_val + tol) and c_close >= (h_val - tol) and c_close > c_open:
                    setups.append({
                        "direction": "BUY",
                        "pattern": "RESISTANCE_CASSEE_RETEST_SUPPORT",
                        "setup_type": "POLARITE_R_VERS_S",
                        "zone": {"level": h_val, "low_band": h_val - tol, "high_band": h_val + tol},
                        "score": market_filter["buy_score"]
                    })
                    break

    # --- 3 : Order Block cassé -> Retest (BROKEN_OB) ---
    for i in range(len(history) - 25, len(history) - 2):
        if i < 1:
            continue
        o_i = float(history["open"].iloc[i])
        c_i = float(history["close"].iloc[i])
        h_i = float(history["high"].iloc[i])
        l_i = float(history["low"].iloc[i])
        after = history.iloc[i+1:]
        if after.empty:
            continue

        # OB baissier (bougie baissière suivie d'impulsion) traversé à la hausse -> devient support d'OB cassé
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

        # OB haussier (bougie haussière suivie d'impulsion) traversé à la baisse -> devient résistance d'OB cassé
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

    # --- 4 : FVG traversé -> IFVG retesté ---
    for i in range(1, len(history) - 2):
        h_prev = float(history["high"].iloc[i - 1])
        l_prev = float(history["low"].iloc[i - 1])
        h_next = float(history["high"].iloc[i + 1])
        l_next = float(history["low"].iloc[i + 1])
        after = history.iloc[i+2:]
        if after.empty:
            continue

        # FVG haussier (gap entre high[i-1] et low[i+1]) traversé à la baisse -> IFVG baissier
        if l_next > h_prev:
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

        # FVG baissier (gap entre high[i+1] et low[i-1]) traversé à la hausse -> IFVG haussier
        if h_next < l_prev:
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

    # --- 5 : Balayage de poche de liquidité (SSL / BSL) avec alignement tendance ---
    pools = extract_liquidity_pools(symbol, df, atr)
    for pool in pools:
        lvl = pool["level"]
        if pool["side"] == "SSL" and trend != "BEARISH":
            # Sweep du SSL sous le niveau avec clôture au-dessus et réaction haussière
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
            # Sweep du BSL au-dessus du niveau avec clôture en dessous et réaction baissière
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
# EXTRACTION DES ZONES M15
# ==========================================

def get_m15_zones(
    symbol,
    df=None
):

    if df is None:
        df = fetch_biquote_ohlcv(
            symbol,
            timeframe="15m",
            count=100
        )

    if df.empty:
        return [], []

    try:

        df["tr"] = (
            df["high"]
            - df["low"]
        )

        atr = (
            df["tr"]
            .rolling(14)
            .mean()
            .iloc[-1]
        )

        if (
            pd.isna(atr)
            or atr <= 0
        ):

            logging.warning(
                f"ATR M15 invalide "
                f"pour {symbol}."
            )

            return [], []

        thickness = (
            0.25
            * float(atr)
        )

        supports = []
        resistances = []

        for i in range(
            5,
            len(df) - 5
        ):

            if (
                df["low"].iloc[i]
                ==
                df["low"]
                .iloc[
                    i - 5:i + 6
                ]
                .min()
            ):

                level = float(
                    df["low"].iloc[i]
                )

                supports.append({
                    "level": level,
                    "low_band": (
                        level
                        - thickness
                    ),
                    "high_band": (
                        level
                        + thickness
                    )
                })

            if (
                df["high"].iloc[i]
                ==
                df["high"]
                .iloc[
                    i - 5:i + 6
                ]
                .max()
            ):

                level = float(
                    df["high"].iloc[i]
                )

                resistances.append({
                    "level": level,
                    "low_band": (
                        level
                        - thickness
                    ),
                    "high_band": (
                        level
                        + thickness
                    )
                })

        return (
            supports[-3:],
            resistances[-3:]
        )

    except Exception as e:

        logging.error(
            f"Erreur extraction zones M15 "
            f"{symbol}: {e}"
        )

        return [], []

# ==========================================
# INDICATEURS DE CONTEXTE M15
# ==========================================

def calculate_indicators(
    df
):
    """
    Calcule :
    - EMA20
    - EMA50
    - RSI14
    - ATR14
    - ADX14
    """

    if (
        df.empty
        or len(df) < 50
    ):

        return df

    result = df.copy()

    close = result["close"]
    high = result["high"]
    low = result["low"]

    result["ema20"] = (
        close
        .ewm(
            span=20,
            adjust=False,
            min_periods=20
        )
        .mean()
    )

    result["ema50"] = (
        close
        .ewm(
            span=50,
            adjust=False,
            min_periods=50
        )
        .mean()
    )

    delta = close.diff()

    gain = delta.clip(
        lower=0
    )

    loss = -delta.clip(
        upper=0
    )

    avg_gain = (
        gain
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
    )

    avg_loss = (
        loss
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
    )

    rs = (
        avg_gain
        / avg_loss.replace(
            0,
            pd.NA
        )
    )

    result["rsi14"] = (
        100
        - (
            100
            / (
                1
                + rs
            )
        )
    )

    previous_close = (
        close.shift(1)
    )

    tr = pd.concat(
        [
            high - low,
            (
                high
                - previous_close
            ).abs(),
            (
                low
                - previous_close
            ).abs()
        ],
        axis=1
    ).max(
        axis=1
    )

    result["atr14"] = (
        tr
        .rolling(
            14,
            min_periods=14
        )
        .mean()
    )

    up_move = high.diff()

    down_move = -low.diff()

    plus_dm = pd.Series(
        0.0,
        index=result.index
    )

    minus_dm = pd.Series(
        0.0,
        index=result.index
    )

    plus_condition = (
        (up_move > down_move)
        & (up_move > 0)
    )

    minus_condition = (
        (down_move > up_move)
        & (down_move > 0)
    )

    plus_dm.loc[
        plus_condition
    ] = up_move.loc[
        plus_condition
    ]

    minus_dm.loc[
        minus_condition
    ] = down_move.loc[
        minus_condition
    ]

    atr_wilder = (
        tr
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
    )

    plus_di = (
        100
        * plus_dm
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
        / atr_wilder.replace(
            0,
            pd.NA
        )
    )

    minus_di = (
        100
        * minus_dm
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
        / atr_wilder.replace(
            0,
            pd.NA
        )
    )

    dx = (
        100
        * (
            plus_di
            - minus_di
        ).abs()
        / (
            plus_di
            + minus_di
        ).replace(
            0,
            pd.NA
        )
    )

    result["adx14"] = (
        dx
        .ewm(
            alpha=1 / 14,
            adjust=False,
            min_periods=14
        )
        .mean()
    )

    return result

# ==========================================
# FILTRE CONTEXTUEL CONTRIBUTIF
# ==========================================

def evaluate_market_filter(
    df
):
    """
    Filtre souple.

    Les indicateurs ne sont pas des veto individuels.
    Le contexte doit simplement atteindre un minimum
    de cohérence avant qu'un signal soit créé.
    """

    if (
        df.empty
        or len(df) < 50
    ):

        return None

    candle = df.iloc[-2]

    ema20 = candle.get("ema20")
    ema50 = candle.get("ema50")
    rsi14 = candle.get("rsi14")
    atr14 = candle.get("atr14")
    adx14 = candle.get("adx14")

    values = [
        ema20,
        ema50,
        rsi14,
        atr14,
        adx14
    ]

    if any(
        pd.isna(value)
        for value in values
    ):

        return None

    recent_atr = (
        df["atr14"]
        .dropna()
        .tail(30)
    )

    if recent_atr.empty:
        return None

    ema20 = float(ema20)
    ema50 = float(ema50)
    rsi14 = float(rsi14)
    atr14 = float(atr14)
    adx14 = float(adx14)

    atr_reference = float(
        recent_atr.median()
    )

    buy_score = 0
    sell_score = 0

    buy_reasons = []
    sell_reasons = []

    if ema20 > ema50:

        buy_score += 1

        buy_reasons.append(
            "EMA20 > EMA50"
        )

    elif ema20 < ema50:

        sell_score += 1

        sell_reasons.append(
            "EMA20 < EMA50"
        )

    if 50 <= rsi14 <= 70:

        buy_score += 1

        buy_reasons.append(
            "RSI14 favorable BUY"
        )

    elif 30 <= rsi14 < 50:

        sell_score += 1

        sell_reasons.append(
            "RSI14 favorable SELL"
        )

    if adx14 >= 20:

        buy_score += 1
        sell_score += 1

        buy_reasons.append(
            "ADX14 >= 20"
        )

        sell_reasons.append(
            "ADX14 >= 20"
        )

    if (
        atr_reference > 0
        and atr14 >= (
            atr_reference * 0.80
        )
    ):

        buy_score += 1
        sell_score += 1

        buy_reasons.append(
            "ATR14 actif"
        )

        sell_reasons.append(
            "ATR14 actif"
        )

    return {
        "ema20": ema20,
        "ema50": ema50,
        "rsi14": rsi14,
        "atr14": atr14,
        "adx14": adx14,
        "atr_reference": atr_reference,
        "buy_score": min(
            buy_score,
            4
        ),
        "sell_score": min(
            sell_score,
            4
        ),
        "buy_reasons": buy_reasons,
        "sell_reasons": sell_reasons
    }

# ==========================================
# SESSIONS
# ==========================================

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


def detect_m5_structure_break(df, direction):
    if df is None or len(df) < 6:
        return False, None
    candle = df.iloc[-2]
    previous = df.iloc[-5:-2]
    close = float(candle["close"])
    if direction == "BUY":
        level = float(previous["high"].max())
        return close > level, level
    level = float(previous["low"].min())
    return close < level, level

# ==========================================
# CRÉATION D'UNE OPPORTUNITÉ M15
# ==========================================

def create_pending_opportunity(
    symbol,
    direction,
    pattern,
    entry,
    sl,
    tp1,
    tp2,
    tp3,
    filter_score,
    indicators,
    zone,
    candle_id,
    setup_type="LIQUIDITE_POLARITE",
    session=None,
    trend="NEUTRAL"
):
    """
    Enregistre l'opportunité M15 pour qu'elle soit
    ensuite surveillée par M5.
    """

    opportunities = load_json(
        OPPORTUNITIES_FILE
    )

    now_utc = datetime.now(timezone.utc)
    expires_at = (now_utc + timedelta(minutes=OPPORTUNITY_TTL_MINUTES)).isoformat()

    candidate_id = (
        f"OPP_{direction}_"
        f"{symbol}_"
        f"{int(now_utc.timestamp())}"
    )

    opportunities[candidate_id] = {
        "candidate_id": candidate_id,
        "symbol": symbol,
        "direction": direction,
        "pattern": pattern,
        "setup_type": setup_type,
        "trend": trend,
        "session": session or get_trading_session()[0],
        "entry_price": entry,
        "initial_sl": sl,
        "current_sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "filter_score": filter_score,
        "indicators": indicators,
        "zone": zone,
        "m15_candle_id": candle_id,
        "created_at": now_utc.isoformat(),
        "expires_at": expires_at,
        "status": "M5_SURVEILLANCE"
    }

    save_json(
        OPPORTUNITIES_FILE,
        opportunities
    )

    logging.info(
        f"Opportunité {direction} créée pour "
        f"{symbol} : {candidate_id}. "
        f"Surveillance M5 activée (expire à {expires_at})."
    )

    return candidate_id

# ==========================================
# ANALYSE M15 — NOUVELLE STRATÉGIE
# ==========================================

def scan_market_m15(
    symbol
):
    logging.info(f"Analyse M15 pour {symbol}...")
    try:
        now_utc = datetime.now(timezone.utc)
        news_state = get_economic_news_state(now_utc)
        if news_state["in_blackout"]:
            ev_title = news_state["event"]["title"] if news_state.get("event") else "Annonce"
            logging.info(f"{symbol}: pause annonce économique en cours ({ev_title}).")
            return

        df_m15 = fetch_biquote_ohlcv(symbol, timeframe="15m", count=140)
        if df_m15.empty or len(df_m15) < 50:
            logging.warning(f"Données M15 insuffisantes pour {symbol}.")
            return

        df_m15 = calculate_indicators(df_m15)
        market_filter = evaluate_market_filter(df_m15)
        if market_filter is None:
            logging.warning(f"Indicateurs M15 incomplets pour {symbol}.")
            return

        last_candle = df_m15.iloc[-2]
        candle_timestamp = last_candle["timestamp"]
        candle_id = f"{symbol}_M15_{candle_timestamp}"
        processed_signals = load_json(SIGNALS_FILE)
        if candle_id in processed_signals:
            return

        trend = determine_market_trend(df_m15, market_filter)
        session, priority_session = get_trading_session()
        raw_setups = detect_polarity_and_liquidity_setups(symbol, df_m15, trend, market_filter)

        candidates = []
        for item in raw_setups:
            direction = item["direction"]
            # Exige l'alignement strict avec la tendance lorsqu'elle est définie
            if direction == "BUY" and trend == "BEARISH":
                continue
            if direction == "SELL" and trend == "BULLISH":
                continue

            score = int(item.get("score", 0))
            min_score = 1 if (priority_session or news_state["post_news_active"]) else 2
            if score >= min_score:
                candidates.append(item)

        if not candidates:
            logging.info(f"Aucune opportunité valide (tendance/liquidité/polarité) pour {symbol}.")
            return

        candidate = candidates[0]
        direction = candidate["direction"]
        entry = float(last_candle["close"])
        atr = float(last_candle.get("atr14", 0) or 0)
        if atr <= 0:
            atr = max(float(last_candle["high"]) - float(last_candle["low"]), entry * 0.001)

        tol = get_zone_tolerance(symbol, atr)
        pools = extract_liquidity_pools(symbol, df_m15, atr)

        if direction == "BUY":
            structural_low = min(float(last_candle["low"]), float(candidate["zone"].get("low_band", last_candle["low"])))
            sl = structural_low - max(atr * 0.15, tol * 0.5)
            risk = entry - sl
            if risk <= 0:
                return
            tp1, tp2, tp3 = find_next_liquidity_target(pools, "BUY", entry, risk, atr)
            # Garantie de cohérence pour TP1/TP2/TP3 au-dessus de l'entrée
            if tp1 <= entry:
                tp1 = entry + risk
            if tp2 <= tp1:
                tp2 = tp1 + risk
            if tp3 <= tp2:
                tp3 = tp2 + risk
        else:
            structural_high = max(float(last_candle["high"]), float(candidate["zone"].get("high_band", last_candle["high"])))
            sl = structural_high + max(atr * 0.15, tol * 0.5)
            risk = sl - entry
            if risk <= 0:
                return
            tp1, tp2, tp3 = find_next_liquidity_target(pools, "SELL", entry, risk, atr)
            if tp1 >= entry:
                tp1 = entry - risk
            if tp2 >= tp1:
                tp2 = tp1 - risk
            if tp3 >= tp2:
                tp3 = tp2 - risk

        indicators = {key: market_filter[key] for key in ["ema20", "ema50", "rsi14", "atr14", "adx14"]}
        indicators["trend"] = trend
        if news_state["post_news_active"] and news_state.get("event"):
            indicators["post_news_event"] = news_state["event"]["title"]

        candidate_id = create_pending_opportunity(
            symbol=symbol,
            direction=direction,
            pattern=candidate["pattern"],
            entry=entry,
            sl=sl,
            tp1=tp1,
            tp2=tp2,
            tp3=tp3,
            filter_score=candidate["score"],
            indicators=indicators,
            zone=candidate["zone"],
            candle_id=candle_id,
            setup_type=candidate["setup_type"],
            session=session,
            trend=trend
        )
        processed_signals[candle_id] = candidate_id
        save_json(SIGNALS_FILE, processed_signals)
        logging.info(
            f"Opportunité {candidate['setup_type']} ({trend}) {direction} M15 créée: "
            f"{candidate_id}; session={session}."
        )

    except Exception as e:
        logging.exception(f"Erreur scan_market_m15 {symbol}: {e}")

# ==========================================
# CONFIRMATION M5
# ==========================================

def evaluate_m5_opportunity(
    opportunity
):
    symbol = opportunity.get("symbol")
    direction = opportunity.get("direction")
    initial_sl = float(opportunity.get("initial_sl"))
    df_m5 = fetch_biquote_ohlcv(symbol, timeframe="5m", count=100)
    if df_m5.empty or len(df_m5) < 10:
        logging.warning(f"Données M5 insuffisantes pour {symbol}.")
        return "WAIT", None

    last_m5 = df_m5.iloc[-2]
    m5_open = float(last_m5["open"])
    m5_close = float(last_m5["close"])
    m5_high = float(last_m5["high"])
    m5_low = float(last_m5["low"])

    if direction == "BUY" and m5_low <= initial_sl:
        return "INVALIDATED", None
    if direction == "SELL" and m5_high >= initial_sl:
        return "INVALIDATED", None

    m5_pattern = detect_patterns(df_m5)
    if direction == "BUY":
        pattern_ok = m5_pattern in ["AVALEMENT_HAUSSIER", "MARTEAU"] and m5_close > m5_open
    else:
        pattern_ok = m5_pattern in ["AVALEMENT_BAISSIER", "ETOILE_FILANTE"] and m5_close < m5_open

    structure_ok, structure_level = detect_m5_structure_break(df_m5, direction)
    if not pattern_ok or not structure_ok:
        return "WAIT", None

    confirmation = {
        "m5_pattern": m5_pattern, "m5_open": m5_open, "m5_close": m5_close,
        "m5_high": m5_high, "m5_low": m5_low,
        "pattern_ok": pattern_ok, "structure_break": True,
        "structure_level": structure_level
    }
    return "CONFIRMED", confirmation

# ==========================================
# TRANSFORMATION DE L'OPPORTUNITÉ
# EN SIGNAL FINAL
# ==========================================

def finalize_pending_opportunity(
    candidate_id,
    opportunity
):
    """
    Transforme une opportunité M15 confirmée par M5
    en trade actif.

    Les valeurs Entry / SL / TP sont reprises
    de l'opportunité M15.
    """

    opportunities = load_json(
        OPPORTUNITIES_FILE
    )

    active_trades = load_json(
        TRADES_FILE
    )

    if candidate_id not in opportunities:

        return False

    direction = opportunity.get(
        "direction"
    )

    symbol = opportunity.get(
        "symbol"
    )

    entry = float(
        opportunity.get(
            "entry_price"
        )
    )

    sl = float(
        opportunity.get(
            "initial_sl"
        )
    )

    tp1 = float(
        opportunity.get(
            "tp1"
        )
    )

    tp2 = float(
        opportunity.get(
            "tp2"
        )
    )

    tp3 = float(
        opportunity.get(
            "tp3"
        )
    )

    pattern = opportunity.get(
        "pattern"
    )

    filter_score = opportunity.get(
        "filter_score"
    )

    indicators = opportunity.get(
        "indicators",
        {}
    )

    sent_at = datetime.now(timezone.utc)
    signal_id = (
        f"VISION-{sent_at.strftime('%y%m%d-%H%M%S')}-"
        f"{symbol}-{int(time.time() * 1000) % 10000:04d}"
    )
    sent_at_text = sent_at.strftime("%Y-%m-%d %H:%M:%S UTC")

    trade_id = signal_id

    active_trades[trade_id] = {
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
        "setup_type": opportunity.get("setup_type", "LIQUIDITE_POLARITE"),
        "trend": opportunity.get("trend", "NEUTRAL"),
        "session": opportunity.get("session", "N/A"),
        "filter_score": filter_score,
        "indicators": indicators,
        "created_at": sent_at.isoformat(),
        "sent_at": sent_at_text,
    }

    save_json(TRADES_FILE, active_trades)

    ensure_trade_history_record(
        trade_id,
        active_trades[trade_id]
    )

    is_buy = direction == "BUY"
    direction_label = "ACHAT (BUY)" if is_buy else "VENTE (SELL)"
    direction_icon = "🟢" if is_buy else "🔴"

    message = (
        f"{direction_icon} VISION AI — SIGNAL {direction_label}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 Signal : {signal_id}\n"
        f"🕐 Envoyé le : {sent_at_text}\n"
        f"💹 Actif : {symbol}\n"
        f"📊 Timeframes : M15 → M5\n"
        f"🧭 Setup : {opportunity.get('setup_type', 'LIQUIDITE_POLARITE')}\n"
        f"📈 Tendance : {opportunity.get('trend', 'NEUTRAL')}\n"
        f"🔎 Configuration : {pattern}\n"
        f"🌍 Session : {opportunity.get('session', 'N/A')}\n"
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

    sent = send_telegram_message(message)
    if not sent:
        logging.error(
            f"Le signal {signal_id} n'a pas été envoyé sur Telegram."
        )

    opportunities.pop(
        candidate_id,
        None
    )

    save_json(
        OPPORTUNITIES_FILE,
        opportunities
    )

    logging.info(
        f"{direction} final créé : "
        f"{trade_id} pour {symbol}."
    )

    return True

# ==========================================
# SURVEILLANCE DES OPPORTUNITÉS M5
# ==========================================

def scan_pending_opportunities_m5():
    """
    Parcourt les opportunités détectées par M15.

    Flux : M15 → confirmation M5 (rejet + cassure de structure) → signal final.
    """

    opportunities = load_json(
        OPPORTUNITIES_FILE
    )

    if not opportunities:

        return

    now_utc = datetime.now(timezone.utc)
    opportunities_to_delete = []

    for candidate_id, opportunity in list(
        opportunities.items()
    ):

        try:

            if opportunity.get(
                "status"
            ) != "M5_SURVEILLANCE":

                continue

            expires_dt = parse_utc_datetime(opportunity.get("expires_at"))
            if expires_dt is not None and now_utc >= expires_dt:
                logging.info(
                    f"Opportunité {candidate_id} expirée ({opportunity.get('expires_at')})."
                )
                opportunities_to_delete.append(candidate_id)
                continue

            result, m5_confirmation = (
                evaluate_m5_opportunity(
                    opportunity
                )
            )

            if result == "INVALIDATED":

                logging.info(
                    f"Opportunité {candidate_id} "
                    f"invalide par le M5."
                )

                opportunities_to_delete.append(
                    candidate_id
                )

                continue

            if result != "CONFIRMED":

                continue

            # ==================================
            # M5 CONFIRMÉ
            # ==================================

            opportunity[
                "status"
            ] = "M5_CONFIRMED"

            opportunity[
                "m5_confirmation"
            ] = m5_confirmation

            finalize_pending_opportunity(
                candidate_id,
                opportunity
            )
            opportunities_to_delete.append(candidate_id)

        except Exception as e:

            logging.exception(
                f"Erreur surveillance M5 "
                f"{candidate_id}: {e}"
            )

    for candidate_id in opportunities_to_delete:

        opportunities.pop(
            candidate_id,
            None
        )

    save_json(
        OPPORTUNITIES_FILE,
        opportunities
    )

# ==========================================
# SUIVI DES TRADES
# ==========================================

def track_active_trades():

    logging.info(
        "Thread de suivi des trades démarré."
    )

    while True:

        try:

            check_economic_news_alerts()
            generate_weekly_report()

            active_trades = load_json(
                TRADES_FILE
            )

            if not active_trades:

                time.sleep(10)
                continue

            prices = {}

            symbols_in_trades = set()

            for trade in active_trades.values():

                symbol = trade.get(
                    "symbol"
                )

                if symbol:

                    symbols_in_trades.add(
                        symbol
                    )

            for symbol in symbols_in_trades:

                prices[symbol] = (
                    fetch_biquote_live_price(
                        symbol
                    )
                )

            trades_to_delete = []

            for t_id, trade in list(
                active_trades.items()
            ):

                try:

                    symbol = trade.get(
                        "symbol"
                    )

                    if not symbol:
                        continue

                    current_price = (
                        prices.get(
                            symbol
                        )
                    )

                    if current_price is None:
                        continue

                    direction = trade[
                        "direction"
                    ]

                    entry = float(
                        trade["entry_price"]
                    )

                    current_sl = float(
                        trade["current_sl"]
                    )

                    tp1 = float(
                        trade["tp1"]
                    )

                    tp2 = float(
                        trade["tp2"]
                    )

                    tp3 = float(
                        trade["tp3"]
                    )

                    status = trade.get(
                        "status",
                        "ACTIVE"
                    )

                    if direction == "BUY":

                        if current_price <= current_sl:

                            stop_pips = calculate_pips(symbol, direction, entry, current_sl)
                            if abs(stop_pips) < 0.005:
                                close_label = "Trade clôturé à break-even (BE)"
                                close_icon = "⚖️"
                                stop_pips = 0.0
                            elif stop_pips > 0:
                                close_label = "Stop de protection bénéficiaire touché"
                                close_icon = "🔒"
                            else:
                                close_label = "Stop-loss touché"
                                close_icon = "❌"
                            send_telegram_message(
                                f"{close_icon} *{close_label}* sur {symbol}.\n"
                                f"Prix de clôture estimé : {format_price(symbol, current_sl)}.\n"
                                f"💹 Résultat : {format_pips(stop_pips)}"
                            )

                            close_trade_in_history(
                                t_id,
                                "SL",
                                current_sl
                            )

                            trades_to_delete.append(
                                t_id
                            )

                        elif (
                            current_price >= tp1
                            and status == "ACTIVE"
                        ):

                            trade["status"] = (
                                "TP1_HIT"
                            )

                            trade["current_sl"] = (
                                entry
                            )

                            record_trade_event(
                                t_id,
                                "TP1_HIT",
                                tp1
                            )

                            record_trade_event(
                                t_id,
                                "BREAK_EVEN",
                                entry
                            )

                            send_telegram_message(
                                f"🎯 *TP1 Atteint* "
                                f"sur {symbol} "
                                f"({format_price(symbol, tp1)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
                                f"🛡️ SL déplacé au "
                                f"Break-Even."
                            )

                        elif (
                            current_price >= tp2
                            and status == "TP1_HIT"
                        ):

                            trade["status"] = (
                                "TP2_HIT"
                            )

                            trade["current_sl"] = (
                                tp1
                            )

                            record_trade_event(
                                t_id,
                                "TP2_HIT",
                                tp2
                            )

                            send_telegram_message(
                                f"🎯🎯 *TP2 Atteint* "
                                f"sur {symbol} "
                                f"({format_price(symbol, tp2)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
                                f"🔒 SL déplacé au "
                                f"niveau du TP1."
                            )

                        elif current_price >= tp3:

                            record_trade_event(
                                t_id,
                                "TP3_HIT",
                                tp3
                            )

                            close_trade_in_history(
                                t_id,
                                "TP3",
                                current_price
                            )

                            send_telegram_message(
                                f"🏆 *TP3 Atteint* "
                                f"sur {symbol} "
                                f"({format_price(symbol, tp3)}).\n"
                                f"💰 Résultat : {format_pips(calculate_pips(symbol, direction, entry, current_price))}\n"
                                f"Trade terminé."
                            )

                            trades_to_delete.append(
                                t_id
                            )

                    elif direction == "SELL":

                        if current_price >= current_sl:

                            stop_pips = calculate_pips(symbol, direction, entry, current_sl)
                            if abs(stop_pips) < 0.005:
                                close_label = "Trade clôturé à break-even (BE)"
                                close_icon = "⚖️"
                                stop_pips = 0.0
                            elif stop_pips > 0:
                                close_label = "Stop de protection bénéficiaire touché"
                                close_icon = "🔒"
                            else:
                                close_label = "Stop-loss touché"
                                close_icon = "❌"
                            send_telegram_message(
                                f"{close_icon} *{close_label}* sur {symbol}.\n"
                                f"Prix de clôture estimé : {format_price(symbol, current_sl)}.\n"
                                f"💹 Résultat : {format_pips(stop_pips)}"
                            )

                            close_trade_in_history(
                                t_id,
                                "SL",
                                current_sl
                            )

                            trades_to_delete.append(
                                t_id
                            )

                        elif (
                            current_price <= tp1
                            and status == "ACTIVE"
                        ):

                            trade["status"] = (
                                "TP1_HIT"
                            )

                            trade["current_sl"] = (
                                entry
                            )

                            record_trade_event(
                                t_id,
                                "TP1_HIT",
                                tp1
                            )

                            record_trade_event(
                                t_id,
                                "BREAK_EVEN",
                                entry
                            )

                            send_telegram_message(
                                f"🎯 *TP1 Atteint* "
                                f"(Short) sur "
                                f"{symbol} "
                                f"({format_price(symbol, tp1)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp1))}\n"
                                f"🛡️ SL déplacé au "
                                f"Break-Even."
                            )

                        elif (
                            current_price <= tp2
                            and status == "TP1_HIT"
                        ):

                            trade["status"] = (
                                "TP2_HIT"
                            )

                            trade["current_sl"] = (
                                tp1
                            )

                            record_trade_event(
                                t_id,
                                "TP2_HIT",
                                tp2
                            )

                            send_telegram_message(
                                f"🎯🎯 *TP2 Atteint* "
                                f"(Short) sur "
                                f"{symbol} "
                                f"({format_price(symbol, tp2)}) !\n"
                                f"📈 Distance depuis l'entrée : {format_pips(calculate_pips(symbol, direction, entry, tp2))}\n"
                                f"🔒 SL déplacé au "
                                f"niveau du TP1."
                            )

                        elif current_price <= tp3:

                            record_trade_event(
                                t_id,
                                "TP3_HIT",
                                tp3
                            )

                            close_trade_in_history(
                                t_id,
                                "TP3",
                                current_price
                            )

                            send_telegram_message(
                                f"🏆 *TP3 Atteint* "
                                f"sur {symbol} "
                                f"({format_price(symbol, tp3)}).\n"
                                f"💰 Résultat : {format_pips(calculate_pips(symbol, direction, entry, current_price))}\n"
                                f"Trade terminé."
                            )

                            trades_to_delete.append(
                                t_id
                            )

                except Exception as e:

                    logging.error(
                        f"Erreur traitement trade "
                        f"{t_id}: {e}"
                    )

            for t_id in trades_to_delete:

                active_trades.pop(
                    t_id,
                    None
                )

            save_json(
                TRADES_FILE,
                active_trades
            )

        except Exception as e:

            logging.exception(
                f"Erreur dans le suivi "
                f"temps réel : {e}"
            )

        time.sleep(10)

# ==========================================
# PLANIFICATEUR MULTI-TIMEFRAME (UTC)
# ==========================================

def main_scheduler():

    logging.info(
        "Thread scheduler multi-timeframe démarré (UTC)."
    )

    last_m15_slot = None
    last_m5_slot = None

    while True:

        try:

            now = datetime.now(timezone.utc)

            # ==================================
            # CRÉNEAU M15
            # ==================================

            m15_slot = now.replace(
                minute=(now.minute // 15) * 15,
                second=0,
                microsecond=0
            )

            if (
                now.second >= 5
                and
                m15_slot != last_m15_slot
            ):

                logging.info(
                    "Nouveau créneau M15 : "
                    "analyse des opportunités."
                )

                for symbol in SYMBOLS:

                    scan_market_m15(
                        symbol
                    )

                last_m15_slot = m15_slot

                logging.info(
                    "Analyse M15 terminée."
                )

            # ==================================
            # CRÉNEAU M5
            # ==================================

            m5_slot = now.replace(
                minute=(now.minute // 5) * 5,
                second=0,
                microsecond=0
            )

            if (
                now.second >= 5
                and
                m5_slot != last_m5_slot
            ):

                logging.info(
                    "Nouveau créneau M5 : "
                    "surveillance des opportunités."
                )

                scan_pending_opportunities_m5()

                last_m5_slot = m5_slot

                logging.info(
                    "Surveillance M5 terminée."
                )

            time.sleep(1)

        except Exception as e:

            logging.exception(
                f"Erreur scheduler multi-timeframe : {e}"
            )

            time.sleep(10)

# ==========================================
# FLASK
# ==========================================

app = Flask(
    __name__
)

# ==========================================
# DÉMARRAGE DES THREADS
# ==========================================

def start_trading_threads():

    global _threads_started

    with _threads_lock:

        if _threads_started:

            logging.info(
                "Threads de trading "
                "déjà démarrés."
            )

            return

        _threads_started = True

        logging.info(
            "DÉMARRAGE DES THREADS "
            "DE TRADING EN ARRIÈRE-PLAN..."
        )

        t_track = threading.Thread(
            target=track_active_trades,
            name="trade-tracker",
            daemon=True
        )

        t_sched = threading.Thread(
            target=main_scheduler,
            name="market-scheduler",
            daemon=True
        )

        t_telegram = threading.Thread(
            target=telegram_polling_loop,
            name="telegram-controller",
            daemon=True
        )

        t_track.start()
        t_sched.start()
        t_telegram.start()

        logging.info(
            "Threads de trading et "
            "Telegram démarrés."
        )

# ==========================================
# ROUTES WEB
# ==========================================

@app.route("/")
@app.route("/health")
def health_check():

    return {
        "status": "healthy",
        "provider": "biquote",
        "symbols": SYMBOLS,
        "telegram_configured": (
            telegram_is_configured()
        ),
        "indicators": [
            "EMA20",
            "EMA50",
            "RSI14",
            "ATR14",
            "ADX14"
        ],
        "filter": "trend_liquidity_polarity_news",
        "timestamp": (
            datetime.now(timezone.utc)
            .isoformat()
        )
    }, 200

# ==========================================
# DÉMARRAGE AUTOMATIQUE AVEC GUNICORN
# ==========================================

start_trading_threads()

# ==========================================
# LANCEMENT LOCAL
# ==========================================

if __name__ == "__main__":

    port = int(
        os.environ.get(
            "PORT",
            "8080"
        )
    )

    app.run(
        host="0.0.0.0",
        port=port
    )