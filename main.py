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

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "").strip()
TELEGRAM_OWNER_ID = os.environ.get("TELEGRAM_OWNER_ID", "5459538739").strip()

_raw_symbols = os.environ.get("WATCHED_SYMBOLS", "BTCUSD,XAUUSD").strip()
SYMBOLS = [s.strip().upper() for s in _raw_symbols.split(",") if s.strip()] or ["BTCUSD", "XAUUSD"]

TREND_TIMEFRAME = "1h"
ZONE_TIMEFRAME = "15m"
EXECUTION_TIMEFRAME = "5m"
CONFIRMATION_TIMEFRAME = "1m"

SIGNAL_COOLDOWN_MINUTES = int(os.environ.get("SIGNAL_COOLDOWN_MINUTES", "45"))
M1_WATCH_TIMEOUT_MINUTES = int(os.environ.get("M1_WATCH_TIMEOUT_MINUTES", "35"))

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
M1_SETUPS_FILE = data_path("pending_m1_confirmations.json")

ECONOMIC_CALENDAR_URL = os.environ.get("ECONOMIC_CALENDAR_URL", "").strip()
ECONOMIC_EVENTS_JSON = os.environ.get("ECONOMIC_EVENTS_JSON", "").strip()
NEWS_ALERT_LEAD_MINUTES = int(os.environ.get("NEWS_ALERT_LEAD_MINUTES", "30"))
NEWS_BLACKOUT_BEFORE_MIN = int(os.environ.get("NEWS_BLACKOUT_BEFORE_MIN", "5"))
NEWS_BLACKOUT_AFTER_MIN = int(os.environ.get("NEWS_BLACKOUT_AFTER_MIN", "10"))
POST_NEWS_WINDOW_MINUTES = int(os.environ.get("POST_NEWS_WINDOW_MINUTES", "90"))

BIQUOTE_BASE_URL = "https://biquote.io/api"

_threads_started = False
_threads_lock = threading.Lock()
_json_lock = threading.Lock()


# ==========================================
# UTILITAIRES PRIX, TOLÉRANCES & PERSISTANCE
# ==========================================

def format_price(symbol, value):
    try:
        num = float(value)
    except (TypeError, ValueError):
        return str(value)
    digits = 2 if str(symbol or "").upper() in ("BTCUSD", "XAUUSD") else 5
    return f"{num:.{digits}f}"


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


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat()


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


def get_zone_tolerance(symbol, atr):
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        return max(atr_val * 0.20, 35.0)
    if sym == "XAUUSD":
        return max(atr_val * 0.20, 0.50)
    return max(atr_val * 0.20, 0.00020)


def get_min_zone_size(symbol, atr):
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        return max(atr_val * 0.35, 50.0)
    if sym == "XAUUSD":
        return max(atr_val * 0.35, 0.70)
    return max(atr_val * 0.35, 0.00025)


def get_sl_buffer(symbol, atr):
    sym = str(symbol or "").upper()
    atr_val = max(float(atr or 0.0), 0.0)
    if sym == "BTCUSD":
        return max(atr_val * 0.40, 40.0)
    if sym == "XAUUSD":
        return max(atr_val * 0.40, 0.65)
    return max(atr_val * 0.40, 0.00025)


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


def is_symbol_in_cooldown(symbol, now_utc=None):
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
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    sym = str(symbol or "").upper()
    cooldowns = load_json(COOLDOWN_FILE)
    cooldowns[sym] = now_utc.isoformat()
    save_json(COOLDOWN_FILE, cooldowns)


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
    if not TELEGRAM_TOKEN:
        logging.warning("Telegram non configuré : TELEGRAM_TOKEN manquant.")
        return False
    try:
        response = requests.get(telegram_api_url("getMe"), timeout=10)
        if response.status_code != 200 or not response.json().get("ok", False):
            return False
        requests.post(
            telegram_api_url("deleteWebhook"),
            json={"drop_pending_updates": False},
            timeout=10
        )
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
        if response.status_code != 200 or not response.json().get("ok", False):
            logging.error(f"Échec envoi Telegram : {response.text}")
            return False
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
        return response.status_code == 200 and bool(response.json().get("ok", False))
    except Exception as e:
        logging.error(f"Erreur envoi Telegram propriétaire : {e}")
        return False


def is_telegram_owner(chat_id):
    return telegram_owner_is_configured() and str(chat_id).strip() == str(TELEGRAM_OWNER_ID).strip()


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
    return send_telegram_owner_message(
        "🤖 *NOVA TRADE MTF*\n\nPipeline : H1 (Tendance) → M15 (Zones) → M5 (Toucher) → M1 (CHoCH + BOS) → Exécution M5.\nChoisissez une action :",
        reply_markup=telegram_menu_keyboard()
    )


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


def get_active_signals_message():
    active_trades = load_json(TRADES_FILE)
    if not active_trades:
        return "📊 *SIGNAUX ACTIFS*\n\nAucun signal actif actuellement."
    lines = ["📊 *SIGNAUX ACTIFS*", ""]
    for trade in active_trades.values():
        sym = trade.get("symbol", "INCONNU")
        lines.append(
            f"*{sym}* — {trade.get('direction', '')}\n"
            f"Biais H1 : `{trade.get('h1_trend', '')}` | Zone M15 : `{trade.get('zone_type', '')}`\n"
            f"Entrée : `{format_price(sym, trade.get('entry_price', 0))}`\n"
            f"SL : `{format_price(sym, trade.get('current_sl', 0))}`\n"
            f"TP1 (1.5R) : `{format_price(sym, trade.get('tp1', 0))}`\n"
            f"TP2 (2x TP1) : `{format_price(sym, trade.get('tp2', 0))}`\n"
            f"TP3 (Liq. majeure) : `{format_price(sym, trade.get('tp3', 0))}`\n"
            f"Statut : `{trade.get('status', 'ACTIVE')}`\n"
        )
    return "\n".join(lines)


def get_watched_pairs_message():
    pending = load_json(M1_SETUPS_FILE)
    lines = ["📈 *PAIRES SURVEILLÉES*", ""]
    for symbol in SYMBOLS:
        lines.append(f"✅ {symbol}")
    lines.extend([
        "",
        "Tendance : H1 (pas de trade si transition libre / NEUTRAL)",
        "Zones clés : M15 (Support, Résistance, Order Block, FVG)",
        "Approche : M5 (attente du toucher sur zone M15)",
        "Confirmation : M1 (Changement de caractère PUIS Continuation)",
        "Exécution : M5 | SL sous/sur liquidité M5",
        "Cibles : TP1 = 1.5R | TP2 = 2x TP1 | TP3 = Liquidité majeure",
        f"Setups en attente M1 : {len(pending)}"
    ])
    return "\n".join(lines)


def get_bot_status_message():
    active_trades = load_json(TRADES_FILE)
    pending = load_json(M1_SETUPS_FILE)
    telegram_status = "🟢 Connecté" if telegram_is_configured() else "🔴 Non configuré"
    lines = [
        "🤖 *ÉTAT DU BOT*",
        "",
        "🟢 Application : opérationnelle",
        "🟢 BiQuote : configuré",
        f"📨 Telegram : {telegram_status}",
        f"📊 Signaux actifs : {len(active_trades)}",
        f"🔎 Attentes confirmation M1 : {len(pending)}",
        f"⏱️ Cooldown actif : {SIGNAL_COOLDOWN_MINUTES} min",
        ""
    ]
    for symbol in SYMBOLS:
        lines.append(f"• {symbol}")
    return "\n".join(lines)


# ==========================================
# HISTORIQUE & STATISTIQUES
# ==========================================

def ensure_trade_history_record(trade_id, trade):
    history = load_json(TRADE_HISTORY_FILE)
    if trade_id in history:
        return
    history[trade_id] = {
        "trade_id": trade_id,
        "symbol": trade.get("symbol", "INCONNU"),
        "direction": trade.get("direction", "INCONNUE"),
        "h1_trend": trade.get("h1_trend"),
        "zone_type": trade.get("zone_type"),
        "entry_price": trade.get("entry_price"),
        "initial_sl": trade.get("initial_sl"),
        "current_sl": trade.get("current_sl"),
        "tp1": trade.get("tp1"),
        "tp2": trade.get("tp2"),
        "tp3": trade.get("tp3"),
        "r_distance": trade.get("r_distance"),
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
        tr = history[trade_id]
        event_data["pips_from_entry"] = calculate_pips(
            tr.get("symbol"), tr.get("direction"), tr.get("entry_price"), price
        )
    history[trade_id].setdefault("events", []).append(event_data)
    save_json(TRADE_HISTORY_FILE, history)


def close_trade_in_history(trade_id, result, close_price):
    history = load_json(TRADE_HISTORY_FILE)
    if trade_id not in history:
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
    stats = {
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
        "pips_by_symbol": {}
    }

    for trade in history.values():
        created_dt = parse_utc_datetime(trade.get("created_at"))
        closed_dt = parse_utc_datetime(trade.get("closed_at"))
        start_b = start_datetime.replace(tzinfo=timezone.utc) if start_datetime and start_datetime.tzinfo is None else start_datetime
        end_b = end_datetime.replace(tzinfo=timezone.utc) if end_datetime and end_datetime.tzinfo is None else end_datetime

        created_ok = True
        if start_datetime is not None:
            created_ok = created_dt is not None and created_dt >= start_b
        if end_datetime is not None:
            created_ok = created_ok and created_dt is not None and created_dt < end_b

        if created_ok:
            stats["signals_generated"] += 1
            if trade.get("direction") == "BUY":
                stats["buy_signals"] += 1
            elif trade.get("direction") == "SELL":
                stats["sell_signals"] += 1

        for ev in trade.get("events", []):
            ev_dt = parse_utc_datetime(ev.get("timestamp"))
            ev_ok = True
            if start_datetime is not None:
                ev_ok = ev_dt is not None and ev_dt >= start_b
            if end_datetime is not None:
                ev_ok = ev_ok and ev_dt is not None and ev_dt < end_b
            if not ev_ok:
                continue
            name = ev.get("event")
            if name == "TP1_HIT":
                stats["tp1_hits"] += 1
            elif name == "TP2_HIT":
                stats["tp2_hits"] += 1
            elif name == "TP3_HIT":
                stats["tp3_hits"] += 1
            elif name == "BREAK_EVEN":
                stats["break_even"] += 1

        if trade.get("status") == "CLOSED":
            closed_ok = True
            if start_datetime is not None:
                closed_ok = closed_dt is not None and closed_dt >= start_b
            if end_datetime is not None:
                closed_ok = closed_ok and closed_dt is not None and closed_dt < end_b
            if not closed_ok:
                continue

            pips_val = float(trade.get("pips_result") or 0.0)
            if pips_val > 0:
                stats["total_pips_gained"] += pips_val
            elif pips_val < 0:
                stats["total_pips_lost"] += abs(pips_val)
            stats["net_pips"] += pips_val

            sym = trade.get("symbol", "INCONNU")
            sym_p = stats["pips_by_symbol"].setdefault(sym, {"gained": 0.0, "lost": 0.0, "net": 0.0})
            if pips_val > 0:
                sym_p["gained"] += pips_val
            elif pips_val < 0:
                sym_p["lost"] += abs(pips_val)
            sym_p["net"] += pips_val

            res = trade.get("result")
            if res == "TP3":
                stats["closed_tp3"] += 1
            elif res == "SL":
                stats["closed_sl"] += 1
            elif res != "BREAK_EVEN":
                stats["closed_other"] += 1
        elif created_ok:
            stats["still_active"] += 1

    return stats


def format_statistics_message(stats, title="📊 STATISTIQUES NOVA TRADE MTF"):
    lines = [
        f"*{title}*",
        "",
        f"• Signaux générés : {stats['signals_generated']} (BUY: {stats['buy_signals']} / SELL: {stats['sell_signals']})",
        f"• Clôtures TP3 : {stats['closed_tp3']} | SL : {stats['closed_sl']} | Actifs : {stats['still_active']}",
        f"• Pips gagnés : +{stats['total_pips_gained']:.2f} | Perdus : -{stats['total_pips_lost']:.2f}",
        f"• Résultat net : {format_pips(stats['net_pips'])}",
        "",
        "📋 *PAR ACTIF*"
    ]
    for symbol in SYMBOLS:
        sp = stats.get("pips_by_symbol", {}).get(symbol)
        if sp:
            lines.append(f"• {symbol} : +{sp['gained']:.2f} / -{sp['lost']:.2f} = {format_pips(sp['net'])}")
    return "\n".join(lines)


def get_all_time_statistics_message():
    return format_statistics_message(get_statistics())


def generate_weekly_report():
    now = datetime.now(timezone.utc)
    monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    saturday = monday + timedelta(days=5)
    if now.weekday() != 5 or now.hour != 0 or now.minute != 0:
        return False
    report_key = saturday.strftime("%Y-%m-%d")
    reports = load_json(WEEKLY_REPORTS_FILE)
    if report_key in reports:
        return False
    stats = get_statistics(start_datetime=monday, end_datetime=saturday)
    msg = (
        "📊 *RAPPORT HEBDOMADAIRE NOVA TRADE MTF*\n\n"
        f"Période : {monday.strftime('%d/%m/%Y')} → {(saturday - timedelta(seconds=1)).strftime('%d/%m/%Y')} UTC\n\n"
        + format_statistics_message(stats, title="📊 RÉSULTATS DE LA SEMAINE")
    )
    if not send_telegram_message(msg):
        return False
    reports[report_key] = {"generated_at": now.isoformat(), "statistics": stats}
    save_json(WEEKLY_REPORTS_FILE, reports)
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
    if not telegram_owner_is_configured() or not telegram_validate_and_prepare():
        return
    offset = None
    while True:
        try:
            params = {"timeout": 20}
            if offset is not None:
                params["offset"] = offset
            response = requests.get(telegram_api_url("getUpdates"), params=params, timeout=30)
            if response.status_code != 200 or not response.json().get("ok", False):
                time.sleep(5)
                continue
            for update in response.json().get("result", []):
                if update.get("update_id") is not None:
                    offset = update["update_id"] + 1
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
            logging.exception(f"Erreur boucle Telegram : {e}")
            time.sleep(5)


# ==========================================
# BIQUOTE — OHLC & PRIX LIVE
# ==========================================

def fetch_biquote_ohlcv(symbol, timeframe="5m", count=160):
    url = f"{BIQUOTE_BASE_URL}/{symbol}/ohlc"
    params = {"interval": timeframe, "limit": count}
    try:
        response = requests.get(url, params=params, timeout=15)
        if response.status_code != 200:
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
        return df.dropna(subset=required).sort_values("timestamp").reset_index(drop=True)
    except Exception as e:
        logging.error(f"Erreur OHLC BiQuote {symbol} {timeframe}: {e}")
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
# ANNONCES ÉCONOMIQUES & SESSIONS
# ==========================================

def load_economic_events():
    raw_events = []
    if ECONOMIC_EVENTS_JSON:
        try:
            parsed = json.loads(ECONOMIC_EVENTS_JSON)
            if isinstance(parsed, list):
                raw_events.extend(parsed)
        except Exception:
            pass
    if ECONOMIC_CALENDAR_URL:
        try:
            resp = requests.get(ECONOMIC_CALENDAR_URL, timeout=10)
            if resp.status_code == 200:
                payload = resp.json()
                if isinstance(payload, list):
                    raw_events.extend(payload)
                elif isinstance(payload, dict) and isinstance(payload.get("events"), list):
                    raw_events.extend(payload["events"])
        except Exception:
            pass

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
                f"📌 {ev['title']} ({ev['currency']}) — {ev['impact']}\n"
                f"🕒 {ev['scheduled_at'].strftime('%Y-%m-%d %H:%M UTC')}"
            )
            if send_telegram_message(msg) or send_telegram_owner_message(msg):
                sent_alerts[alert_key] = {"title": ev["title"], "sent_at": now_utc.isoformat()}
                updated = True

    if updated:
        save_json(NEWS_ALERTS_FILE, sent_alerts)


def get_economic_news_state(now_utc=None):
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    events = load_economic_events()
    before_d = timedelta(minutes=max(NEWS_BLACKOUT_BEFORE_MIN, 0))
    after_d = timedelta(minutes=max(NEWS_BLACKOUT_AFTER_MIN, 0))
    post_d = timedelta(minutes=max(POST_NEWS_WINDOW_MINUTES, 15))

    for ev in events:
        if ev["impact"] == "HIGH" and (ev["scheduled_at"] - before_d <= now_utc <= ev["scheduled_at"] + after_d):
            return {"in_blackout": True, "post_news_active": False, "event": ev}
    for ev in events:
        if ev["impact"] == "HIGH" and (ev["scheduled_at"] + after_d < now_utc <= ev["scheduled_at"] + post_d):
            return {"in_blackout": False, "post_news_active": True, "event": ev}
    return {"in_blackout": False, "post_news_active": False, "event": None}


def get_trading_session(now_utc=None):
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    london = now_utc.astimezone(ZoneInfo("Europe/London"))
    new_york = now_utc.astimezone(ZoneInfo("America/New_York"))
    london_on = 8 <= london.hour < 17
    ny_on = 8 <= new_york.hour < 17
    if london_on and ny_on:
        return "LONDRES + NEW YORK", True
    if london_on:
        return "LONDRES", True
    if ny_on:
        return "NEW YORK", True
    return "HORS SESSION PRIORITAIRE", False


# ==========================================
# ÉTAPE 1 (H1) : TENDANCE PRINCIPALE
# ==========================================

def detect_h1_trend(df_h1):
    """
    Retourne 'BULLISH', 'BEARISH', ou 'NEUTRAL' (transition libre -> pas de validation).
    Exige une structure de sommets/creux cohérente + alignement EMA20/EMA50.
    """
    if df_h1 is None or len(df_h1) < 55:
        return "NEUTRAL"

    close = df_h1["close"]
    ema20 = close.ewm(span=20, adjust=False, min_periods=20).mean()
    ema50 = close.ewm(span=50, adjust=False, min_periods=50).mean()

    last_closed = df_h1.iloc[-2]
    last_close = float(last_closed["close"])
    e20 = float(ema20.iloc[-2])
    e50 = float(ema50.iloc[-2])

    # Structure récente sur bougies clôturées
    win = df_h1.iloc[-18:-1]
    mid = len(win) // 2
    h1_part = float(win["high"].iloc[:mid].max())
    h2_part = float(win["high"].iloc[mid:].max())
    l1_part = float(win["low"].iloc[:mid].min())
    l2_part = float(win["low"].iloc[mid:].min())

    bull_structure = (h2_part > h1_part) and (l2_part >= l1_part)
    bear_structure = (l2_part < l1_part) and (h2_part <= h1_part)

    bull_ema = (e20 > e50) and (last_close >= e20 * 0.998)
    bear_ema = (e20 < e50) and (last_close <= e20 * 1.002)

    if bull_structure and bull_ema:
        return "BULLISH"
    if bear_structure and bear_ema:
        return "BEARISH"
    return "NEUTRAL"


# ==========================================
# ÉTAPE 2 (M15) : ZONES CLÉS (S, R, OB, FVG)
# ==========================================

def extract_m15_key_zones(symbol, df_m15, h1_trend):
    """
    Détecte en M15 les zones clés (Support, Résistance, Order Block, FVG)
    alignées avec la tendance H1 et déjà activées/traversées.
    """
    zones = []
    if df_m15 is None or len(df_m15) < 40 or h1_trend not in ("BULLISH", "BEARISH"):
        return zones

    tr = pd.concat([
        df_m15["high"] - df_m15["low"],
        (df_m15["high"] - df_m15["close"].shift(1)).abs(),
        (df_m15["low"] - df_m15["close"].shift(1)).abs()
    ], axis=1).max(axis=1)
    atr = float(tr.rolling(14, min_periods=14).mean().iloc[-2] or 0.0)
    if atr <= 0:
        return zones

    tol = get_zone_tolerance(symbol, atr)
    min_zone = get_min_zone_size(symbol, atr)
    hist = df_m15.iloc[:-2]
    current_price = float(df_m15["close"].iloc[-2])

    # 1. Supports & Résistances M15
    for i in range(3, len(hist) - 3):
        if h1_trend == "BULLISH":
            # Résistance cassée devenue support (R -> S) ou support swing
            h_val = float(hist["high"].iloc[i])
            if h_val >= float(hist["high"].iloc[i - 3:i + 4].max()):
                after = hist.iloc[i + 1:]
                broke_up = not after.empty and float(after["close"].max()) > (h_val + tol * 0.25)
                if broke_up:
                    zones.append({
                        "zone_id": f"M15_SR_BUY_{i}",
                        "direction": "BUY",
                        "zone_type": "SUPPORT_M15_POLARITE",
                        "low": h_val - tol,
                        "high": h_val + tol * 0.5,
                        "level": h_val,
                        "distance_to_price": abs(current_price - h_val)
                    })
                    break
        else:
            # Support cassé devenu résistance (S -> R)
            l_val = float(hist["low"].iloc[i])
            if l_val <= float(hist["low"].iloc[i - 3:i + 4].min()):
                after = hist.iloc[i + 1:]
                broke_down = not after.empty and float(after["close"].min()) < (l_val - tol * 0.25)
                if broke_down:
                    zones.append({
                        "zone_id": f"M15_SR_SELL_{i}",
                        "direction": "SELL",
                        "zone_type": "RESISTANCE_M15_POLARITE",
                        "low": l_val - tol * 0.5,
                        "high": l_val + tol,
                        "level": l_val,
                        "distance_to_price": abs(current_price - l_val)
                    })
                    break

    # 2. Order Blocks M15
    for i in range(max(1, len(hist) - 35), len(hist) - 2):
        o_i = float(hist["open"].iloc[i])
        c_i = float(hist["close"].iloc[i])
        h_i = float(hist["high"].iloc[i])
        l_i = float(hist["low"].iloc[i])
        if abs(c_i - o_i) < min_zone * 0.5:
            continue
        after = hist.iloc[i + 1:]
        if after.empty:
            continue

        if h1_trend == "BUY" and c_i < o_i and float(after["close"].max()) > (h_i + tol * 0.25):
            zones.append({
                "zone_id": f"M15_OB_BUY_{i}",
                "direction": "BUY",
                "zone_type": "ORDER_BLOCK_M15",
                "low": l_i,
                "high": h_i,
                "level": (l_i + h_i) / 2.0,
                "distance_to_price": abs(current_price - ((l_i + h_i) / 2.0))
            })
            break

        if h1_trend == "SELL" and c_i > o_i and float(after["close"].min()) < (l_i - tol * 0.25):
            zones.append({
                "zone_id": f"M15_OB_SELL_{i}",
                "direction": "SELL",
                "zone_type": "ORDER_BLOCK_M15",
                "low": l_i,
                "high": h_i,
                "level": (l_i + h_i) / 2.0,
                "distance_to_price": abs(current_price - ((l_i + h_i) / 2.0))
            })
            break

    # 3. Fair Value Gaps (FVG) M15
    for i in range(1, len(hist) - 2):
        h_prev = float(hist["high"].iloc[i - 1])
        l_prev = float(hist["low"].iloc[i - 1])
        h_next = float(hist["high"].iloc[i + 1])
        l_next = float(hist["low"].iloc[i + 1])

        if h1_trend == "BUY" and l_next > h_prev and (l_next - h_prev) >= min_zone:
            gap_low, gap_high = h_prev, l_next
            zones.append({
                "zone_id": f"M15_FVG_BUY_{i}",
                "direction": "BUY",
                "zone_type": "FVG_M15",
                "low": gap_low,
                "high": gap_high,
                "level": (gap_low + gap_high) / 2.0,
                "distance_to_price": abs(current_price - ((gap_low + gap_high) / 2.0))
            })
            break

        if h1_trend == "SELL" and h_next < l_prev and (l_prev - h_next) >= min_zone:
            gap_low, gap_high = h_next, l_prev
            zones.append({
                "zone_id": f"M15_FVG_SELL_{i}",
                "direction": "SELL",
                "zone_type": "FVG_M15",
                "low": gap_low,
                "high": gap_high,
                "level": (gap_low + gap_high) / 2.0,
                "distance_to_price": abs(current_price - ((gap_low + gap_high) / 2.0))
            })
            break

    zones.sort(key=lambda z: z["distance_to_price"])
    return zones


# ==========================================
# ÉTAPE 3 (M5) : TOUCHER ZONE M15 & LIQUIDITÉ
# ==========================================

def m5_touches_zone(df_m5, zone):
    if df_m5 is None or len(df_m5) < 3:
        return False
    candle = df_m5.iloc[-2]
    c_low = float(candle["low"])
    c_high = float(candle["high"])
    z_low = float(zone["low"])
    z_high = float(zone["high"])
    return (c_low <= z_high) and (c_high >= z_low)


def extract_m5_liquidity_levels(symbol, df_m5, atr):
    """Extrait les creux (SSL) et sommets (BSL) de liquidité M5."""
    pools = []
    if df_m5 is None or len(df_m5) < 15:
        return pools
    tol = get_zone_tolerance(symbol, atr)
    win = df_m5.iloc[-80:-1]

    for i in range(2, len(win) - 2):
        h = float(win["high"].iloc[i])
        l = float(win["low"].iloc[i])
        if h >= float(win["high"].iloc[i - 2:i + 3].max()):
            pools.append({"side": "BSL", "level": h, "tolerance": tol})
        if l <= float(win["low"].iloc[i - 2:i + 3].min()):
            pools.append({"side": "SSL", "level": l, "tolerance": tol})

    return pools


def compute_sl_and_liquidity_targets(symbol, df_m5, direction, entry_price, atr):
    """
    - SL placé sous la liquidité (SSL) en BUY ou au-dessus de la liquidité (BSL) en SELL, en M5.
    - TP1 = 1.5R (calé sur la liquidité proche correspondante).
    - TP2 = double du TP1 (3R, calé sur la liquidité intermédiaire).
    - TP3 = sommet/creux de liquidité majeur le plus haut (BUY) ou le plus bas (SELL).
    """
    buf = get_sl_buffer(symbol, atr)
    pools = extract_m5_liquidity_levels(symbol, df_m5, atr)
    recent_low = float(df_m5["low"].iloc[-12:-1].min())
    recent_high = float(df_m5["high"].iloc[-12:-1].max())

    if direction == "BUY":
        ssl_below = sorted([p["level"] for p in pools if p["side"] == "SSL" and p["level"] < entry_price], reverse=True)
        liq_sl_anchor = ssl_below[0] if ssl_below else recent_low
        sl = min(liq_sl_anchor, recent_low) - buf
        if sl >= entry_price:
            sl = entry_price - max(atr * 1.2, buf)
        r_dist = entry_price - sl
        if r_dist <= 0:
            return None

        tp1_target_r = entry_price + (1.5 * r_dist)
        tp2_target_r = entry_price + (3.0 * r_dist)  # Double de 1.5R

        bsl_above = sorted([p["level"] for p in pools if p["side"] == "BSL" and p["level"] > entry_price])
        near_bsl = [lvl for lvl in bsl_above if lvl >= (entry_price + 1.1 * r_dist)]
        tp1 = near_bsl[0] if near_bsl else tp1_target_r

        mid_bsl = [lvl for lvl in bsl_above if lvl >= (entry_price + 2.2 * r_dist)]
        tp2 = mid_bsl[0] if mid_bsl else max(tp2_target_r, tp1 + 1.5 * r_dist)

        major_bsl = [lvl for lvl in bsl_above if lvl > tp2]
        tp3 = max(major_bsl) if major_bsl else max(recent_high, tp2 + 1.5 * r_dist)

        return {
            "sl": sl,
            "tp1": tp1,
            "tp2": tp2,
            "tp3": tp3,
            "r_distance": r_dist
        }

    else:
        bsl_above = sorted([p["level"] for p in pools if p["side"] == "BSL" and p["level"] > entry_price])
        liq_sl_anchor = bsl_above[0] if bsl_above else recent_high
        sl = max(liq_sl_anchor, recent_high) + buf
        if sl <= entry_price:
            sl = entry_price + max(atr * 1.2, buf)
        r_dist = sl - entry_price
        if r_dist <= 0:
            return None

        tp1_target_r = entry_price - (1.5 * r_dist)
        tp2_target_r = entry_price - (3.0 * r_dist)  # Double de 1.5R

        ssl_below = sorted([p["level"] for p in pools if p["side"] == "SSL" and p["level"] < entry_price], reverse=True)
        near_ssl = [lvl for lvl in ssl_below if lvl <= (entry_price - 1.1 * r_dist)]
        tp1 = near_ssl[0] if near_ssl else tp1_target_r

        mid_ssl = [lvl for lvl in ssl_below if lvl <= (entry_price - 2.2 * r_dist)]
        tp2 = mid_ssl[0] if mid_ssl else min(tp2_target_r, tp1 - 1.5 * r_dist)

        major_ssl = [lvl for lvl in ssl_below if lvl < tp2]
        tp3 = min(major_ssl) if major_ssl else min(recent_low, tp2 - 1.5 * r_dist)

        return {
            "sl": sl,
            "tp1": tp1,
            "tp2": tp2,
            "tp3": tp3,
            "r_distance": r_dist
        }


# ==========================================
# ÉTAPE 4 (M1) : CHoCH PUIS CONTINUATION
# ==========================================

def evaluate_m1_choch_then_continuation(df_m1, direction, stage="CHOCH", choch_price=None):
    """
    Exige strictement :
      1) CHOCH en M1 : cassure d'un swing mineur opposé au repli.
      2) CONTINUATION en M1 : repli contrôlé puis nouvelle cassure de structure dans le sens du trade.
    Retourne (next_stage, reference_level).
    """
    if df_m1 is None or len(df_m1) < 12:
        return stage, choch_price

    closed = df_m1.iloc[-2]
    c_close = float(closed["close"])
    c_high = float(closed["high"])
    c_low = float(closed["low"])

    win = df_m1.iloc[-10:-2]
    if win.empty:
        return stage, choch_price

    swing_high = float(win["high"].max())
    swing_low = float(win["low"].min())

    if direction == "BUY":
        if stage == "CHOCH":
            # Cassure d'un plus haut mineur M1 après repli
            if c_close > swing_high and c_close > float(closed["open"]):
                return "CONTINUATION", swing_high
        elif stage == "CONTINUATION":
            # Nouveau plus haut au-delà du niveau de CHoCH sans casser trop bas
            recent_low_m1 = float(df_m1["low"].iloc[-5:-1].min())
            break_lvl = max(swing_high, float(choch_price or swing_high))
            if c_close > break_lvl and recent_low_m1 >= (break_lvl - abs(break_lvl - recent_low_m1) * 1.5) and c_low < c_high:
                return "CONFIRMED", c_close

    elif direction == "SELL":
        if stage == "CHOCH":
            # Cassure d'un plus bas mineur M1 après rebond
            if c_close < swing_low and c_close < float(closed["open"]):
                return "CONTINUATION", swing_low
        elif stage == "CONTINUATION":
            break_lvl = min(swing_low, float(choch_price or swing_low))
            if c_close < break_lvl and c_low < c_high:
                return "CONFIRMED", c_close

    return stage, choch_price


# ==========================================
# ÉMISSION DES SIGNAUX & PIPELINE MTF
# ==========================================

def emit_mtf_signal(symbol, setup, entry_price, targets, h1_trend, session, now_utc):
    active_trades = load_json(TRADES_FILE)
    if any(str(tr.get("symbol", "")).upper() == symbol for tr in active_trades.values()):
        return False

    sent_at_text = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    signal_id = f"NOVA-{now_utc.strftime('%y%m%d-%H%M%S')}-{symbol}-{int(time.time() * 1000) % 10000:04d}"
    direction = setup["direction"]

    sl = targets["sl"]
    tp1 = targets["tp1"]
    tp2 = targets["tp2"]
    tp3 = targets["tp3"]

    active_trades[signal_id] = {
        "signal_id": signal_id,
        "symbol": symbol,
        "direction": direction,
        "h1_trend": h1_trend,
        "zone_type": setup["zone_type"],
        "session": session,
        "entry_price": entry_price,
        "initial_sl": sl,
        "current_sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "r_distance": targets["r_distance"],
        "status": "ACTIVE",
        "created_at": now_utc.isoformat(),
        "sent_at": sent_at_text
    }
    save_json(TRADES_FILE, active_trades)
    mark_symbol_cooldown(symbol, now_utc)
    ensure_trade_history_record(signal_id, active_trades[signal_id])

    icon = "🟢" if direction == "BUY" else "🔴"
    label = "ACHAT (BUY)" if direction == "BUY" else "VENTE (SELL)"

    message = (
        f"{icon} NOVA TRADE — SIGNAL {label}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🆔 Signal : {signal_id}\n"
        f"🕐 Envoyé le : {sent_at_text}\n"
        f"💹 Actif : {symbol} | Exécution : M5\n"
        f"📈 Tendance H1 : {h1_trend}\n"
        f"🧭 Zone M15 : {setup['zone_type']}\n"
        f"🔁 Validation M1 : CHoCH → Continuation\n"
        f"🌍 Session : {session}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🎯 Entrée : {format_price(symbol, entry_price)}\n"
        f"🛑 SL (sous/sur liquidité M5) : {format_price(symbol, sl)}\n"
        f"🥉 TP1 (1.5R) : {format_price(symbol, tp1)}\n"
        f"🥈 TP2 (2x TP1) : {format_price(symbol, tp2)}\n"
        f"🥇 TP3 (Liquidité majeure) : {format_price(symbol, tp3)}\n"
        f"📏 Risque (1R) : {format_pips(calculate_pips(symbol, direction, entry_price, sl))}\n"
        f"📏 TP1 : {format_pips(calculate_pips(symbol, direction, entry_price, tp1))}\n"
        f"📏 TP2 : {format_pips(calculate_pips(symbol, direction, entry_price, tp2))}\n"
        f"📏 TP3 : {format_pips(calculate_pips(symbol, direction, entry_price, tp3))}"
    )

    if not send_telegram_message(message):
        logging.error(f"Échec envoi Telegram signal {signal_id}")
    return True


def run_mtf_pipeline_for_symbol(symbol):
    now_utc = datetime.now(timezone.utc)
    if is_symbol_in_cooldown(symbol, now_utc):
        return

    news_state = get_economic_news_state(now_utc)
    if news_state["in_blackout"]:
        return

    # 1. H1 : Tendance principale
    df_h1 = fetch_biquote_ohlcv(symbol, timeframe=TREND_TIMEFRAME, count=100)
    h1_trend = detect_h1_trend(df_h1)
    if h1_trend == "NEUTRAL":
        return

    # 2. M15 : Repérage des zones clés alignées avec H1
    df_m15 = fetch_biquote_ohlcv(symbol, timeframe=ZONE_TIMEFRAME, count=120)
    zones_m15 = extract_m15_key_zones(symbol, df_m15, h1_trend)
    if not zones_m15:
        return

    # 3. M5 : Attente du toucher sur une zone M15
    df_m5 = fetch_biquote_ohlcv(symbol, timeframe=EXECUTION_TIMEFRAME, count=140)
    if df_m5.empty or len(df_m5) < 30:
        return

    tr_m5 = pd.concat([
        df_m5["high"] - df_m5["low"],
        (df_m5["high"] - df_m5["close"].shift(1)).abs(),
        (df_m5["low"] - df_m5["close"].shift(1)).abs()
    ], axis=1).max(axis=1)
    atr_m5 = float(tr_m5.rolling(14, min_periods=14).mean().iloc[-2] or 0.0)
    if atr_m5 <= 0:
        return

    pending_m1 = load_json(M1_SETUPS_FILE)
    # Nettoyage des attentes M1 expirées
    cleaned_pending = {}
    for k, item in pending_m1.items():
        created_dt = parse_utc_datetime(item.get("created_at"))
        if created_dt and (now_utc - created_dt).total_seconds() <= M1_WATCH_TIMEOUT_MINUTES * 60:
            if item.get("h1_trend") == h1_trend:
                cleaned_pending[k] = item
    pending_m1 = cleaned_pending

    for zone in zones_m15[:2]:
        if zone["direction"] != h1_trend:
            continue
        if m5_touches_zone(df_m5, zone):
            watch_key = f"{symbol}_{zone['zone_id']}_{h1_trend}"
            if watch_key not in pending_m1:
                pending_m1[watch_key] = {
                    "symbol": symbol,
                    "direction": zone["direction"],
                    "h1_trend": h1_trend,
                    "zone_type": zone["zone_type"],
                    "zone_low": zone["low"],
                    "zone_high": zone["high"],
                    "stage": "CHOCH",
                    "choch_price": None,
                    "created_at": now_utc.isoformat()
                }
                logging.info(f"[{symbol}] Toucher M5 sur {zone['zone_type']} ({h1_trend}) -> Passage en M1 (CHoCH puis Continuation).")

    save_json(M1_SETUPS_FILE, pending_m1)

    # 4. M1 : Confirmation CHoCH puis Continuation de tendance
    for watch_key in list(pending_m1.keys()):
        item = pending_m1.get(watch_key)
        if not item or item.get("symbol") != symbol:
            continue

        df_m1 = fetch_biquote_ohlcv(symbol, timeframe=CONFIRMATION_TIMEFRAME, count=80)
        if df_m1.empty or len(df_m1) < 15:
            continue

        new_stage, ref_price = evaluate_m1_choch_then_continuation(
            df_m1,
            direction=item["direction"],
            stage=item.get("stage", "CHOCH"),
            choch_price=item.get("choch_price")
        )

        if new_stage == "CONTINUATION" and item.get("stage") != "CONTINUATION":
            item["stage"] = "CONTINUATION"
            item["choch_price"] = ref_price
            pending_m1[watch_key] = item
            save_json(M1_SETUPS_FILE, pending_m1)
            logging.info(f"[{symbol}] M1 CHoCH validé -> Attente continuation de tendance en M1.")

        elif new_stage == "CONFIRMED":
            # 5. Exécution en M5 avec SL et TP calibrés sur la liquidité
            entry_price = float(df_m5["close"].iloc[-2])
            targets = compute_sl_and_liquidity_targets(symbol, df_m5, item["direction"], entry_price, atr_m5)
            if targets is not None:
                session, _ = get_trading_session(now_utc)
                emitted = emit_mtf_signal(
                    symbol=symbol,
                    setup=item,
                    entry_price=entry_price,
                    targets=targets,
                    h1_trend=h1_trend,
                    session=session,
                    now_utc=now_utc
                )
                if emitted:
                    pending_m1.pop(watch_key, None)
                    save_json(M1_SETUPS_FILE, pending_m1)


# ==========================================
# SUIVI DES TRADES ACTIFS (SL / TP1-TP3)
# ==========================================

def track_active_trades():
    logging.info("Thread de suivi des trades actifs démarré.")
    while True:
        try:
            check_economic_news_alerts()
            generate_weekly_report()

            active_trades = load_json(TRADES_FILE)
            if not active_trades:
                time.sleep(10)
                continue

            symbols_in_trades = {str(tr.get("symbol")).upper() for tr in active_trades.values() if tr.get("symbol")}
            prices = {sym: fetch_biquote_live_price(sym) for sym in symbols_in_trades}
            trades_to_delete = []

            for t_id, trade in list(active_trades.items()):
                symbol = str(trade.get("symbol", "")).upper()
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
                            label, icon, stop_pips = "Trade clôturé à break-even (BE)", "⚖️", 0.0
                        elif stop_pips > 0:
                            label, icon = "Stop de protection bénéficiaire touché", "🔒"
                        else:
                            label, icon = "Stop-loss touché", "❌"
                        send_telegram_message(
                            f"{icon} *{label}* sur {symbol}.\n"
                            f"Prix : {format_price(symbol, current_sl)} | 💹 {format_pips(stop_pips)}"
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
                            f"📈 {format_pips(calculate_pips(symbol, direction, entry, tp1))} | 🛡️ SL au Break-Even."
                        )

                    elif current_price >= tp2 and status == "TP1_HIT":
                        trade["status"] = "TP2_HIT"
                        trade["current_sl"] = tp1
                        record_trade_event(t_id, "TP2_HIT", tp2)
                        send_telegram_message(
                            f"🎯🎯 *TP2 Atteint* sur {symbol} ({format_price(symbol, tp2)}) !\n"
                            f"📈 {format_pips(calculate_pips(symbol, direction, entry, tp2))} | 🔒 SL au niveau TP1."
                        )

                    elif current_price >= tp3:
                        record_trade_event(t_id, "TP3_HIT", tp3)
                        close_trade_in_history(t_id, "TP3", current_price)
                        send_telegram_message(
                            f"🏆 *TP3 Atteint* sur {symbol} ({format_price(symbol, tp3)}) !\n"
                            f"💰 {format_pips(calculate_pips(symbol, direction, entry, current_price))}"
                        )
                        trades_to_delete.append(t_id)
                        continue

                elif direction == "SELL":
                    if current_price >= current_sl:
                        stop_pips = calculate_pips(symbol, direction, entry, current_sl)
                        if abs(stop_pips) < 0.005:
                            label, icon, stop_pips = "Trade clôturé à break-even (BE)", "⚖️", 0.0
                        elif stop_pips > 0:
                            label, icon = "Stop de protection bénéficiaire touché", "🔒"
                        else:
                            label, icon = "Stop-loss touché", "❌"
                        send_telegram_message(
                            f"{icon} *{label}* sur {symbol}.\n"
                            f"Prix : {format_price(symbol, current_sl)} | 💹 {format_pips(stop_pips)}"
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
                            f"📈 {format_pips(calculate_pips(symbol, direction, entry, tp1))} | 🛡️ SL au Break-Even."
                        )

                    elif current_price <= tp2 and status == "TP1_HIT":
                        trade["status"] = "TP2_HIT"
                        trade["current_sl"] = tp1
                        record_trade_event(t_id, "TP2_HIT", tp2)
                        send_telegram_message(
                            f"🎯🎯 *TP2 Atteint* (Short) sur {symbol} ({format_price(symbol, tp2)}) !\n"
                            f"📈 {format_pips(calculate_pips(symbol, direction, entry, tp2))} | 🔒 SL au niveau TP1."
                        )

                    elif current_price <= tp3:
                        record_trade_event(t_id, "TP3_HIT", tp3)
                        close_trade_in_history(t_id, "TP3", current_price)
                        send_telegram_message(
                            f"🏆 *TP3 Atteint* sur {symbol} ({format_price(symbol, tp3)}) !\n"
                            f"💰 {format_pips(calculate_pips(symbol, direction, entry, current_price))}"
                        )
                        trades_to_delete.append(t_id)
                        continue

            for t_id in trades_to_delete:
                active_trades.pop(t_id, None)
            save_json(TRADES_FILE, active_trades)

        except Exception as e:
            logging.exception(f"Erreur suivi temps réel : {e}")
        time.sleep(10)


# ==========================================
# PLANIFICATEUR M1 / M5
# ==========================================

def main_scheduler():
    logging.info("Scheduler MTF (H1 -> M15 -> M5 -> M1 -> M5) démarré.")
    last_tick_key = None

    while True:
        try:
            now = datetime.now(timezone.utc)
            tick_key = now.strftime("%Y-%m-%d %H:%M")

            if now.second >= 4 and tick_key != last_tick_key:
                for symbol in SYMBOLS:
                    try:
                        run_mtf_pipeline_for_symbol(symbol)
                    except Exception as e:
                        logging.exception(f"Erreur pipeline {symbol}: {e}")
                last_tick_key = tick_key

            time.sleep(1)
        except Exception as e:
            logging.exception(f"Erreur scheduler : {e}")
            time.sleep(5)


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
        threading.Thread(target=main_scheduler, name="mtf-scheduler", daemon=True).start()
        threading.Thread(target=telegram_polling_loop, name="telegram-controller", daemon=True).start()


@app.route("/")
@app.route("/health")
def health_check():
    return {
        "status": "healthy",
        "provider": "biquote",
        "pipeline": "H1 -> M15 -> M5 -> M1(CHoCH+Continuation) -> M5",
        "symbols": SYMBOLS,
        "telegram_configured": telegram_is_configured(),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }, 200


start_trading_threads()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)