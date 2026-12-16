import os
import re
import time
import json
import secrets
import logging
import threading
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from flask_sqlalchemy import SQLAlchemy
from werkzeug.security import check_password_hash, generate_password_hash

# ==========================================
# CONFIGURATION ET LOGS
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHANNEL_ID = os.environ.get("TELEGRAM_CHANNEL_ID", "").strip()
TELEGRAM_GROUP_LINK = os.environ.get("TELEGRAM_GROUP_LINK", "").strip()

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
DB_FILE = data_path("nova_trade_users.db")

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
# APPLICATION FLASK & BASE UTILISATEURS
# ==========================================

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["SQLALCHEMY_DATABASE_URI"] = os.environ.get("DATABASE_URL") or f"sqlite:///{DB_FILE}"
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False

db = SQLAlchemy(app)


class User(db.Model):
    __tablename__ = "users"

    id = db.Column(db.Integer, primary_key=True)
    email = db.Column(db.String(180), unique=True, nullable=False, index=True)
    phone = db.Column(db.String(40), unique=True, nullable=False, index=True)
    pin_hash = db.Column(db.String(255), nullable=False)
    referral_code = db.Column(db.String(20), unique=True, nullable=False, index=True)
    referred_by = db.Column(db.String(20), nullable=True, index=True)
    created_at = db.Column(db.DateTime, default=lambda: datetime.now(timezone.utc), nullable=False)


def normalize_phone(raw_phone: str) -> str:
    digits = re.sub(r"[^\d+]", "", str(raw_phone or "").strip())
    if digits.startswith("00"):
        digits = "+" + digits[2:]
    return digits


def is_valid_pin4(pin: str) -> bool:
    return bool(re.fullmatch(r"\d{4}", str(pin or "").strip()))


def generate_unique_referral_code() -> str:
    for _ in range(20):
        code = "NT" + secrets.token_hex(3).upper()
        if not User.query.filter_by(referral_code=code).first():
            return code
    return "NT" + secrets.token_hex(5).upper()


def get_current_user():
    user_id = session.get("user_id")
    if not user_id:
        return None
    return db.session.get(User, user_id)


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
# DIFFUSION TELEGRAM UNIQUEMENT
# ==========================================

def telegram_is_configured():
    return bool(TELEGRAM_TOKEN and TELEGRAM_CHANNEL_ID)


def telegram_api_url(method):
    return f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/{method}"


def send_telegram_message(message):
    if not telegram_is_configured():
        logging.warning("Telegram non configuré pour la diffusion : TELEGRAM_TOKEN ou TELEGRAM_CHANNEL_ID manquant.")
        return False
    payload = {"chat_id": TELEGRAM_CHANNEL_ID, "text": str(message)}
    try:
        response = requests.post(telegram_api_url("sendMessage"), json=payload, timeout=10)
        if response.status_code != 200 or not response.json().get("ok", False):
            logging.error(f"Échec diffusion Telegram : {response.text}")
            return False
        return True
    except Exception as e:
        logging.error(f"Erreur diffusion Telegram : {e}")
        return False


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
            if send_telegram_message(msg):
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
# STRATÉGIE MTF : H1 -> M15 -> M5 -> M1 -> M5
# ==========================================

def detect_h1_trend(df_h1):
    if df_h1 is None or len(df_h1) < 55:
        return "NEUTRAL"

    close = df_h1["close"]
    ema20 = close.ewm(span=20, adjust=False, min_periods=20).mean()
    ema50 = close.ewm(span=50, adjust=False, min_periods=50).mean()

    last_closed = df_h1.iloc[-2]
    last_close = float(last_closed["close"])
    e20 = float(ema20.iloc[-2])
    e50 = float(ema50.iloc[-2])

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


def extract_m15_key_zones(symbol, df_m15, h1_trend):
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

    for i in range(3, len(hist) - 3):
        if h1_trend == "BULLISH":
            h_val = float(hist["high"].iloc[i])
            if h_val >= float(hist["high"].iloc[i - 3:i + 4].max()):
                after = hist.iloc[i + 1:]
                if not after.empty and float(after["close"].max()) > (h_val + tol * 0.25):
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
            l_val = float(hist["low"].iloc[i])
            if l_val <= float(hist["low"].iloc[i - 3:i + 4].min()):
                after = hist.iloc[i + 1:]
                if not after.empty and float(after["close"].min()) < (l_val - tol * 0.25):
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


def m5_touches_zone(df_m5, zone):
    if df_m5 is None or len(df_m5) < 3:
        return False
    candle = df_m5.iloc[-2]
    return (float(candle["low"]) <= float(zone["high"])) and (float(candle["high"]) >= float(zone["low"]))


def extract_m5_liquidity_levels(symbol, df_m5, atr):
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
        tp2_target_r = entry_price + (3.0 * r_dist)

        bsl_above = sorted([p["level"] for p in pools if p["side"] == "BSL" and p["level"] > entry_price])
        near_bsl = [lvl for lvl in bsl_above if lvl >= (entry_price + 1.1 * r_dist)]
        tp1 = near_bsl[0] if near_bsl else tp1_target_r

        mid_bsl = [lvl for lvl in bsl_above if lvl >= (entry_price + 2.2 * r_dist)]
        tp2 = mid_bsl[0] if mid_bsl else max(tp2_target_r, tp1 + 1.5 * r_dist)

        major_bsl = [lvl for lvl in bsl_above if lvl > tp2]
        tp3 = max(major_bsl) if major_bsl else max(recent_high, tp2 + 1.5 * r_dist)

        return {"sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3, "r_distance": r_dist}

    bsl_above = sorted([p["level"] for p in pools if p["side"] == "BSL" and p["level"] > entry_price])
    liq_sl_anchor = bsl_above[0] if bsl_above else recent_high
    sl = max(liq_sl_anchor, recent_high) + buf
    if sl <= entry_price:
        sl = entry_price + max(atr * 1.2, buf)
    r_dist = sl - entry_price
    if r_dist <= 0:
        return None

    tp1_target_r = entry_price - (1.5 * r_dist)
    tp2_target_r = entry_price - (3.0 * r_dist)

    ssl_below = sorted([p["level"] for p in pools if p["side"] == "SSL" and p["level"] < entry_price], reverse=True)
    near_ssl = [lvl for lvl in ssl_below if lvl <= (entry_price - 1.1 * r_dist)]
    tp1 = near_ssl[0] if near_ssl else tp1_target_r

    mid_ssl = [lvl for lvl in ssl_below if lvl <= (entry_price - 2.2 * r_dist)]
    tp2 = mid_ssl[0] if mid_ssl else min(tp2_target_r, tp1 - 1.5 * r_dist)

    major_ssl = [lvl for lvl in ssl_below if lvl < tp2]
    tp3 = min(major_ssl) if major_ssl else min(recent_low, tp2 - 1.5 * r_dist)

    return {"sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3, "r_distance": r_dist}


def evaluate_m1_choch_then_continuation(df_m1, direction, stage="CHOCH", choch_price=None):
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
            if c_close > swing_high and c_close > float(closed["open"]):
                return "CONTINUATION", swing_high
        elif stage == "CONTINUATION":
            recent_low_m1 = float(df_m1["low"].iloc[-5:-1].min())
            break_lvl = max(swing_high, float(choch_price or swing_high))
            if c_close > break_lvl and recent_low_m1 >= (break_lvl - abs(break_lvl - recent_low_m1) * 1.5) and c_low < c_high:
                return "CONFIRMED", c_close

    elif direction == "SELL":
        if stage == "CHOCH":
            if c_close < swing_low and c_close < float(closed["open"]):
                return "CONTINUATION", swing_low
        elif stage == "CONTINUATION":
            break_lvl = min(swing_low, float(choch_price or swing_low))
            if c_close < break_lvl and c_low < c_high:
                return "CONFIRMED", c_close

    return stage, choch_price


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

    send_telegram_message(message)
    return True


def run_mtf_pipeline_for_symbol(symbol):
    now_utc = datetime.now(timezone.utc)
    if is_symbol_in_cooldown(symbol, now_utc):
        return

    news_state = get_economic_news_state(now_utc)
    if news_state["in_blackout"]:
        return

    df_h1 = fetch_biquote_ohlcv(symbol, timeframe=TREND_TIMEFRAME, count=100)
    h1_trend = detect_h1_trend(df_h1)
    if h1_trend == "NEUTRAL":
        return

    df_m15 = fetch_biquote_ohlcv(symbol, timeframe=ZONE_TIMEFRAME, count=120)
    zones_m15 = extract_m15_key_zones(symbol, df_m15, h1_trend)
    if not zones_m15:
        return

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

    save_json(M1_SETUPS_FILE, pending_m1)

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

        elif new_stage == "CONFIRMED":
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
# ROUTES WEB : INSCRIPTION, CONNEXION & ESPACE MEMBRE
# ==========================================

@app.route("/", methods=["GET"])
def index():
    if get_current_user():
        return redirect(url_for("dashboard"))
    ref_param = (request.args.get("ref") or "").strip().upper()
    return render_template("index.html", telegram_group_link=TELEGRAM_GROUP_LINK, ref_prefill=ref_param)


@app.route("/auth/register", methods=["POST"])
def register():
    email = (request.form.get("email") or "").strip().lower()
    phone = normalize_phone(request.form.get("phone") or "")
    pin = (request.form.get("pin") or "").strip()
    referral_input = (request.form.get("referral_code") or "").strip().upper()

    if not email or "@" not in email:
        return render_template(
            "index.html",
            error="Veuillez renseigner une adresse Gmail valide.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill=referral_input,
            active_tab="register"
        )

    if len(re.sub(r"\D", "", phone)) < 7:
        return render_template(
            "index.html",
            error="Veuillez renseigner un numéro de téléphone valide.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill=referral_input,
            active_tab="register"
        )

    if not is_valid_pin4(pin):
        return render_template(
            "index.html",
            error="Le code doit contenir exactement 4 chiffres (ex: 1234).",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill=referral_input,
            active_tab="register"
        )

    if User.query.filter_by(email=email).first():
        return render_template(
            "index.html",
            error="Ce Gmail est déjà inscrit. Connectez-vous directement.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill=referral_input,
            active_tab="login"
        )

    if User.query.filter_by(phone=phone).first():
        return render_template(
            "index.html",
            error="Ce numéro de téléphone est déjà associé à un compte.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill=referral_input,
            active_tab="login"
        )

    valid_referrer = None
    if referral_input:
        referrer_user = User.query.filter_by(referral_code=referral_input).first()
        if referrer_user:
            valid_referrer = referrer_user.referral_code

    new_user = User(
        email=email,
        phone=phone,
        pin_hash=generate_password_hash(pin),
        referral_code=generate_unique_referral_code(),
        referred_by=valid_referrer
    )
    db.session.add(new_user)
    db.session.commit()

    session.clear()
    session["user_id"] = new_user.id
    session["just_registered"] = True
    return redirect(url_for("dashboard"))


@app.route("/auth/login", methods=["POST"])
def login():
    identifier = (request.form.get("identifier") or "").strip()
    pin = (request.form.get("pin") or "").strip()

    if not identifier or not is_valid_pin4(pin):
        return render_template(
            "index.html",
            error="Renseignez votre Gmail ou numéro de téléphone et votre code à 4 chiffres.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill="",
            active_tab="login"
        )

    if "@" in identifier:
        user = User.query.filter_by(email=identifier.lower()).first()
    else:
        user = User.query.filter_by(phone=normalize_phone(identifier)).first()

    if not user or not check_password_hash(user.pin_hash, pin):
        return render_template(
            "index.html",
            error="Identifiants ou code à 4 chiffres incorrects.",
            telegram_group_link=TELEGRAM_GROUP_LINK,
            ref_prefill="",
            active_tab="login"
        )

    session.clear()
    session["user_id"] = user.id
    return redirect(url_for("dashboard"))


@app.route("/auth/logout", methods=["POST"])
def logout():
    session.clear()
    return redirect(url_for("index"))


@app.route("/dashboard", methods=["GET"])
def dashboard():
    user = get_current_user()
    if not user:
        return redirect(url_for("index"))

    just_registered = bool(session.pop("just_registered", False))
    referrals_count = User.query.filter_by(referred_by=user.referral_code).count()
    return render_template(
        "dashboard.html",
        user=user,
        referrals_count=referrals_count,
        just_registered=just_registered,
        telegram_group_link=TELEGRAM_GROUP_LINK
    )


@app.route("/api/signals-feed", methods=["GET"])
def api_signals_feed():
    if not get_current_user():
        return jsonify({"error": "Non authentifié"}), 401

    active_trades = load_json(TRADES_FILE)
    history = load_json(TRADE_HISTORY_FILE)
    stats = get_statistics()
    now_utc = datetime.now(timezone.utc)

    live_active = []
    for t_id, tr in active_trades.items():
        symbol = str(tr.get("symbol", "")).upper()
        live_price = fetch_biquote_live_price(symbol)
        entry = float(tr.get("entry_price", 0))
        direction = tr.get("direction", "BUY")
        floating_pips = (
            calculate_pips(symbol, direction, entry, live_price)
            if live_price is not None
            else 0.0
        )
        live_active.append({
            "signal_id": t_id,
            "symbol": symbol,
            "direction": direction,
            "h1_trend": tr.get("h1_trend", ""),
            "zone_type": tr.get("zone_type", ""),
            "session": tr.get("session", ""),
            "entry_price": format_price(symbol, entry),
            "live_price": format_price(symbol, live_price) if live_price is not None else "—",
            "sl": format_price(symbol, tr.get("current_sl", 0)),
            "tp1": format_price(symbol, tr.get("tp1", 0)),
            "tp2": format_price(symbol, tr.get("tp2", 0)),
            "tp3": format_price(symbol, tr.get("tp3", 0)),
            "floating_pips": f"{floating_pips:+.2f}",
            "status": tr.get("status", "ACTIVE"),
            "sent_at": tr.get("sent_at", "")
        })

    all_signals = sorted(
        history.values(),
        key=lambda item: item.get("created_at", ""),
        reverse=True
    )[:30]

    formatted_history = []
    for item in all_signals:
        sym = str(item.get("symbol", "")).upper()
        formatted_history.append({
            "signal_id": item.get("trade_id"),
            "symbol": sym,
            "direction": item.get("direction"),
            "zone_type": item.get("zone_type") or "—",
            "entry_price": format_price(sym, item.get("entry_price", 0)),
            "sl": format_price(sym, item.get("initial_sl", 0)),
            "tp1": format_price(sym, item.get("tp1", 0)),
            "tp2": format_price(sym, item.get("tp2", 0)),
            "tp3": format_price(sym, item.get("tp3", 0)),
            "status": item.get("status"),
            "result": item.get("result") or item.get("status"),
            "pips_result": item.get("pips_result"),
            "created_at": item.get("created_at")
        })

    return jsonify({
        "symbols": SYMBOLS,
        "pipeline": "H1 → M15 → M5 → M1(CHoCH + Continuation) → M5",
        "active_signals": live_active,
        "signals_history": formatted_history,
        "statistics": stats,
        "updated_at": now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    })


@app.route("/health", methods=["GET"])
def health_check():
    return {
        "status": "healthy",
        "provider": "biquote",
        "symbols": SYMBOLS,
        "telegram_diffusion_configured": telegram_is_configured(),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }, 200


with app.app_context():
    db.create_all()


def start_trading_threads():
    global _threads_started
    with _threads_lock:
        if _threads_started:
            return
        _threads_started = True
        threading.Thread(target=track_active_trades, name="trade-tracker", daemon=True).start()
        threading.Thread(target=main_scheduler, name="mtf-scheduler", daemon=True).start()


start_trading_threads()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)