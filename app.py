from flask import Flask, jsonify, request, send_file, Response
import requests
import threading
import time
import os
import json
import gzip
import math
import hmac
import signal
import atexit
import numpy as np
import pandas as pd
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from backup_manager import restore_file, backup_file
from gold_monitor import monitor_bp, start_monitor_worker, update_gold_price, flush_config_backup
from portfolio import port_bp, init_portfolio, flush_portfolio_backup
from pwa_assets import get_icon_png, build_root_manifest, build_sw_js, OFFLINE_HTML

try:
    import fcntl
except ImportError:
    fcntl = None

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # จำกัดอัปโหลดไม่เกิน 10 MB
app.register_blueprint(monitor_bp)
app.register_blueprint(port_bp)

# ==================== 1. การตั้งค่าระบบ (Env Vars / Pine v3.2 Params) ====================
APP_VERSION = "3.2.3-pwa"
TELEGRAM_BOT_TOKEN = (os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("TG_BOT_TOKEN") or "").strip()
TELEGRAM_CHAT_ID = (os.environ.get("TELEGRAM_CHAT_ID") or os.environ.get("TG_CHAT_ID") or "").strip()
BACKUP_ADMIN_KEY = (os.environ.get("BACKUP_ADMIN_KEY") or os.environ.get("MONITOR_ADMIN_KEY") or "").strip()

# วันหยุดตลาดเพิ่มเติมในรูปแบบ YYYY-MM-DD คั่นด้วยลูกน้ำ (เช่น 2026-12-31,2027-01-01)
MARKET_HOLIDAYS = {
    d.strip() for d in os.environ.get("MARKET_HOLIDAYS", "").split(",") if d.strip()
}

HSH_API_URL = "https://apicheckpricev3.huasengheng.com/api/Values/GetPrice"
TICKS_FILE = "gold_ticks.json"
WORKER_LOCK_FILE = os.environ.get("WORKER_LOCK_FILE", ".goldnow_worker.lock")
TH_TZ = timezone(timedelta(hours=7))
NY_TZ_NAME = "America/New_York"
NY_TZ = ZoneInfo(NY_TZ_NAME)

# เลือกรอบตัดแท่งเทียนผ่าน Render Env Var:
# "ny17" = ตัดวัน 17:00 NY (ฤดูหนาวไทย 05/09/13/17/21/01 | ฤดูร้อน 04/08/12/16/20/00)
# "ny18" = เริ่มกริด 4H ที่ 18:00 NY (ฤดูหนาวไทย 06/10/14/18/22/02 | ฤดูร้อน 05/09/13/17/21/01)
# "utc"  = แบบเดิม (1D 07:00 น. ตลอดปี)
SESSION_MODE = os.environ.get("SESSION_MODE", "ny17").strip().lower()

# ช่วงราคา GOLD NOW หยุดขยับ 02:00-04:59 น. (เวลาไทย)
GOLDNOW_PAUSE_HOURS_TH = (2, 3, 4)

# เก็บช่วง 05:00-05:59 น. (ตรงกับ 17:00-17:59 NY ในฤดูหนาว) ใช้เฉพาะโหมด ny17
# ตั้ง Env Var GOLDNOW_KEEP_05_HOUR=0 บน Render หากต้องการข้ามชั่วโมง Rollover ตาม XAU/USD
GOLDNOW_KEEP_05_HOUR = os.environ.get("GOLDNOW_KEEP_05_HOUR", "1").strip().lower() in ("1", "true", "yes", "on")

FETCH_INTERVAL = max(2, int(os.environ.get("FETCH_INTERVAL", "5")))
REBUILD_MIN_INTERVAL = max(5, int(os.environ.get("REBUILD_MIN_INTERVAL", "15")))
UNCHANGED_TICK_INTERVAL = max(30, int(os.environ.get("UNCHANGED_TICK_INTERVAL", "300")))
TICK_RETENTION_DAYS = max(1, int(os.environ.get("TICK_RETENTION_DAYS", "731")))
MAX_TICKS = max(80000, int(os.environ.get("MAX_TICKS", "80000")))
BACKUP_INTERVAL_MIN = max(1, int(os.environ.get("BACKUP_INTERVAL_MIN", "1440")))
MANUAL_BACKUP_COOLDOWN_SEC = max(5, int(os.environ.get("MANUAL_BACKUP_COOLDOWN_SEC", "15")))
LOOKBACK_BARS = max(50, int(os.environ.get("LOOKBACK_BARS", "500")))
REMOTE_TICKS_NAME = "gold_ticks.json.gz"
TICK_DETAIL_HOURS = 2

# พารามิเตอร์จาก Pine Script: Thai Gold 96.5% Analyst v3.2 (Fast MTF)
ROUND_STEP = float(os.environ.get("ROUND_STEP", "10.0"))
EMA_FAST_LEN = 21
EMA_SLOW_LEN = 50
EMA_MACRO_LEN = 200
RSI_LEN = 14
DI_LEN = 14
ADX_SMOOTH = 14
MIN_ADX = 20.0
ATR_LEN = 14

RANGE_LOOKBACK = 100
STOP_LOOKBACK = 10
STOP_ATR_MULT = 1.2
STRUCTURE_BUFFER_ATR = 0.2
TP1_RR = 1.5
TP2_RR = 2.0

MIN_SETUP_SCORE = 7
ALLOW_SWING_SETUP = True
MIN_SWING_SCORE = 6
COOLDOWN_BARS = 3
CONFIRM_ON_CLOSE = True
AVOID_RSI_EXTREME = True

TF_CONFIG = {
    "1h": {"rule": "1h", "sec": 3600, "vwap_anchor": "D", "label": "1H"},
    "4h": {"rule": "4h", "sec": 14400, "vwap_anchor": "W", "label": "4H"},
    "1d": {"rule": "1D", "sec": 86400, "vwap_anchor": "M", "label": "1D"},
}

# ==================== 2. Shared State & Locks ====================
state_lock = threading.Lock()
backup_lock = threading.Lock()
shutdown_event = threading.Event()
_http = requests.Session()
_worker_lock_fp = None

start_ts = time.time()
worker_started = False
is_bg_owner = False
shutdown_backed_up = False
last_manual_backup_ts = 0.0

raw_ticks = []
ticks_version = 0
analysis_rev = 0
last_rebuild_sig = None

ohlc_candles = {"1h": [], "4h": [], "1d": []}
chart_markers = {"1h": [], "4h": [], "1d": []}
dashboard_data = {"1h": {}, "4h": {}, "1d": {}}

latest_price_data = {
    "sell_price": 0.0,
    "buy_price": 0.0,
    "spread": 0.0,
    "last_updated": "-",
    "data_status": "WAITING",
    "signal": "WAIT",
    "score": "กำลังสะสมข้อมูล...",
    "regime": "-",
    "blocker": "-",
    "ticks_count": 0,
}

health_state = {
    "last_fetch_ok_ts": 0.0,
    "last_http_status": None,
    "fetch_errors": 0,
    "consecutive_errors": 0,
    "last_error": "",
}

backup_state = {
    "last_local_save": "-",
    "last_remote_backup": "-",
    "last_remote_ok": None,
    "restore_attempted": False,
}

last_alerted_bar_ts = None


def log_msg(tag: str, msg: str):
    ts = datetime.now(TH_TZ).strftime("%H:%M:%S")
    print(f"[{ts}] [{tag}] {msg}", flush=True)


def is_market_closed(now_dt: datetime) -> bool:
    return (now_dt.weekday() in (5, 6)) or (now_dt.strftime("%Y-%m-%d") in MARKET_HOLIDAYS)


def _allow_keep_05_hour() -> bool:
    return GOLDNOW_KEEP_05_HOUR and (SESSION_MODE == "ny17")


def is_ny_spot_closed(now_dt: datetime) -> bool:
    """ปิดตลาด Gold Spot ตามเวลา NY:
    - ศุกร์ 17:00 NY -> อาทิตย์ 17:00 NY (โหมด ny17 + เก็บ 05:00 น.) หรือ 18:00 NY
    - พักรายวัน 17:00-17:59 NY (ข้ามเฉพาะเมื่อไม่ได้เปิดเก็บ 05:00 น. ในโหมด ny17)
    """
    if now_dt.strftime("%Y-%m-%d") in MARKET_HOLIDAYS:
        return True
    ny_dt = now_dt.astimezone(NY_TZ)
    wd, hr = ny_dt.weekday(), ny_dt.hour
    allow_05 = _allow_keep_05_hour()
    open_sun_hour = 17 if allow_05 else 18
    daily_rollover = (not allow_05) and (hr == 17)
    return (
        (wd == 4 and hr >= 17)
        or (wd == 5)
        or (wd == 6 and hr < open_sun_hour)
        or daily_rollover
    )


def is_admin_authorized() -> bool:
    if not BACKUP_ADMIN_KEY:
        return True
    req_key = (
        request.headers.get("X-Backup-Key")
        or request.headers.get("X-Admin-Key")
        or ""
    ).strip()
    if not req_key:
        return False
    return hmac.compare_digest(req_key, BACKUP_ADMIN_KEY)


# ==================== 3. Helper Functions ====================
def f_round(val):
    if val is None:
        return None
    try:
        fv = float(val)
        if not math.isfinite(fv):
            return None
        return float(math.floor(fv / ROUND_STEP + 0.5) * ROUND_STEP)
    except (ValueError, TypeError):
        return None


def safe_float(val, digits=2):
    if val is None:
        return None
    try:
        fv = float(val)
        if not math.isfinite(fv):
            return None
        return round(fv, digits)
    except (ValueError, TypeError):
        return None


def fmt_price(val):
    rv = f_round(val)
    return "-" if rv is None else f"{int(rv):,}"


def fmt_signed_price(val):
    rv = f_round(val)
    if rv is None:
        return "-"
    prefix = "+" if rv > 0 else ""
    return f"{prefix}{int(rv):,}"


def fmt_num(val, digits=2):
    sv = safe_float(val, digits)
    return "-" if sv is None else f"{sv:.{digits}f}"


def fmt_signed_num(val, digits=2):
    sv = safe_float(val, digits)
    if sv is None:
        return "-"
    prefix = "+" if sv > 0 else ""
    return f"{prefix}{sv:.{digits}f}"


def fmt_pct(val):
    sv = safe_float(val, 2)
    if sv is None:
        return "-"
    prefix = "+" if sv > 0 else ""
    return f"{prefix}{sv:.2f}%"


def fmt_trend(trend):
    return "BULL" if trend == 1 else ("BEAR" if trend == -1 else "MIXED")


def parse_price(val):
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(val) else 0.0
    clean_str = str(val).replace(",", "").strip()
    if not clean_str or clean_str.lower() == "null":
        return 0.0
    try:
        v = float(clean_str)
        return v if math.isfinite(v) else 0.0
    except ValueError:
        return 0.0


def send_telegram_alert(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message}
    try:
        resp = _http.post(url, json=payload, timeout=8)
        if resp.status_code != 200:
            log_msg("Telegram", f"HTTP {resp.status_code}")
            return False
        return True
    except Exception as e:
        log_msg("Telegram", f"Error ({type(e).__name__})")
        return False


def rma_series(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(alpha=1.0 / length, adjust=False, min_periods=1).mean()


def compress_ticks_backup(raw_bytes: bytes) -> bytes:
    return gzip.compress(raw_bytes, mtime=0)


# ==================== 4. Technical Analysis Engine (Ported from Pine v3.2) ====================
def _session_shift_hours() -> int:
    # ny17: 17:00 NY + 7h = 00:00 | ny18: 18:00 NY + 6h = 00:00
    return 6 if SESSION_MODE == "ny18" else 7


def _session_naive_to_utc_ts(naive_idx: pd.DatetimeIndex, shift_hours: int) -> np.ndarray:
    ny_naive = naive_idx - pd.Timedelta(hours=shift_hours)
    ny_aware = ny_naive.tz_localize(
        NY_TZ_NAME, nonexistent="shift_forward", ambiguous=False
    )
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    return ((ny_aware.tz_convert("UTC") - epoch) // pd.Timedelta("1s")).to_numpy(dtype="int64")


def build_ohlc_from_ticks(df_ticks: pd.DataFrame, tf_key: str) -> pd.DataFrame:
    rule = TF_CONFIG[tf_key]["rule"]
    tf_sec = TF_CONFIG[tf_key]["sec"]

    if df_ticks.empty:
        return pd.DataFrame()

    df_spot = df_ticks.copy()

    # กรองช่วงราคา GOLD NOW หยุดนิ่ง 02:00-04:59 น. (เวลาไทย) ออกจากทั้งข้อมูลเก่าและใหม่
    th_hours = df_spot.index.tz_convert(TH_TZ).hour
    df_spot = df_spot[~th_hours.isin(GOLDNOW_PAUSE_HOURS_TH)].copy()
    if df_spot.empty:
        return pd.DataFrame()

    epoch = pd.Timestamp("1970-01-01", tz="UTC")

    if SESSION_MODE in ("ny17", "ny18"):
        ny_idx = df_spot.index.tz_convert(NY_TZ_NAME)
        allow_05 = _allow_keep_05_hour()
        open_sun_hour = 17 if allow_05 else 18
        wd = ny_idx.weekday
        hr = ny_idx.hour

        # กรองช่วงปิดตลาด NY (รวมวันเสาร์ ~09:00 น. หากมีข้อมูลเก่าหลุดค้าง)
        ny_closed_mask = ((wd == 4) & (hr >= 17)) | (wd == 5) | ((wd == 6) & (hr < open_sun_hour))
        # กรองชั่วโมง Rollover 17:00-17:59 NY (ตรงกับ 05:00-05:59 น. ฤดูหนาว)
        # เฉพาะกรณีปิด GOLDNOW_KEEP_05_HOUR หรือใช้โหมด ny18 เพื่อกันแท่งเศษ 1 ชม.
        if not allow_05:
            ny_closed_mask = ny_closed_mask | (hr == 17)

        df_spot = df_spot[~ny_closed_mask].copy()
        if df_spot.empty:
            return pd.DataFrame()

        shift_h = _session_shift_hours()
        # แปลง UTC -> America/New_York (จัดการ EST/EDT อัตโนมัติ) แล้วเลื่อนจุดตัดวันมาที่ 00:00
        ny_naive = df_spot.index.tz_convert(NY_TZ_NAME).tz_localize(None)
        df_spot.index = ny_naive + pd.Timedelta(hours=shift_h)
        resample_kwargs = {"label": "left", "closed": "left", "origin": "start_day"}
    else:
        df_spot.index = df_spot.index.tz_convert("UTC")
        resample_kwargs = {"label": "left", "closed": "left"}
        if tf_key in ("1h", "4h"):
            resample_kwargs["origin"] = "epoch"

    resampled = df_spot["price"].resample(rule, **resample_kwargs)
    ohlc = resampled.ohlc()
    ohlc["volume"] = resampled.count()
    ohlc = ohlc.dropna(subset=["open", "high", "low", "close"]).copy()
    if ohlc.empty:
        return ohlc

    # ใช้ราคาจริง HSH 96.50 Sell โดยตรง
    ohlc["open"] = ohlc["open"].astype(float)
    ohlc["high"] = ohlc["high"].astype(float)
    ohlc["low"] = ohlc["low"].astype(float)
    ohlc["close"] = ohlc["close"].astype(float)
    ohlc["volume"] = ohlc["volume"].astype(float).clip(lower=1.0)

    if SESSION_MODE in ("ny17", "ny18"):
        shift_h = _session_shift_hours()
        session_idx = ohlc.index
        ohlc["session_dt"] = session_idx
        open_ts = _session_naive_to_utc_ts(session_idx, shift_h)
        close_ts = _session_naive_to_utc_ts(session_idx + pd.Timedelta(seconds=tf_sec), shift_h)

        # คืน index เป็น UTC จริง เพื่อให้ source_time และ timestamp อ้างอิงเวลาจริง
        ohlc.index = pd.to_datetime(open_ts, unit="s", utc=True)
        ohlc["open_ts"] = open_ts
        ohlc["close_ts"] = close_ts
    else:
        ohlc["session_dt"] = ohlc.index.tz_localize(None)
        ohlc["open_ts"] = ((ohlc.index.tz_convert("UTC") - epoch) // pd.Timedelta("1s")).astype("int64")
        ohlc["close_ts"] = ohlc["open_ts"] + tf_sec

    return ohlc


def compute_local_indicators(df: pd.DataFrame, tf_key: str) -> pd.DataFrame:
    if df.empty:
        return df

    df = df.copy()
    c = df["close"]
    h = df["high"]
    l = df["low"]

    # EMA 21 / 50 / 200 (ใช้ span จริง ไม่บีบให้เท่ากับจำนวนแท่ง)
    df["ema21"] = c.ewm(span=EMA_FAST_LEN, adjust=False).mean()
    df["ema50"] = c.ewm(span=EMA_SLOW_LEN, adjust=False).mean()
    df["ema200"] = c.ewm(span=EMA_MACRO_LEN, adjust=False).mean()

    df["local_trend"] = np.where(
        (c > df["ema21"]) & (df["ema21"] > df["ema50"]),
        1,
        np.where((c < df["ema21"]) & (df["ema21"] < df["ema50"]), -1, 0),
    )

    # RSI 14 (Wilder RMA)
    delta = c.diff()
    gain = delta.clip(lower=0.0).fillna(0.0)
    loss = (-delta.clip(upper=0.0)).fillna(0.0)
    avg_gain = rma_series(gain, RSI_LEN)
    avg_loss = rma_series(loss, RSI_LEN)
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    rsi = rsi.where(avg_loss != 0.0, np.where(avg_gain == 0.0, 50.0, 100.0))
    df["rsi"] = rsi.fillna(50.0)

    # MACD (12, 26, 9)
    ema12 = c.ewm(span=12, adjust=False).mean()
    ema26 = c.ewm(span=26, adjust=False).mean()
    df["macd_line"] = ema12 - ema26
    df["macd_signal"] = df["macd_line"].ewm(span=9, adjust=False).mean()
    df["macd_hist"] = df["macd_line"] - df["macd_signal"]

    # True Range, ATR 14, DI 14, ADX 14
    prev_c = c.shift(1).fillna(c)
    tr1 = h - l
    tr2 = (h - prev_c).abs()
    tr3 = (l - prev_c).abs()
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    df["atr"] = rma_series(tr, ATR_LEN)
    df["atr_avg"] = df["atr"].rolling(50, min_periods=1).mean()

    up_move = h.diff().fillna(0.0)
    down_move = (-l.diff()).fillna(0.0)
    plus_dm = pd.Series(np.where((up_move > down_move) & (up_move > 0.0), up_move, 0.0), index=df.index)
    minus_dm = pd.Series(np.where((down_move > up_move) & (down_move > 0.0), down_move, 0.0), index=df.index)

    smoothed_tr = rma_series(tr, DI_LEN)
    df["plus_di"] = np.where(smoothed_tr > 0.0, 100.0 * rma_series(plus_dm, DI_LEN) / smoothed_tr, 0.0)
    df["minus_di"] = np.where(smoothed_tr > 0.0, 100.0 * rma_series(minus_dm, DI_LEN) / smoothed_tr, 0.0)
    di_total = df["plus_di"] + df["minus_di"]
    dx = pd.Series(np.where(di_total > 0.0, 100.0 * np.abs(df["plus_di"] - df["minus_di"]) / di_total, 0.0), index=df.index)
    df["adx"] = rma_series(dx, ADX_SMOOTH)

    # Anchored VWAP (รีเซ็ตตาม session_dt ของรอบตลาด NY ไม่ใช่ UTC)
    anchor = TF_CONFIG[tf_key]["vwap_anchor"]
    s_dt = df["session_dt"] if "session_dt" in df.columns else df.index.to_series()
    if anchor == "D":
        anchor_key = s_dt.dt.strftime("%Y-%m-%d")
    elif anchor == "W":
        iso = s_dt.dt.isocalendar()
        anchor_key = iso["year"].astype(str) + "-W" + iso["week"].astype(str).str.zfill(2)
    else:
        anchor_key = s_dt.dt.strftime("%Y-%m")

    hlc3 = (h + l + c) / 3.0
    pv = hlc3 * df["volume"]
    df["vwap"] = pv.groupby(anchor_key).cumsum() / df["volume"].groupby(anchor_key).cumsum()

    # Recent Range High/Low & Fibonacci 38.2 / 50.0 / 61.8 (ตามทิศทาง High/Low ล่าสุด)
    n = len(df)
    h_arr = h.to_numpy(dtype=float)
    l_arr = l.to_numpy(dtype=float)
    r_high = np.empty(n, dtype=float)
    r_low = np.empty(n, dtype=float)
    f382 = np.empty(n, dtype=float)
    f500 = np.empty(n, dtype=float)
    f618 = np.empty(n, dtype=float)

    for i in range(n):
        start = max(0, i - RANGE_LOOKBACK + 1)
        hw = h_arr[start : i + 1]
        lw = l_arr[start : i + 1]
        rh = float(np.max(hw))
        rl = float(np.min(lw))
        rng = rh - rl
        h_bars_ago = -int(np.argmax(hw[::-1]))
        l_bars_ago = -int(np.argmax(lw[::-1]))
        swing_up = h_bars_ago > l_bars_ago

        r_high[i] = rh
        r_low[i] = rl
        if swing_up:
            f382[i] = rh - rng * 0.382
            f500[i] = rh - rng * 0.500
            f618[i] = rh - rng * 0.618
        else:
            f382[i] = rl + rng * 0.382
            f500[i] = rl + rng * 0.500
            f618[i] = rl + rng * 0.618

    df["range_high"] = r_high
    df["range_low"] = r_low
    df["fib382"] = f382
    df["fib500"] = f500
    df["fib618"] = f618

    # Stop Structure lookback (10 bars)
    df["stop_low"] = l.rolling(STOP_LOOKBACK, min_periods=1).min()
    df["stop_high"] = h.rolling(STOP_LOOKBACK, min_periods=1).max()

    df["mtf_trend"] = df["local_trend"].astype(int)
    return df


def attach_mtf_and_prev_day(df_target: pd.DataFrame, dfs_all: dict) -> pd.DataFrame:
    """ผูกค่า confirmed H1/H4/D1 และ Previous Day High/Low แบบไม่เกิด lookahead"""
    if df_target.empty:
        return df_target

    out = df_target.copy().sort_values("open_ts")

    for ctx_tf, col_name in (("1h", "h1_trend"), ("4h", "h4_trend"), ("1d", "d1_trend")):
        ctx = dfs_all[ctx_tf]
        if ctx.empty:
            out[col_name] = 0
            continue
        ref = ctx[["close_ts", "mtf_trend"]].rename(columns={"close_ts": "ctx_close_ts", "mtf_trend": col_name})
        ref = ref.sort_values("ctx_close_ts")
        merged = pd.merge_asof(out[["open_ts"]], ref, left_on="open_ts", right_on="ctx_close_ts", direction="backward")
        out[col_name] = merged[col_name].fillna(0).astype(int).to_numpy()

    d1 = dfs_all["1d"]
    if not d1.empty:
        d_ref = d1[["close_ts", "high", "low", "close"]].rename(
            columns={"close_ts": "d_close_ts", "high": "pdh", "low": "pdl", "close": "pdc"}
        ).sort_values("d_close_ts")
        merged_d = pd.merge_asof(out[["open_ts"]], d_ref, left_on="open_ts", right_on="d_close_ts", direction="backward")
        out["pdh"] = merged_d["pdh"].to_numpy()
        out["pdl"] = merged_d["pdl"].to_numpy()
        out["pdc"] = merged_d["pdc"].to_numpy()
    else:
        out["pdh"] = np.nan
        out["pdl"] = np.nan
        out["pdc"] = np.nan

    return out


def latest_confirmed_trend(df_ctx: pd.DataFrame, now_ts: int) -> int:
    if df_ctx.empty:
        return 0
    closed = df_ctx[df_ctx["close_ts"] <= now_ts]
    if not closed.empty:
        return int(closed.iloc[-1]["mtf_trend"])
    return int(df_ctx.iloc[-1]["mtf_trend"])


def evaluate_signals_and_plan(df: pd.DataFrame, now_ts: int, live_sell: float, live_buy: float, data_status: str, tf_key: str, live_mtf: dict):
    if df.empty:
        return [], [], {"tf": tf_key, "label": TF_CONFIG[tf_key]["label"], "bars": 0, "data_status": "NO DATA"}, None

    df = df.tail(LOOKBACK_BARS)
    n = len(df)
    candles = []
    markers = []

    open_ts_arr = df["open_ts"].to_numpy(dtype=np.int64)
    close_ts_arr = df["close_ts"].to_numpy(dtype=np.int64)
    o_arr = df["open"].to_numpy(dtype=float)
    h_arr = df["high"].to_numpy(dtype=float)
    l_arr = df["low"].to_numpy(dtype=float)
    c_arr = df["close"].to_numpy(dtype=float)
    e21_arr = df["ema21"].to_numpy(dtype=float)
    e50_arr = df["ema50"].to_numpy(dtype=float)
    e200_arr = df["ema200"].to_numpy(dtype=float)
    vwap_arr = df["vwap"].to_numpy(dtype=float)
    rsi_arr = df["rsi"].to_numpy(dtype=float)
    macd_arr = df["macd_hist"].to_numpy(dtype=float)
    adx_arr = df["adx"].to_numpy(dtype=float)
    pdi_arr = df["plus_di"].to_numpy(dtype=float)
    mdi_arr = df["minus_di"].to_numpy(dtype=float)
    atr_arr = df["atr"].to_numpy(dtype=float)
    atr_avg_arr = df["atr_avg"].to_numpy(dtype=float)
    local_arr = df["local_trend"].to_numpy(dtype=np.int64)
    h1_arr = df["h1_trend"].to_numpy(dtype=np.int64)
    h4_arr = df["h4_trend"].to_numpy(dtype=np.int64)
    d1_arr = df["d1_trend"].to_numpy(dtype=np.int64)
    stop_low_arr = df["stop_low"].to_numpy(dtype=float)
    stop_high_arr = df["stop_high"].to_numpy(dtype=float)
    pdh_arr = df["pdh"].to_numpy(dtype=float)
    pdl_arr = df["pdl"].to_numpy(dtype=float)
    rh_arr = df["range_high"].to_numpy(dtype=float)
    rl_arr = df["range_low"].to_numpy(dtype=float)
    f382_arr = df["fib382"].to_numpy(dtype=float)
    f500_arr = df["fib500"].to_numpy(dtype=float)
    f618_arr = df["fib618"].to_numpy(dtype=float)

    last_signal_bar = None
    prev_long_setup = False
    prev_short_setup = False
    latest_closed_event = None
    last_eval = None

    for i in range(n):
        open_ts = int(open_ts_arr[i])
        close_ts = int(close_ts_arr[i])
        is_confirmed = close_ts <= now_ts

        c = float(c_arr[i])
        o = float(o_arr[i])
        h = float(h_arr[i])
        l = float(l_arr[i])
        e21 = float(e21_arr[i])
        e50 = float(e50_arr[i])
        e200 = float(e200_arr[i])
        vwap = float(vwap_arr[i])
        rsi = float(rsi_arr[i])
        macd_h = float(macd_arr[i])
        adx = float(adx_arr[i])
        pdi = float(pdi_arr[i])
        mdi = float(mdi_arr[i])
        atr = float(atr_arr[i])
        atr_avg = float(atr_avg_arr[i])
        local_t = int(local_arr[i])
        h1_t = int(h1_arr[i])
        h4_t = int(h4_arr[i])
        d1_t = int(d1_arr[i])

        # แท่งล่าสุดใช้ค่า MTF ปิดแล้วชุดเดียวกันทุก TF เพื่อให้ Dashboard สดสอดคล้องกัน
        if i == n - 1:
            h1_t = live_mtf["h1"]
            h4_t = live_mtf["h4"]
            d1_t = live_mtf["d1"]

        mtf_bull = int(h1_t == 1) + int(h4_t == 1) + int(d1_t == 1)
        mtf_bear = int(h1_t == -1) + int(h4_t == -1) + int(d1_t == -1)
        mtf_bias = 1 if (mtf_bull >= 2 and mtf_bull > mtf_bear) else (-1 if (mtf_bear >= 2 and mtf_bear > mtf_bull) else 0)
        macro_conflict = (h4_t != 0 and d1_t != 0 and h4_t != d1_t)
        swing_aligned_bull = (h1_t == 1 and h4_t == 1)
        swing_aligned_bear = (h1_t == -1 and h4_t == -1)

        long_score = (
            int(c > e21)
            + int(e21 > e50)
            + int(e50 > e200)
            + int(h1_t == 1)
            + int(h4_t == 1)
            + int(d1_t == 1)
            + int(c > vwap)
            + int(rsi > 50.0)
            + int(macd_h > 0.0)
            + int(pdi > mdi and adx >= MIN_ADX)
        )
        short_score = (
            int(c < e21)
            + int(e21 < e50)
            + int(e50 < e200)
            + int(h1_t == -1)
            + int(h4_t == -1)
            + int(d1_t == -1)
            + int(c < vwap)
            + int(rsi < 50.0)
            + int(macd_h < 0.0)
            + int(mdi > pdi and adx >= MIN_ADX)
        )

        long_extreme_ok = (not AVOID_RSI_EXTREME) or (rsi < 75.0)
        short_extreme_ok = (not AVOID_RSI_EXTREME) or (rsi > 25.0)
        bar_ready = (not CONFIRM_ON_CLOSE) or is_confirmed

        macro_long_ok = (h4_t == 1 and d1_t != -1 and not macro_conflict)
        macro_short_ok = (h4_t == -1 and d1_t != 1 and not macro_conflict)

        long_trend_setup = bar_ready and long_score >= MIN_SETUP_SCORE and local_t == 1 and macro_long_ok and adx >= MIN_ADX and long_extreme_ok
        short_trend_setup = bar_ready and short_score >= MIN_SETUP_SCORE and local_t == -1 and macro_short_ok and adx >= MIN_ADX and short_extreme_ok

        swing_long_setup = (
            ALLOW_SWING_SETUP
            and not long_trend_setup
            and bar_ready
            and swing_aligned_bull
            and local_t == 1
            and c > vwap
            and long_score >= MIN_SWING_SCORE
            and adx >= MIN_ADX
            and long_extreme_ok
        )
        swing_short_setup = (
            ALLOW_SWING_SETUP
            and not short_trend_setup
            and bar_ready
            and swing_aligned_bear
            and local_t == -1
            and c < vwap
            and short_score >= MIN_SWING_SCORE
            and adx >= MIN_ADX
            and short_extreme_ok
        )

        long_setup = long_trend_setup or swing_long_setup
        short_setup = short_trend_setup or swing_short_setup
        valid_setup = long_setup or short_setup

        cooldown_ok = (last_signal_bar is None) or (i - last_signal_bar > COOLDOWN_BARS)
        long_trend_event = long_trend_setup and (not prev_long_setup) and cooldown_ok
        swing_long_event = swing_long_setup and (not prev_long_setup) and cooldown_ok
        short_trend_event = short_trend_setup and (not prev_short_setup) and cooldown_ok
        swing_short_event = swing_short_setup and (not prev_short_setup) and cooldown_ok

        long_event = long_trend_event or swing_long_event
        short_event = short_trend_event or swing_short_event
        if long_event or short_event:
            last_signal_bar = i

        prev_long_setup = long_setup
        prev_short_setup = short_setup

        plan_dir = 1 if long_score > short_score else (-1 if short_score > long_score else mtf_bias)
        plan_entry = c
        long_sl = min(float(stop_low_arr[i]) - atr * STRUCTURE_BUFFER_ATR, plan_entry - atr * STOP_ATR_MULT)
        short_sl = max(float(stop_high_arr[i]) + atr * STRUCTURE_BUFFER_ATR, plan_entry + atr * STOP_ATR_MULT)
        plan_sl = long_sl if plan_dir == 1 else (short_sl if plan_dir == -1 else None)
        plan_risk = abs(plan_entry - plan_sl) if plan_sl is not None else None
        plan_tp1 = (plan_entry + plan_dir * plan_risk * TP1_RR) if (plan_dir != 0 and plan_risk is not None) else None
        plan_tp2 = (plan_entry + plan_dir * plan_risk * TP2_RR) if (plan_dir != 0 and plan_risk is not None) else None

        signal_tag = None
        if long_trend_event:
            signal_tag = "BUY"
            markers.append({"time": open_ts, "position": "belowBar", "color": "#1ebe73", "shape": "arrowUp", "text": "BUY"})
        elif swing_long_event:
            signal_tag = "SWING BUY"
            markers.append({"time": open_ts, "position": "belowBar", "color": "#0faac3", "shape": "arrowUp", "text": "SWING BUY"})
        elif short_trend_event:
            signal_tag = "SELL"
            markers.append({"time": open_ts, "position": "aboveBar", "color": "#e6414b", "shape": "arrowDown", "text": "SELL"})
        elif swing_short_event:
            signal_tag = "SWING SELL"
            markers.append({"time": open_ts, "position": "aboveBar", "color": "#f58223", "shape": "arrowDown", "text": "SWING SELL"})

        if is_confirmed and signal_tag is not None:
            latest_closed_event = {
                "bar_open_ts": open_ts,
                "bar_close_ts": close_ts,
                "tag": "BUY (TREND)" if signal_tag == "BUY" else ("SELL (TREND)" if signal_tag == "SELL" else signal_tag),
                "price": f_round(c),
                "sl": f_round(plan_sl),
                "tp1": f_round(plan_tp1),
                "tp2": f_round(plan_tp2),
                "score": long_score if long_event else short_score,
                "rsi": safe_float(rsi, 1),
            }

        pdh = None if not math.isfinite(pdh_arr[i]) else f_round(pdh_arr[i])
        pdl = None if not math.isfinite(pdl_arr[i]) else f_round(pdl_arr[i])

        candles.append({
            "time": open_ts,
            "open": f_round(o),
            "high": f_round(h),
            "low": f_round(l),
            "close": f_round(c),
            "ema21": f_round(e21),
            "ema50": f_round(e50),
            "ema200": f_round(e200),
            "vwap": f_round(vwap),
            "pdh": pdh,
            "pdl": pdl,
            "range_high": f_round(rh_arr[i]),
            "range_low": f_round(rl_arr[i]),
            "fib382": f_round(f382_arr[i]),
            "fib500": f_round(f500_arr[i]),
            "fib618": f_round(f618_arr[i]),
            "rsi": safe_float(rsi, 2),
            "macd_hist": safe_float(macd_h, 2),
            "adx": safe_float(adx, 2),
            "plus_di": safe_float(pdi, 2),
            "minus_di": safe_float(mdi, 2),
            "atr": f_round(atr),
            "plan_entry": f_round(plan_entry) if valid_setup else None,
            "plan_sl": f_round(plan_sl) if valid_setup else None,
            "plan_tp1": f_round(plan_tp1) if valid_setup else None,
            "plan_tp2": f_round(plan_tp2) if valid_setup else None,
            "valid_setup": bool(valid_setup),
            "signal_event": signal_tag,
        })

        if i == n - 1:
            if n >= 2:
                prev_close = float(c_arr[n - 2])
                change_baht = c - prev_close
                change_pct = (change_baht / prev_close * 100.0) if prev_close != 0 else 0.0
            else:
                change_baht = None
                change_pct = None

            vol_text = "-" if (not math.isfinite(atr_avg) or atr_avg == 0) else (
                "HIGH" if atr > atr_avg * 1.20 else ("LOW" if atr < atr_avg * 0.80 else "NORMAL")
            )

            if local_t == 1 and mtf_bias == 1 and not macro_conflict:
                regime_text = "BULL TREND"
            elif local_t == -1 and mtf_bias == -1 and not macro_conflict:
                regime_text = "BEAR TREND"
            elif ALLOW_SWING_SETUP and (swing_aligned_bull or swing_aligned_bear):
                regime_text = "H1/H4 SWING"
            elif macro_conflict:
                regime_text = "H4/D1 CONFLICT"
            elif adx < MIN_ADX:
                regime_text = "WEAK / RANGE"
            else:
                regime_text = "MIXED / TRANSITION"

            setup_text = (
                "BUY SETUP" if long_trend_setup else
                "SWING BUY" if swing_long_setup else
                "SELL SETUP" if short_trend_setup else
                "SWING SELL" if swing_short_setup else
                "WAIT"
            )

            req_score = MIN_SWING_SCORE if (ALLOW_SWING_SETUP and macro_conflict) else MIN_SETUP_SCORE
            if (not ALLOW_SWING_SETUP) and macro_conflict:
                blocker = "H4 / D1 CONFLICT"
            elif adx < MIN_ADX:
                blocker = f"ADX BELOW {MIN_ADX:.1f}"
            elif (plan_dir == 1 and not macro_long_ok and not (ALLOW_SWING_SETUP and swing_aligned_bull)) or (
                plan_dir == -1 and not macro_short_ok and not (ALLOW_SWING_SETUP and swing_aligned_bear)
            ):
                blocker = "WAIT H1 + H4 ALIGN" if ALLOW_SWING_SETUP else "WAIT H4 / D1"
            elif max(long_score, short_score) < req_score:
                blocker = f"SCORE BELOW {req_score}/10"
            elif (plan_dir == 1 and not long_extreme_ok) or (plan_dir == -1 and not short_extreme_ok):
                blocker = "RSI EXTREME"
            elif CONFIRM_ON_CLOSE and not is_confirmed:
                blocker = "WAIT BAR CLOSE"
            elif local_t == 0:
                blocker = "LOCAL TREND MIXED"
            else:
                blocker = "WAIT NEW TRIGGER"

            next_action = (
                "BUY (TREND) + RISK PLAN" if long_trend_setup else
                "SWING BUY (TIGHT TP)" if swing_long_setup else
                "SELL (TREND) + RISK PLAN" if short_trend_setup else
                "SWING SELL (TIGHT TP)" if swing_short_setup else
                "WAIT FOR BUY CONFIRM" if plan_dir == 1 else
                "WAIT FOR SELL CONFIRM" if plan_dir == -1 else
                "NO TRADE / WAIT"
            )

            spread = max(0.0, live_sell - live_buy) if (live_sell > 0 and live_buy > 0) else 0.0
            last_eval = {
                "tf": tf_key,
                "label": TF_CONFIG[tf_key]["label"],
                "vwap_anchor": TF_CONFIG[tf_key]["vwap_anchor"],
                "bars": n,
                "ema200_ready": n >= EMA_MACRO_LEN,
                "range_bars": min(n, RANGE_LOOKBACK),
                "sell_price": fmt_price(live_sell if live_sell > 0 else c),
                "buyback_price": fmt_price(live_buy),
                "spread": fmt_price(spread),
                "change_baht": fmt_signed_price(change_baht),
                "change_pct": fmt_pct(change_pct),
                "change_sign": 1 if (change_baht is not None and change_baht >= 0) else (-1 if change_baht is not None else 0),
                "source_time": df.index[-1].tz_convert(TH_TZ).strftime("%d/%m %H:%M"),
                "data_status": data_status,
                "bar_oh": f"{fmt_price(o)} / {fmt_price(h)}",
                "bar_lc": f"{fmt_price(l)} / {fmt_price(c)}",
                "h1_trend": fmt_trend(h1_t),
                "h4_trend": fmt_trend(h4_t),
                "d1_trend": fmt_trend(d1_t),
                "mtf_bs": f"{mtf_bull} / {mtf_bear}",
                "mtf_bias": fmt_trend(mtf_bias),
                "local_trend": fmt_trend(local_t),
                "regime": regime_text,
                "ema21": fmt_price(e21),
                "ema50": fmt_price(e50),
                "ema200": fmt_price(e200),
                "vwap": fmt_price(vwap),
                "rsi": fmt_num(rsi, 2),
                "rsi_val": safe_float(rsi, 2),
                "macd_hist": fmt_signed_num(macd_h, 2),
                "macd_val": safe_float(macd_h, 2),
                "adx": fmt_num(adx, 2),
                "adx_val": safe_float(adx, 2),
                "di_pair": f"{fmt_num(pdi, 2)} / {fmt_num(mdi, 2)}",
                "di_bull": bool(pdi > mdi),
                "atr": fmt_price(atr),
                "volatility": vol_text,
                "prev_d_high": fmt_price(pdh),
                "prev_d_low": fmt_price(pdl),
                "range_high": fmt_price(rh_arr[i]),
                "range_low": fmt_price(rl_arr[i]),
                "fib_382_50": f"{fmt_price(f382_arr[i])} / {fmt_price(f500_arr[i])}",
                "fib_618": fmt_price(f618_arr[i]),
                "long_score": long_score,
                "short_score": short_score,
                "setup": setup_text,
                "valid_setup": bool(valid_setup),
                "next_or_blocker": next_action if valid_setup else blocker,
                "confirm_mode": "BAR CLOSE" if CONFIRM_ON_CLOSE else "INTRABAR",
                "bar_confirmed": bool(is_confirmed),
                "plan_dir": "LONG" if plan_dir == 1 else ("SHORT" if plan_dir == -1 else "NONE"),
                "plan_entry": fmt_price(plan_entry),
                "plan_sl": fmt_price(plan_sl),
                "plan_tp1": fmt_price(plan_tp1),
                "plan_tp2": fmt_price(plan_tp2),
                "tp1_rr": f"{TP1_RR:.1f}R",
                "tp2_rr": f"{TP2_RR:.1f}R",
                "raw_signal": (
                    "BUY" if long_trend_setup else
                    "SWING BUY" if swing_long_setup else
                    "SELL" if short_trend_setup else
                    "SWING SELL" if swing_short_setup else
                    "WAIT"
                ),
            }

    return candles, markers, last_eval, latest_closed_event


def rebuild_all_timeframes(now_ts: int, live_sell: float, live_buy: float, data_status: str, force: bool = False):
    global ohlc_candles, chart_markers, dashboard_data, latest_price_data, analysis_rev, last_rebuild_sig

    with state_lock:
        if not raw_ticks:
            return None
        sig = (ticks_version, round(live_sell, 2), round(live_buy, 2), data_status, now_ts // 3600)
        if (not force) and sig == last_rebuild_sig:
            return None
        ticks_copy = list(raw_ticks)

    df_ticks = pd.DataFrame(ticks_copy)
    df_ticks["dt"] = pd.to_datetime(df_ticks["time"], unit="s", utc=True)
    df_ticks = df_ticks.sort_values("dt").set_index("dt")

    dfs_base = {}
    for tf_key in ("1h", "4h", "1d"):
        raw_df = build_ohlc_from_ticks(df_ticks, tf_key)
        dfs_base[tf_key] = compute_local_indicators(raw_df, tf_key)

    live_mtf = {
        "h1": latest_confirmed_trend(dfs_base["1h"], now_ts),
        "h4": latest_confirmed_trend(dfs_base["4h"], now_ts),
        "d1": latest_confirmed_trend(dfs_base["1d"], now_ts),
    }

    new_candles, new_markers, new_dash = {}, {}, {}
    h1_closed_event = None

    for tf_key in ("1h", "4h", "1d"):
        enriched = attach_mtf_and_prev_day(dfs_base[tf_key], dfs_base)
        candles, markers, dash, closed_ev = evaluate_signals_and_plan(
            enriched, now_ts, live_sell, live_buy, data_status, tf_key, live_mtf
        )
        new_candles[tf_key] = candles
        new_markers[tf_key] = markers
        new_dash[tf_key] = dash
        if tf_key == "1h":
            h1_closed_event = closed_ev

    d1h = new_dash.get("1h", {})
    with state_lock:
        ohlc_candles = new_candles
        chart_markers = new_markers
        dashboard_data = new_dash
        last_rebuild_sig = sig
        analysis_rev += 1
        latest_price_data["signal"] = d1h.get("raw_signal", "WAIT")
        latest_price_data["score"] = (
            f"1H: {fmt_trend(live_mtf['h1'])} | 4H: {fmt_trend(live_mtf['h4'])} | 1D: {fmt_trend(live_mtf['d1'])} "
            f"(L:{d1h.get('long_score', 0)}/10 S:{d1h.get('short_score', 0)}/10)"
        )
        latest_price_data["regime"] = d1h.get("regime", "-")
        latest_price_data["blocker"] = d1h.get("next_or_blocker", "-")
        latest_price_data["ticks_count"] = len(ticks_copy)

    return h1_closed_event


# ==================== 5. Storage & Backup System (Render Reset Protection) ====================
def save_ticks_local():
    with state_lock:
        ticks_copy = list(raw_ticks)
    abs_path = os.path.abspath(TICKS_FILE)
    tmp_file = f"{abs_path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(ticks_copy, f, separators=(",", ":"))
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_file, abs_path)
        with state_lock:
            backup_state["last_local_save"] = datetime.now(TH_TZ).strftime("%d/%m %H:%M:%S")
    finally:
        if os.path.exists(tmp_file):
            try:
                os.remove(tmp_file)
            except OSError:
                pass


def safe_remote_backup(force=False, interval_minutes=BACKUP_INTERVAL_MIN):
    acquired = backup_lock.acquire(blocking=force, timeout=20 if force else -1)
    if not acquired:
        return False
    try:
        if not os.path.exists(TICKS_FILE) or os.path.getsize(TICKS_FILE) == 0:
            with state_lock:
                has_ticks = len(raw_ticks) > 0
            if has_ticks:
                save_ticks_local()
            else:
                return False

        ok = bool(backup_file(
            TICKS_FILE,
            force=force,
            interval_minutes=interval_minutes,
            remote_name=REMOTE_TICKS_NAME,
            sanitizer=compress_ticks_backup,
        ))
        with state_lock:
            if ok:
                backup_state["last_remote_backup"] = datetime.now(TH_TZ).strftime("%d/%m %H:%M:%S")
                backup_state["last_remote_ok"] = True
            elif force:
                backup_state["last_remote_ok"] = False
        return ok
    except Exception as e:
        log_msg("Backup", f"Error ({type(e).__name__})")
        with state_lock:
            backup_state["last_remote_ok"] = False
        return False
    finally:
        backup_lock.release()


def validate_ticks_list(data):
    cleaned = {}
    if not isinstance(data, list):
        return []
    for item in data:
        if not isinstance(item, dict):
            continue
        try:
            ti = int(item.get("time"))
            pf = float(item.get("price"))
            if ti > 1_000_000_000 and pf > 0 and math.isfinite(pf):
                cleaned[ti] = pf
        except (ValueError, TypeError):
            continue
    return [{"time": k, "price": cleaned[k]} for k in sorted(cleaned.keys())]


def compact_tick_history(ticks, now_ts: int):
    """Keep recent ticks and represent older history as four points per hourly OHLC bar."""
    detail_cutoff = (now_ts // 3600 - TICK_DETAIL_HOURS) * 3600
    retention_cutoff = ((now_ts - TICK_RETENTION_DAYS * 86400) // 3600) * 3600
    hourly = {}
    recent = []

    for tick in ticks:
        tick_ts = int(tick["time"])
        if tick_ts < retention_cutoff:
            continue
        if tick_ts >= detail_cutoff:
            recent.append(tick)
            continue
        hour_ts = (tick_ts // 3600) * 3600
        hourly.setdefault(hour_ts, []).append(tick)

    compacted = []
    for hour_ts, hour_ticks in hourly.items():
        hour_ticks.sort(key=lambda tick: tick["time"])
        prices = [float(tick["price"]) for tick in hour_ticks]
        for offset, price in enumerate((prices[0], max(prices), min(prices), prices[-1])):
            compacted.append({"time": hour_ts + offset, "price": price})

    compacted.extend(recent)
    compacted.sort(key=lambda tick: tick["time"])
    return compacted[-MAX_TICKS:]


def compact_ticks_in_memory(now_ts: int) -> bool:
    global raw_ticks, ticks_version
    with state_lock:
        compacted = compact_tick_history(raw_ticks, now_ts)
        if compacted == raw_ticks:
            return False
        raw_ticks = compacted
        ticks_version += 1
        return True


def decode_ticks_bytes(raw_bytes: bytes):
    if raw_bytes.startswith(b"\x1f\x8b"):
        raw_bytes = gzip.decompress(raw_bytes)
    return json.loads(raw_bytes.decode("utf-8"))


def is_valid_ticks_bytes(raw_bytes: bytes) -> bool:
    """ป้องกัน backup_manager เขียนทับไฟล์โลคัลหากไฟล์จาก GitHub เสียหรือว่าง"""
    try:
        data = decode_ticks_bytes(raw_bytes)
        valid = validate_ticks_list(data)
        return len(valid) > 0
    except Exception:
        return False


def load_ticks_from_disk():
    global raw_ticks, ticks_version
    if not os.path.exists(TICKS_FILE) or os.path.getsize(TICKS_FILE) == 0:
        return False
    try:
        with open(TICKS_FILE, "rb") as f:
            raw_bytes = f.read()
        was_compressed = raw_bytes.startswith(b"\x1f\x8b")
        loaded = decode_ticks_bytes(raw_bytes)
        valid = validate_ticks_list(loaded)
        if valid:
            with state_lock:
                raw_ticks = valid[-MAX_TICKS:]
                ticks_version += 1
            if was_compressed:
                save_ticks_local()
            return True
    except Exception as e:
        log_msg("Storage", f"Corrupt/unreadable {TICKS_FILE} ({type(e).__name__})")
    return False


def init_storage():
    global last_alerted_bar_ts
    if not load_ticks_from_disk():
        with state_lock:
            backup_state["restore_attempted"] = True
        try:
            restored = restore_file(
                TICKS_FILE,
                validator=is_valid_ticks_bytes,
                remote_name=REMOTE_TICKS_NAME,
            )
            if not restored:
                restore_file(TICKS_FILE, validator=is_valid_ticks_bytes, remote_name="gold_ticks.json")
        except Exception as e:
            log_msg("Storage", f"Restore error ({type(e).__name__})")
        load_ticks_from_disk()

    now_ts = int(datetime.now(TH_TZ).timestamp())
    if compact_ticks_in_memory(now_ts):
        save_ticks_local()

    with state_lock:
        tick_count = len(raw_ticks)
        last_price = raw_ticks[-1]["price"] if tick_count else 0.0
        latest_price_data["ticks_count"] = tick_count

    if tick_count > 0:
        h1_ev = rebuild_all_timeframes(now_ts, last_price, 0.0, "RESTORED", force=True)
        if h1_ev is not None:
            last_alerted_bar_ts = h1_ev["bar_open_ts"]
        log_msg("Storage", f"Loaded {tick_count:,} ticks from {TICKS_FILE}")


def flush_backup_on_shutdown():
    global shutdown_backed_up
    if not is_bg_owner or shutdown_backed_up:
        return
    shutdown_backed_up = True
    shutdown_event.set()
    try:
        with state_lock:
            has_ticks = len(raw_ticks) > 0
        if has_ticks:
            log_msg("Shutdown", "Saving ticks & forcing remote backup...")
            save_ticks_local()
            safe_remote_backup(force=True)
        flush_config_backup()
        flush_portfolio_backup()
    except Exception as e:
        log_msg("Shutdown", f"Backup error ({type(e).__name__})")


def _acquire_worker_lock() -> bool:
    """กัน worker ซ้อนกรณีมีการรัน Gunicorn มากกว่า 1 process โดยไม่ได้ตั้งใจ"""
    global _worker_lock_fp
    if fcntl is None:
        return True
    try:
        fp = open(WORKER_LOCK_FILE, "w", encoding="utf-8")
        fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fp.write(str(os.getpid()))
        fp.flush()
        _worker_lock_fp = fp
        return True
    except (BlockingIOError, OSError):
        log_msg("Worker", "Another process already owns the background worker lock")
        return False


def get_backup_summary():
    with state_lock:
        n = len(raw_ticks)
        first_ts = raw_ticks[0]["time"] if n else None
        last_ts = raw_ticks[-1]["time"] if n else None
        bars_1h = len(ohlc_candles["1h"])
        bars_4h = len(ohlc_candles["4h"])
        bars_1d = len(ohlc_candles["1d"])
        last_local = backup_state["last_local_save"]
        last_remote = backup_state["last_remote_backup"]
        last_ok = backup_state["last_remote_ok"]

    days_covered = round((last_ts - first_ts) / 86400.0, 1) if (first_ts and last_ts and last_ts >= first_ts) else 0.0
    file_kb = 0.0
    if os.path.exists(TICKS_FILE):
        with open(TICKS_FILE, "rb") as f:
            local_bytes = f.read()
        compressed_bytes = local_bytes if local_bytes.startswith(b"\x1f\x8b") else gzip.compress(local_bytes)
        file_kb = round(len(compressed_bytes) / 1024.0, 1)
    return {
        "ticks_count": n,
        "days_covered": days_covered,
        "file_kb": file_kb,
        "bars": {"1h": bars_1h, "4h": bars_4h, "1d": bars_1d},
        "last_local_save": last_local,
        "last_remote_backup": last_remote,
        "last_remote_ok": last_ok,
        "backup_interval_min": BACKUP_INTERVAL_MIN,
        "retention_days": TICK_RETENTION_DAYS,
    }


# ==================== 6. Background Fetch Worker ====================
def fetch_hsh_api():
    global raw_ticks, ticks_version, last_alerted_bar_ts
    last_local_save = 0.0
    last_rebuild_ts = 0.0
    last_compact_hour = int(time.time() // 3600)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}

    while not shutdown_event.is_set():
        sleep_sec = float(FETCH_INTERVAL)
        try:
            res = _http.get(HSH_API_URL, headers=headers, timeout=6)
            with state_lock:
                health_state["last_http_status"] = res.status_code

            if res.status_code == 200:
                data = res.json()
                item = data[0] if isinstance(data, list) and len(data) > 0 else (data if isinstance(data, dict) else {})

                sell_raw = item.get("Sell965") or item.get("Sell") or item.get("sell") or item.get("sellPrice") or 0
                buy_raw = item.get("Buy965") or item.get("Buy") or item.get("buy") or item.get("buyPrice") or 0

                sell_price = parse_price(sell_raw)
                buy_price = parse_price(buy_raw)

                now = datetime.now(TH_TZ)
                now_ts = int(now.timestamp())
                closed_mkt = is_market_closed(now)
                data_status = "HOLIDAY/WEEKEND" if closed_mkt else "LIVE / UPDATING"

                if sell_price > 0:
                    with state_lock:
                        health_state["last_fetch_ok_ts"] = time.time()
                        health_state["consecutive_errors"] = 0
                        health_state["last_error"] = ""

                    # ส่งราคาไปให้ gold_monitor.py ในลูปเดียวกันเสมอ
                    update_gold_price(sell_price, buy_price, is_weekend=closed_mkt)

                    spread = max(0.0, sell_price - buy_price) if buy_price > 0 else 0.0
                    with state_lock:
                        latest_price_data["sell_price"] = sell_price
                        latest_price_data["buy_price"] = buy_price
                        latest_price_data["spread"] = spread
                        latest_price_data["last_updated"] = now.strftime("%H:%M:%S")
                        latest_price_data["data_status"] = data_status

                    goldnow_paused = now.hour in GOLDNOW_PAUSE_HOURS_TH
                    record_closed = (
                        goldnow_paused
                        or (is_ny_spot_closed(now) if SESSION_MODE in ("ny17", "ny18") else closed_mkt)
                    )
                    appended = False
                    with state_lock:
                        if (not record_closed) or len(raw_ticks) == 0:
                            should_append = (
                                len(raw_ticks) == 0
                                or sell_price != raw_ticks[-1]["price"]
                                or (now_ts - raw_ticks[-1]["time"] >= UNCHANGED_TICK_INTERVAL)
                            )
                            if should_append:
                                raw_ticks.append({"time": now_ts, "price": sell_price})
                                cutoff = ((now_ts - TICK_RETENTION_DAYS * 86400) // 3600) * 3600
                                if raw_ticks[0]["time"] < cutoff:
                                    raw_ticks = [t for t in raw_ticks if t["time"] >= cutoff]
                                if len(raw_ticks) > MAX_TICKS:
                                    raw_ticks = raw_ticks[-MAX_TICKS:]
                                ticks_version += 1
                                appended = True
                        tick_count = len(raw_ticks)

                    compact_hour = now_ts // 3600
                    if compact_hour != last_compact_hour:
                        if compact_ticks_in_memory(now_ts):
                            appended = True
                            with state_lock:
                                tick_count = len(raw_ticks)
                        last_compact_hour = compact_hour

                    if tick_count > 0 and (now_ts - last_rebuild_ts >= REBUILD_MIN_INTERVAL):
                        h1_ev = rebuild_all_timeframes(now_ts, sell_price, buy_price, data_status)
                        last_rebuild_ts = now_ts

                        if h1_ev is not None:
                            if last_alerted_bar_ts is None:
                                last_alerted_bar_ts = h1_ev["bar_open_ts"]
                            elif h1_ev["bar_open_ts"] > last_alerted_bar_ts:
                                last_alerted_bar_ts = h1_ev["bar_open_ts"]
                                msg = (
                                    f"🔔 [TH GOLD v3.2] {h1_ev['tag']} (1H Confirmed)\n"
                                    f"ราคาขายออก HSH: {fmt_price(h1_ev['price'])} บาท\n"
                                    f"SL: {fmt_price(h1_ev['sl'])} | TP1: {fmt_price(h1_ev['tp1'])} | TP2: {fmt_price(h1_ev['tp2'])}\n"
                                    f"Score: {h1_ev['score']}/10 | RSI 1H: {h1_ev['rsi']}\n"
                                    f"เวลา: {now.strftime('%d/%m %H:%M:%S')}"
                                )
                                threading.Thread(target=send_telegram_alert, args=(msg,), daemon=True).start()

                    if appended and (now_ts - last_local_save >= 60):
                        save_ticks_local()
                        last_local_save = now_ts
                        threading.Thread(
                            target=safe_remote_backup,
                            kwargs={"force": False, "interval_minutes": BACKUP_INTERVAL_MIN},
                            daemon=True,
                        ).start()
            elif res.status_code == 429:
                retry_after = res.headers.get("Retry-After", "15")
                try:
                    sleep_sec = max(float(FETCH_INTERVAL), min(60.0, float(retry_after)))
                except ValueError:
                    sleep_sec = 15.0
                with state_lock:
                    health_state["fetch_errors"] += 1
                    health_state["consecutive_errors"] += 1
                    health_state["last_error"] = "HTTP 429"
                log_msg("HSH", f"Rate limited (HTTP 429), backoff {sleep_sec:.0f}s")
            else:
                with state_lock:
                    health_state["fetch_errors"] += 1
                    health_state["consecutive_errors"] += 1
                    health_state["last_error"] = f"HTTP {res.status_code}"
                    consec = health_state["consecutive_errors"]
                sleep_sec = min(30.0, max(float(FETCH_INTERVAL), 5.0 * consec))
        except Exception as e:
            with state_lock:
                health_state["fetch_errors"] += 1
                health_state["consecutive_errors"] += 1
                health_state["last_error"] = type(e).__name__
                consec = health_state["consecutive_errors"]
            sleep_sec = min(30.0, max(float(FETCH_INTERVAL), 3.0 * consec))
            log_msg("HSH", f"Fetch error ({type(e).__name__})")

        shutdown_event.wait(sleep_sec)


def _get_live_for_port():
    with state_lock:
        return dict(latest_price_data)


def _get_analysis_for_port():
    with state_lock:
        return dict(dashboard_data.get("1h") or {})


def boot_services():
    global worker_started, is_bg_owner
    if worker_started:
        return
    worker_started = True
    init_storage()
    start_monitor_worker(auto_fetch=False)
    init_portfolio(live_provider=_get_live_for_port, analysis_provider=_get_analysis_for_port)

    if _acquire_worker_lock():
        is_bg_owner = True
        atexit.register(flush_backup_on_shutdown)
        threading.Thread(target=fetch_hsh_api, daemon=True, name="hsh-fetcher").start()
        log_msg(
            "Boot",
            f"Services started (v{APP_VERSION}, session={SESSION_MODE}, keep05={'ON' if _allow_keep_05_hour() else 'OFF'}, auth={'ON' if BACKUP_ADMIN_KEY else 'OFF'})",
        )
    else:
        is_bg_owner = False
        log_msg("Boot", "Running in read-only web worker mode (lock held by another process)")


if os.environ.get("SKIP_AUTO_BOOT") != "1":
    boot_services()


# ==================== 7. Inline Web UI (Chart UI Preserved + PWA Ready) ====================

INDEX_HTML = """<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0">
  <meta name="theme-color" content="#0f172a">
  <meta name="mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
  <meta name="apple-mobile-web-app-title" content="TH Gold 96.5">
  <meta name="msapplication-TileColor" content="#0f172a">
  <link rel="manifest" href="/manifest.json">
  <link rel="icon" href="/icons/icon-192.png" type="image/png">
  <link rel="apple-touch-icon" href="/icons/apple-touch-icon.png">
  <title>Thai Gold 96.5% Analyst v3.2 (HSH Direct)</title>
  <script src="https://unpkg.com/lightweight-charts@4.2.1/dist/lightweight-charts.standalone.production.js" onerror="this.onerror=null;var s=document.createElement('script');s.src='https://cdn.jsdelivr.net/npm/lightweight-charts@4.2.1/dist/lightweight-charts.standalone.production.js';s.onload=function(){if(window.onChartLibLoaded)window.onChartLibLoaded();};document.head.appendChild(s);"></script>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background: #0f172a; color: #f1f5f9; padding: 12px; min-height: 100vh; }
    .wrap { max-width: 1280px; margin: 0 auto; }
    .topbar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; background: #1e293b; padding: 12px 14px; border-radius: 12px; border: 1px solid #334155; margin-bottom: 10px; }
    .brand { display: flex; flex-direction: column; gap: 2px; }
    .brand h1 { font-size: 16px; color: #facc15; letter-spacing: 0.2px; }
    .brand small { font-size: 11px; color: #94a3b8; }
    .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
    .tf-btn, .nav-btn { background: #0f172a; color: #cbd5e1; border: 1px solid #475569; padding: 6px 12px; border-radius: 8px; font-size: 13px; font-weight: 600; cursor: pointer; text-decoration: none; display: inline-flex; align-items: center; gap: 4px; }
    .tf-btn.active { background: #0284c7; color: #fff; border-color: #38bdf8; }
    .nav-btn.mon { background: rgba(250, 204, 21, 0.14); color: #facc15; border-color: #ca8a04; }
    .nav-btn.port { background: rgba(56, 189, 248, 0.14); color: #38bdf8; border-color: #0284c7; }
    .kpi-strip { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 8px; margin-bottom: 10px; }
    .kpi { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 10px 12px; }
    .kpi-lbl { font-size: 11px; color: #94a3b8; margin-bottom: 3px; }
    .kpi-val { font-size: 18px; font-weight: 700; color: #f8fafc; }
    .kpi-val.sell { color: #38bdf8; }
    .kpi-val.buy { color: #fbbf24; }
    .kpi-val.good { color: #1ed27d; }
    .kpi-val.bad { color: #f54650; }
    .kpi-val.warn { color: #ffaa28; }
    .kpi-val.swing { color: #19c8e1; }
    .main-grid { display: grid; grid-template-columns: 1fr 390px; gap: 10px; }
    @media (max-width: 1024px) { .main-grid { grid-template-columns: 1fr; } }
    .panel { background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 10px; }
    .toggles { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; }
    .tog { font-size: 11px; font-weight: 600; padding: 4px 8px; border-radius: 6px; border: 1px solid #475569; background: #0f172a; color: #94a3b8; cursor: pointer; user-select: none; }
    .tog.on { color: #f8fafc; border-color: #38bdf8; background: rgba(56, 189, 248, 0.16); }
    .legend-bar { font-size: 11px; color: #cbd5e1; margin-bottom: 6px; min-height: 16px; }
    #chart { width: 100%; height: 470px; border-radius: 8px; overflow: hidden; }
    @media (max-width: 640px) { #chart { height: 360px; } }
    .chart-note { font-size: 11px; color: #64748b; margin-top: 6px; }
    .dash-title { background: #b9820a; color: #0f172a; font-weight: 800; font-size: 12px; padding: 7px 10px; border-radius: 8px 8px 0 0; display: flex; justify-content: space-between; }
    table.dash { width: 100%; border-collapse: collapse; font-size: 11px; background: #2b2e37; border: 1px solid #475569; border-radius: 0 0 8px 8px; overflow: hidden; }
    table.dash td { padding: 5px 6px; border: 1px solid #3c4252; vertical-align: middle; }
    td.lbl { color: #9196a3; width: 25%; white-space: nowrap; }
    td.val { color: #ebeef5; font-weight: 600; width: 25%; }
    .c-good { color: #1ed27d !important; }
    .c-bad { color: #f54650 !important; }
    .c-warn { color: #ffaa28 !important; }
    .c-swing { color: #19c8e1 !important; }
    .c-gold { color: #ffd728 !important; }
    .c-ema21 { color: #14bedc !important; }
    .c-ema50 { color: #ff9119 !important; }
    .c-ema200 { color: #cd37e6 !important; }
    .c-vwap { color: #ffd223 !important; }
    .c-orange { color: #fb923c !important; }
    .c-fuch { color: #e879f9 !important; }
    .c-aqua { color: #22d3ee !important; }
    .backup-bar { margin-top: 10px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 10px 12px; font-size: 12px; color: #94a3b8; }
    .backup-bar b { color: #e2e8f0; }
    .toast { position: fixed; bottom: 20px; left: 50%; transform: translateX(-50%); background: #16a34a; color: #fff; padding: 9px 18px; border-radius: 20px; font-size: 13px; opacity: 0; transition: opacity 0.25s; pointer-events: none; z-index: 99; }
    .toast.show { opacity: 1; }
    .nav-btn.install-ready { background: rgba(56, 189, 248, 0.16); color: #38bdf8; border-color: #0284c7; }
    .pwa-modal { display: none; position: fixed; inset: 0; background: rgba(2,6,23,0.78); z-index: 150; align-items: center; justify-content: center; padding: 16px; }
    .pwa-modal.open { display: flex; }
    .pwa-modal-card { background: #1e293b; border: 1px solid #475569; border-radius: 14px; max-width: 400px; width: 100%; padding: 18px; color: #e2e8f0; }
    .pwa-modal-card h3 { font-size: 16px; color: #facc15; margin-bottom: 10px; }
    .pwa-modal-card p, .pwa-modal-card li { font-size: 13px; line-height: 1.55; color: #cbd5e1; margin-bottom: 6px; }
    .pwa-modal-card ol { padding-left: 18px; margin-bottom: 12px; }
    .pwa-modal-card button { width: 100%; padding: 10px; border-radius: 8px; border: none; background: #0284c7; color: #fff; font-weight: 700; cursor: pointer; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="topbar">
      <div class="brand">
        <h1>🏆 Thai Gold 96.5% Analyst v3.2</h1>
        <small>ข้อมูลจริงจาก HSH 96.50 API · ตัดรอบ NY (แสดงเวลาไทย UTC+7) · พักแท่ง 02:00–04:59 น.</small>
      </div>
      <div class="controls">
        <button class="tf-btn active" data-tf="1h" onclick="setTF('1h')">1H</button>
        <button class="tf-btn" data-tf="4h" onclick="setTF('4h')">4H</button>
        <button class="tf-btn" data-tf="1d" onclick="setTF('1d')">1D</button>
        <a class="nav-btn port" href="/port">💼 Portfolio</a>
        <a class="nav-btn mon" href="/monitor">🔔 Monitor</a>
        <button class="nav-btn" onclick="triggerBackup()">💾 Backup</button>
        <a class="nav-btn" href="/api/backup">⬇ JSON</a>
        <button class="nav-btn" id="installBtn" onclick="installPWA()">📲 ติดตั้ง</button>
      </div>
    </div>

    <div class="kpi-strip">
      <div class="kpi"><div class="kpi-lbl">HSH ขายออก (เราซื้อ)</div><div class="kpi-val sell" id="kpiSell">-</div></div>
      <div class="kpi"><div class="kpi-lbl">HSH รับซื้อคืน (เราขาย)</div><div class="kpi-val buy" id="kpiBuy">-</div></div>
      <div class="kpi"><div class="kpi-lbl">Spread</div><div class="kpi-val" id="kpiSpread">-</div></div>
      <div class="kpi"><div class="kpi-lbl">แท่งล่าสุด (Change)</div><div class="kpi-val" id="kpiChange">-</div></div>
      <div class="kpi"><div class="kpi-lbl">Regime</div><div class="kpi-val" id="kpiRegime">-</div></div>
      <div class="kpi"><div class="kpi-lbl">Setup (<span id="kpiTF">1H</span>)</div><div class="kpi-val" id="kpiSetup">-</div></div>
    </div>

    <div class="main-grid">
      <div class="panel">
        <div class="toggles">
          <div class="tog on" data-k="ema" onclick="toggleLayer(this)">EMA 21/50/200</div>
          <div class="tog on" data-k="vwap" onclick="toggleLayer(this)">VWAP</div>
          <div class="tog on" data-k="day" onclick="toggleLayer(this)">Prev D H/L</div>
          <div class="tog on" data-k="rng" onclick="toggleLayer(this)">Range H/L</div>
          <div class="tog on" data-k="fib" onclick="toggleLayer(this)">Fib 38.2/50/61.8</div>
          <div class="tog on" data-k="plan" onclick="toggleLayer(this)">Plan E/SL/TP</div>
          <div class="tog on" data-k="sig" onclick="toggleLayer(this)">BUY/SELL Markers</div>
        </div>
        <div class="legend-bar" id="legendBar">กำลังโหลดกราฟ...</div>
        <div id="chart"></div>
        <div class="chart-note">หมายเหตุ: VWAP คำนวณด้วยจำนวน Tick การอัปเดตราคา HSH ต่อแท่งเป็น Volume Proxy เนื่องจาก API ไม่มีข้อมูล Volume · กรองช่วงนิ่ง 02:00–04:59 น. และเสาร์–อาทิตย์ · โหมด ny17 เก็บช่วง 05:00–05:59 น. ตามค่าเริ่มต้น · เครื่องหมาย * = แท่งยังไม่ครบ 200 แท่งสำหรับ EMA 200</div>
      </div>

      <div class="panel" style="padding: 8px;">
        <div class="dash-title">
          <span>THAI GOLD 96.5% · v3.2 (HSH)</span>
          <span id="dHeaderTF">TF: 1H</span>
        </div>
        <table class="dash">
          <tbody>
            <tr><td class="lbl">HSH SELL</td><td class="val c-gold" id="dSell">-</td><td class="lbl">BUYBACK</td><td class="val" id="dBuy">-</td></tr>
            <tr><td class="lbl">SPREAD</td><td class="val" id="dSpread">-</td><td class="lbl">CHANGE</td><td class="val" id="dChg">-</td></tr>
            <tr><td class="lbl">SOURCE TIME</td><td class="val c-aqua" id="dTime">-</td><td class="lbl">STATUS</td><td class="val" id="dStatus">-</td></tr>
            <tr><td class="lbl">BAR O / H</td><td class="val" id="dOH">-</td><td class="lbl">L / C</td><td class="val" id="dLC">-</td></tr>
            <tr><td class="lbl">H1 CONFIRMED</td><td class="val" id="dH1">-</td><td class="lbl">H4 CONFIRMED</td><td class="val" id="dH4">-</td></tr>
            <tr><td class="lbl">D1 CONFIRMED</td><td class="val" id="dD1">-</td><td class="lbl">MTF B / S</td><td class="val" id="dMTF">-</td></tr>
            <tr><td class="lbl">LOCAL TREND</td><td class="val" id="dLocal">-</td><td class="lbl">REGIME</td><td class="val" id="dRegime">-</td></tr>
            <tr><td class="lbl">EMA 21</td><td class="val c-ema21" id="dE21">-</td><td class="lbl">EMA 50</td><td class="val c-ema50" id="dE50">-</td></tr>
            <tr><td class="lbl">EMA 200</td><td class="val c-ema200" id="dE200">-</td><td class="lbl" id="dVwapLbl">VWAP D</td><td class="val c-vwap" id="dVwap">-</td></tr>
            <tr><td class="lbl">RSI 14</td><td class="val" id="dRSI">-</td><td class="lbl">MACD HIST</td><td class="val" id="dMACD">-</td></tr>
            <tr><td class="lbl">ADX 14</td><td class="val" id="dADX">-</td><td class="lbl">+DI / -DI</td><td class="val" id="dDI">-</td></tr>
            <tr><td class="lbl">ATR 14</td><td class="val c-aqua" id="dATR">-</td><td class="lbl">VOLATILITY</td><td class="val" id="dVol">-</td></tr>
            <tr><td class="lbl">PREV D HIGH</td><td class="val c-bad" id="dPDH">-</td><td class="lbl">PREV D LOW</td><td class="val c-good" id="dPDL">-</td></tr>
            <tr><td class="lbl">RANGE HIGH</td><td class="val c-fuch" id="dRH">-</td><td class="lbl">RANGE LOW</td><td class="val c-aqua" id="dRL">-</td></tr>
            <tr><td class="lbl">FIB 38.2 / 50</td><td class="val c-orange" id="dFib1">-</td><td class="lbl">FIB 61.8</td><td class="val c-orange" id="dFib2">-</td></tr>
            <tr><td class="lbl">LONG / SHORT</td><td class="val" id="dScore">-</td><td class="lbl">SETUP</td><td class="val" id="dSetup">-</td></tr>
            <tr><td class="lbl">NEXT / BLOCKER</td><td class="val" id="dBlocker">-</td><td class="lbl">CONFIRM</td><td class="val" id="dConfirm">-</td></tr>
            <tr><td class="lbl" id="dPlanLbl">PLAN NONE</td><td class="val" id="dEntry">-</td><td class="lbl">STOP</td><td class="val c-bad" id="dSL">-</td></tr>
            <tr><td class="lbl" id="dTP1Lbl">TP1 1.5R</td><td class="val c-good" id="dTP1">-</td><td class="lbl" id="dTP2Lbl">TP2 2.0R</td><td class="val c-good" id="dTP2">-</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="backup-bar">
      <div>จุดข้อมูล: <b id="bkTicks">-</b> · ย้อนหลัง: <b id="bkDays">-</b> วัน · Backup gzip: <b id="bkKB">-</b> KB · แท่ง: <b>1H <span id="bk1h">-</span> / 4H <span id="bk4h">-</span> / 1D <span id="bk1d">-</span></b></div>
      <div>Local Save: <b id="bkLocal">-</b> · Remote Backup: <b id="bkRemote">-</b></div>
    </div>
  </div>
  <div class="pwa-modal" id="installModal" onclick="if(event.target===this)this.classList.remove('open')">
    <div class="pwa-modal-card">
      <h3>📲 วิธีติดตั้ง TH Gold 96.5</h3>
      <div id="installSteps"></div>
      <button type="button" onclick="document.getElementById('installModal').classList.remove('open')">ปิด</button>
    </div>
  </div>
  <div class="toast" id="toast">OK</div>

  <script>
    const TH_OFFSET_FMT = new Intl.DateTimeFormat('th-TH', {
      timeZone: 'Asia/Bangkok', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false
    });
    const TH_DAY_FMT = new Intl.DateTimeFormat('th-TH', {
      timeZone: 'Asia/Bangkok', day: '2-digit', month: '2-digit', year: '2-digit'
    });

    const _initTfParam = (new URLSearchParams(window.location.search).get('tf') || '').toLowerCase();
    let currentTF = ['1h', '4h', '1d'].includes(_initTfParam) ? _initTfParam : '1h';
    let lastCandles = [];
    let lastMarkers = [];
    let legendByTime = new Map();
    let lastAnalysisRev = null;
    if (currentTF !== '1h') {
      document.querySelectorAll('.tf-btn').forEach(b => b.classList.toggle('active', b.dataset.tf === currentTF));
    }
    const layers = { ema: true, vwap: true, day: true, rng: true, fib: true, plan: true, sig: true };

    const container = document.getElementById('chart');
    let chart = null;
    let candleSeries = null;
    let sEma21, sEma50, sEma200, sVwap, sPDH, sPDL, sRH, sRL, sFib382, sFib500, sFib618, sPlanE, sPlanSL, sPlanTP1, sPlanTP2;
    let chartInitError = '';

    function initChart() {
      if (chart) return true;
      if (typeof LightweightCharts === 'undefined') {
        chartInitError = 'กำลังรอไลบรารีกราฟ (CDN) — ตาราง Dashboard ยังทำงานได้ปกติ';
        return false;
      }
      try {
        chart = LightweightCharts.createChart(container, {
          layout: { background: { type: 'solid', color: '#0f172a' }, textColor: '#cbd5e1' },
          grid: { vertLines: { color: '#1e293b' }, horzLines: { color: '#1e293b' } },
          crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
          rightPriceScale: { borderColor: '#334155' },
          timeScale: {
            borderColor: '#334155', timeVisible: true, secondsVisible: false,
            tickMarkFormatter: (time) => {
              const d = new Date(time * 1000);
              return currentTF === '1d' ? TH_DAY_FMT.format(d) : TH_OFFSET_FMT.format(d);
            }
          },
          localization: {
            timeFormatter: (time) => {
              const d = new Date(time * 1000);
              return currentTF === '1d' ? TH_DAY_FMT.format(d) : TH_OFFSET_FMT.format(d) + ' น.';
            }
          }
        });

        candleSeries = chart.addCandlestickSeries({
          upColor: '#00af6e', downColor: '#e14146', borderVisible: true,
          wickUpColor: '#00af6e', wickDownColor: '#e14146',
          borderUpColor: '#00af6e', borderDownColor: '#e14146'
        });

        const makeLine = (color, width = 1, style = 0) => chart.addLineSeries({
          color, lineWidth: width, lineStyle: style,
          priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false
        });

        sEma21 = makeLine('#14bedc', 2);
        sEma50 = makeLine('#ff9119', 2);
        sEma200 = makeLine('#cd37e6', 2);
        sVwap = makeLine('#ffd223', 2);
        sPDH = makeLine('rgba(245,70,80,0.85)', 1, 2);
        sPDL = makeLine('rgba(50,205,50,0.85)', 1, 2);
        sRH = makeLine('rgba(232,121,249,0.75)', 1, 1);
        sRL = makeLine('rgba(34,211,238,0.75)', 1, 1);
        sFib382 = makeLine('rgba(251,146,60,0.65)', 1, 2);
        sFib500 = makeLine('rgba(250,204,21,0.75)', 1, 2);
        sFib618 = makeLine('rgba(249,115,22,0.9)', 1, 2);
        sPlanE = makeLine('#ffffff', 2, 0);
        sPlanSL = makeLine('#f54650', 2, 0);
        sPlanTP1 = makeLine('#3cd287', 1, 2);
        sPlanTP2 = makeLine('#14aa5f', 2, 0);

        chart.subscribeCrosshairMove(param => {
          if (!param || !param.time) {
            if (lastCandles.length) updateLegend(lastCandles[lastCandles.length - 1]);
            return;
          }
          const match = legendByTime.get(param.time);
          if (match) updateLegend(match);
        });

        if (typeof ResizeObserver !== 'undefined') {
          new ResizeObserver(() => {
            if (chart && container.clientWidth > 0 && container.clientHeight > 0) {
              chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
            }
          }).observe(container);
        }

        chartInitError = '';
        return true;
      } catch (e) {
        chart = null;
        chartInitError = 'เริ่มกราฟไม่สำเร็จ: ' + (e && e.message ? e.message : e);
        console.error('Chart init error:', e);
        return false;
      }
    }

    function toSeriesData(rows, key) {
      return rows
        .filter(r => r[key] !== null && r[key] !== undefined && Number.isFinite(Number(r[key])))
        .map(r => ({ time: r.time, value: Number(r[key]) }));
    }

    function safeSetData(series, data) {
      if (!series) return;
      try { series.setData(data); } catch (e) { console.error('Series error:', e); }
    }

    function applySeries() {
      if (!initChart()) {
        if (chartInitError) document.getElementById('legendBar').innerText = chartInitError;
        return;
      }
      const validCandles = Array.isArray(lastCandles)
        ? lastCandles.filter(r => r && Number.isFinite(Number(r.time)) && Number.isFinite(Number(r.open)) && Number.isFinite(Number(r.high)) && Number.isFinite(Number(r.low)) && Number.isFinite(Number(r.close)))
        : [];
      safeSetData(candleSeries, validCandles.map(r => ({ time: r.time, open: r.open, high: r.high, low: r.low, close: r.close })));
      safeSetData(sEma21, layers.ema ? toSeriesData(validCandles, 'ema21') : []);
      safeSetData(sEma50, layers.ema ? toSeriesData(validCandles, 'ema50') : []);
      safeSetData(sEma200, layers.ema ? toSeriesData(validCandles, 'ema200') : []);
      safeSetData(sVwap, layers.vwap ? toSeriesData(validCandles, 'vwap') : []);
      safeSetData(sPDH, layers.day ? toSeriesData(validCandles, 'pdh') : []);
      safeSetData(sPDL, layers.day ? toSeriesData(validCandles, 'pdl') : []);
      safeSetData(sRH, layers.rng ? toSeriesData(validCandles, 'range_high') : []);
      safeSetData(sRL, layers.rng ? toSeriesData(validCandles, 'range_low') : []);
      safeSetData(sFib382, layers.fib ? toSeriesData(validCandles, 'fib382') : []);
      safeSetData(sFib500, layers.fib ? toSeriesData(validCandles, 'fib500') : []);
      safeSetData(sFib618, layers.fib ? toSeriesData(validCandles, 'fib618') : []);
      safeSetData(sPlanE, layers.plan ? toSeriesData(validCandles, 'plan_entry') : []);
      safeSetData(sPlanSL, layers.plan ? toSeriesData(validCandles, 'plan_sl') : []);
      safeSetData(sPlanTP1, layers.plan ? toSeriesData(validCandles, 'plan_tp1') : []);
      safeSetData(sPlanTP2, layers.plan ? toSeriesData(validCandles, 'plan_tp2') : []);
      try {
        candleSeries.setMarkers(layers.sig && Array.isArray(lastMarkers) ? lastMarkers : []);
      } catch (e) {
        console.error('Markers error:', e);
      }
      legendByTime = new Map(validCandles.map(r => [r.time, r]));
      if (validCandles.length) updateLegend(validCandles[validCandles.length - 1]);
    }

    function updateLegend(row) {
      if (!row) return;
      document.getElementById('legendBar').innerText =
        `O ${row.open?.toLocaleString() ?? '-'}  H ${row.high?.toLocaleString() ?? '-'}  L ${row.low?.toLocaleString() ?? '-'}  C ${row.close?.toLocaleString() ?? '-'}  |  ` +
        `EMA21 ${row.ema21?.toLocaleString() ?? '-'}  EMA50 ${row.ema50?.toLocaleString() ?? '-'}  EMA200 ${row.ema200?.toLocaleString() ?? '-'}  |  ` +
        `VWAP ${row.vwap?.toLocaleString() ?? '-'}  |  RSI ${row.rsi ?? '-'}  ADX ${row.adx ?? '-'}`;
    }

    initChart();
    window.onChartLibLoaded = function() {
      initChart();
      applySeries();
      if (chart && lastCandles.length) {
        try { chart.timeScale().fitContent(); } catch (e) {}
      }
    };

    function trendClass(t) { return t === 'BULL' ? 'c-good' : (t === 'BEAR' ? 'c-bad' : 'c-warn'); }
    function setCell(id, text, cls = 'val') {
      const el = document.getElementById(id);
      if (!el) return;
      el.innerText = (text === undefined || text === null) ? '-' : text;
      el.className = cls;
    }

    function renderDashboard(d) {
      if (!d) return;
      setCell('kpiSell', d.sell_price || '-', 'kpi-val sell');
      setCell('kpiBuy', d.buyback_price || '-', 'kpi-val buy');
      setCell('kpiSpread', d.spread ? d.spread + ' ฿' : '-', 'kpi-val');
      setCell('kpiChange', `${d.change_baht || '-'} (${d.change_pct || '-'})`, 'kpi-val ' + (d.change_sign > 0 ? 'good' : (d.change_sign < 0 ? 'bad' : '')));
      setCell('kpiRegime', d.regime || '-', 'kpi-val ' + (String(d.regime).includes('SWING') ? 'swing' : (String(d.regime).includes('BULL') ? 'good' : (String(d.regime).includes('BEAR') ? 'bad' : 'warn'))));
      setCell('kpiSetup', d.setup || '-', 'kpi-val ' + (String(d.setup).includes('SWING BUY') ? 'swing' : (String(d.setup).includes('BUY') ? 'good' : (String(d.setup).includes('SELL SETUP') ? 'bad' : 'warn'))));
      document.getElementById('kpiTF').innerText = d.label || currentTF.toUpperCase();
      document.getElementById('dHeaderTF').innerText = `TF: ${d.label || currentTF.toUpperCase()} (${d.bars || 0} bars)`;

      setCell('dSell', d.sell_price, 'val c-gold');
      setCell('dBuy', d.buyback_price, 'val');
      setCell('dSpread', d.spread, 'val');
      setCell('dChg', `${d.change_baht || '-'} (${d.change_pct || '-'})`, 'val ' + (d.change_sign > 0 ? 'c-good' : (d.change_sign < 0 ? 'c-bad' : '')));
      setCell('dTime', d.source_time, 'val c-aqua');
      setCell('dStatus', d.data_status, 'val ' + (String(d.data_status).includes('LIVE') ? 'c-good' : 'c-warn'));
      setCell('dOH', d.bar_oh, 'val');
      setCell('dLC', d.bar_lc, 'val');
      setCell('dH1', d.h1_trend, 'val ' + trendClass(d.h1_trend));
      setCell('dH4', d.h4_trend, 'val ' + trendClass(d.h4_trend));
      setCell('dD1', d.d1_trend, 'val ' + trendClass(d.d1_trend));
      setCell('dMTF', d.mtf_bs, 'val ' + trendClass(d.mtf_bias));
      setCell('dLocal', d.local_trend, 'val ' + trendClass(d.local_trend));
      setCell('dRegime', d.regime, 'val ' + (String(d.regime).includes('SWING') ? 'c-swing' : (String(d.regime).includes('CONFLICT') ? 'c-warn' : trendClass(d.mtf_bias))));
      setCell('dE21', d.ema21, 'val c-ema21');
      setCell('dE50', d.ema50, 'val c-ema50');
      setCell('dE200', (d.ema200 || '-') + (d.ema200_ready ? '' : ' *'), 'val c-ema200');
      document.getElementById('dVwapLbl').innerText = 'VWAP ' + (d.vwap_anchor || '');
      setCell('dVwap', d.vwap, 'val c-vwap');
      setCell('dRSI', d.rsi, 'val ' + (d.rsi_val > 50 ? 'c-good' : (d.rsi_val < 50 ? 'c-bad' : '')));
      setCell('dMACD', d.macd_hist, 'val ' + (d.macd_val > 0 ? 'c-good' : (d.macd_val < 0 ? 'c-bad' : '')));
      setCell('dADX', d.adx, 'val ' + (d.adx_val >= 20 ? 'c-good' : 'c-warn'));
      setCell('dDI', d.di_pair, 'val ' + (d.di_bull ? 'c-good' : 'c-bad'));
      setCell('dATR', d.atr, 'val c-aqua');
      setCell('dVol', d.volatility, 'val ' + (d.volatility === 'HIGH' ? 'c-warn' : ''));
      setCell('dPDH', d.prev_d_high, 'val c-bad');
      setCell('dPDL', d.prev_d_low, 'val c-good');
      setCell('dRH', d.range_high, 'val c-fuch');
      setCell('dRL', d.range_low, 'val c-aqua');
      setCell('dFib1', d.fib_382_50, 'val c-orange');
      setCell('dFib2', d.fib_618, 'val c-orange');
      setCell('dScore', `${d.long_score ?? 0}/10  ${d.short_score ?? 0}/10`, 'val ' + ((d.long_score > d.short_score) ? 'c-good' : ((d.short_score > d.long_score) ? 'c-bad' : '')));
      setCell('dSetup', d.setup, 'val ' + (String(d.setup).includes('SWING BUY') ? 'c-swing' : (String(d.setup).includes('BUY') ? 'c-good' : (String(d.setup).includes('SELL SETUP') ? 'c-bad' : 'c-warn'))));
      setCell('dBlocker', d.next_or_blocker, 'val ' + (d.valid_setup ? 'c-good' : 'c-warn'));
      setCell('dConfirm', d.confirm_mode, 'val ' + (d.confirm_mode === 'BAR CLOSE' ? 'c-good' : 'c-warn'));
      document.getElementById('dPlanLbl').innerText = 'PLAN ' + (d.plan_dir || 'NONE');
      setCell('dEntry', d.plan_entry, 'val ' + (d.plan_dir === 'LONG' ? 'c-good' : (d.plan_dir === 'SHORT' ? 'c-bad' : '')));
      setCell('dSL', d.plan_sl, 'val c-bad');
      document.getElementById('dTP1Lbl').innerText = 'TP1 ' + (d.tp1_rr || '1.5R');
      document.getElementById('dTP2Lbl').innerText = 'TP2 ' + (d.tp2_rr || '2.0R');
      setCell('dTP1', d.plan_tp1, 'val c-good');
      setCell('dTP2', d.plan_tp2, 'val c-good');
    }

    function renderBackup(b) {
      if (!b) return;
      document.getElementById('bkTicks').innerText = Number(b.ticks_count || 0).toLocaleString();
      document.getElementById('bkDays').innerText = b.days_covered ?? 0;
      document.getElementById('bkKB').innerText = b.file_kb ?? 0;
      document.getElementById('bk1h').innerText = b.bars?.['1h'] ?? 0;
      document.getElementById('bk4h').innerText = b.bars?.['4h'] ?? 0;
      document.getElementById('bk1d').innerText = b.bars?.['1d'] ?? 0;
      document.getElementById('bkLocal').innerText = b.last_local_save || '-';
      document.getElementById('bkRemote').innerText = (b.last_remote_backup || '-') + (b.last_remote_ok === false ? ' (FAIL)' : (b.last_remote_ok === true ? ' (OK)' : ''));
    }

    let firstLoad = true;
    function fetchAnalysis(forceFull = false) {
      let url = '/api/analysis?tf=' + encodeURIComponent(currentTF);
      if (!forceFull && lastAnalysisRev !== null) {
        url += '&rev=' + encodeURIComponent(lastAnalysisRev);
      }
      fetch(url)
        .then(res => {
          if (!res.ok) throw new Error('HTTP ' + res.status);
          return res.json();
        })
        .then(data => {
          if (data.unchanged) {
            if (data.backup) renderBackup(data.backup);
            return;
          }
          if (data.rev !== undefined) lastAnalysisRev = data.rev;
          lastCandles = data.candles || [];
          lastMarkers = data.markers || [];
          renderDashboard(data.dashboard);
          renderBackup(data.backup);
          try {
            applySeries();
          } catch (e) {
            console.error('applySeries error:', e);
            document.getElementById('legendBar').innerText = 'แสดงกราฟผิดพลาด: ' + (e && e.message ? e.message : e);
          }
          if (!lastCandles.length && !chartInitError) {
            document.getElementById('legendBar').innerText = 'กำลังรอข้อมูลราคาทองคำรอบแรกจาก HSH API...';
          }
          if (firstLoad && chart && lastCandles.length) {
            try {
              chart.timeScale().fitContent();
              firstLoad = false;
            } catch (e) {}
          }
        })
        .catch(err => {
          console.error('fetchAnalysis error:', err);
          document.getElementById('legendBar').innerText = '⚠️ โหลดข้อมูล /api/analysis ไม่สำเร็จ: ' + (err && err.message ? err.message : err);
        });
    }

    function setTF(tf) {
      currentTF = tf;
      firstLoad = true;
      lastAnalysisRev = null;
      document.querySelectorAll('.tf-btn').forEach(b => b.classList.toggle('active', b.dataset.tf === tf));
      fetchAnalysis(true);
    }

    function toggleLayer(el) {
      layers[el.dataset.k] = !layers[el.dataset.k];
      el.classList.toggle('on', layers[el.dataset.k]);
      applySeries();
    }

    function showToast(msg, err = false) {
      const t = document.getElementById('toast');
      t.innerText = msg;
      t.style.background = err ? '#dc2626' : '#16a34a';
      t.classList.add('show');
      setTimeout(() => t.classList.remove('show'), 2600);
    }

    const ADMIN_KEY_STORAGE = 'goldnow_admin_key';

    async function triggerBackup(retryAfterPrompt = false) {
      const headers = {};
      const savedKey = (localStorage.getItem(ADMIN_KEY_STORAGE) || '').trim();
      if (savedKey) headers['X-Backup-Key'] = savedKey;
      showToast('กำลังสำรองข้อมูล...');
      try {
        const res = await fetch('/api/backup-now', { method: 'POST', headers });
        const d = await res.json().catch(() => ({}));
        if (res.status === 401 && !retryAfterPrompt) {
          const entered = window.prompt('กรุณากรอก BACKUP_ADMIN_KEY ของ Render (เก็บไว้เฉพาะเครื่องนี้):');
          if (entered && entered.trim()) {
            localStorage.setItem(ADMIN_KEY_STORAGE, entered.trim());
            return triggerBackup(true);
          }
          showToast('ยกเลิก: ต้องใช้ BACKUP_ADMIN_KEY', true);
          return;
        }
        if (res.ok && d.success) showToast('Backup สำเร็จ (' + d.ticks_count + ' ticks)');
        else showToast(d.error || 'Backup ไม่สำเร็จ เช็ก Log / GITHUB_TOKEN', true);
        fetchAnalysis(true);
      } catch (e) {
        showToast('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้', true);
      }
    }

    // ---- PWA Service Worker & Install Prompt (Windows / Android) ----
    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.register('/sw.js', { scope: '/' }).catch(() => {});
    }
    let deferredPrompt = null;
    const isStandalone = window.matchMedia('(display-mode: standalone)').matches || window.navigator.standalone === true;
    const installBtn = document.getElementById('installBtn');
    if (isStandalone && installBtn) installBtn.style.display = 'none';

    window.addEventListener('beforeinstallprompt', (e) => {
      e.preventDefault();
      deferredPrompt = e;
      if (installBtn && !isStandalone) {
        installBtn.classList.add('install-ready');
        installBtn.innerText = '📲 ติดตั้งแอป';
      }
    });
    window.addEventListener('appinstalled', () => {
      deferredPrompt = null;
      if (installBtn) installBtn.style.display = 'none';
      showToast('ติดตั้งแอปสำเร็จแล้ว!');
    });

    function buildInstallInstructions() {
      const ua = navigator.userAgent || '';
      if (/android/i.test(ua)) {
        return '<p><b>สำหรับ Android (Chrome / Samsung Internet):</b></p><ol><li>แตะเมนู <b>⋮</b> (หรือ ≡) มุมบน/ล่างขวา</li><li>เลือก <b>ติดตั้งแอป</b> หรือ <b>เพิ่มลงในหน้าจอหลัก</b></li><li>กดยืนยัน — ไอคอน TH Gold 96.5 จะขึ้นบนหน้าหลัก</li></ol>';
      }
      if (/iphone|ipad|ipod/i.test(ua)) {
        return '<p><b>สำหรับ iPhone / iPad (Safari):</b></p><ol><li>แตะปุ่ม <b>แชร์ (Share)</b></li><li>เลือก <b>เพิ่มไปยังหน้าจอโฮม (Add to Home Screen)</b></li><li>กด <b>เพิ่ม</b></li></ol>';
      }
      return '<p><b>สำหรับ Windows (Edge / Chrome):</b></p><ol><li>กดไอคอน <b>ติดตั้งแอป (Install)</b> ด้านขวาของช่อง URL หรือเปิดเมนู <b>⋯ / ⋮</b></li><li>Edge: <b>Apps → Install this site as an app</b><br>Chrome: <b>Cast, save, and share → Install page as app</b></li><li>กด <b>Install</b> แล้วปักหมุดไว้บน Taskbar / Start Menu ได้เลย</li></ol>';
    }

    async function installPWA() {
      if (deferredPrompt) {
        deferredPrompt.prompt();
        const choice = await deferredPrompt.userChoice;
        if (choice && choice.outcome === 'accepted') deferredPrompt = null;
        return;
      }
      document.getElementById('installSteps').innerHTML = buildInstallInstructions();
      document.getElementById('installModal').classList.add('open');
    }

    fetchAnalysis(true);
    setInterval(() => fetchAnalysis(false), 15000);
  </script>
</body>
</html>
"""


# ==================== 8. Security Headers & PWA Routes ====================
@app.after_request
def add_security_headers(resp):
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    resp.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    resp.headers.setdefault("Permissions-Policy", "microphone=(), camera=(), geolocation=()")
    if request.path.startswith("/api/") or request.path.startswith("/monitor/api/") or request.path.startswith("/port/api/"):
        resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/manifest.json")
def root_manifest():
    return jsonify(build_root_manifest())


@app.route("/sw.js")
def root_service_worker():
    resp = Response(build_sw_js("thgold-pwa-v3"), mimetype="application/javascript")
    resp.headers["Service-Worker-Allowed"] = "/"
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@app.route("/offline")
def offline_page():
    return Response(OFFLINE_HTML, mimetype="text/html")


@app.route("/icons/<icon_name>")
def serve_icon(icon_name):
    data = get_icon_png(icon_name)
    if not data:
        return jsonify({"error": "Icon not found"}), 404
    resp = Response(data, mimetype="image/png")
    resp.headers["Cache-Control"] = "public, max-age=604800"
    return resp


@app.route("/favicon.ico")
def favicon():
    data = get_icon_png("favicon.png")
    resp = Response(data, mimetype="image/png")
    resp.headers["Cache-Control"] = "public, max-age=604800"
    return resp


# ==================== 9. Core Flask Routes ====================
@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


@app.route("/healthz")
def healthz():
    now_ts = time.time()
    with state_lock:
        ticks = len(raw_ticks)
        updated = latest_price_data.get("last_updated", "-")
        last_ok = health_state["last_fetch_ok_ts"]
        consec_err = health_state["consecutive_errors"]
        fetch_errs = health_state["fetch_errors"]
        last_err = health_state["last_error"]
        bk_ok = backup_state["last_remote_ok"]

    age_sec = round(now_ts - last_ok, 1) if last_ok > 0 else None
    api_status = "init" if last_ok == 0 else ("degraded" if consec_err >= 3 or (age_sec and age_sec > 120) else "ok")
    return jsonify({
        "status": "ok",
        "version": APP_VERSION,
        "api_status": api_status,
        "uptime_sec": round(now_ts - start_ts, 1),
        "ticks": ticks,
        "last_updated": updated,
        "last_fetch_age_sec": age_sec,
        "fetch_errors": fetch_errs,
        "last_error": last_err,
        "worker_active": bool(is_bg_owner and not shutdown_event.is_set()),
        "backup_ok": bk_ok,
    })


@app.route("/api/candles")
def get_candles():
    tf = request.args.get("tf", "1h").lower()
    if tf not in TF_CONFIG:
        tf = "1h"
    with state_lock:
        return jsonify(ohlc_candles.get(tf, []))


@app.route("/api/analysis")
def get_analysis():
    tf = request.args.get("tf", "1h").lower()
    if tf not in TF_CONFIG:
        tf = "1h"
    client_rev = request.args.get("rev", "").strip()
    is_unchanged = False
    with state_lock:
        cur_rev = analysis_rev
        if client_rev and client_rev.isdigit() and int(client_rev) == cur_rev:
            is_unchanged = True
        else:
            candles = ohlc_candles.get(tf, [])
            markers = chart_markers.get(tf, [])
            dash = dashboard_data.get(tf, {})
    backup_summary = get_backup_summary()
    if is_unchanged:
        return jsonify({"unchanged": True, "rev": cur_rev, "backup": backup_summary})
    return jsonify({
        "tf": tf,
        "rev": cur_rev,
        "auth_required": bool(BACKUP_ADMIN_KEY),
        "candles": candles,
        "markers": markers,
        "dashboard": dash,
        "backup": backup_summary,
    })


@app.route("/api/live")
def get_live():
    with state_lock:
        payload = dict(latest_price_data)
        last_ok = health_state["last_fetch_ok_ts"]
        payload["data_age_sec"] = round(time.time() - last_ok, 1) if last_ok > 0 else None
        payload["fetch_errors"] = health_state["fetch_errors"]
    return jsonify(payload)


@app.route("/api/backup")
def download_backup():
    if os.path.exists(TICKS_FILE):
        return send_file(TICKS_FILE, as_attachment=True, download_name="gold_ticks_backup.json")
    return jsonify({"error": "No backup file found yet"}), 404


@app.route("/api/backup-now", methods=["POST"])
def trigger_backup_now():
    global last_manual_backup_ts
    if not is_admin_authorized():
        return jsonify({"success": False, "error": "กรุณาระบุ BACKUP_ADMIN_KEY ให้ถูกต้อง"}), 401

    now_ts = time.time()
    with state_lock:
        if now_ts - last_manual_backup_ts < MANUAL_BACKUP_COOLDOWN_SEC:
            wait_s = int(math.ceil(MANUAL_BACKUP_COOLDOWN_SEC - (now_ts - last_manual_backup_ts)))
            return jsonify({"success": False, "error": f"กรุณารออีก {wait_s} วินาทีก่อน Backup ซ้ำ"}), 429
        last_manual_backup_ts = now_ts
        has_ticks = len(raw_ticks) > 0
        count = len(raw_ticks)

    if not os.path.exists(TICKS_FILE) and has_ticks:
        save_ticks_local()
    ok = safe_remote_backup(force=True)
    return jsonify({"success": ok, "ticks_count": count, "backup": get_backup_summary()})


@app.route("/api/restore", methods=["POST"])
def restore_from_upload():
    """กู้คืน gold_ticks.json จากไฟล์สำรอง (ต้องตั้ง BACKUP_ADMIN_KEY บน Render)"""
    if not BACKUP_ADMIN_KEY:
        return jsonify({"error": "Restore endpoint disabled: set BACKUP_ADMIN_KEY on Render"}), 403
    if not is_admin_authorized():
        return jsonify({"error": "Unauthorized"}), 401

    uploaded = request.get_json(silent=True)
    if uploaded is None and "file" in request.files:
        try:
            uploaded = json.load(request.files["file"])
        except Exception:
            return jsonify({"error": "Invalid JSON file"}), 400

    valid = validate_ticks_list(uploaded)
    if not valid:
        return jsonify({"error": "No valid tick entries found"}), 400

    global raw_ticks, ticks_version, last_alerted_bar_ts
    with state_lock:
        raw_ticks = valid[-MAX_TICKS:]
        ticks_version += 1
        last_price = raw_ticks[-1]["price"]
    save_ticks_local()
    now_ts = int(datetime.now(TH_TZ).timestamp())
    h1_ev = rebuild_all_timeframes(now_ts, last_price, 0.0, "RESTORED", force=True)
    if h1_ev is not None:
        last_alerted_bar_ts = h1_ev["bar_open_ts"]
    ok = safe_remote_backup(force=True)
    return jsonify({"success": True, "ticks_count": len(valid), "remote_backup_ok": ok})


if __name__ == "__main__":
    # เมื่อรันบน Windows/เครื่องส่วนตัวโดยตรง ให้ chain signal handler อย่างปลอดภัย (ไม่ใช้ os._exit)
    def _handle_exit(signum, frame):
        flush_backup_on_shutdown()
        raise SystemExit(0)

    for _sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(_sig, _handle_exit)
        except Exception:
            pass

    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
