import os
import time
import threading
from datetime import datetime, timezone, timedelta
import requests
import pandas as pd
import numpy as np
from flask import Flask, render_template, jsonify, request

app = Flask(__name__)

# ==================== CONFIGURATION (รองรับทั้งค่าเดิมและ Render Env) ====================
TELEGRAM_BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN", "8986056921:AAGRWD4YpmhnoHL47__TmzA6qa5JR4ShDHw"
)
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "6713234903")
DEFAULT_FACTOR = float(os.environ.get("GOLD_FACTOR", "0.4735"))
DEFAULT_CAPITAL = float(os.environ.get("DEFAULT_CAPITAL", "65619.75"))
DEFAULT_RISK_PCT = float(os.environ.get("DEFAULT_RISK_PCT", "2.0"))

# ==================== เชื่อมต่อระบบแจ้งเตือน /monitor ====================
from gold_monitor import monitor_bp, start_monitor_worker, config as monitor_config

if not monitor_config.get("tg_token"):
    monitor_config["tg_token"] = TELEGRAM_BOT_TOKEN
if not monitor_config.get("tg_chat"):
    monitor_config["tg_chat"] = TELEGRAM_CHAT_ID

app.register_blueprint(monitor_bp)
start_monitor_worker(auto_fetch=True)

BKK_TZ = timezone(timedelta(hours=7))

HSH_API_URL = "https://apicheckpricev3.huasengheng.com/api/Values/GetPrice"
YAHOO_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
}

state_lock = threading.Lock()
cached_history_df = None
last_history_fetch_ts = 0

dashboard_state = {
    "status": "LOADING...",
    "source_time": "-",
    "hsh_time": "-",
    "est_sell": 0,
    "change_vs_prev": 0,
    "gold_now_sell": 0,
    "buyback": 0,
    "basis_vs_model": 0,
    "spread": 80,
    "suggest_thb_adj": 0,
    "factor": DEFAULT_FACTOR,
    "bar_o": 0,
    "bar_h": 0,
    "bar_l": 0,
    "bar_c": 0,
    "xau_usd": 0.0,
    "bar_change_pct": 0.0,
    "usd_thb": 0.0,
    "thb_change_pct": 0.0,
    "h1_confirmed": "MIXED",
    "d1_trend": "MIXED",
    "local_trend": "MIXED",
    "regime": "MIXED / TRANSITION",
    "ema21": 0,
    "ema50": 0,
    "ema200": 0,
    "rsi14": 50.0,
    "atr14": 0,
    "volatility": "NORMAL",
    "prev_d_high": 0,
    "prev_d_low": 0,
    "prev_d_close": 0,
    "range_high": 0,
    "range_low": 0,
    "fib_382_500": "-",
    "fib_618": 0,
    "setup": "WAIT",
    "plan": "2-PHASE BUY",
    "entry": 0,
    "stop_loss": 0,
    "tp1": 0,
    "tp2": 0,
    "two_phase": {},
    "default_capital": DEFAULT_CAPITAL,
    "default_risk_pct": DEFAULT_RISK_PCT,
    "error": None,
}


def round_gold(price: float) -> int:
    """ปัดเศษราคาทองคำแท่งเป็นหลัก 10 บาท"""
    return int(round(price / 10.0) * 10)


def build_two_phase_plan(
    sell_price: float,
    buyback_price: float,
    spread: float,
    regime: str,
    rsi_1h: float,
    atr_1h: float,
    ema21_1h: float,
    ema50_1h: float,
    ema200_1h: float,
    prev_d_high: float,
    prev_d_low: float,
    bar_l_4h: float,
    fib382: float,
    fib500: float,
    fib618: float,
    range_low: float,
    total_capital: float = DEFAULT_CAPITAL,
    is_major_news: bool = False,
) -> dict:
    """คำนวณแผนเข้าซื้อ-ทำกำไร เฟส 1 (ไม้ 1-2) และเงินสำรองแก้เกม เฟส 2 (ไม้ 3-4) โดยไม้ 1 อยู่ใต้ราคาหน้ากระดานเสมอ"""
    spread = spread if spread > 0 else 80.0
    g1_cap, g2_cap, g3_cap = 10000.00, 10000.00, 20000.00
    g4_cap = round(max(0.0, total_capital - (g1_cap + g2_cap + g3_cap)), 2)

    now_bkk = datetime.now(BKK_TZ)
    is_friday_afternoon = (now_bkk.weekday() == 4 and now_bkk.hour >= 16)
    fast_close_mode = is_major_news or is_friday_afternoon

    rsi_extreme = rsi_1h > 65.0
    min_gap = max(280, round_gold(0.75 * atr_1h))
    is_deep_bear = ("BEAR" in str(regime).upper()) and (rsi_1h < 30.0)

    # ไม้ที่ 1: คัดเฉพาะแนวรับที่ต่ำกว่าราคาขายออกปัจจุบันอย่างน้อย 40 บาท
    max_g1_price = round_gold(sell_price - 40)
    if is_deep_bear:
        g1_candidates = [bar_l_4h, prev_d_low, fib500, fib618]
        first_resist = min(ema21_1h, ema50_1h)
    else:
        g1_candidates = [ema21_1h, ema50_1h, ema200_1h, fib382, fib500, fib618, prev_d_low, bar_l_4h]
        resist_candidates = [x for x in [ema21_1h, ema50_1h, ema200_1h, prev_d_high] if x > sell_price]
        first_resist = min(resist_candidates) if resist_candidates else (sell_price + 350)

    valid_g1 = [round_gold(x) for x in g1_candidates if round_gold(x) <= max_g1_price]
    g1_entry = max(valid_g1) if valid_g1 else round_gold(sell_price - 100)

    # ไม้ที่ 2: คัดแนวรับถัดไปที่ต่ำกว่า (ไม้ที่ 1 - ระยะห่างขั้นต่ำ)
    g2_gap_req = max(260, round_gold(0.7 * atr_1h)) if is_deep_bear else min_gap
    max_g2_price = g1_entry - g2_gap_req
    g2_candidates = [ema50_1h, ema200_1h, fib382, fib500, fib618, prev_d_low]
    valid_g2 = [round_gold(x) for x in g2_candidates if round_gold(x) <= max_g2_price]
    g2_entry = max(valid_g2) if valid_g2 else max_g2_price

    if fast_close_mode:
        g1_tp_bb_min, g1_tp_bb_max = g1_entry + 180, g1_entry + 240
    else:
        resist_cap = round_gold(first_resist - 30) - int(spread)
        g1_tp_bb_min = g1_entry + 260
        g1_tp_bb_max = max(g1_tp_bb_min + 40, min(g1_entry + 340, resist_cap))

    w1 = g1_cap / g1_entry
    w2 = g2_cap / g2_entry
    w12 = w1 + w2
    be12_bb = (g1_cap + g2_cap) / w12
    be12_board = be12_bb + spread

    p2_trigger_price = g2_entry - max(750, round_gold(1.75 * atr_1h))
    g3_entry = round_gold(min(fib618, p2_trigger_price))
    g4_entry = round_gold(min(range_low, g3_entry - round_gold(1.5 * atr_1h)))

    w123 = w12 + (g3_cap / g3_entry)
    be123_bb = (g1_cap + g2_cap + g3_cap) / w123

    w1234 = w123 + (g4_cap / g4_entry)
    be1234_bb = total_capital / w1234

    return {
        "mode": "FAST_CLOSE" if fast_close_mode else "STANDARD_2PHASE",
        "block_new_buy": rsi_extreme or fast_close_mode,
        "phase1": {
            "grid1_entry": g1_entry,
            "grid1_cap": g1_cap,
            "grid1_tp_buyback": f"{g1_tp_bb_min:,} - {g1_tp_bb_max:,}",
            "grid2_entry": g2_entry,
            "grid2_cap": g2_cap,
            "gap": g1_entry - g2_entry,
            "be_d10_buyback": round(be12_bb, 2),
            "be_e10_board": round(be12_board, 2),
            "sell_all_buyback": f"{round_gold(be12_bb + 300):,} - {round_gold(be12_bb + 360):,}",
        },
        "phase2": {
            "unlocked": (sell_price <= p2_trigger_price) and (rsi_1h >= 30.0),
            "trigger_below": p2_trigger_price,
            "grid3_entry": g3_entry,
            "grid3_cap": g3_cap,
            "be123_d10_buyback": round(be123_bb, 2),
            "sell_all_123_buyback": f"{round_gold(be123_bb + 100):,} - {round_gold(be123_bb + 150):,}",
            "grid4_entry": g4_entry,
            "grid4_cap": g4_cap,
            "be1234_d10_buyback": round(be1234_bb, 2),
        },
    }


def send_telegram_alert(message: str):
    return  # <-- เติมบรรทัดนี้เพื่อปิดแจ้งเตือนชั่วคราว (ลบออกเมื่อต้องการเปิด)
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        requests.post(
            url,
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message},
            timeout=6,
        )
    except Exception as e:
        print(f"[Telegram Error] {e}")


def parse_price(val) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    clean_str = str(val).replace(",", "").strip()
    try:
        return float(clean_str) if clean_str else 0.0
    except ValueError:
        return 0.0


def fetch_hsh_price() -> dict:
    """ดึงราคาทองคำแท่ง 96.5% จาก ฮั่วเซ่งเฮง API"""
    res = requests.get(HSH_API_URL, timeout=6)
    res.raise_for_status()
    data = res.json()

    target = None
    if isinstance(data, list):
        for row in data:
            g_type = str(row.get("GoldType", "")).upper()
            g_code = str(row.get("GoldCode", "")).strip()
            if g_code == "96.50" and g_type in ("HSH", "BULLION"):
                target = row
                break
        if target is None and len(data) > 0:
            target = data[0]
    elif isinstance(data, dict):
        target = data

    if not target:
        raise ValueError("ไม่พบข้อมูลราคา 96.50 จาก HSH API")

    sell = parse_price(target.get("Sell") or target.get("Sell965") or target.get("sell"))
    buy = parse_price(target.get("Buy") or target.get("Buy965") or target.get("buy"))
    str_time = target.get("StrTimeUpdate") or target.get("TimeUpdate") or "-"
    return {"sell": sell, "buy": buy, "str_time": str_time}


def fetch_yahoo_1h(symbol: str, range_str: str = "1mo") -> pd.DataFrame:
    """ดึงแท่งเทียน 1H จาก Yahoo Finance"""
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1h&range={range_str}"
    res = requests.get(url, headers=YAHOO_HEADERS, timeout=10)
    res.raise_for_status()
    payload = res.json()

    result = payload["chart"]["result"][0]
    timestamps = result["timestamp"]
    quote = result["indicators"]["quote"][0]

    df = pd.DataFrame({
        "open": quote["open"],
        "high": quote["high"],
        "low": quote["low"],
        "close": quote["close"],
    }, index=pd.to_datetime(timestamps, unit="s", utc=True).tz_convert(BKK_TZ))

    df.index = df.index.floor("h")
    df = df[~df.index.duplicated(keep="last")].dropna(subset=["close"])
    return df


def build_calc_history(factor: float = DEFAULT_FACTOR) -> pd.DataFrame:
    """จำลองชีต Calc_History_1H (EMA21/50/200, Wilder RSI14, Wilder ATR14)"""
    try:
        df_xau = fetch_yahoo_1h("GC=F", "1mo")
    except Exception:
        df_xau = fetch_yahoo_1h("XAUUSD=X", "1mo")

    df_thb = fetch_yahoo_1h("THB=X", "1mo")

    df = df_xau.copy()
    df["usd_thb"] = df_thb["close"].reindex(df.index, method="ffill").bfill()
    df["xau_close"] = df["close"]

    for col_src, col_dst in [
        ("open", "Open_THB"),
        ("high", "High_THB"),
        ("low", "Low_THB"),
        ("close", "Close_THB"),
    ]:
        df[col_dst] = np.round(df[col_src] * df["usd_thb"] * factor, -1)

    close_arr = df["Close_THB"].values.astype(float)
    high_arr = df["High_THB"].values.astype(float)
    low_arr = df["Low_THB"].values.astype(float)
    n = len(df)

    # EMA 21, 50, 200 (สูตรเดียวกับ Excel)
    ema21 = np.zeros(n)
    ema50 = np.zeros(n)
    ema200 = np.zeros(n)
    ema21[0] = ema50[0] = ema200[0] = close_arr[0]
    for i in range(1, n):
        ema21[i] = close_arr[i] * (2.0 / 22.0) + ema21[i - 1] * (1.0 - 2.0 / 22.0)
        ema50[i] = close_arr[i] * (2.0 / 51.0) + ema50[i - 1] * (1.0 - 2.0 / 51.0)
        ema200[i] = close_arr[i] * (2.0 / 201.0) + ema200[i - 1] * (1.0 - 2.0 / 201.0)

    df["EMA_21"] = ema21
    df["EMA_50"] = ema50
    df["EMA_200"] = ema200

    # Wilder's RSI 14
    gain = np.zeros(n)
    loss = np.zeros(n)
    for i in range(1, n):
        diff = close_arr[i] - close_arr[i - 1]
        gain[i] = diff if diff > 0 else 0.0
        loss[i] = -diff if diff < 0 else 0.0

    avg_gain = np.full(n, np.nan)
    avg_loss = np.full(n, np.nan)
    rsi14 = np.full(n, 50.0)
    if n > 14:
        avg_gain[14] = np.mean(gain[1:15])
        avg_loss[14] = np.mean(loss[1:15])
        rsi14[14] = 100.0 if avg_loss[14] == 0 else 100.0 - (100.0 / (1.0 + avg_gain[14] / avg_loss[14]))
        for i in range(15, n):
            avg_gain[i] = (avg_gain[i - 1] * 13.0 + gain[i]) / 14.0
            avg_loss[i] = (avg_loss[i - 1] * 13.0 + loss[i]) / 14.0
            rsi14[i] = 100.0 if avg_loss[i] == 0 else 100.0 - (100.0 / (1.0 + avg_gain[i] / avg_loss[i]))
    df["RSI_14"] = rsi14

    # Wilder's ATR 14
    tr = np.zeros(n)
    tr[0] = high_arr[0] - low_arr[0]
    for i in range(1, n):
        tr[i] = max(
            high_arr[i] - low_arr[i],
            abs(high_arr[i] - close_arr[i - 1]),
            abs(low_arr[i] - close_arr[i - 1]),
        )
    atr14 = np.full(n, np.nan)
    if n > 14:
        atr14[14] = np.mean(tr[1:15])
        for i in range(15, n):
            atr14[i] = (atr14[i - 1] * 13.0 + tr[i]) / 14.0
    else:
        atr14[:] = np.mean(tr)
    df["ATR_14"] = atr14
    return df


def compute_dashboard_metrics(hsh: dict, df: pd.DataFrame, factor: float = DEFAULT_FACTOR) -> dict:
    """คำนวณทุกช่องบน Dashboard ให้ตรงกับไฟล์ Excel และคู่มือเทรด 2 เฟส"""
    now_bkk = datetime.now(BKK_TZ)
    is_weekend = now_bkk.weekday() in (5, 6)
    status = "WEEKEND CLOSED" if is_weekend else "MARKET OPEN"

    sell = hsh["sell"]
    buyback = hsh["buy"]
    spread = sell - buyback if sell > 0 else 80

    latest = df.iloc[-1]
    prev_bar = df.iloc[-2] if len(df) >= 2 else latest

    xau_usd = float(latest["xau_close"])
    usd_thb = float(latest["usd_thb"])
    bar_o = float(latest["Open_THB"])
    bar_h = float(latest["High_THB"])
    bar_l = float(latest["Low_THB"])
    bar_c = float(latest["Close_THB"])

    bar_change_pct = ((bar_c - bar_o) / bar_o * 100.0) if bar_o else 0.0
    thb_change_pct = ((usd_thb - float(prev_bar["usd_thb"])) / float(prev_bar["usd_thb"]) * 100.0) if prev_bar["usd_thb"] else 0.0

    # โมเดลราคา & ค่าชดเชยพรีเมียมเงินบาท (C4, C6, C7)
    raw_model = round(xau_usd * usd_thb * factor, -1)
    suggest_adj = (sell - raw_model) if sell > 0 else 0.0
    est_sell = round((xau_usd * usd_thb * factor) + suggest_adj, -1)
    basis = (sell - est_sell) if sell > 0 else 0.0

    # Prev Day High / Low / Close (C17, E17, C18)
    latest_date = df.index[-1].date()
    prev_days = df[df.index.date < latest_date]
    if len(prev_days) > 0:
        prev_d_date = prev_days.index[-1].date()
        prev_day_df = prev_days[prev_days.index.date == prev_d_date]
        prev_d_high = float(prev_day_df["High_THB"].max())
        prev_d_low = float(prev_day_df["Low_THB"].min())
        prev_d_close = float(prev_day_df["Close_THB"].iloc[-1])
    else:
        prev_d_high, prev_d_low, prev_d_close = bar_h, bar_l, bar_c

    change_vs_prev = (sell - prev_d_close) if sell > 0 else 0.0

    # Indicators (C14, E14, C15, E15, C16, E16)
    ema21 = round(float(latest["EMA_21"]))
    ema50 = round(float(latest["EMA_50"]))
    ema200 = round(float(latest["EMA_200"]))
    rsi14 = round(float(latest["RSI_14"]), 2)
    atr14 = round(float(latest["ATR_14"]))
    volatility = "HIGH" if atr14 > 500 else ("LOW" if atr14 < 200 else "NORMAL")

    # Trend & Regime (C12, E12, C13, E13)
    model_unadj = est_sell - suggest_adj
    if model_unadj > ema21 and ema21 > ema50:
        h1_confirmed = "BULL"
    elif model_unadj < ema21 and ema21 < ema50:
        h1_confirmed = "BEAR"
    else:
        h1_confirmed = "MIXED"

    if model_unadj > ema200:
        d1_trend = "BULL"
    elif model_unadj < ema200:
        d1_trend = "BEAR"
    else:
        d1_trend = "MIXED"

    local_trend = h1_confirmed
    if h1_confirmed == "BULL" and d1_trend == "BULL":
        regime = "BULL TREND"
    elif h1_confirmed == "BEAR" and d1_trend == "BEAR":
        regime = "BEAR TREND"
    elif (h1_confirmed == "BULL" and d1_trend == "BEAR") or (h1_confirmed == "BEAR" and d1_trend == "BULL"):
        regime = "H1/D1 CONFLICT"
    else:
        regime = "MIXED / TRANSITION"

    # Swing Range & Fibonacci 240 bars (ล็อกวัดย่อหาแนวรับ High -> Low ตลอดเวลา)
    sub_240 = df.tail(240)
    range_high = float(sub_240["High_THB"].max())
    range_low = float(sub_240["Low_THB"].min())
    swing_diff = range_high - range_low

    fib_382 = round(range_high - swing_diff * 0.382, -1)
    fib_500 = round(range_high - swing_diff * 0.500, -1)
    fib_618 = round(range_high - swing_diff * 0.618, -1)

    fib_382_500_str = f"{fib_382:,.0f} / {fib_500:,.0f} (SUP)"

    # Setup & Two-Phase Trade Plan (ตามคู่มือ 2 เฟส)
    if h1_confirmed == "BULL" and d1_trend == "BULL" and rsi14 > 50:
        setup = "BUY SETUP"
    elif h1_confirmed == "BULL" and d1_trend == "MIXED" and rsi14 > 55:
        setup = "SWING BUY"
    elif h1_confirmed == "BEAR" and d1_trend == "BEAR" and rsi14 < 50:
        setup = "SELL SETUP"
    elif h1_confirmed == "BEAR" and d1_trend == "MIXED" and rsi14 < 45:
        setup = "SWING SELL"
    else:
        setup = "WAIT"

    current_sell = sell if sell > 0 else est_sell
    current_buyback = buyback if buyback > 0 else (current_sell - spread)
    bar_l_4h = float(df["Low_THB"].tail(4).min())

    two_phase = build_two_phase_plan(
        sell_price=current_sell,
        buyback_price=current_buyback,
        spread=spread,
        regime=h1_confirmed,
        rsi_1h=rsi14,
        atr_1h=atr14,
        ema21_1h=ema21,
        ema50_1h=ema50,
        ema200_1h=ema200,
        prev_d_high=prev_d_high,
        prev_d_low=prev_d_low,
        bar_l_4h=bar_l_4h,
        fib382=fib_382,
        fib500=fib_500,
        fib618=fib_618,
        range_low=range_low,
        total_capital=DEFAULT_CAPITAL,
    )

    plan = "2-PHASE BUY" if not two_phase["block_new_buy"] else "WAIT / FAST CLOSE"
    entry = two_phase["phase1"]["grid1_entry"]
    stop_loss = two_phase["phase2"]["trigger_below"]
    tp1 = entry + 260 + int(spread)
    tp2 = entry + 340 + int(spread)

    source_time_str = df.index[-1].strftime("%d/%m %H:%M")

    return {
        "status": status,
        "source_time": source_time_str,
        "hsh_time": hsh["str_time"],
        "est_sell": est_sell,
        "change_vs_prev": change_vs_prev,
        "gold_now_sell": sell,
        "buyback": buyback,
        "basis_vs_model": basis,
        "spread": spread,
        "suggest_thb_adj": suggest_adj,
        "factor": factor,
        "bar_o": bar_o,
        "bar_h": bar_h,
        "bar_l": bar_l,
        "bar_c": bar_c,
        "xau_usd": round(xau_usd, 2),
        "bar_change_pct": round(bar_change_pct, 2),
        "usd_thb": round(usd_thb, 2),
        "thb_change_pct": round(thb_change_pct, 2),
        "h1_confirmed": h1_confirmed,
        "d1_trend": d1_trend,
        "local_trend": local_trend,
        "regime": regime,
        "ema21": ema21,
        "ema50": ema50,
        "ema200": ema200,
        "rsi14": rsi14,
        "atr14": atr14,
        "volatility": volatility,
        "prev_d_high": prev_d_high,
        "prev_d_low": prev_d_low,
        "prev_d_close": prev_d_close,
        "range_high": range_high,
        "range_low": range_low,
        "fib_382_500": fib_382_500_str,
        "fib_618": fib_618,
        "setup": setup,
        "plan": plan,
        "entry": entry,
        "stop_loss": stop_loss,
        "tp1": tp1,
        "tp2": tp2,
        "two_phase": two_phase,
        "default_capital": DEFAULT_CAPITAL,
        "default_risk_pct": DEFAULT_RISK_PCT,
        "error": None,
    }


def refresh_all_data(force_history: bool = False):
    global cached_history_df, last_history_fetch_ts, dashboard_state
    now_ts = time.time()

    hsh = fetch_hsh_price()
    if force_history or cached_history_df is None or (now_ts - last_history_fetch_ts > 300):
        cached_history_df = build_calc_history(DEFAULT_FACTOR)
        last_history_fetch_ts = now_ts

    metrics = compute_dashboard_metrics(hsh, cached_history_df, DEFAULT_FACTOR)
    with state_lock:
        dashboard_state.update(metrics)
    return metrics


def background_worker():
    last_alert_setup = "WAIT"
    while True:
        try:
            metrics = refresh_all_data(force_history=False)
            setup = metrics["setup"]
            if setup != last_alert_setup and setup != "WAIT":
                tp = metrics.get("two_phase", {})
                p1 = tp.get("phase1", {})
                p2 = tp.get("phase2", {})
                now_str = datetime.now(BKK_TZ).strftime("%d/%m %H:%M:%S")
                lines = [
                    "[Gold Now 96.5% 2-Phase Alert]",
                    f"สัญญาณ: {setup} ({metrics['plan']})",
                    f"ขายออก: {metrics['gold_now_sell']:,.0f} | รับซื้อคืน: {metrics['buyback']:,.0f}",
                    f"Regime: {metrics['regime']} | RSI(1H): {metrics['rsi14']:.2f}",
                    f"เฟส 1: ไม้ 1 @ {p1.get('grid1_entry', 0):,.0f} | ไม้ 2 @ {p1.get('grid2_entry', 0):,.0f}",
                    f"เป้า BB ไม้ 1: {p1.get('grid1_tp_buyback', '-')} | ขายรวบ: {p1.get('sell_all_buyback', '-')}",
                    f"ปลดล็อกเฟส 2 ต่ำกว่า: {p2.get('trigger_below', 0):,.0f} (ไม้ 3 @ {p2.get('grid3_entry', 0):,.0f})",
                    f"เวลา: {now_str}",
                ]
                send_telegram_alert(chr(10).join(lines))
                last_alert_setup = setup
        except Exception as e:
            print(f"[Worker Error] {e}")
            with state_lock:
                dashboard_state["error"] = str(e)
        time.sleep(15)


if os.environ.get("DISABLE_WORKER") != "1":
    threading.Thread(target=background_worker, daemon=True).start()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/dashboard")
def api_dashboard():
    force = request.args.get("force") == "1"
    if force:
        try:
            refresh_all_data(force_history=True)
        except Exception as e:
            with state_lock:
                dashboard_state["error"] = str(e)
    with state_lock:
        return jsonify(dict(dashboard_state))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
