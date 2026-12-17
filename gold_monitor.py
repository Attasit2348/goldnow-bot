import os
import json
import time
import threading
from datetime import datetime, timezone, timedelta
import requests
from flask import Blueprint, request, jsonify, Response

monitor_bp = Blueprint("gold_monitor", __name__, url_prefix="/monitor")

# ==================== 1. การตั้งค่าระบบและค่าเริ่มต้น ====================
API_URL = "https://apicheckpricev3.huasengheng.com/api/Values/GetPrice"
CONFIG_FILE = "gold_monitor_config.json"
FETCH_INTERVAL = 10  # ดึงราคาทุกๆ 10 วินาที (ใช้เมื่อ auto_fetch=True)
TH_TZ = timezone(timedelta(hours=7))

# รองรับทั้งชื่อ Env ของ app.py และ gold_monitor.py (ถ้าตั้งบน Render จะใช้ค่านี้เป็นหลักเสมอ)
ENV_TG_TOKEN = (os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("TG_BOT_TOKEN") or "").strip()
ENV_TG_CHAT = (os.environ.get("TELEGRAM_CHAT_ID") or os.environ.get("TG_CHAT_ID") or "").strip()

state_lock = threading.Lock()

config = {
    "buy": float(os.environ.get("BUY_PRICE", 61000)),
    "watch": float(os.environ.get("WATCH_PRICE", 60500)),
    "sell": float(os.environ.get("SELL_PRICE", 60000)),
    "buz_en": os.environ.get("BUZ_EN", "1") == "1",
    "buz_vol": int(os.environ.get("BUZ_VOL", 80)),
    "tg_token": "",
    "tg_chat": "",
}

market_state = {
    "sell_price": 0.0,       # ราคาขายออก (ร้านขาย / เราซื้อ)
    "buy_price": 0.0,        # ราคารับซื้อคืน (ร้านรับซื้อ / เราขาย)
    "prev_sell_price": 0.0,
    "movement": "SAME",      # UP, DOWN, SAME
    "last_update": "--:--:--",
    "alert_event_id": 0,
    "alert_type": "NONE",    # BUY, WATCH, SELL
    "watch_led_until": 0.0,
}

buy_alert_sent = False
watch_alert_sent = False
sell_alert_sent = False
worker_started = False


def get_th_time_str() -> str:
    return datetime.now(TH_TZ).strftime("%H:%M:%S")


def get_tg_token() -> str:
    return ENV_TG_TOKEN if ENV_TG_TOKEN else str(config.get("tg_token", "")).strip()


def get_tg_chat() -> str:
    return ENV_TG_CHAT if ENV_TG_CHAT else str(config.get("tg_chat", "")).strip()


def load_config():
    global config
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                for key in ("buy", "watch", "sell", "buz_en", "buz_vol"):
                    if key in saved:
                        config[key] = saved[key]
                # อ่าน Token/Chat จากไฟล์เฉพาะกรณีไม่ได้ตั้ง Environment Variable บน Render
                if not ENV_TG_TOKEN and saved.get("tg_token"):
                    config["tg_token"] = str(saved["tg_token"]).strip()
                if not ENV_TG_CHAT and saved.get("tg_chat"):
                    config["tg_chat"] = str(saved["tg_chat"]).strip()
        except Exception as e:
            print(f"[GoldMonitor Config Load Error] {type(e).__name__}")


def save_config():
    try:
        to_save = {
            "buy": config["buy"],
            "watch": config["watch"],
            "sell": config["sell"],
            "buz_en": config["buz_en"],
            "buz_vol": config["buz_vol"],
        }
        # ไม่เขียน Token/Chat ลงไฟล์ JSON หากตั้งผ่าน Render Environment Variable
        if not ENV_TG_TOKEN and config.get("tg_token"):
            to_save["tg_token"] = str(config["tg_token"]).strip()
        if not ENV_TG_CHAT and config.get("tg_chat"):
            to_save["tg_chat"] = str(config["tg_chat"]).strip()

        tmp_file = CONFIG_FILE + ".tmp"
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(to_save, f, ensure_ascii=False, indent=2)
        os.replace(tmp_file, CONFIG_FILE)
    except Exception as e:
        print(f"[GoldMonitor Config Save Error] {type(e).__name__}")


# ==================== 2. ระบบแจ้งเตือน Telegram ====================
def is_telegram_ready() -> bool:
    return len(get_tg_token()) > 15 and len(get_tg_chat()) > 2


def send_telegram_message(message: str) -> tuple[bool, str]:
    token = get_tg_token()
    chat = get_tg_chat()
    if len(token) <= 15 or len(chat) <= 2:
        return False, "ยังไม่ได้ตั้งค่า Bot Token หรือ Chat ID"

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat,
        "text": message,
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        if resp.status_code == 200:
            return True, "OK"
        print(f"[GoldMonitor Telegram Error] HTTP {resp.status_code}")
        return False, f"Telegram ปฏิเสธคำขอ (HTTP {resp.status_code})"
    except Exception as e:
        # ใช้เฉพาะชื่อ exception เพื่อกัน URL ที่มี Token หลุดลง Logs
        print(f"[GoldMonitor Telegram Error] {type(e).__name__}")
        return False, f"เชื่อมต่อ Telegram ไม่ได้ ({type(e).__name__})"


def check_price_alerts():
    global buy_alert_sent, watch_alert_sent, sell_alert_sent

    cur_sell = market_state["sell_price"]  # ขายออก (เราซื้อ)
    cur_buy = market_state["buy_price"]    # รับซื้อ (เราขาย)
    prev = market_state["prev_sell_price"]
    if cur_sell <= 0:
        return

    t_buy = float(config["buy"])
    t_watch = float(config["watch"])
    t_sell = float(config["sell"])

    price_lines = (
        f"ขายออก (เราซื้อ): {int(round(cur_sell)):,} บาท\n"
        f"รับซื้อคืน (เราขาย): {int(round(cur_buy)):,} บาท\n"
    )

    # 1. ถึงจุดซื้อ (Buy Target)
    if t_buy > 0 and cur_sell <= t_buy:
        if not buy_alert_sent:
            buy_alert_sent = True
            market_state["alert_event_id"] += 1
            market_state["alert_type"] = "BUY"
            msg = (
                f"🟢 แจ้งเตือนราคาทองคำ (ถึงจุดซื้อ)\n"
                f"{price_lines}"
                f"เป้าหมายซื้อ: <= {int(round(t_buy)):,} บาท"
            )
            threading.Thread(target=send_telegram_message, args=(msg,), daemon=True).start()
    else:
        buy_alert_sent = False

    # 2. ถึงจุดขาย (Sell Target)
    if t_sell > 0 and cur_sell >= t_sell:
        if not sell_alert_sent:
            sell_alert_sent = True
            market_state["alert_event_id"] += 1
            market_state["alert_type"] = "SELL"
            msg = (
                f"🔴 แจ้งเตือนราคาทองคำ (ถึงจุดขาย)\n"
                f"{price_lines}"
                f"เป้าหมายขาย: >= {int(round(t_sell)):,} บาท"
            )
            threading.Thread(target=send_telegram_message, args=(msg,), daemon=True).start()
    else:
        sell_alert_sent = False

    # 3. จุดเฝ้าระวัง (Watch Target - แตะราคาหรือวิ่งตัดผ่านทั้งขึ้นและลง)
    if t_watch > 0:
        exact_hit = abs(cur_sell - t_watch) < 0.5
        cross_up = prev > 0 and prev < t_watch and cur_sell >= t_watch
        cross_down = prev > 0 and prev > t_watch and cur_sell <= t_watch

        if exact_hit or cross_up or cross_down:
            if not watch_alert_sent:
                watch_alert_sent = True
                market_state["watch_led_until"] = time.time() + 15.0
                market_state["alert_event_id"] += 1
                market_state["alert_type"] = "WATCH"

                dir_text = "แตะแนวเฝ้าระวัง"
                if cross_up and not exact_hit:
                    dir_text = "ตัดขึ้นผ่านแนวเฝ้าระวัง ▲"
                elif cross_down and not exact_hit:
                    dir_text = "ตัดลงผ่านแนวเฝ้าระวัง ▼"

                msg = (
                    f"🟡 แจ้งเตือนจุดเฝ้าระวัง ({dir_text})\n"
                    f"{price_lines}"
                    f"จุดเฝ้าระวัง: {int(round(t_watch)):,} บาท\n"
                    f"(เป้าซื้อ: {int(round(t_buy)):,} | เป้าขาย: {int(round(t_sell)):,})"
                )
                threading.Thread(target=send_telegram_message, args=(msg,), daemon=True).start()
        else:
            watch_alert_sent = False


# ==================== 3. ฟังก์ชันอัปเดตราคา (รองรับทั้งดึงเองและรับจาก app.py) ====================
def update_gold_price(new_sell: float, new_buy: float):
    """เรียกใช้ฟังก์ชันนี้จาก app.py เดิมได้ทันทีหากมีตัวดึงราคาอยู่แล้ว"""
    if new_sell <= 0:
        return
    with state_lock:
        cur = market_state["sell_price"]
        if cur > 0:
            if new_sell > cur:
                market_state["movement"] = "UP"
            elif new_sell < cur:
                market_state["movement"] = "DOWN"
            else:
                market_state["movement"] = "SAME"

        market_state["prev_sell_price"] = cur
        market_state["sell_price"] = new_sell
        market_state["buy_price"] = new_buy
        market_state["last_update"] = get_th_time_str()
        check_price_alerts()


def fetch_gold_price():
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
    try:
        resp = requests.get(API_URL, headers=headers, timeout=10)
        if resp.status_code != 200:
            return
        data = resp.json()
        item = data[0] if isinstance(data, list) and len(data) > 0 else data

        raw_sell = str(item.get("Sell", "")).replace(",", "").strip()
        raw_buy = str(item.get("Buy", "")).replace(",", "").strip()

        if not raw_sell or raw_sell == "null":
            return

        new_sell = float(raw_sell)
        new_buy = float(raw_buy) if raw_buy and raw_buy != "null" else 0.0
        update_gold_price(new_sell, new_buy)
    except Exception as e:
        print(f"[GoldMonitor Fetch Error] {type(e).__name__}")


def price_monitor_loop():
    while True:
        fetch_gold_price()
        time.sleep(FETCH_INTERVAL)


def start_monitor_worker(auto_fetch: bool = True):
    global worker_started
    if not worker_started:
        worker_started = True
        load_config()
        if auto_fetch:
            t = threading.Thread(target=price_monitor_loop, daemon=True)
            t.start()


# ==================== 4. PWA Frontend (HTML/CSS/JS) ====================
INDEX_HTML = """<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
  <meta name="theme-color" content="#0f172a">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
  <meta name="apple-mobile-web-app-title" content="GOLD96.5">
  <link rel="manifest" href="/monitor/manifest.json">
  <title>GOLD96.5 Power by ATTASIT</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background-color: #0f172a; color: #f8fafc; display: flex; justify-content: center; padding: 16px; min-height: 100vh; }
    .card { background: #1e293b; border-radius: 18px; padding: 20px; width: 100%; max-width: 420px; box-shadow: 0 10px 25px rgba(0,0,0,0.5); border: 1px solid #334155; }
    h2 { font-size: 20px; text-align: center; margin-bottom: 14px; color: #facc15; }
    .status-bar { display: flex; justify-content: space-between; align-items: center; background: #0f172a; padding: 8px 12px; border-radius: 10px; margin-bottom: 12px; font-size: 12px; border: 1px solid #334155; color: #94a3b8; gap: 6px; flex-wrap: wrap; }
    .badge { font-weight: 600; color: #38bdf8; }
    .audio-banner { background: #334155; color: #facc15; padding: 10px 12px; border-radius: 10px; font-size: 13px; text-align: center; margin-bottom: 14px; cursor: pointer; border: 1px dashed #facc15; font-weight: 600; }
    .audio-banner.unlocked { background: rgba(34, 197, 94, 0.15); color: #4ade80; border: 1px solid #22c55e; }
    .price-box { background: #0f172a; border-radius: 12px; padding: 14px; text-align: center; margin-bottom: 20px; border: 1px solid #475569; }
    .led-row { display: flex; justify-content: center; align-items: center; gap: 10px; margin-bottom: 10px; }
    .led-dot { width: 14px; height: 14px; border-radius: 50%; background: #334155; transition: 0.15s; }
    .led-green { background: #22c55e; box-shadow: 0 0 12px #22c55e; }
    .led-red { background: #ef4444; box-shadow: 0 0 12px #ef4444; }
    .led-yellow { background: #facc15; box-shadow: 0 0 14px #facc15; }
    @keyframes blinkAnim { 0%, 100% { opacity: 1; } 50% { opacity: 0.15; } }
    .blink { animation: blinkAnim 0.45s infinite; }
    .led-label { font-size: 12px; color: #cbd5e1; font-weight: 600; }
    .price-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 10px; }
    .price-col { background: #1e293b; border-radius: 10px; padding: 12px 6px; border: 1px solid #334155; }
    .price-col-title { font-size: 12px; color: #cbd5e1; font-weight: 600; }
    .price-col-hint { font-size: 11px; color: #94a3b8; margin-bottom: 4px; }
    .price-val-sell { font-size: 25px; font-weight: bold; color: #38bdf8; }
    .price-val-buy { font-size: 25px; font-weight: bold; color: #fbbf24; }
    .meta-row { display: flex; justify-content: space-between; align-items: center; padding: 4px 6px 0; font-size: 13px; }
    .spread-text { color: #94a3b8; }
    .movement { font-weight: 600; }
    .movement.up { color: #4ade80; }
    .movement.down { color: #f87171; }
    .movement.same { color: #94a3b8; }
    .form-group { margin-bottom: 14px; }
    label { display: block; font-size: 14px; margin-bottom: 6px; color: #cbd5e1; }
    input[type="number"], input[type="text"], input[type="password"] { width: 100%; padding: 11px 14px; background: #0f172a; border: 1px solid #475569; border-radius: 10px; color: #fff; font-size: 15px; outline: none; }
    input[type="number"]:focus, input[type="text"]:focus, input[type="password"]:focus { border-color: #38bdf8; }
    input:disabled { opacity: 0.55; cursor: not-allowed; }
    #watchPrice:focus { border-color: #facc15; }
    .secret-row { display: flex; gap: 8px; align-items: center; }
    .secret-row input { flex: 1; }
    .btn-toggle { width: auto; min-width: 62px; padding: 11px 10px; margin-top: 0; background: #334155; font-size: 13px; }
    .btn-toggle:active { background: #475569; }
    .field-hint { font-size: 11px; color: #94a3b8; margin-top: 5px; }
    .field-hint.ok { color: #4ade80; }
    .range-container { display: flex; align-items: center; gap: 12px; }
    input[type="range"] { flex: 1; accent-color: #38bdf8; height: 6px; }
    .bright-val { min-width: 44px; text-align: right; font-weight: bold; color: #38bdf8; font-size: 15px; }
    .toggle-row { display: flex; justify-content: space-between; align-items: center; background: #0f172a; padding: 11px 14px; border-radius: 10px; border: 1px solid #475569; margin-bottom: 12px; }
    .toggle-row span { font-size: 14px; color: #e2e8f0; }
    input[type="checkbox"] { width: 20px; height: 20px; accent-color: #38bdf8; cursor: pointer; }
    .divider { border-top: 1px solid #334155; margin: 18px 0 14px; padding-top: 12px; font-size: 14px; font-weight: bold; color: #38bdf8; }
    button { width: 100%; padding: 13px; background: #0284c7; color: #fff; border: none; border-radius: 10px; font-size: 16px; font-weight: bold; cursor: pointer; transition: 0.2s; margin-top: 6px; }
    button:active { background: #0369a1; transform: scale(0.98); }
    .btn-row { display: flex; gap: 8px; margin-top: 10px; }
    .btn-test { background: #334155; font-size: 13px; padding: 11px 8px; margin-top: 0; flex: 1; }
    .btn-test:active { background: #475569; }
    .toast { position: fixed; bottom: 25px; left: 50%; transform: translateX(-50%); background: #22c55e; color: #fff; padding: 10px 20px; border-radius: 20px; font-size: 14px; opacity: 0; transition: opacity 0.3s; pointer-events: none; z-index: 99; white-space: nowrap; max-width: 92vw; overflow: hidden; text-overflow: ellipsis; }
    .toast.show { opacity: 1; }
  </style>
</head>
<body>
  <div class="card">
    <h2>🏆 GOLD96.5 Power by ATTASIT</h2>

    <div class="status-bar">
      <span id="updateTime">🕒 --:--:--</span>
      <span class="badge" id="tgStatus">✈️ TG: --</span>
      <span class="badge" id="sndStatus">🔊 เสียง: --</span>
    </div>

    <div class="audio-banner" id="audioBanner" onclick="unlockAudio()">
      👆 แตะตรงนี้ 1 ครั้งเพื่อเปิดระบบเสียงเตือน
    </div>

    <div class="price-box">
      <div class="led-row">
        <div class="led-dot" id="ledDot"></div>
        <span class="led-label" id="ledLabel">สถานะปกติ</span>
      </div>

      <div class="price-grid">
        <div class="price-col">
          <div class="price-col-title">ขายออก</div>
          <div class="price-col-hint">(ราคาเราซื้อ)</div>
          <div class="price-val-sell" id="curSellPrice">--</div>
        </div>
        <div class="price-col">
          <div class="price-col-title">รับซื้อคืน</div>
          <div class="price-col-hint">(ราคาเราขาย)</div>
          <div class="price-val-buy" id="curBuyPrice">--</div>
        </div>
      </div>

      <div class="meta-row">
        <span class="spread-text" id="spreadText">ส่วนต่าง: -- บาท</span>
        <span class="movement" id="movementText">กำลังโหลด...</span>
      </div>
    </div>

    <div class="form-group">
      <label>🔴 ราคาเป้าหมายขาย (Sell Target):</label>
      <input type="number" id="sellPrice" step="50" placeholder="เช่น 60240">
    </div>

    <div class="form-group">
      <label>🟡 ราคาจุดเฝ้าระวัง (Watch Target):</label>
      <input type="number" id="watchPrice" step="50" placeholder="เช่น 58950">
    </div>

    <div class="form-group">
      <label>🟢 ราคาเป้าหมายซื้อ (Buy Target):</label>
      <input type="number" id="buyPrice" step="50" placeholder="เช่น 58490">
    </div>

    <div class="divider">🔔 ตั้งค่าเสียงแจ้งเตือนบนมือถือ</div>

    <div class="toggle-row">
      <span>เปิดใช้งานเสียงแจ้งเตือน</span>
      <input type="checkbox" id="buzEnable" onchange="updateAudioBanner()">
    </div>

    <div class="form-group">
      <label>🔊 ระดับความดังเสียง (0 - 100%):</label>
      <div class="range-container">
        <input type="range" id="buzVol" min="0" max="100" oninput="document.getElementById('volVal').innerText = this.value + '%'; updateAudioBanner();">
        <span class="bright-val" id="volVal">--%</span>
      </div>
    </div>

    <div class="divider">✈️ ตั้งค่าแจ้งเตือน Telegram (24 ชม.)</div>

    <div class="form-group">
      <label>Bot Token:</label>
      <div class="secret-row">
        <input type="password" id="tgToken" autocomplete="new-password" spellcheck="false" placeholder="วาง Token ใหม่เพื่อเปลี่ยนค่า">
        <button type="button" class="btn-toggle" id="toggleTgToken" onclick="toggleSecret('tgToken', 'toggleTgToken')">แสดง</button>
      </div>
      <div class="field-hint" id="tgTokenHint">กำลังตรวจสอบสถานะ...</div>
    </div>

    <div class="form-group">
      <label>Chat ID:</label>
      <div class="secret-row">
        <input type="password" id="tgChat" autocomplete="new-password" spellcheck="false" placeholder="วาง Chat ID ใหม่เพื่อเปลี่ยนค่า">
        <button type="button" class="btn-toggle" id="toggleTgChat" onclick="toggleSecret('tgChat', 'toggleTgChat')">แสดง</button>
      </div>
      <div class="field-hint" id="tgChatHint">กำลังตรวจสอบสถานะ...</div>
    </div>

    <button onclick="saveSettings()">💾 บันทึกการตั้งค่าทั้งหมด</button>
    <div class="btn-row">
      <button class="btn-test" onclick="testBuzzer()">🔊 ทดสอบเสียง</button>
      <button class="btn-test" onclick="testTelegram()">📨 ทดสอบ Telegram</button>
    </div>
  </div>

  <div class="toast" id="toast">บันทึกข้อมูลสำเร็จ!</div>

  <script>
    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.register('/monitor/sw.js').catch(() => {});
    }

    let audioCtx = null;
    let lastAlertId = null;
    let wakeLock = null;

    function toggleSecret(inputId, btnId) {
      const el = document.getElementById(inputId);
      const btn = document.getElementById(btnId);
      if (!el || !btn || el.disabled) return;
      const isHidden = el.type === 'password';
      el.type = isHidden ? 'text' : 'password';
      btn.innerText = isHidden ? 'ซ่อน' : 'แสดง';
    }

    function ensureAudioCtx() {
      if (!audioCtx) {
        const AC = window.AudioContext || window.webkitAudioContext;
        if (!AC) return null;
        audioCtx = new AC();
        audioCtx.addEventListener('statechange', updateAudioBanner);
      }
      return audioCtx;
    }

    function updateAudioBanner() {
      const banner = document.getElementById('audioBanner');
      if (!banner) return;
      const enabled = document.getElementById('buzEnable').checked;
      const vol = Number(document.getElementById('buzVol').value || 0);

      if (!enabled || vol <= 0) {
        banner.innerText = '🔇 ปิดเสียงเตือนอยู่ (ติ๊กเปิดเสียงและตั้งความดังมากกว่า 0%)';
        banner.classList.remove('unlocked');
        return;
      }
      if (!audioCtx) {
        banner.innerText = '👆 แตะตรงนี้ 1 ครั้งเพื่อเปิดระบบเสียงเตือน';
        banner.classList.remove('unlocked');
        return;
      }
      if (audioCtx.state === 'running') {
        banner.innerText = '✅ ระบบเสียงพร้อมทำงานจริง (state: running)';
        banner.classList.add('unlocked');
      } else {
        banner.innerText = '⚠️ เบราว์เซอร์ยังระงับเสียง (' + audioCtx.state + ') — แตะที่นี่อีกครั้ง';
        banner.classList.remove('unlocked');
      }
    }

    async function requestWakeLock() {
      if ('wakeLock' in navigator && document.visibilityState === 'visible') {
        try {
          wakeLock = await navigator.wakeLock.request('screen');
        } catch (e) {}
      }
    }

    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'visible' && audioCtx && audioCtx.state === 'running') {
        requestWakeLock();
      }
      updateAudioBanner();
    });

    async function unlockAudio() {
      const ctx = ensureAudioCtx();
      if (!ctx) {
        showToast('เบราว์เซอร์นี้ไม่รองรับ Web Audio API', true);
        return false;
      }
      try {
        if (ctx.state === 'suspended') {
          await ctx.resume();
        }
        if (ctx.state === 'running') {
          // ปลุกฮาร์ดแวร์เสียงบนมือถือบางรุ่นด้วย buffer เงียบ 1 sample
          const buf = ctx.createBuffer(1, 1, 22050);
          const src = ctx.createBufferSource();
          src.buffer = buf;
          src.connect(ctx.destination);
          src.start(0);
          requestWakeLock();
        }
      } catch (e) {}
      updateAudioBanner();
      return ctx.state === 'running';
    }

    function playTone(freq, durationMs, delayMs, volPercent) {
      if (!audioCtx || audioCtx.state !== 'running' || volPercent <= 0) return;
      const startTime = audioCtx.currentTime + (delayMs / 1000);
      const osc = audioCtx.createOscillator();
      const gain = audioCtx.createGain();

      osc.type = 'square';
      osc.frequency.setValueAtTime(freq, startTime);

      const gainVal = (volPercent / 100) * 0.25;
      gain.gain.setValueAtTime(gainVal, startTime);
      gain.gain.exponentialRampToValueAtTime(0.001, startTime + (durationMs / 1000));

      osc.connect(gain);
      gain.connect(audioCtx.destination);

      osc.start(startTime);
      osc.stop(startTime + (durationMs / 1000));
    }

    async function playAlertPattern(type) {
      const enabled = document.getElementById('buzEnable').checked;
      const vol = Number(document.getElementById('buzVol').value || 0);
      if (!enabled) {
        if (type === 'TEST') showToast('กรุณาติ๊กเปิดใช้งานเสียงแจ้งเตือนก่อน', true);
        return false;
      }
      if (vol <= 0) {
        if (type === 'TEST') showToast('ความดังเสียงเป็น 0% กรุณาปรับขึ้นก่อน', true);
        return false;
      }

      if (!audioCtx) {
        updateAudioBanner();
        if (type === 'TEST') showToast('กรุณาแตะแถบเหลืองเปิดระบบเสียงก่อน', true);
        return false;
      }
      if (audioCtx.state === 'suspended') {
        try { await audioCtx.resume(); } catch (e) {}
      }
      updateAudioBanner();
      if (audioCtx.state !== 'running') {
        if (type === 'TEST') showToast('เบราว์เซอร์ยังระงับเสียง (' + audioCtx.state + ')', true);
        return false;
      }

      if (type === 'TEST') {
        playTone(2200, 130, 0, vol);
        playTone(2800, 160, 210, vol);
      } else if (type === 'BUY') {
        for (let r = 0; r < 3; r++) {
          let base = r * 950;
          playTone(1800, 140, base, vol);
          playTone(2200, 140, base + 240, vol);
        }
      } else if (type === 'WATCH') {
        for (let r = 0; r < 2; r++) {
          let base = r * 1100;
          playTone(2000, 240, base, vol);
          playTone(2000, 240, base + 380, vol);
        }
      } else if (type === 'SELL') {
        for (let r = 0; r < 3; r++) {
          let base = r * 1150;
          playTone(2500, 100, base, vol);
          playTone(3000, 100, base + 200, vol);
          playTone(3500, 100, base + 400, vol);
        }
      }
      return true;
    }

    function showToast(msg, isError = false) {
      let toast = document.getElementById('toast');
      toast.innerText = msg;
      toast.style.background = isError ? '#ef4444' : '#22c55e';
      toast.classList.add('show');
      setTimeout(() => toast.classList.remove('show'), 2800);
    }

    function updateLedUI(ledState) {
      const dot = document.getElementById('ledDot');
      const label = document.getElementById('ledLabel');
      dot.className = 'led-dot';

      if (ledState === 'GREEN_SOLID') {
        dot.classList.add('led-green');
        label.innerText = 'ถึงเป้าหมายซื้อ (Buy Zone)';
      } else if (ledState === 'RED_SOLID') {
        dot.classList.add('led-red');
        label.innerText = 'ถึงเป้าหมายขาย (Sell Zone)';
      } else if (ledState === 'YELLOW_BLINK') {
        dot.classList.add('led-yellow', 'blink');
        label.innerText = 'ใกล้จุดเฝ้าระวัง (±50 บาท)';
      } else if (ledState === 'GREEN_BLINK') {
        dot.classList.add('led-green', 'blink');
        label.innerText = 'ราคาปรับขึ้น';
      } else if (ledState === 'RED_BLINK') {
        dot.classList.add('led-red', 'blink');
        label.innerText = 'ราคาปรับลง';
      } else {
        label.innerText = 'ราคาทรงตัว';
      }
    }

    function applySecretFieldState(inputId, btnId, hintId, isSet, fromEnv) {
      const input = document.getElementById(inputId);
      const btn = document.getElementById(btnId);
      const hint = document.getElementById(hintId);

      if (fromEnv) {
        input.disabled = true;
        btn.disabled = true;
        input.placeholder = '🔒 ล็อกใช้งานผ่าน Render Env แล้ว';
        hint.innerText = '✅ ปลอดภัย: อ่านค่าจาก Environment Variable (ไม่ส่งลงหน้าเว็บ)';
        hint.className = 'field-hint ok';
      } else {
        input.disabled = false;
        btn.disabled = false;
        if (isSet) {
          input.placeholder = 'บันทึกแล้ว (เว้นว่างเพื่อใช้ค่าเดิม)';
          hint.innerText = '✅ บันทึกค่าไว้บนเซิร์ฟเวอร์แล้ว (ไม่แสดงค่าจริงเพื่อความปลอดภัย)';
          hint.className = 'field-hint ok';
        } else {
          input.placeholder = 'ยังไม่ได้ตั้งค่า กรุณาวางข้อมูล';
          hint.innerText = '⚠️ ยังไม่ได้กำหนดค่า (แนะนำให้ตั้งผ่าน Render Environment)';
          hint.className = 'field-hint';
        }
      }
    }

    function refreshData(isInitial = false) {
      fetch('/monitor/api/status')
        .then(res => res.json())
        .then(data => {
          document.getElementById('curSellPrice').innerText = Number(data.sell_price).toLocaleString();
          document.getElementById('curBuyPrice').innerText = Number(data.buy_price).toLocaleString();
          document.getElementById('spreadText').innerText = 'ส่วนต่าง: ' + Number(data.spread).toLocaleString() + ' บาท';
          document.getElementById('updateTime').innerText = '🕒 ' + data.last_update;

          let tgEl = document.getElementById('tgStatus');
          tgEl.innerText = data.tg_ready ? '✈️ TG: พร้อม' : '✈️ TG: ปิด';
          tgEl.style.color = data.tg_ready ? '#4ade80' : '#facc15';

          let sndEl = document.getElementById('sndStatus');
          if (data.buz_en && data.buz_vol > 0) {
            sndEl.innerText = `🔊 เสียง: ${data.buz_vol}%`;
            sndEl.style.color = '#4ade80';
          } else {
            sndEl.innerText = '🔇 ปิดเสียง';
            sndEl.style.color = '#f87171';
          }

          let movEl = document.getElementById('movementText');
          if (data.movement === 'UP') {
            movEl.innerText = '▲ ราคาปรับขึ้น';
            movEl.className = 'movement up';
          } else if (data.movement === 'DOWN') {
            movEl.innerText = '▼ ราคาปรับลง';
            movEl.className = 'movement down';
          } else {
            movEl.innerText = '● ราคาคงที่';
            movEl.className = 'movement same';
          }

          updateLedUI(data.led_state);
          applySecretFieldState('tgToken', 'toggleTgToken', 'tgTokenHint', data.tg_token_set, data.tg_token_from_env);
          applySecretFieldState('tgChat', 'toggleTgChat', 'tgChatHint', data.tg_chat_set, data.tg_chat_from_env);

          if (isInitial) {
            document.getElementById('buyPrice').value = data.buy;
            document.getElementById('watchPrice').value = data.watch;
            document.getElementById('sellPrice').value = data.sell;
            document.getElementById('buzEnable').checked = data.buz_en;
            document.getElementById('buzVol').value = data.buz_vol;
            document.getElementById('volVal').innerText = data.buz_vol + '%';
            lastAlertId = data.alert_event_id;
            updateAudioBanner();
          } else if (lastAlertId !== null && data.alert_event_id > lastAlertId) {
            lastAlertId = data.alert_event_id;
            playAlertPattern(data.alert_type);
          }
        })
        .catch(() => {});
    }

    refreshData(true);
    setInterval(() => refreshData(false), 5000);

    async function saveSettings() {
      await unlockAudio();
      const payload = {
        buy: Number(document.getElementById('buyPrice').value),
        watch: Number(document.getElementById('watchPrice').value),
        sell: Number(document.getElementById('sellPrice').value),
        buz_en: document.getElementById('buzEnable').checked,
        buz_vol: Number(document.getElementById('buzVol').value)
      };

      const tokenInput = document.getElementById('tgToken');
      const chatInput = document.getElementById('tgChat');
      if (!tokenInput.disabled && tokenInput.value.trim() !== '') {
        payload.tg_token = tokenInput.value.trim();
      }
      if (!chatInput.disabled && chatInput.value.trim() !== '') {
        payload.tg_chat = chatInput.value.trim();
      }

      fetch('/monitor/api/save', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      })
        .then(res => res.json())
        .then(() => {
          // เคลียร์ช่องและซ่อนกลับเป็น password เสมอหลังบันทึก
          tokenInput.value = '';
          tokenInput.type = 'password';
          document.getElementById('toggleTgToken').innerText = 'แสดง';
          chatInput.value = '';
          chatInput.type = 'password';
          document.getElementById('toggleTgChat').innerText = 'แสดง';

          showToast('บันทึกข้อมูลสำเร็จ!');
          refreshData(false);
        })
        .catch(() => showToast('บันทึกไม่สำเร็จ ลองใหม่อีกครั้ง', true));
    }

    async function testBuzzer() {
      const ok = await unlockAudio();
      if (!ok) {
        showToast('ปลดล็อกเสียงไม่สำเร็จ เช็กสิทธิ์ Sound ของเบราว์เซอร์', true);
        return;
      }
      const played = await playAlertPattern('TEST');
      if (played) showToast('ส่งเสียงทดสอบแล้ว (state: running)');
    }

    function testTelegram() {
      showToast('กำลังส่งข้อความทดสอบ...');
      fetch('/monitor/api/test_tg', { method: 'POST' })
        .then(async res => {
          const data = await res.json().catch(() => ({}));
          if (res.ok) showToast('ส่งข้อความเข้า Telegram สำเร็จ!');
          else showToast(data.reason || 'ส่งไม่สำเร็จ เช็ก Token / Chat ID', true);
        })
        .catch(() => showToast('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้', true));
    }
  </script>
</body>
</html>
"""

MANIFEST_JSON = {
    "name": "GOLD96.5 Monitor",
    "short_name": "GOLD96.5",
    "start_url": "/monitor",
    "scope": "/monitor",
    "display": "standalone",
    "background_color": "#0f172a",
    "theme_color": "#0f172a",
    "icons": [
        {
            "src": "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 192 192'%3E%3Crect width='192' height='192' rx='40' fill='%230f172a'/%3E%3Ctext x='96' y='125' font-size='96' text-anchor='middle'%3E%F0%9F%8F%86%3C/text%3E%3C/svg%3E",
            "sizes": "192x192",
            "type": "image/svg+xml"
        }
    ]
}

SW_JS = """
self.addEventListener('install', (e) => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(clients.claim()));
self.addEventListener('fetch', (e) => {});
"""


# ==================== 5. Blueprint Routes (/monitor/...) ====================
@monitor_bp.route("/")
@monitor_bp.route("")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


@monitor_bp.route("/manifest.json")
def manifest():
    return jsonify(MANIFEST_JSON)


@monitor_bp.route("/sw.js")
def service_worker():
    return Response(SW_JS, mimetype="application/javascript")


@monitor_bp.route("/api/status")
def get_status():
    with state_lock:
        cur_sell = market_state["sell_price"]
        cur_buy = market_state["buy_price"]
        spread = max(0, round(cur_sell - cur_buy)) if (cur_sell > 0 and cur_buy > 0) else 0

        t_buy = float(config["buy"])
        t_watch = float(config["watch"])
        t_sell = float(config["sell"])
        mov = market_state["movement"]

        if cur_sell > 0 and t_buy > 0 and cur_sell <= t_buy:
            led_state = "GREEN_SOLID"
        elif t_sell > 0 and cur_sell >= t_sell:
            led_state = "RED_SOLID"
        elif (cur_sell > 0 and t_watch > 0 and abs(cur_sell - t_watch) <= 50) or (time.time() < market_state["watch_led_until"]):
            led_state = "YELLOW_BLINK"
        elif mov == "UP":
            led_state = "GREEN_BLINK"
        elif mov == "DOWN":
            led_state = "RED_BLINK"
        else:
            led_state = "OFF"

        # ไม่ส่งค่า tg_token / tg_chat จริงกลับไปยังเบราว์เซอร์
        return jsonify({
            "sell_price": round(cur_sell),
            "buy_price": round(cur_buy),
            "spread": spread,
            "buy": round(t_buy),
            "watch": round(t_watch),
            "sell": round(t_sell),
            "buz_en": config["buz_en"],
            "buz_vol": config["buz_vol"],
            "tg_ready": is_telegram_ready(),
            "tg_token_set": len(get_tg_token()) > 15,
            "tg_token_from_env": bool(ENV_TG_TOKEN),
            "tg_chat_set": len(get_tg_chat()) > 2,
            "tg_chat_from_env": bool(ENV_TG_CHAT),
            "movement": mov,
            "led_state": led_state,
            "last_update": market_state["last_update"],
            "alert_event_id": market_state["alert_event_id"],
            "alert_type": market_state["alert_type"],
        })


@monitor_bp.route("/api/save", methods=["POST"])
def update_config():
    global buy_alert_sent, watch_alert_sent, sell_alert_sent
    data = request.get_json(silent=True) or {}

    with state_lock:
        for key in ("buy", "watch", "sell"):
            if key in data and data[key] is not None and data[key] != "":
                try:
                    config[key] = max(0.0, float(data[key]))
                except (ValueError, TypeError):
                    pass

        if "buz_en" in data:
            config["buz_en"] = bool(data["buz_en"])
        if "buz_vol" in data and data["buz_vol"] is not None:
            try:
                config["buz_vol"] = max(0, min(100, int(data["buz_vol"])))
            except (ValueError, TypeError):
                pass

        # อัปเดต Token/Chat เฉพาะเมื่อไม่ได้ล็อกจาก Render Env และผู้ใช้พิมพ์ค่าใหม่มาจริง
        if not ENV_TG_TOKEN and "tg_token" in data:
            new_tok = str(data["tg_token"]).strip()
            if new_tok:
                config["tg_token"] = new_tok
        if not ENV_TG_CHAT and "tg_chat" in data:
            new_chat = str(data["tg_chat"]).strip()
            if new_chat:
                config["tg_chat"] = new_chat

        buy_alert_sent = False
        watch_alert_sent = False
        sell_alert_sent = False
        market_state["watch_led_until"] = 0.0

        save_config()
        check_price_alerts()

    return jsonify({"status": "OK"})


@monitor_bp.route("/api/test_tg", methods=["POST"])
def test_tg():
    if not is_telegram_ready():
        return jsonify({"status": "FAILED", "reason": "ยังไม่ได้ตั้งค่า Bot Token / Chat ID"}), 400

    with state_lock:
        cur_sell = int(round(market_state["sell_price"]))
        cur_buy = int(round(market_state["buy_price"]))
        t_sell = int(round(config["sell"]))
        t_watch = int(round(config["watch"]))
        t_buy = int(round(config["buy"]))

    msg = (
        f"🔔 ทดสอบการแจ้งเตือนจาก GOLD96.5\n"
        f"ขายออก (เราซื้อ): {cur_sell:,} บาท\n"
        f"รับซื้อคืน (เราขาย): {cur_buy:,} บาท\n"
        f"เป้าขาย: {t_sell:,} | เฝ้าระวัง: {t_watch:,} | เป้าซื้อ: {t_buy:,}"
    )
    ok, reason = send_telegram_message(msg)
    if ok:
        return jsonify({"status": "OK"})
    return jsonify({"status": "FAILED", "reason": reason}), 502
