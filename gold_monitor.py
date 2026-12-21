import os
import json
import math
import time
import hmac
import threading
from collections import deque
from datetime import datetime, timezone, timedelta
import requests
from flask import Blueprint, request, jsonify, Response
from backup_manager import restore_file, backup_bytes, is_configured as backup_is_configured
from pwa_assets import build_monitor_manifest, build_sw_js

monitor_bp = Blueprint("gold_monitor", __name__, url_prefix="/monitor")

# ==================== 1. การตั้งค่าระบบและค่าเริ่มต้น ====================
API_URL = "https://apicheckpricev3.huasengheng.com/api/Values/GetPrice"
CONFIG_FILE = "gold_monitor_config.json"
REMOTE_CONFIG_NAME = "gold_monitor_config.json"
FETCH_INTERVAL = int(os.environ.get("MONITOR_FETCH_INTERVAL", "10"))
TH_TZ = timezone(timedelta(hours=7))

# รองรับทั้งชื่อ Env ของ app.py และ gold_monitor.py (ถ้าตั้งบน Render จะใช้ค่านี้เป็นหลักเสมอ)
ENV_TG_TOKEN = (os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("TG_BOT_TOKEN") or "").strip()
ENV_TG_CHAT = (os.environ.get("TELEGRAM_CHAT_ID") or os.environ.get("TG_CHAT_ID") or "").strip()
ENV_ADMIN_KEY = (os.environ.get("MONITOR_ADMIN_KEY") or os.environ.get("BACKUP_ADMIN_KEY") or "").strip()

TEST_TG_COOLDOWN_SEC = int(os.environ.get("TEST_TG_COOLDOWN_SEC", "10"))

state_lock = threading.Lock()
_http = requests.Session()


def _log(msg: str):
    print(f"[GoldMonitor] {msg}", flush=True)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        v = float(raw)
        return max(0.0, v) if math.isfinite(v) else default
    except ValueError:
        return default


def _env_int(name: str, default: int, lo: int = 0, hi: int = 100000) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return max(lo, min(hi, int(raw)))
    except ValueError:
        return default


# ค่าเริ่มต้นเป้าเป็น 0 (ปิดแจ้งเตือนจนกว่าผู้ใช้จะตั้งค่าเอง) เพื่อกันแจ้งเตือนผิดตอน deploy ใหม่
config = {
    "buy": _env_float("BUY_PRICE", 0.0),
    "watch": _env_float("WATCH_PRICE", 0.0),
    "sell": _env_float("SELL_PRICE", 0.0),
    "sell_alert_basis": (
        os.environ.get("SELL_ALERT_BASIS", "BUYBACK").strip().upper()
        if os.environ.get("SELL_ALERT_BASIS", "BUYBACK").strip().upper() in ("BUYBACK", "SELL")
        else "BUYBACK"
    ),
    "alert_hysteresis": _env_float("ALERT_HYSTERESIS", 50.0),
    "watch_cooldown_sec": _env_int("WATCH_COOLDOWN_SEC", 300, lo=30, hi=86400),
    "spread_warn": _env_float("SPREAD_WARN_BAHT", 100.0),
    "max_alert_spread": _env_float("MAX_ALERT_SPREAD", 0.0),  # 0 = ไม่จำกัด
    "mute_weekend": os.environ.get("MUTE_WEEKEND_ALERTS", "0") == "1",
    "buz_en": os.environ.get("BUZ_EN", "1") == "1",
    "buz_vol": _env_int("BUZ_VOL", 80, lo=0, hi=100),
    "browser_notify": os.environ.get("BROWSER_NOTIFY", "0") == "1",
    "tg_token": "",
    "tg_chat": "",
}

market_state = {
    "sell_price": 0.0,       # ราคาขายออก (ร้านขาย / เราซื้อ)
    "buy_price": 0.0,        # ราคารับซื้อคืน (ร้านรับซื้อ / เราขาย)
    "prev_sell_price": 0.0,
    "movement": "SAME",      # UP, DOWN, SAME
    "is_weekend": False,
    "last_update": "--:--:--",
    "alert_event_id": 0,
    "alert_type": "NONE",    # BUY, WATCH, SELL
    "alert_title": "",
    "alert_body": "",
    "watch_led_until": 0.0,
}

config_backup_state = {
    "last_local_save": "-",
    "last_remote_backup": "-",
    "last_remote_ok": None,
    "dirty": False,
}

recent_alerts = deque(maxlen=20)

buy_alert_sent = False
watch_alert_sent = False
sell_alert_sent = False
last_watch_alert_ts = 0.0
last_test_tg_ts = 0.0
worker_started = False


def get_th_now() -> datetime:
    return datetime.now(TH_TZ)


def get_th_time_str() -> str:
    return get_th_now().strftime("%H:%M:%S")


def get_tg_token() -> str:
    return ENV_TG_TOKEN if ENV_TG_TOKEN else str(config.get("tg_token", "")).strip()


def get_tg_chat() -> str:
    return ENV_TG_CHAT if ENV_TG_CHAT else str(config.get("tg_chat", "")).strip()


def _is_authorized() -> bool:
    if not ENV_ADMIN_KEY:
        return True
    req_key = (
        request.headers.get("X-Admin-Key")
        or request.headers.get("X-Backup-Key")
        or ""
    ).strip()
    if not req_key:
        return False
    return hmac.compare_digest(req_key, ENV_ADMIN_KEY)


def _sanitized_config_dict(cfg: dict) -> dict:
    """เฉพาะค่าตั้งที่ไม่ใช่ข้อมูลลับ — ใช้เขียน Backup ขึ้น GitHub เพื่อกัน Secret Leak"""
    return {
        "buy": float(cfg.get("buy", 0.0)),
        "watch": float(cfg.get("watch", 0.0)),
        "sell": float(cfg.get("sell", 0.0)),
        "sell_alert_basis": "SELL" if cfg.get("sell_alert_basis") == "SELL" else "BUYBACK",
        "alert_hysteresis": float(cfg.get("alert_hysteresis", 50.0)),
        "watch_cooldown_sec": int(cfg.get("watch_cooldown_sec", 300)),
        "spread_warn": float(cfg.get("spread_warn", 100.0)),
        "max_alert_spread": float(cfg.get("max_alert_spread", 0.0)),
        "mute_weekend": bool(cfg.get("mute_weekend", False)),
        "buz_en": bool(cfg.get("buz_en", True)),
        "buz_vol": max(0, min(100, int(cfg.get("buz_vol", 80)))),
        "browser_notify": bool(cfg.get("browser_notify", False)),
        "updated_at": get_th_now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def _validate_config_bytes(raw_bytes: bytes) -> bool:
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return isinstance(parsed, dict)
    except Exception:
        return False


def _apply_saved_dict(saved: dict):
    for key in ("buy", "watch", "sell", "alert_hysteresis", "spread_warn", "max_alert_spread"):
        if key in saved and saved[key] is not None:
            try:
                v = float(saved[key])
                if math.isfinite(v) and v >= 0:
                    config[key] = v
            except (ValueError, TypeError):
                pass

    if saved.get("sell_alert_basis") in ("BUYBACK", "SELL"):
        config["sell_alert_basis"] = saved["sell_alert_basis"]

    if "watch_cooldown_sec" in saved:
        try:
            config["watch_cooldown_sec"] = max(30, min(86400, int(saved["watch_cooldown_sec"])))
        except (ValueError, TypeError):
            pass

    for bkey in ("buz_en", "mute_weekend", "browser_notify"):
        if bkey in saved:
            config[bkey] = bool(saved[bkey])

    if "buz_vol" in saved:
        try:
            config["buz_vol"] = max(0, min(100, int(saved["buz_vol"])))
        except (ValueError, TypeError):
            pass

    # อ่าน Token/Chat จากไฟล์โลคัลเฉพาะกรณีไม่ได้ตั้ง Environment Variable บน Render
    if not ENV_TG_TOKEN and saved.get("tg_token"):
        config["tg_token"] = str(saved["tg_token"]).strip()
    if not ENV_TG_CHAT and saved.get("tg_chat"):
        config["tg_chat"] = str(saved["tg_chat"]).strip()


def load_config():
    restored = False
    if not os.path.exists(CONFIG_FILE) or os.path.getsize(CONFIG_FILE) == 0:
        if backup_is_configured():
            restored = restore_file(
                CONFIG_FILE,
                validator=_validate_config_bytes,
                remote_name=REMOTE_CONFIG_NAME,
            )

    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                with state_lock:
                    _apply_saved_dict(saved)
                    if restored:
                        config_backup_state["last_remote_ok"] = True
                        config_backup_state["last_remote_backup"] = "restored " + get_th_time_str()
                _log(f"Loaded config from {CONFIG_FILE}")
        except Exception as e:
            _log(f"Config load error ({type(e).__name__})")


def _save_config_local_locked():
    """เขียนไฟล์โลคัลแบบ atomic (เรียกภายใต้ state_lock)"""
    to_save = _sanitized_config_dict(config)
    # ไม่เขียน Token/Chat ลงไฟล์ JSON หากตั้งผ่าน Render Environment Variable
    if not ENV_TG_TOKEN and config.get("tg_token"):
        to_save["tg_token"] = str(config["tg_token"]).strip()
    if not ENV_TG_CHAT and config.get("tg_chat"):
        to_save["tg_chat"] = str(config["tg_chat"]).strip()

    abs_path = os.path.abspath(CONFIG_FILE)
    tmp_file = f"{abs_path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(to_save, f, ensure_ascii=False, indent=2)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_file, abs_path)
        config_backup_state["last_local_save"] = get_th_now().strftime("%d/%m %H:%M:%S")
        config_backup_state["dirty"] = True
    except Exception as e:
        _log(f"Config save error ({type(e).__name__})")
    finally:
        if os.path.exists(tmp_file):
            try:
                os.remove(tmp_file)
            except OSError:
                pass


def backup_config_remote(force: bool = True) -> bool:
    """สำรองค่าตั้งที่ตัดข้อมูลลับ (ไม่มี tg_token/tg_chat) ขึ้น GitHub backup-data"""
    if not backup_is_configured():
        return False

    with state_lock:
        payload_dict = _sanitized_config_dict(config)
    raw = json.dumps(payload_dict, ensure_ascii=False, indent=2).encode("utf-8")

    ok = backup_bytes(
        REMOTE_CONFIG_NAME,
        raw,
        interval_minutes=5,
        force=force,
        commit_message="Auto backup gold_monitor_config.json (sanitized)",
    )
    with state_lock:
        config_backup_state["last_remote_ok"] = ok
        if ok:
            config_backup_state["last_remote_backup"] = get_th_now().strftime("%d/%m %H:%M:%S")
            config_backup_state["dirty"] = False
    return ok


def flush_config_backup():
    """เรียกตอนเซิร์ฟเวอร์ปิดตัว เพื่อให้ค่าตั้งล่าสุดไม่หาย"""
    with state_lock:
        is_dirty = config_backup_state.get("dirty", False)
    if is_dirty and backup_is_configured():
        backup_config_remote(force=True)


# ==================== 2. ระบบแจ้งเตือน Telegram ====================
def is_telegram_ready() -> bool:
    return len(get_tg_token()) > 15 and len(get_tg_chat()) > 2


def send_telegram_message(message: str) -> tuple:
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
        resp = _http.post(url, json=payload, timeout=10)
        if resp.status_code == 200:
            return True, "OK"
        _log(f"Telegram HTTP {resp.status_code}")
        return False, f"Telegram ปฏิเสธคำขอ (HTTP {resp.status_code})"
    except Exception as e:
        # ใช้เฉพาะชื่อ exception เพื่อกัน URL ที่มี Token หลุดลง Logs
        _log(f"Telegram error ({type(e).__name__})")
        return False, f"เชื่อมต่อ Telegram ไม่ได้ ({type(e).__name__})"


def _record_alert(alert_type: str, title: str, msg: str, sell_p: float, buy_p: float):
    market_state["alert_event_id"] += 1
    market_state["alert_type"] = alert_type
    market_state["alert_title"] = title
    market_state["alert_body"] = msg
    recent_alerts.appendleft({
        "id": market_state["alert_event_id"],
        "time": get_th_now().strftime("%d/%m %H:%M:%S"),
        "type": alert_type,
        "title": title,
        "sell_price": int(round(sell_p)),
        "buy_price": int(round(buy_p)),
    })


def _check_price_alerts_locked() -> list:
    """ตรวจเงื่อนไขแจ้งเตือน (เรียกภายใต้ state_lock) แล้วคืน list ของข้อความที่ต้องยิงนอก lock"""
    global buy_alert_sent, watch_alert_sent, sell_alert_sent, last_watch_alert_ts

    cur_sell = market_state["sell_price"]  # ขายออก (เราซื้อ)
    cur_buy = market_state["buy_price"]    # รับซื้อคืน (เราขาย)
    prev = market_state["prev_sell_price"]
    if cur_sell <= 0:
        return []

    now_ts = time.time()
    spread = max(0.0, cur_sell - cur_buy) if cur_buy > 0 else 0.0

    # ตัวกรองเสาร์-อาทิตย์ / Spread ถ่างเกินกำหนด
    if config.get("mute_weekend") and market_state.get("is_weekend"):
        return []
    max_sp = float(config.get("max_alert_spread", 0.0))
    if max_sp > 0 and cur_buy > 0 and spread > max_sp:
        return []

    t_buy = float(config["buy"])
    t_watch = float(config["watch"])
    t_sell = float(config["sell"])
    hyst = max(0.0, float(config.get("alert_hysteresis", 50.0)))
    watch_cd = int(config.get("watch_cooldown_sec", 300))
    sell_basis = config.get("sell_alert_basis", "BUYBACK")

    spread_line = f"ส่วนต่าง (Spread): {int(round(spread)):,} บาท\n" if cur_buy > 0 else ""
    price_lines = (
        f"ขายออก (เราซื้อ): {int(round(cur_sell)):,} บาท\n"
        f"รับซื้อคืน (เราขาย): {int(round(cur_buy)):,} บาท\n"
        f"{spread_line}"
    )

    to_send = []

    # 1. ถึงจุดซื้อ (Buy Target — เทียบราคาขายออกร้าน / ราคาที่เราซื้อ)
    if t_buy > 0:
        if cur_sell <= t_buy:
            if not buy_alert_sent:
                buy_alert_sent = True
                title = "ถึงจุดซื้อ (Buy Target)"
                msg = (
                    f"🟢 แจ้งเตือนราคาทองคำ ({title})\n"
                    f"{price_lines}"
                    f"เป้าหมายซื้อ: <= {int(round(t_buy)):,} บาท"
                )
                _record_alert("BUY", title, msg, cur_sell, cur_buy)
                to_send.append(msg)
        elif cur_sell > (t_buy + hyst):
            buy_alert_sent = False
    else:
        buy_alert_sent = False

    # 2. ถึงจุดขาย (Sell Target — ค่าเริ่มต้นเทียบราคารับซื้อคืน/ราคาเราขายจริง)
    if t_sell > 0:
        ref_sell = cur_buy if sell_basis == "BUYBACK" else cur_sell
        basis_label = "รับซื้อคืน" if sell_basis == "BUYBACK" else "ขายออก"
        if ref_sell > 0 and ref_sell >= t_sell:
            if not sell_alert_sent:
                sell_alert_sent = True
                title = f"ถึงจุดขาย ({basis_label})"
                msg = (
                    f"🔴 แจ้งเตือนราคาทองคำ ({title})\n"
                    f"{price_lines}"
                    f"เป้าหมายขาย ({basis_label}): >= {int(round(t_sell)):,} บาท"
                )
                _record_alert("SELL", title, msg, cur_sell, cur_buy)
                to_send.append(msg)
        elif ref_sell > 0 and ref_sell < (t_sell - hyst):
            sell_alert_sent = False
    else:
        sell_alert_sent = False

    # 3. จุดเฝ้าระวัง (Watch Target — แตะราคาหรือตัดขึ้น/ลง พร้อม hysteresis + cooldown)
    if t_watch > 0:
        exact_hit = abs(cur_sell - t_watch) <= 0.5
        cross_up = prev > 0 and prev < t_watch and cur_sell >= t_watch
        cross_down = prev > 0 and prev > t_watch and cur_sell <= t_watch

        if exact_hit or cross_up or cross_down:
            if (not watch_alert_sent) and (now_ts - last_watch_alert_ts >= watch_cd):
                watch_alert_sent = True
                last_watch_alert_ts = now_ts
                market_state["watch_led_until"] = now_ts + 15.0

                dir_text = "แตะแนวเฝ้าระวัง"
                if cross_up and not exact_hit:
                    dir_text = "ตัดขึ้นผ่านแนวเฝ้าระวัง ▲"
                elif cross_down and not exact_hit:
                    dir_text = "ตัดลงผ่านแนวเฝ้าระวัง ▼"

                title = f"จุดเฝ้าระวัง ({dir_text})"
                msg = (
                    f"🟡 แจ้งเตือน{title}\n"
                    f"{price_lines}"
                    f"จุดเฝ้าระวัง: {int(round(t_watch)):,} บาท\n"
                    f"(เป้าซื้อ: {int(round(t_buy)):,} | เป้าขาย: {int(round(t_sell)):,})"
                )
                _record_alert("WATCH", title, msg, cur_sell, cur_buy)
                to_send.append(msg)
        elif abs(cur_sell - t_watch) > max(hyst, 10.0):
            watch_alert_sent = False
    else:
        watch_alert_sent = False

    return to_send


def _dispatch_telegram_async(messages: list):
    for msg in messages:
        threading.Thread(target=send_telegram_message, args=(msg,), daemon=True).start()


# ==================== 3. ฟังก์ชันอัปเดตราคา (รองรับทั้งดึงเองและรับจาก app.py) ====================
def update_gold_price(new_sell: float, new_buy: float, is_weekend: bool = None):
    """เรียกใช้ฟังก์ชันนี้จาก app.py เดิมได้ทันทีหากมีตัวดึงราคาอยู่แล้ว"""
    try:
        new_sell = float(new_sell)
        new_buy = float(new_buy) if new_buy is not None else 0.0
    except (ValueError, TypeError):
        return
    if not math.isfinite(new_sell) or new_sell <= 0:
        return
    if not math.isfinite(new_buy) or new_buy < 0:
        new_buy = 0.0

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
        market_state["is_weekend"] = (
            get_th_now().weekday() in (5, 6) if is_weekend is None else bool(is_weekend)
        )
        pending_msgs = _check_price_alerts_locked()

    if pending_msgs:
        _dispatch_telegram_async(pending_msgs)


def _parse_num(val) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(val) else 0.0
    clean = str(val).replace(",", "").strip()
    if not clean or clean.lower() == "null":
        return 0.0
    try:
        v = float(clean)
        return v if math.isfinite(v) else 0.0
    except ValueError:
        return 0.0


def fetch_gold_price():
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
    try:
        resp = _http.get(API_URL, headers=headers, timeout=10)
        if resp.status_code != 200:
            return
        data = resp.json()
        item = data[0] if isinstance(data, list) and len(data) > 0 else (data if isinstance(data, dict) else {})

        sell_raw = item.get("Sell965") or item.get("Sell") or item.get("sell") or item.get("sellPrice") or 0
        buy_raw = item.get("Buy965") or item.get("Buy") or item.get("buy") or item.get("buyPrice") or 0
        new_sell = _parse_num(sell_raw)
        new_buy = _parse_num(buy_raw)
        if new_sell > 0:
            update_gold_price(new_sell, new_buy)
    except Exception as e:
        _log(f"Fetch error ({type(e).__name__})")


def price_monitor_loop():
    while True:
        fetch_gold_price()
        time.sleep(max(3, FETCH_INTERVAL))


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
  <meta name="mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
  <meta name="apple-mobile-web-app-title" content="GOLD96.5">
  <meta name="msapplication-TileColor" content="#0f172a">
  <link rel="manifest" href="/monitor/manifest.json">
  <link rel="icon" href="/icons/icon-192.png" type="image/png">
  <link rel="apple-touch-icon" href="/icons/apple-touch-icon.png">
  <title>GOLD96.5 Power by ATTASIT</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background-color: #0f172a; color: #f8fafc; display: flex; justify-content: center; padding: 14px; min-height: 100vh; }
    .card { background: #1e293b; border-radius: 18px; padding: 18px; width: 100%; max-width: 440px; box-shadow: 0 10px 25px rgba(0,0,0,0.5); border: 1px solid #334155; }
    .head-row { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }
    .head-link { background: #0f172a; color: #cbd5e1; border: 1px solid #475569; padding: 6px 10px; border-radius: 8px; font-size: 12px; font-weight: 600; text-decoration: none; cursor: pointer; white-space: nowrap; }
    .head-link.port { background: rgba(56, 189, 248, 0.12); color: #38bdf8; border-color: #0284c7; }
    .head-link.install { background: rgba(56, 189, 248, 0.14); color: #38bdf8; border-color: #0284c7; }
    .head-link.install.ready { background: #0284c7; color: #fff; }
    h2 { font-size: 19px; text-align: center; margin-bottom: 12px; color: #facc15; }
    .status-bar { display: flex; justify-content: space-between; align-items: center; background: #0f172a; padding: 8px 10px; border-radius: 10px; margin-bottom: 10px; font-size: 12px; border: 1px solid #334155; color: #94a3b8; gap: 6px; flex-wrap: wrap; }
    .badge { font-weight: 600; color: #38bdf8; }
    .warn-banner { display: none; background: rgba(245, 158, 11, 0.15); color: #fbbf24; border: 1px solid #d97706; border-radius: 10px; padding: 8px 10px; font-size: 12px; margin-bottom: 10px; line-height: 1.4; }
    .audio-banner { background: #334155; color: #facc15; padding: 10px 12px; border-radius: 10px; font-size: 13px; text-align: center; margin-bottom: 12px; cursor: pointer; border: 1px dashed #facc15; font-weight: 600; }
    .audio-banner.unlocked { background: rgba(34, 197, 94, 0.15); color: #4ade80; border: 1px solid #22c55e; }
    .price-box { background: #0f172a; border-radius: 12px; padding: 14px; text-align: center; margin-bottom: 16px; border: 1px solid #475569; }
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
    .meta-row { display: flex; justify-content: space-between; align-items: center; padding: 4px 6px 0; font-size: 13px; gap: 8px; }
    .spread-text { color: #94a3b8; font-weight: 600; }
    .spread-text.wide { color: #f87171; }
    .movement { font-weight: 600; }
    .movement.up { color: #4ade80; }
    .movement.down { color: #f87171; }
    .movement.same { color: #94a3b8; }
    .form-group { margin-bottom: 12px; }
    .form-grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
    label { display: flex; justify-content: space-between; align-items: center; font-size: 13px; margin-bottom: 5px; color: #cbd5e1; gap: 6px; }
    .dist-tag { font-size: 11px; color: #94a3b8; font-weight: 600; }
    .dist-tag.hit { color: #4ade80; }
    .dist-tag.sell-hit { color: #f87171; }
    input[type="number"], input[type="text"], input[type="password"], select { width: 100%; padding: 10px 12px; background: #0f172a; border: 1px solid #475569; border-radius: 10px; color: #fff; font-size: 14px; outline: none; }
    input:focus, select:focus { border-color: #38bdf8; }
    input:disabled { opacity: 0.55; cursor: not-allowed; }
    #watchPrice:focus { border-color: #facc15; }
    .secret-row { display: flex; gap: 8px; align-items: center; }
    .secret-row input { flex: 1; }
    .btn-toggle { width: auto; min-width: 58px; padding: 10px 8px; margin-top: 0; background: #334155; font-size: 12px; }
    .field-hint { font-size: 11px; color: #94a3b8; margin-top: 4px; }
    .field-hint.ok { color: #4ade80; }
    .range-container { display: flex; align-items: center; gap: 12px; }
    input[type="range"] { flex: 1; accent-color: #38bdf8; height: 6px; }
    .bright-val { min-width: 44px; text-align: right; font-weight: bold; color: #38bdf8; font-size: 14px; }
    .toggle-row { display: flex; justify-content: space-between; align-items: center; background: #0f172a; padding: 10px 12px; border-radius: 10px; border: 1px solid #475569; margin-bottom: 10px; }
    .toggle-row span { font-size: 13px; color: #e2e8f0; }
    input[type="checkbox"] { width: 19px; height: 19px; accent-color: #38bdf8; cursor: pointer; }
    .divider { border-top: 1px solid #334155; margin: 16px 0 12px; padding-top: 10px; font-size: 13px; font-weight: bold; color: #38bdf8; }
    button { width: 100%; padding: 12px; background: #0284c7; color: #fff; border: none; border-radius: 10px; font-size: 15px; font-weight: bold; cursor: pointer; transition: 0.2s; margin-top: 6px; }
    button:active { background: #0369a1; transform: scale(0.98); }
    .btn-row { display: flex; gap: 8px; margin-top: 10px; }
    .btn-test { background: #334155; font-size: 13px; padding: 10px 8px; margin-top: 0; flex: 1; }
    .sync-line { margin-top: 10px; font-size: 11px; color: #94a3b8; text-align: center; }
    .history-box { margin-top: 14px; background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 10px; }
    .history-title { font-size: 12px; font-weight: 700; color: #cbd5e1; margin-bottom: 6px; }
    .history-list { max-height: 150px; overflow-y: auto; font-size: 11px; color: #94a3b8; display: flex; flex-direction: column; gap: 6px; }
    .history-item { background: #1e293b; padding: 6px 8px; border-radius: 7px; border-left: 3px solid #475569; }
    .history-item.BUY { border-left-color: #22c55e; }
    .history-item.SELL { border-left-color: #ef4444; }
    .history-item.WATCH { border-left-color: #facc15; }
    .toast { position: fixed; bottom: 22px; left: 50%; transform: translateX(-50%); background: #22c55e; color: #fff; padding: 10px 18px; border-radius: 20px; font-size: 13px; opacity: 0; transition: opacity 0.3s; pointer-events: none; z-index: 120; white-space: nowrap; max-width: 92vw; overflow: hidden; text-overflow: ellipsis; }
    .toast.show { opacity: 1; }
    .modal-bg { display: none; position: fixed; inset: 0; background: rgba(2,6,23,0.78); z-index: 150; align-items: center; justify-content: center; padding: 16px; }
    .modal-bg.open { display: flex; }
    .modal-card { background: #1e293b; border: 1px solid #475569; border-radius: 14px; max-width: 390px; width: 100%; padding: 18px; color: #e2e8f0; }
    .modal-card h3 { font-size: 16px; color: #facc15; margin-bottom: 10px; }
    .modal-card p, .modal-card li { font-size: 13px; line-height: 1.55; color: #cbd5e1; margin-bottom: 6px; }
    .modal-card ol { padding-left: 18px; margin-bottom: 12px; }
  </style>
</head>
<body>
  <div class="card">
    <div class="head-row">
      <div style="display:flex;gap:6px;flex-wrap:wrap;">
        <a class="head-link" href="/">← กราฟ</a>
        <a class="head-link port" href="/port">💼 Port</a>
      </div>
      <button type="button" class="head-link install" id="installBtn" onclick="installPWA()">📲 ติดตั้งแอป</button>
    </div>

    <h2>🏆 GOLD96.5 Power by ATTASIT</h2>

    <div class="status-bar">
      <span id="updateTime">🕒 --:--:--</span>
      <span class="badge" id="tgStatus">✈️ TG: --</span>
      <span class="badge" id="sndStatus">🔊 เสียง: --</span>
    </div>

    <div class="warn-banner" id="authBanner">
      ⚠️ <b>แนะนำ:</b> ยังไม่ได้ตั้งค่า <code>BACKUP_ADMIN_KEY</code> บน Render จึงยังไม่ล็อกสิทธิ์การบันทึก/ทดสอบ Telegram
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
      <label>
        <span>🔴 ราคาเป้าหมายขาย (Sell Target):</span>
        <span class="dist-tag" id="sellDist"></span>
      </label>
      <input type="number" id="sellPrice" step="10" min="0" placeholder="เช่น 60200 (0 = ปิด)">
    </div>

    <div class="form-group">
      <label><span>เกณฑ์เทียบเป้าหมายขาย:</span></label>
      <select id="sellBasis">
        <option value="BUYBACK">รับซื้อคืน / ราคาเราขายจริง (แนะนำ)</option>
        <option value="SELL">ขายออก / เทียบเส้นกราฟ HSH</option>
      </select>
    </div>

    <div class="form-group">
      <label>
        <span>🟡 ราคาจุดเฝ้าระวัง (Watch Target):</span>
        <span class="dist-tag" id="watchDist"></span>
      </label>
      <input type="number" id="watchPrice" step="10" min="0" placeholder="เช่น 59000 (0 = ปิด)">
    </div>

    <div class="form-group">
      <label>
        <span>🟢 ราคาเป้าหมายซื้อ (Buy Target):</span>
        <span class="dist-tag" id="buyDist"></span>
      </label>
      <input type="number" id="buyPrice" step="10" min="0" placeholder="เช่น 58500 (0 = ปิด)">
    </div>

    <div class="divider">🛡️ กันแจ้งเตือนเด้งซ้ำ / ช่วงนอกเวลา</div>

    <div class="form-grid-2">
      <div class="form-group">
        <label><span>Hysteresis (บาท):</span></label>
        <input type="number" id="alertHyst" step="10" min="0" max="2000" placeholder="50">
      </div>
      <div class="form-group">
        <label><span>Max Spread (0=ไม่จำกัด):</span></label>
        <input type="number" id="maxSpread" step="10" min="0" max="2000" placeholder="0">
      </div>
    </div>

    <div class="toggle-row">
      <span>พักแจ้งเตือนเป้าเสาร์-อาทิตย์</span>
      <input type="checkbox" id="muteWeekend">
    </div>

    <div class="divider">🔔 เสียง &amp; แจ้งเตือนบน Windows / Android</div>

    <div class="toggle-row">
      <span>เปิดใช้งานเสียงแจ้งเตือนในหน้าเว็บ</span>
      <input type="checkbox" id="buzEnable" onchange="updateAudioBanner()">
    </div>

    <div class="form-group">
      <label><span>🔊 ระดับความดังเสียง (0 - 100%):</span></label>
      <div class="range-container">
        <input type="range" id="buzVol" min="0" max="100" oninput="document.getElementById('volVal').innerText = this.value + '%'; updateAudioBanner();">
        <span class="bright-val" id="volVal">--%</span>
      </div>
    </div>

    <div class="toggle-row">
      <span>เด้ง Notification เบราว์เซอร์ / Windows</span>
      <input type="checkbox" id="browserNotify" onchange="toggleBrowserNotify(this)">
    </div>

    <div class="divider">✈️ ตั้งค่าแจ้งเตือน Telegram (24 ชม.)</div>

    <div class="form-group" id="adminKeyGroup" style="display:none;">
      <label><span>🔑 Admin Key (สำหรับบันทึก/ทดสอบ):</span></label>
      <div class="secret-row">
        <input type="password" id="adminKey" autocomplete="off" placeholder="กรอก BACKUP_ADMIN_KEY ของ Render">
        <button type="button" class="btn-toggle" id="toggleAdminKey" onclick="toggleSecret('adminKey', 'toggleAdminKey')">แสดง</button>
      </div>
      <div class="field-hint">เก็บไว้เฉพาะในเบราว์เซอร์เครื่องนี้ (localStorage)</div>
    </div>

    <div class="form-group">
      <label><span>Bot Token:</span></label>
      <div class="secret-row">
        <input type="password" id="tgToken" autocomplete="new-password" spellcheck="false" placeholder="วาง Token ใหม่เพื่อเปลี่ยนค่า">
        <button type="button" class="btn-toggle" id="toggleTgToken" onclick="toggleSecret('tgToken', 'toggleTgToken')">แสดง</button>
      </div>
      <div class="field-hint" id="tgTokenHint">กำลังตรวจสอบสถานะ...</div>
    </div>

    <div class="form-group">
      <label><span>Chat ID:</span></label>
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

    <div class="sync-line" id="syncLine">GitHub Sync: กำลังโหลด...</div>

    <div class="history-box">
      <div class="history-title">📋 ประวัติแจ้งเตือนล่าสุด (20 รายการ)</div>
      <div class="history-list" id="historyList">ยังไม่มีประวัติแจ้งเตือน</div>
    </div>
  </div>

  <div class="modal-bg" id="installModal" onclick="if(event.target===this)this.classList.remove('open')">
    <div class="modal-card">
      <h3>📲 วิธีติดตั้ง GOLD96.5 Monitor</h3>
      <div id="installSteps"></div>
      <button type="button" onclick="document.getElementById('installModal').classList.remove('open')">ปิด</button>
    </div>
  </div>

  <div class="toast" id="toast">บันทึกข้อมูลสำเร็จ!</div>

  <script>
    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.register('/monitor/sw.js', { scope: '/monitor' }).catch(() => {});
    }

    // ---- PWA Install handling (Windows Edge/Chrome & Android Chrome/Samsung) ----
    let deferredPrompt = null;
    const isStandalone = window.matchMedia('(display-mode: standalone)').matches || window.navigator.standalone === true;
    const installBtn = document.getElementById('installBtn');
    if (isStandalone && installBtn) installBtn.style.display = 'none';

    window.addEventListener('beforeinstallprompt', (e) => {
      e.preventDefault();
      deferredPrompt = e;
      if (installBtn && !isStandalone) {
        installBtn.classList.add('ready');
        installBtn.innerText = '📲 ติดตั้งทันที';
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
        return '<p><b>สำหรับ Android (Chrome / Samsung Internet):</b></p><ol><li>แตะเมนู <b>⋮</b> (หรือ ≡) มุมบน/ล่างขวา</li><li>เลือก <b>ติดตั้งแอป</b> หรือ <b>เพิ่มลงในหน้าจอหลัก</b></li><li>กดยืนยัน — ไอคอน GOLD96.5 จะขึ้นที่หน้าหลัก</li></ol>';
      }
      if (/iphone|ipad|ipod/i.test(ua)) {
        return '<p><b>สำหรับ iPhone / iPad (Safari):</b></p><ol><li>แตะปุ่ม <b>แชร์ (Share)</b></li><li>เลือก <b>เพิ่มไปยังหน้าจอโฮม (Add to Home Screen)</b></li><li>กด <b>เพิ่ม</b></li></ol>';
      }
      return '<p><b>สำหรับ Windows (Edge / Chrome):</b></p><ol><li>มองหาไอคอน <b>ติดตั้งแอป (Install)</b> ด้านขวาของช่อง URL หรือเปิดเมนู <b>⋯ / ⋮</b></li><li>Edge: <b>Apps → Install this site as an app</b><br>Chrome: <b>Cast, save, and share → Install page as app</b></li><li>กด <b>Install</b> เพื่อปักหมุดไว้บน Taskbar / Start Menu</li></ol>';
    }

    async function installPWA() {
      if (deferredPrompt) {
        deferredPrompt.prompt();
        const choice = await deferredPrompt.userChoice;
        if (choice && choice.outcome === 'accepted') {
          deferredPrompt = null;
        }
        return;
      }
      document.getElementById('installSteps').innerHTML = buildInstallInstructions();
      document.getElementById('installModal').classList.add('open');
    }

    // ---- Admin key storage ----
    const ADMIN_KEY_STORAGE = 'goldnow_admin_key';
    const savedAdminKey = localStorage.getItem(ADMIN_KEY_STORAGE) || '';
    if (savedAdminKey) document.getElementById('adminKey').value = savedAdminKey;

    function getAdminHeaders(extra = {}) {
      const key = (document.getElementById('adminKey').value || localStorage.getItem(ADMIN_KEY_STORAGE) || '').trim();
      const headers = Object.assign({}, extra);
      if (key) headers['X-Admin-Key'] = key;
      return headers;
    }

    let audioCtx = null;
    let lastAlertId = null;
    let wakeLock = null;
    let authRequiredGlobal = false;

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

    async function toggleBrowserNotify(chk) {
      if (!chk.checked) return;
      if (!('Notification' in window)) {
        chk.checked = false;
        showToast('เบราว์เซอร์นี้ไม่รองรับ Notification', true);
        return;
      }
      if (Notification.permission === 'default') {
        const p = await Notification.requestPermission();
        if (p !== 'granted') {
          chk.checked = false;
          showToast('กรุณาอนุญาตสิทธิ์ Notification ในเบราว์เซอร์', true);
        }
      } else if (Notification.permission === 'denied') {
        chk.checked = false;
        showToast('สิทธิ์ Notification ถูกปิดไว้ในตั้งค่าเบราว์เซอร์', true);
      }
    }

    function maybeShowBrowserNotification(title, body) {
      if (!document.getElementById('browserNotify').checked) return;
      if (!('Notification' in window) || Notification.permission !== 'granted') return;
      try {
        new Notification(title || 'GOLD96.5 Monitor', {
          body: body || 'ถึงราคาเป้าหมายที่ตั้งไว้',
          icon: '/icons/icon-192.png',
          badge: '/icons/icon-192.png',
          tag: 'gold965-alert',
          renotify: true,
        });
      } catch (e) {}
    }

    async function requestWakeLock() {
      if ('wakeLock' in navigator && document.visibilityState === 'visible') {
        try { wakeLock = await navigator.wakeLock.request('screen'); } catch (e) {}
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
        if (ctx.state === 'suspended') await ctx.resume();
        if (ctx.state === 'running') {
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
      gain.gain.setValueAtTime((volPercent / 100) * 0.25, startTime);
      gain.gain.exponentialRampToValueAtTime(0.001, startTime + (durationMs / 1000));
      osc.connect(gain);
      gain.connect(audioCtx.destination);
      osc.start(startTime);
      osc.stop(startTime + (durationMs / 1000));
    }

    async function playAlertPattern(type) {
      const enabled = document.getElementById('buzEnable').checked;
      const vol = Number(document.getElementById('buzVol').value || 0);
      if (!enabled || vol <= 0) {
        if (type === 'TEST') showToast('กรุณาเปิดเสียงและปรับความดังมากกว่า 0% ก่อน', true);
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
      if (ledState === 'GREEN_SOLID') { dot.classList.add('led-green'); label.innerText = 'ถึงเป้าหมายซื้อ (Buy Zone)'; }
      else if (ledState === 'RED_SOLID') { dot.classList.add('led-red'); label.innerText = 'ถึงเป้าหมายขาย (Sell Zone)'; }
      else if (ledState === 'YELLOW_BLINK') { dot.classList.add('led-yellow', 'blink'); label.innerText = 'ใกล้จุดเฝ้าระวัง (±50 บาท)'; }
      else if (ledState === 'GREEN_BLINK') { dot.classList.add('led-green', 'blink'); label.innerText = 'ราคาปรับขึ้น'; }
      else if (ledState === 'RED_BLINK') { dot.classList.add('led-red', 'blink'); label.innerText = 'ราคาปรับลง'; }
      else { label.innerText = 'ราคาทรงตัว'; }
    }

    function updateDistanceTags(data) {
      const curSell = Number(data.sell_price || 0);
      const curBuy = Number(data.buy_price || 0);
      const basis = data.sell_alert_basis || 'BUYBACK';
      const sellRef = basis === 'BUYBACK' ? curBuy : curSell;

      const tBuy = Number(data.buy || 0);
      const tWatch = Number(data.watch || 0);
      const tSell = Number(data.sell || 0);

      const buyEl = document.getElementById('buyDist');
      if (tBuy > 0 && curSell > 0) {
        const diff = curSell - tBuy;
        buyEl.innerText = diff <= 0 ? 'ถึงเป้าแล้ว!' : `ต้องลงอีก ${diff.toLocaleString()}฿`;
        buyEl.className = diff <= 0 ? 'dist-tag hit' : 'dist-tag';
      } else { buyEl.innerText = 'ปิดอยู่'; buyEl.className = 'dist-tag'; }

      const wEl = document.getElementById('watchDist');
      if (tWatch > 0 && curSell > 0) {
        const diff = curSell - tWatch;
        wEl.innerText = diff === 0 ? 'ตรงเป้า!' : `ห่าง ${diff > 0 ? '+' : ''}${diff.toLocaleString()}฿`;
        wEl.className = 'dist-tag';
      } else { wEl.innerText = 'ปิดอยู่'; wEl.className = 'dist-tag'; }

      const sEl = document.getElementById('sellDist');
      if (tSell > 0 && sellRef > 0) {
        const diff = tSell - sellRef;
        sEl.innerText = diff <= 0 ? 'ถึงเป้าแล้ว!' : `ต้องขึ้นอีก ${diff.toLocaleString()}฿`;
        sEl.className = diff <= 0 ? 'dist-tag sell-hit' : 'dist-tag';
      } else { sEl.innerText = 'ปิดอยู่'; sEl.className = 'dist-tag'; }
    }

    function applySecretFieldState(inputId, btnId, hintId, isSet, fromEnv) {
      const input = document.getElementById(inputId);
      const btn = document.getElementById(btnId);
      const hint = document.getElementById(hintId);
      if (fromEnv) {
        input.disabled = true; btn.disabled = true;
        input.placeholder = '🔒 ล็อกใช้งานผ่าน Render Env แล้ว';
        hint.innerText = '✅ ปลอดภัย: อ่านค่าจาก Environment Variable';
        hint.className = 'field-hint ok';
      } else {
        input.disabled = false; btn.disabled = false;
        if (isSet) {
          input.placeholder = 'บันทึกแล้ว (เว้นว่างเพื่อใช้ค่าเดิม)';
          hint.innerText = '✅ บันทึกค่าไว้ในเครื่องแล้ว (ไม่ถูกอัปโหลดขึ้น GitHub)';
          hint.className = 'field-hint ok';
        } else {
          input.placeholder = 'ยังไม่ได้ตั้งค่า กรุณาวางข้อมูล';
          hint.innerText = '⚠️ ยังไม่ได้กำหนดค่า (แนะนำให้ตั้งผ่าน Render Environment)';
          hint.className = 'field-hint';
        }
      }
    }

    function renderHistory(items) {
      const box = document.getElementById('historyList');
      if (!items || !items.length) {
        box.innerText = 'ยังไม่มีประวัติแจ้งเตือน';
        return;
      }
      box.innerHTML = items.map(it =>
        `<div class="history-item ${it.type}"><b>${it.time}</b> · ${it.title}<br>ขายออก ${Number(it.sell_price).toLocaleString()}฿ | รับซื้อ ${Number(it.buy_price).toLocaleString()}฿</div>`
      ).join('');
    }

    function refreshData(isInitial = false) {
      fetch('/monitor/api/status')
        .then(res => res.json())
        .then(data => {
          document.getElementById('curSellPrice').innerText = Number(data.sell_price).toLocaleString();
          document.getElementById('curBuyPrice').innerText = Number(data.buy_price).toLocaleString();

          const spEl = document.getElementById('spreadText');
          const spVal = Number(data.spread || 0);
          const spWarn = Number(data.spread_warn || 100);
          spEl.innerText = `ส่วนต่าง: ${spVal.toLocaleString()} บาท${spVal > spWarn ? ' ⚠️' : ''}`;
          spEl.className = spVal > spWarn ? 'spread-text wide' : 'spread-text';

          document.getElementById('updateTime').innerText = '🕒 ' + data.last_update + (data.is_weekend ? ' (วันหยุด)' : '');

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
          if (data.movement === 'UP') { movEl.innerText = '▲ ราคาปรับขึ้น'; movEl.className = 'movement up'; }
          else if (data.movement === 'DOWN') { movEl.innerText = '▼ ราคาปรับลง'; movEl.className = 'movement down'; }
          else { movEl.innerText = '● ราคาคงที่'; movEl.className = 'movement same'; }

          authRequiredGlobal = Boolean(data.auth_required);
          document.getElementById('adminKeyGroup').style.display = authRequiredGlobal ? 'block' : 'none';
          document.getElementById('authBanner').style.display = authRequiredGlobal ? 'none' : 'block';

          updateLedUI(data.led_state);
          updateDistanceTags(data);
          applySecretFieldState('tgToken', 'toggleTgToken', 'tgTokenHint', data.tg_token_set, data.tg_token_from_env);
          applySecretFieldState('tgChat', 'toggleTgChat', 'tgChatHint', data.tg_chat_set, data.tg_chat_from_env);
          renderHistory(data.recent_alerts);

          const bk = data.config_backup || {};
          const okTxt = bk.last_remote_ok === true ? ' (OK)' : (bk.last_remote_ok === false ? ' (FAIL)' : '');
          document.getElementById('syncLine').innerText =
            `Local: ${bk.last_local_save || '-'} · GitHub Backup (sanitized): ${bk.last_remote_backup || '-'}${okTxt}`;

          if (isInitial) {
            document.getElementById('buyPrice').value = data.buy;
            document.getElementById('watchPrice').value = data.watch;
            document.getElementById('sellPrice').value = data.sell;
            document.getElementById('sellBasis').value = data.sell_alert_basis || 'BUYBACK';
            document.getElementById('alertHyst').value = data.alert_hysteresis ?? 50;
            document.getElementById('maxSpread').value = data.max_alert_spread ?? 0;
            document.getElementById('muteWeekend').checked = Boolean(data.mute_weekend);
            document.getElementById('buzEnable').checked = Boolean(data.buz_en);
            document.getElementById('buzVol').value = data.buz_vol;
            document.getElementById('volVal').innerText = data.buz_vol + '%';
            document.getElementById('browserNotify').checked = Boolean(data.browser_notify);
            lastAlertId = data.alert_event_id;
            updateAudioBanner();
          } else if (lastAlertId !== null && data.alert_event_id > lastAlertId) {
            lastAlertId = data.alert_event_id;
            playAlertPattern(data.alert_type);
            maybeShowBrowserNotification('GOLD96.5: ' + (data.alert_title || data.alert_type), data.alert_body);
          }
        })
        .catch(() => {});
    }

    refreshData(true);
    setInterval(() => refreshData(false), 5000);

    async function saveSettings() {
      await unlockAudio();
      const keyVal = (document.getElementById('adminKey').value || '').trim();
      if (keyVal) localStorage.setItem(ADMIN_KEY_STORAGE, keyVal);

      const payload = {
        buy: Number(document.getElementById('buyPrice').value || 0),
        watch: Number(document.getElementById('watchPrice').value || 0),
        sell: Number(document.getElementById('sellPrice').value || 0),
        sell_alert_basis: document.getElementById('sellBasis').value,
        alert_hysteresis: Number(document.getElementById('alertHyst').value || 0),
        max_alert_spread: Number(document.getElementById('maxSpread').value || 0),
        mute_weekend: document.getElementById('muteWeekend').checked,
        buz_en: document.getElementById('buzEnable').checked,
        buz_vol: Number(document.getElementById('buzVol').value || 0),
        browser_notify: document.getElementById('browserNotify').checked,
      };

      const tokenInput = document.getElementById('tgToken');
      const chatInput = document.getElementById('tgChat');
      if (!tokenInput.disabled && tokenInput.value.trim() !== '') payload.tg_token = tokenInput.value.trim();
      if (!chatInput.disabled && chatInput.value.trim() !== '') payload.tg_chat = chatInput.value.trim();

      fetch('/monitor/api/save', {
        method: 'POST',
        headers: getAdminHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify(payload)
      })
        .then(async res => {
          const data = await res.json().catch(() => ({}));
          if (!res.ok) {
            showToast(data.error || 'บันทึกไม่สำเร็จ (เช็ก Admin Key)', true);
            return;
          }
          tokenInput.value = ''; tokenInput.type = 'password';
          document.getElementById('toggleTgToken').innerText = 'แสดง';
          chatInput.value = ''; chatInput.type = 'password';
          document.getElementById('toggleTgChat').innerText = 'แสดง';
          showToast('บันทึกสำเร็จ (กำลัง Sync ขึ้น GitHub)!');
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
      maybeShowBrowserNotification('GOLD96.5 ทดสอบระบบแจ้งเตือน', 'Notification พร้อมทำงานแล้ว');
    }

    function testTelegram() {
      const keyVal = (document.getElementById('adminKey').value || '').trim();
      if (keyVal) localStorage.setItem(ADMIN_KEY_STORAGE, keyVal);
      showToast('กำลังส่งข้อความทดสอบ...');
      fetch('/monitor/api/test_tg', { method: 'POST', headers: getAdminHeaders() })
        .then(async res => {
          const data = await res.json().catch(() => ({}));
          if (res.ok) showToast('ส่งข้อความเข้า Telegram สำเร็จ!');
          else showToast(data.reason || data.error || 'ส่งไม่สำเร็จ เช็ก Token / Chat ID / Admin Key', true);
        })
        .catch(() => showToast('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้', true));
    }
  </script>
</body>
</html>
"""


# ==================== 5. Blueprint Routes (/monitor/...) ====================
@monitor_bp.route("/")
@monitor_bp.route("")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


@monitor_bp.route("/manifest.json")
def manifest():
    return jsonify(build_monitor_manifest())


@monitor_bp.route("/sw.js")
def service_worker():
    resp = Response(build_sw_js("gold965-monitor-v3"), mimetype="application/javascript")
    resp.headers["Service-Worker-Allowed"] = "/monitor"
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@monitor_bp.route("/api/status")
def get_status():
    with state_lock:
        cur_sell = market_state["sell_price"]
        cur_buy = market_state["buy_price"]
        spread = max(0, round(cur_sell - cur_buy)) if (cur_sell > 0 and cur_buy > 0) else 0

        t_buy = float(config["buy"])
        t_watch = float(config["watch"])
        t_sell = float(config["sell"])
        sell_basis = config.get("sell_alert_basis", "BUYBACK")
        ref_sell = cur_buy if sell_basis == "BUYBACK" else cur_sell
        mov = market_state["movement"]

        if cur_sell > 0 and t_buy > 0 and cur_sell <= t_buy:
            led_state = "GREEN_SOLID"
        elif ref_sell > 0 and t_sell > 0 and ref_sell >= t_sell:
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
            "spread_warn": round(float(config.get("spread_warn", 100.0))),
            "is_weekend": bool(market_state.get("is_weekend", False)),
            "buy": round(t_buy),
            "watch": round(t_watch),
            "sell": round(t_sell),
            "sell_alert_basis": sell_basis,
            "alert_hysteresis": round(float(config.get("alert_hysteresis", 50.0))),
            "watch_cooldown_sec": int(config.get("watch_cooldown_sec", 300)),
            "max_alert_spread": round(float(config.get("max_alert_spread", 0.0))),
            "mute_weekend": bool(config.get("mute_weekend", False)),
            "buz_en": config["buz_en"],
            "buz_vol": config["buz_vol"],
            "browser_notify": bool(config.get("browser_notify", False)),
            "tg_ready": is_telegram_ready(),
            "tg_token_set": len(get_tg_token()) > 15,
            "tg_token_from_env": bool(ENV_TG_TOKEN),
            "tg_chat_set": len(get_tg_chat()) > 2,
            "tg_chat_from_env": bool(ENV_TG_CHAT),
            "auth_required": bool(ENV_ADMIN_KEY),
            "movement": mov,
            "led_state": led_state,
            "last_update": market_state["last_update"],
            "alert_event_id": market_state["alert_event_id"],
            "alert_type": market_state["alert_type"],
            "alert_title": market_state["alert_title"],
            "alert_body": market_state["alert_body"],
            "recent_alerts": list(recent_alerts),
            "config_backup": {
                "last_local_save": config_backup_state["last_local_save"],
                "last_remote_backup": config_backup_state["last_remote_backup"],
                "last_remote_ok": config_backup_state["last_remote_ok"],
            },
        })


@monitor_bp.route("/api/save", methods=["POST"])
def update_config():
    global buy_alert_sent, watch_alert_sent, sell_alert_sent, last_watch_alert_ts
    if not _is_authorized():
        return jsonify({"error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401

    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid JSON payload"}), 400

    with state_lock:
        for key in ("buy", "watch", "sell", "alert_hysteresis", "max_alert_spread", "spread_warn"):
            if key in data and data[key] is not None and data[key] != "":
                try:
                    val = float(data[key])
                    if math.isfinite(val):
                        cap = 2000.0 if key in ("alert_hysteresis", "max_alert_spread", "spread_warn") else 1_000_000.0
                        config[key] = max(0.0, min(cap, val))
                except (ValueError, TypeError):
                    pass

        if data.get("sell_alert_basis") in ("BUYBACK", "SELL"):
            config["sell_alert_basis"] = data["sell_alert_basis"]

        if "watch_cooldown_sec" in data and data["watch_cooldown_sec"] is not None:
            try:
                config["watch_cooldown_sec"] = max(30, min(86400, int(data["watch_cooldown_sec"])))
            except (ValueError, TypeError):
                pass

        for bkey in ("buz_en", "mute_weekend", "browser_notify"):
            if bkey in data:
                config[bkey] = bool(data[bkey])

        if "buz_vol" in data and data["buz_vol"] is not None:
            try:
                config["buz_vol"] = max(0, min(100, int(data["buz_vol"])))
            except (ValueError, TypeError):
                pass

        # อัปเดต Token/Chat เฉพาะเมื่อไม่ได้ล็อกจาก Render Env และผู้ใช้พิมพ์ค่าใหม่มาจริง
        if not ENV_TG_TOKEN and "tg_token" in data:
            new_tok = str(data["tg_token"]).strip()
            if 0 < len(new_tok) <= 200:
                config["tg_token"] = new_tok
        if not ENV_TG_CHAT and "tg_chat" in data:
            new_chat = str(data["tg_chat"]).strip()
            if 0 < len(new_chat) <= 64:
                config["tg_chat"] = new_chat

        buy_alert_sent = False
        watch_alert_sent = False
        sell_alert_sent = False
        last_watch_alert_ts = 0.0
        market_state["watch_led_until"] = 0.0

        _save_config_local_locked()
        pending_msgs = _check_price_alerts_locked()

    if pending_msgs:
        _dispatch_telegram_async(pending_msgs)

    # Backup เฉพาะค่าตั้งที่ไม่ใช่ข้อมูลลับขึ้น GitHub ทันทีแบบไม่บล็อก response
    if backup_is_configured():
        threading.Thread(target=backup_config_remote, kwargs={"force": True}, daemon=True).start()

    return jsonify({"status": "OK"})


@monitor_bp.route("/api/test_tg", methods=["POST"])
def test_tg():
    global last_test_tg_ts
    if not _is_authorized():
        return jsonify({"status": "FAILED", "reason": "กรุณาระบุ Admin Key ให้ถูกต้อง"}), 401
    if not is_telegram_ready():
        return jsonify({"status": "FAILED", "reason": "ยังไม่ได้ตั้งค่า Bot Token / Chat ID"}), 400

    now_ts = time.time()
    with state_lock:
        if now_ts - last_test_tg_ts < TEST_TG_COOLDOWN_SEC:
            wait_s = int(math.ceil(TEST_TG_COOLDOWN_SEC - (now_ts - last_test_tg_ts)))
            return jsonify({"status": "FAILED", "reason": f"กรุณารออีก {wait_s} วินาทีก่อนทดสอบซ้ำ"}), 429
        last_test_tg_ts = now_ts

        cur_sell = int(round(market_state["sell_price"]))
        cur_buy = int(round(market_state["buy_price"]))
        spread = max(0, cur_sell - cur_buy) if (cur_sell > 0 and cur_buy > 0) else 0
        t_sell = int(round(config["sell"]))
        t_watch = int(round(config["watch"]))
        t_buy = int(round(config["buy"]))
        basis_txt = "รับซื้อคืน" if config.get("sell_alert_basis", "BUYBACK") == "BUYBACK" else "ขายออก"

    msg = (
        f"🔔 ทดสอบการแจ้งเตือนจาก GOLD96.5\n"
        f"ขายออก (เราซื้อ): {cur_sell:,} บาท\n"
        f"รับซื้อคืน (เราขาย): {cur_buy:,} บาท (Spread {spread:,} บาท)\n"
        f"เป้าขาย ({basis_txt}): {t_sell:,} | เฝ้าระวัง: {t_watch:,} | เป้าซื้อ: {t_buy:,}"
    )
    ok, reason = send_telegram_message(msg)
    if ok:
        return jsonify({"status": "OK"})
    return jsonify({"status": "FAILED", "reason": reason}), 502
