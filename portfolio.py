import os
import json
import math
import time
import hmac
import uuid
import threading
from typing import Optional
from datetime import datetime, timezone, timedelta
from flask import Blueprint, request, jsonify, Response
from backup_manager import restore_file, backup_bytes, is_configured as backup_is_configured
from pwa_assets import build_port_manifest, build_sw_js

port_bp = Blueprint("gold_port", __name__, url_prefix="/port")

# ==================== 1. การตั้งค่าระบบและไฟล์ข้อมูล ====================
PORT_FILE = os.environ.get("PORTFOLIO_FILE", "portfolio_data.json")
REMOTE_PORT_NAME = os.environ.get("REMOTE_PORTFOLIO_NAME", "portfolio_data.json")
ENV_ADMIN_KEY = (os.environ.get("BACKUP_ADMIN_KEY") or os.environ.get("MONITOR_ADMIN_KEY") or "").strip()
TH_TZ = timezone(timedelta(hours=7))

state_lock = threading.Lock()
_live_provider = None
_analysis_provider = None

MAX_POSITIONS = 200
MAX_HISTORY = 500
DEFAULT_NORMAL_SPREAD = float(os.environ.get("NORMAL_SPREAD_BAHT", "80"))


def _log(msg: str):
    print(f"[GoldPort] {msg}", flush=True)


def get_th_now() -> datetime:
    return datetime.now(TH_TZ)


def _now_str() -> str:
    return get_th_now().strftime("%Y-%m-%d %H:%M:%S")


def _today_str() -> str:
    return get_th_now().strftime("%Y-%m-%d")


def _safe_pos_float(val, default: float = 0.0, max_val: float = 1_000_000_000.0) -> float:
    if val is None or val == "":
        return default
    if isinstance(val, str):
        val = val.replace(",", "").strip()
        if not val:
            return default
    try:
        fv = float(val)
        if not math.isfinite(fv):
            return default
        return max(0.0, min(max_val, fv))
    except (ValueError, TypeError):
        return default


def _safe_signed_float(val, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    if isinstance(val, str):
        val = val.replace(",", "").strip()
        if not val:
            return default
    try:
        fv = float(val)
        return fv if math.isfinite(fv) else default
    except (ValueError, TypeError):
        return default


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


def _default_portfolio() -> dict:
    # ค่าเริ่มต้นอ้างอิงจากชีต Port check ที่ผู้ใช้แนบมา (แก้ไขได้เต็มที่ผ่านหน้าเว็บ)
    return {
        "capital": 65677.51,
        "normal_spread": DEFAULT_NORMAL_SPREAD,
        "risk_pct": 2.0,
        "mm_budget": 0.0,  # 0 = อิงตาม capital ("ทุน update") อัตโนมัติ
        "positions": [
            {
                "id": "seed-1",
                "buy_price": 59750.0,
                "invested": 10000.0,
                "buyback_plan": 59570.0,
                "note": "ไม้ที่ 1",
                "created_at": _today_str(),
            },
            {
                "id": "seed-2",
                "buy_price": 59980.0,
                "invested": 10000.0,
                "buyback_plan": 59570.0,
                "note": "ไม้ที่ 2",
                "created_at": _today_str(),
            },
        ],
        "realized_pnl": 0.0,
        "history": [],
        "updated_at": _now_str(),
    }


port_state = _default_portfolio()

port_backup_state = {
    "last_local_save": "-",
    "last_remote_backup": "-",
    "last_remote_ok": None,
    "dirty": False,
}

# ==================== 2. Data Validation & Persistence ====================
def _sanitize_position(raw: dict) -> Optional[dict]:
    if not isinstance(raw, dict):
        return None
    buy_price = _safe_pos_float(raw.get("buy_price"), 0.0, 10_000_000.0)
    invested = _safe_pos_float(raw.get("invested"), 0.0, 1_000_000_000.0)
    buyback_plan = _safe_pos_float(raw.get("buyback_plan"), 0.0, 10_000_000.0)
    note = str(raw.get("note", "") or "").strip()[:120]
    created_at = str(raw.get("created_at", "") or "").strip()[:20] or _today_str()
    pos_id = str(raw.get("id", "") or "").strip()[:48] or uuid.uuid4().hex[:10]
    # อนุญาตให้เว้นแถวว่างบางส่วนไม่ได้เมื่อบันทึกถาวร เก็บเฉพาะแถวที่มีราคาหรือเงินลงทุน
    if buy_price <= 0 and invested <= 0 and not note:
        return None
    return {
        "id": pos_id,
        "buy_price": round(buy_price, 2),
        "invested": round(invested, 2),
        "buyback_plan": round(buyback_plan, 2),
        "note": note,
        "created_at": created_at,
    }


def _sanitize_history_item(raw: dict) -> Optional[dict]:
    if not isinstance(raw, dict):
        return None
    buy_price = _safe_pos_float(raw.get("buy_price"), 0.0, 10_000_000.0)
    invested = _safe_pos_float(raw.get("invested"), 0.0, 1_000_000_000.0)
    sell_price = _safe_pos_float(raw.get("sell_price"), 0.0, 10_000_000.0)
    if buy_price <= 0 or invested <= 0 or sell_price <= 0:
        return None
    weight = invested / buy_price
    pnl = (weight * sell_price) - invested
    pnl_pct = (pnl / invested) * 100.0
    return {
        "id": str(raw.get("id", "") or "").strip()[:48] or uuid.uuid4().hex[:10],
        "buy_price": round(buy_price, 2),
        "invested": round(invested, 2),
        "weight": round(weight, 6),
        "sell_price": round(sell_price, 2),
        "pnl": round(pnl, 2),
        "pnl_pct": round(pnl_pct, 4),
        "note": str(raw.get("note", "") or "").strip()[:120],
        "created_at": str(raw.get("created_at", "") or "").strip()[:20],
        "closed_at": str(raw.get("closed_at", "") or "").strip()[:20] or _today_str(),
        "capital_updated": bool(raw.get("capital_updated", True)),
    }


def _sanitize_portfolio_dict(raw: dict) -> dict:
    capital = _safe_pos_float(raw.get("capital"), 0.0, 10_000_000_000.0)
    normal_spread = _safe_pos_float(raw.get("normal_spread"), DEFAULT_NORMAL_SPREAD, 5000.0)
    risk_pct = _safe_pos_float(raw.get("risk_pct"), 2.0, 100.0)
    mm_budget = _safe_pos_float(raw.get("mm_budget"), 0.0, 10_000_000_000.0)

    positions = []
    raw_positions = raw.get("positions", [])
    if isinstance(raw_positions, list):
        for item in raw_positions[:MAX_POSITIONS]:
            clean = _sanitize_position(item)
            if clean is not None:
                positions.append(clean)

    history = []
    raw_history = raw.get("history", [])
    if isinstance(raw_history, list):
        for item in raw_history[:MAX_HISTORY]:
            clean = _sanitize_history_item(item)
            if clean is not None:
                history.append(clean)

    realized_pnl = _safe_signed_float(raw.get("realized_pnl"), sum(h["pnl"] for h in history))

    return {
        "capital": round(capital, 2),
        "normal_spread": round(normal_spread, 2),
        "risk_pct": round(risk_pct, 2),
        "mm_budget": round(mm_budget, 2),
        "positions": positions,
        "realized_pnl": round(realized_pnl, 2),
        "history": history,
        "updated_at": str(raw.get("updated_at") or _now_str())[:32],
    }


def _validate_portfolio_bytes(raw_bytes: bytes) -> bool:
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return isinstance(parsed, dict) and ("capital" in parsed or "positions" in parsed)
    except Exception:
        return False


def _save_local_locked():
    """เขียนไฟล์โลคัลแบบ atomic (เรียกภายใต้ state_lock)"""
    port_state["updated_at"] = _now_str()
    abs_path = os.path.abspath(PORT_FILE)
    tmp_path = f"{abs_path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(port_state, f, ensure_ascii=False, indent=2)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_path, abs_path)
        port_backup_state["last_local_save"] = get_th_now().strftime("%d/%m %H:%M:%S")
        port_backup_state["dirty"] = True
    except Exception as e:
        _log(f"Portfolio save error ({type(e).__name__})")
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def backup_portfolio_remote(force: bool = True) -> bool:
    if not backup_is_configured():
        return False
    with state_lock:
        payload = json.dumps(port_state, ensure_ascii=False, indent=2).encode("utf-8")
    ok = backup_bytes(
        REMOTE_PORT_NAME,
        payload,
        interval_minutes=5,
        force=force,
        commit_message="Auto backup portfolio_data.json",
    )
    with state_lock:
        port_backup_state["last_remote_ok"] = ok
        if ok:
            port_backup_state["last_remote_backup"] = get_th_now().strftime("%d/%m %H:%M:%S")
            port_backup_state["dirty"] = False
    return ok


def flush_portfolio_backup():
    with state_lock:
        is_dirty = port_backup_state.get("dirty", False)
    if is_dirty and backup_is_configured():
        backup_portfolio_remote(force=True)


def init_portfolio(live_provider=None, analysis_provider=None):
    """เรียกตอน boot จาก app.py เพื่อเชื่อมข้อมูลราคาสด/แผนเทรดและกู้คืนไฟล์พอร์ต"""
    global _live_provider, _analysis_provider, port_state
    _live_provider = live_provider
    _analysis_provider = analysis_provider

    restored = False
    if not os.path.exists(PORT_FILE) or os.path.getsize(PORT_FILE) == 0:
        if backup_is_configured():
            restored = restore_file(
                PORT_FILE,
                validator=_validate_portfolio_bytes,
                remote_name=REMOTE_PORT_NAME,
            )

    if os.path.exists(PORT_FILE) and os.path.getsize(PORT_FILE) > 0:
        try:
            with open(PORT_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                with state_lock:
                    port_state = _sanitize_portfolio_dict(saved)
                    if restored:
                        port_backup_state["last_remote_ok"] = True
                        port_backup_state["last_remote_backup"] = "restored " + get_th_now().strftime("%H:%M:%S")
                _log(f"Loaded portfolio from {PORT_FILE} ({len(port_state['positions'])} lots)")
                return
        except Exception as e:
            _log(f"Portfolio load error ({type(e).__name__})")

    with state_lock:
        port_state = _default_portfolio()
        _save_local_locked()
    _log(f"Initialized default portfolio in {PORT_FILE}")


# ==================== 3. Market Data & Calculation Engine ====================
def _get_market_snapshot() -> dict:
    snap = {
        "sell_price": 0.0,
        "buy_price": 0.0,
        "spread": 0.0,
        "last_updated": "-",
        "data_status": "WAITING",
        "plan_dir": "NONE",
        "plan_entry": None,
        "plan_sl": None,
        "plan_tp1": None,
        "plan_tp2": None,
        "setup": "WAIT",
        "regime": "-",
    }
    if callable(_live_provider):
        try:
            live = _live_provider() or {}
            sell_p = _safe_pos_float(live.get("sell_price"), 0.0)
            buy_p = _safe_pos_float(live.get("buy_price"), 0.0)
            snap["sell_price"] = sell_p
            snap["buy_price"] = buy_p
            snap["spread"] = max(0.0, sell_p - buy_p) if (sell_p > 0 and buy_p > 0) else 0.0
            snap["last_updated"] = str(live.get("last_updated") or "-")
            snap["data_status"] = str(live.get("data_status") or "WAITING")
        except Exception:
            pass
    if callable(_analysis_provider):
        try:
            dash = _analysis_provider() or {}
            snap["plan_dir"] = str(dash.get("plan_dir") or "NONE")
            snap["plan_entry"] = _safe_pos_float(dash.get("plan_entry"), 0.0) or None
            snap["plan_sl"] = _safe_pos_float(dash.get("plan_sl"), 0.0) or None
            snap["plan_tp1"] = _safe_pos_float(dash.get("plan_tp1"), 0.0) or None
            snap["plan_tp2"] = _safe_pos_float(dash.get("plan_tp2"), 0.0) or None
            snap["setup"] = str(dash.get("setup") or "WAIT")
            snap["regime"] = str(dash.get("regime") or "-")
        except Exception:
            pass
    return snap


def compute_portfolio_view(state: dict, market: dict) -> dict:
    live_sell = float(market.get("sell_price") or 0.0)
    live_buy = float(market.get("buy_price") or 0.0)
    live_spread = max(0.0, live_sell - live_buy) if (live_sell > 0 and live_buy > 0) else 0.0
    price_ready = live_buy > 0

    capital = float(state.get("capital", 0.0))
    normal_spread = float(state.get("normal_spread", DEFAULT_NORMAL_SPREAD))
    risk_pct = float(state.get("risk_pct", 2.0))
    mm_budget_cfg = float(state.get("mm_budget", 0.0))
    mm_budget = mm_budget_cfg if mm_budget_cfg > 0 else capital

    rows = []
    total_invested = 0.0
    total_weight = 0.0
    total_value = 0.0
    total_pnl = 0.0
    total_target_pnl = 0.0
    total_target_invested = 0.0

    for p in state.get("positions", []):
        bp = float(p.get("buy_price", 0.0))
        inv = float(p.get("invested", 0.0))
        plan = float(p.get("buyback_plan", 0.0))
        weight = (inv / bp) if (bp > 0 and inv > 0) else 0.0

        mkt_val = (weight * live_buy) if (weight > 0 and price_ready) else 0.0
        net_pnl = (mkt_val - inv) if (weight > 0 and price_ready) else 0.0
        pnl_pct = (net_pnl / inv * 100.0) if (inv > 0 and weight > 0 and price_ready) else 0.0

        target_pnl = ((weight * plan) - inv) if (weight > 0 and plan > 0) else 0.0
        target_pnl_pct = (target_pnl / inv * 100.0) if (inv > 0 and weight > 0 and plan > 0) else 0.0

        total_invested += inv
        total_weight += weight
        if weight > 0 and price_ready:
            total_value += mkt_val
            total_pnl += net_pnl
        if weight > 0 and plan > 0:
            total_target_pnl += target_pnl
            total_target_invested += inv

        rows.append({
            "id": p.get("id", ""),
            "buy_price": round(bp, 2),
            "invested": round(inv, 2),
            "weight": weight,
            "live_sell": round(live_sell, 2),
            "live_buyback": round(live_buy, 2),
            "market_value": round(mkt_val, 2),
            "net_pnl": round(net_pnl, 2),
            "pnl_pct": round(pnl_pct, 4),
            "buyback_plan": round(plan, 2),
            "target_pnl": round(target_pnl, 2),
            "target_pnl_pct": round(target_pnl_pct, 4),
            "breakeven_app": round(bp + normal_spread, 2) if bp > 0 else 0.0,
            "note": p.get("note", ""),
            "created_at": p.get("created_at", ""),
        })

    cash_remaining = capital - total_invested
    avg_cost = (total_invested / total_weight) if total_weight > 0 else 0.0
    breakeven_normal = (avg_cost + normal_spread) if total_weight > 0 else 0.0
    breakeven_live = (avg_cost + (live_spread if live_spread > 0 else normal_spread)) if total_weight > 0 else 0.0
    total_pnl_pct = (total_pnl / total_invested * 100.0) if (total_invested > 0 and price_ready) else 0.0
    target_total_pct = (total_target_pnl / total_target_invested * 100.0) if total_target_invested > 0 else 0.0

    # Money Management (อ้างอิงสูตรจากชีต Dashboard)
    entry_ref = market.get("plan_entry") or live_sell or 0.0
    sl_ref = market.get("plan_sl") or 0.0
    tp1_ref = market.get("plan_tp1") or 0.0
    max_gold = (mm_budget / entry_ref) if (mm_budget > 0 and entry_ref > 0) else 0.0
    max_loss = mm_budget * (risk_pct / 100.0) if (mm_budget > 0 and risk_pct > 0) else 0.0
    risk_per_baht = abs(entry_ref - sl_ref) if (entry_ref > 0 and sl_ref > 0) else 0.0
    rec_size_baht = min(max_gold, max_loss / risk_per_baht) if (risk_per_baht > 0 and max_gold > 0) else max_gold
    exp_profit_tp1 = (rec_size_baht * abs(tp1_ref - entry_ref)) if (rec_size_baht > 0 and tp1_ref > 0 and entry_ref > 0) else 0.0

    return {
        "market": {
            "sell_price": round(live_sell, 2),
            "buy_price": round(live_buy, 2),
            "spread": round(live_spread, 2),
            "price_ready": price_ready,
            "last_updated": market.get("last_updated", "-"),
            "data_status": market.get("data_status", "WAITING"),
            "plan_dir": market.get("plan_dir", "NONE"),
            "plan_entry": entry_ref or None,
            "plan_sl": sl_ref or None,
            "plan_tp1": tp1_ref or None,
            "plan_tp2": market.get("plan_tp2"),
            "setup": market.get("setup", "WAIT"),
            "regime": market.get("regime", "-"),
        },
        "config": {
            "capital": round(capital, 2),
            "normal_spread": round(normal_spread, 2),
            "risk_pct": round(risk_pct, 2),
            "mm_budget": round(mm_budget_cfg, 2),
            "updated_at": state.get("updated_at", "-"),
        },
        "positions": rows,
        "summary": {
            "capital": round(capital, 2),
            "cash_remaining": round(cash_remaining, 2),
            "total_invested": round(total_invested, 2),
            "total_weight": total_weight,
            "avg_cost": round(avg_cost, 2),
            "breakeven_app_normal": round(breakeven_normal, 2),
            "breakeven_app_live": round(breakeven_live, 2),
            "total_market_value": round(total_value, 2),
            "total_pnl": round(total_pnl, 2),
            "total_pnl_pct": round(total_pnl_pct, 4),
            "sell_all_target_pnl": round(total_target_pnl, 2),
            "sell_all_target_pct": round(target_total_pct, 4),
            "realized_pnl": round(float(state.get("realized_pnl", 0.0)), 2),
            "lot_count": len(rows),
        },
        "money_management": {
            "budget": round(mm_budget, 2),
            "risk_pct": round(risk_pct, 2),
            "max_gold_baht": max_gold,
            "max_loss_baht": round(max_loss, 2),
            "rec_size_baht": rec_size_baht,
            "rec_size_thb": round(rec_size_baht * entry_ref, 2) if entry_ref > 0 else 0.0,
            "exp_profit_tp1": round(exp_profit_tp1, 2),
        },
        "history": list(state.get("history", [])),
        "auth_required": bool(ENV_ADMIN_KEY),
        "backup": {
            "last_local_save": port_backup_state["last_local_save"],
            "last_remote_backup": port_backup_state["last_remote_backup"],
            "last_remote_ok": port_backup_state["last_remote_ok"],
            "remote_configured": bool(backup_is_configured()),
        },
    }


# ==================== 4. Inline Frontend (/port) ====================
PORT_HTML = """<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0">
  <meta name="theme-color" content="#0f172a">
  <meta name="mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
  <meta name="apple-mobile-web-app-title" content="Port Check">
  <link rel="manifest" href="/port/manifest.json">
  <link rel="icon" href="/icons/icon-192.png" type="image/png">
  <link rel="apple-touch-icon" href="/icons/apple-touch-icon.png">
  <title>Port Check Dashboard — Thai Gold 96.5%</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background: #0f172a; color: #f1f5f9; padding: 12px; min-height: 100vh; }
    .wrap { max-width: 1320px; margin: 0 auto; }
    .topbar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; background: #1e293b; padding: 12px 14px; border-radius: 12px; border: 1px solid #334155; margin-bottom: 10px; }
    .brand { display: flex; flex-direction: column; gap: 2px; }
    .brand h1 { font-size: 17px; color: #facc15; letter-spacing: 0.2px; }
    .brand small { font-size: 11px; color: #94a3b8; }
    .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
    .nav-btn { background: #0f172a; color: #cbd5e1; border: 1px solid #475569; padding: 6px 11px; border-radius: 8px; font-size: 12px; font-weight: 600; cursor: pointer; text-decoration: none; display: inline-flex; align-items: center; gap: 4px; transition: 0.15s; white-space: nowrap; }
    .nav-btn:hover { border-color: #64748b; color: #fff; }
    .nav-btn.mon { background: rgba(250, 204, 21, 0.14); color: #facc15; border-color: #ca8a04; }
    .nav-btn.primary { background: #0284c7; color: #fff; border-color: #38bdf8; }
    .nav-btn.primary.dirty { background: #d97706; border-color: #fbbf24; animation: pulseBorder 1.4s infinite; }
    .nav-btn.good { background: rgba(34, 197, 94, 0.16); color: #4ade80; border-color: #16a34a; }
    @keyframes pulseBorder { 0%,100% { box-shadow: 0 0 0 0 rgba(251,191,36,0.45); } 50% { box-shadow: 0 0 0 4px rgba(251,191,36,0); } }

    .price-strip { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 8px; margin-bottom: 10px; }
    .pill { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 9px 12px; display: flex; flex-direction: column; gap: 2px; }
    .pill-lbl { font-size: 11px; color: #94a3b8; }
    .pill-val { font-size: 17px; font-weight: 700; color: #f8fafc; }
    .pill-sub { font-size: 10px; color: #64748b; }
    .c-sell { color: #38bdf8 !important; }
    .c-buy { color: #fbbf24 !important; }
    .c-good { color: #4ade80 !important; }
    .c-bad { color: #f87171 !important; }
    .c-warn { color: #fbbf24 !important; }
    .c-gold { color: #facc15 !important; }
    .c-muted { color: #94a3b8 !important; }

    .warn-banner { display: none; background: rgba(245, 158, 11, 0.14); color: #fbbf24; border: 1px solid #d97706; border-radius: 10px; padding: 8px 12px; font-size: 12px; margin-bottom: 10px; }
    .dirty-bar { display: none; background: rgba(217, 119, 6, 0.18); color: #fde68a; border: 1px solid #d97706; border-radius: 10px; padding: 8px 12px; font-size: 12px; margin-bottom: 10px; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
    .dirty-bar.show { display: flex; }

    .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 8px; margin-bottom: 10px; }
    .kpi { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 11px 12px; }
    .kpi.highlight { border-color: #ca8a04; background: linear-gradient(180deg, rgba(185,130,10,0.12), #1e293b); }
    .kpi-lbl { font-size: 11px; color: #94a3b8; margin-bottom: 4px; }
    .kpi-val { font-size: 19px; font-weight: 800; color: #f8fafc; line-height: 1.2; }
    .kpi-sub { font-size: 11px; color: #94a3b8; margin-top: 3px; }

    .panel { background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 12px; margin-bottom: 10px; }
    .panel-head { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }
    .panel-title { font-size: 14px; font-weight: 700; color: #facc15; display: flex; align-items: center; gap: 6px; }
    .panel-sub { font-size: 11px; color: #94a3b8; }

    .viz-grid { display: grid; grid-template-columns: 290px 1fr; gap: 12px; align-items: center; }
    @media (max-width: 820px) { .viz-grid { grid-template-columns: 1fr; } }
    .donut-wrap { display: flex; align-items: center; gap: 14px; background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 12px; }
    .donut-legend { font-size: 12px; display: flex; flex-direction: column; gap: 6px; }
    .dot { display: inline-block; width: 10px; height: 10px; border-radius: 3px; margin-right: 6px; }

    .range-card { background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 12px; }
    .range-row { display: flex; flex-wrap: wrap; justify-content: space-between; gap: 8px; font-size: 12px; margin-bottom: 8px; color: #cbd5e1; }
    .price-track { position: relative; height: 14px; border-radius: 999px; background: linear-gradient(90deg, rgba(248,113,113,0.35), rgba(250,204,21,0.30), rgba(74,222,128,0.35)); margin: 18px 8px 16px; border: 1px solid #475569; }
    .track-pin { position: absolute; top: -6px; width: 4px; height: 24px; border-radius: 3px; transform: translateX(-50%); }
    .track-pin span { position: absolute; top: -18px; left: 50%; transform: translateX(-50%); font-size: 10px; font-weight: 700; white-space: nowrap; }
    .track-pin.below span { top: 25px; }
    .track-legend { display: flex; flex-wrap: wrap; gap: 10px; font-size: 11px; color: #94a3b8; margin-top: 8px; }

    .cfg-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 8px; margin-bottom: 10px; }
    .field { display: flex; flex-direction: column; gap: 4px; }
    .field label { font-size: 11px; color: #cbd5e1; font-weight: 600; }
    .field input { width: 100%; padding: 8px 10px; background: #0f172a; border: 1px solid #475569; border-radius: 8px; color: #fff; font-size: 13px; outline: none; }
    .field input:focus { border-color: #38bdf8; }
    .input-row { display: flex; gap: 6px; }
    .input-row input { flex: 1; min-width: 0; }
    .mini-btn { background: #334155; color: #f8fafc; border: 1px solid #475569; border-radius: 8px; padding: 0 10px; font-size: 12px; font-weight: 600; cursor: pointer; white-space: nowrap; }
    .mini-btn:hover { background: #475569; }
    .mini-btn.sky { background: #0284c7; border-color: #38bdf8; }
    .mini-btn.green { background: rgba(34,197,94,0.18); border-color: #16a34a; color: #4ade80; }
    .mini-btn.red { background: rgba(239,68,68,0.14); border-color: #b91c1c; color: #f87171; }
    .mini-btn.amber { background: rgba(245,158,11,0.16); border-color: #ca8a04; color: #facc15; }

    .add-box { background: #0f172a; border: 1px dashed #475569; border-radius: 10px; padding: 10px; margin-bottom: 10px; }
    .add-grid { display: grid; grid-template-columns: 1.1fr 1.1fr 1.1fr 1.2fr auto; gap: 8px; align-items: end; }
    @media (max-width: 820px) { .add-grid { grid-template-columns: 1fr 1fr; } .add-grid .add-action { grid-column: 1 / -1; } }

    .table-wrap { overflow-x: auto; border: 1px solid #334155; border-radius: 10px; background: #0f172a; }
    table.port { width: 100%; border-collapse: collapse; font-size: 12px; min-width: 980px; }
    table.port th { background: #b9820a; color: #0f172a; padding: 8px 6px; font-weight: 800; text-align: right; white-space: nowrap; border-bottom: 1px solid #78350f; }
    table.port th.left { text-align: left; }
    table.port th.center { text-align: center; }
    table.port td { padding: 6px; border-bottom: 1px solid #1e293b; text-align: right; vertical-align: middle; color: #e2e8f0; white-space: nowrap; }
    table.port td.left { text-align: left; }
    table.port td.center { text-align: center; }
    table.port tbody tr:hover { background: rgba(30, 41, 59, 0.7); }
    table.port input.cell-in { width: 100%; min-width: 86px; max-width: 118px; padding: 5px 6px; background: #1e293b; border: 1px solid #475569; border-radius: 6px; color: #f8fafc; font-size: 12px; text-align: right; outline: none; }
    table.port input.cell-in.txt { text-align: left; max-width: 140px; min-width: 90px; }
    table.port input.cell-in:focus { border-color: #38bdf8; background: #0f172a; }
    table.port tfoot td { background: #1e293b; font-weight: 800; border-top: 2px solid #b9820a; border-bottom: none; padding: 9px 6px; }
    .row-actions { display: inline-flex; gap: 4px; }
    .row-actions button { padding: 4px 8px; font-size: 11px; border-radius: 6px; border: 1px solid #475569; cursor: pointer; font-weight: 600; }

    .sim-box { margin-top: 10px; background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 10px 12px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; }
    .sim-left { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; font-size: 12px; color: #cbd5e1; }
    .sim-left input { width: 120px; padding: 6px 8px; background: #1e293b; border: 1px solid #475569; border-radius: 6px; color: #fff; font-size: 13px; }
    .sim-result { font-size: 13px; font-weight: 700; display: flex; flex-wrap: wrap; gap: 14px; }

    .two-col { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
    @media (max-width: 900px) { .two-col { grid-template-columns: 1fr; } }

    .mm-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 8px; margin-top: 8px; }
    .mm-card { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 9px 10px; }
    .mm-lbl { font-size: 11px; color: #94a3b8; }
    .mm-val { font-size: 16px; font-weight: 700; margin-top: 2px; }

    .hist-list { max-height: 240px; overflow-y: auto; display: flex; flex-direction: column; gap: 6px; }
    .hist-item { background: #0f172a; border: 1px solid #334155; border-left: 3px solid #475569; border-radius: 8px; padding: 8px 10px; font-size: 12px; display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .hist-item.win { border-left-color: #22c55e; }
    .hist-item.loss { border-left-color: #ef4444; }
    .empty-msg { text-align: center; color: #64748b; padding: 18px; font-size: 12px; }

    .backup-bar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 10px 12px; font-size: 12px; color: #94a3b8; }
    .backup-bar b { color: #e2e8f0; }

    .modal-bg { display: none; position: fixed; inset: 0; background: rgba(2,6,23,0.8); z-index: 150; align-items: center; justify-content: center; padding: 16px; }
    .modal-bg.open { display: flex; }
    .modal-card { background: #1e293b; border: 1px solid #475569; border-radius: 14px; max-width: 420px; width: 100%; padding: 18px; color: #e2e8f0; }
    .modal-card h3 { font-size: 16px; color: #facc15; margin-bottom: 10px; }
    .modal-card .field { margin-bottom: 10px; }
    .modal-preview { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 10px; font-size: 12px; line-height: 1.6; margin-bottom: 12px; }
    .modal-actions { display: flex; gap: 8px; }
    .modal-actions button { flex: 1; padding: 10px; border-radius: 8px; border: none; font-weight: 700; cursor: pointer; font-size: 13px; }
    .chk-row { display: flex; align-items: center; gap: 8px; font-size: 12px; color: #cbd5e1; margin-bottom: 10px; }
    .chk-row input { width: 17px; height: 17px; accent-color: #38bdf8; }

    .toast { position: fixed; bottom: 20px; left: 50%; transform: translateX(-50%); background: #16a34a; color: #fff; padding: 10px 18px; border-radius: 20px; font-size: 13px; opacity: 0; transition: opacity 0.25s; pointer-events: none; z-index: 200; max-width: 92vw; text-align: center; }
    .toast.show { opacity: 1; }
  </style>
</head>
<body>
  <div class="wrap">
    <!-- Topbar -->
    <div class="topbar">
      <div class="brand">
        <h1>💼 Port Check Dashboard — Thai Gold 96.5%</h1>
        <small>ตรวจสอบและอัปเดตพอร์ต Real-time จาก HSH 96.50 API · อ้างอิงสูตรชีต Port check</small>
      </div>
      <div class="controls">
        <a class="nav-btn" href="/">📈 กราฟวิเคราะห์</a>
        <a class="nav-btn mon" href="/monitor">🔔 Monitor</a>
        <button class="nav-btn primary" id="saveTopBtn" onclick="savePortfolio()">💾 บันทึกพอร์ต</button>
        <button class="nav-btn" onclick="triggerBackup()">☁ Sync</button>
        <a class="nav-btn" href="/port/api/export">⬇ JSON</a>
        <button class="nav-btn" onclick="document.getElementById('importFile').click()">⬆ Import</button>
        <input type="file" id="importFile" accept=".json,application/json" style="display:none" onchange="importPortfolioFile(this)">
        <button class="nav-btn" id="installBtn" onclick="installPWA()">📲 ติดตั้ง</button>
      </div>
    </div>

    <div class="warn-banner" id="authBanner">
      ⚠️ <b>แนะนำ:</b> ตั้งค่า <code>BACKUP_ADMIN_KEY</code> บน Render เพื่อป้องกันคนอื่นแก้ไขพอร์ตหรือ Sync ข้อมูลแทน
    </div>
    <div class="dirty-bar" id="dirtyBar">
      <span>● มีการแก้ไขพอร์ตที่ยังไม่ได้บันทึก (ตัวเลขคำนวณให้ดูล่วงหน้าแล้ว)</span>
      <div style="display:flex;gap:6px;">
        <button class="mini-btn" onclick="reloadFromServer()">ยกเลิก</button>
        <button class="mini-btn sky" onclick="savePortfolio()">💾 บันทึกเลย</button>
      </div>
    </div>

    <!-- Live Market Price Strip -->
    <div class="price-strip">
      <div class="pill">
        <span class="pill-lbl">HSH ราคาตั้งขาย (เราซื้อ)</span>
        <span class="pill-val c-sell" id="mSell">-</span>
        <span class="pill-sub" id="mStatus">รอข้อมูล...</span>
      </div>
      <div class="pill">
        <span class="pill-lbl">HSH ราคาขายจริง (BUYBACK)</span>
        <span class="pill-val c-buy" id="mBuy">-</span>
        <span class="pill-sub" id="mUpdated">อัปเดต: -</span>
      </div>
      <div class="pill">
        <span class="pill-lbl">Spread ปัจจุบัน</span>
        <span class="pill-val" id="mSpread">-</span>
        <span class="pill-sub">ปกติ 80 / ปิดตลาด 200</span>
      </div>
      <div class="pill">
        <span class="pill-lbl">แผนกราฟ 1H (Setup)</span>
        <span class="pill-val c-gold" id="mSetup">-</span>
        <span class="pill-sub" id="mPlanLine">SL - | TP1 -</span>
      </div>
    </div>

    <!-- Summary KPIs (Exact match with Port check sheet) -->
    <div class="kpi-grid">
      <div class="kpi highlight">
        <div class="kpi-lbl">ทุน update (บาท)</div>
        <div class="kpi-val c-gold" id="kCapital">-</div>
        <div class="kpi-sub" id="kRealized">Realized P&amp;L: -</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">เงินสดคงเหลือ (บาท)</div>
        <div class="kpi-val c-sell" id="kCash">-</div>
        <div class="kpi-sub" id="kCashPct">-</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">เงินลงทุนรวม (บาท)</div>
        <div class="kpi-val" id="kInvested">-</div>
        <div class="kpi-sub" id="kLots">0 ไม้</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">น้ำหนักทองรวม (บาททอง)</div>
        <div class="kpi-val c-buy" id="kWeight">-</div>
        <div class="kpi-sub" id="kMktVal">มูลค่าขายจริง: -</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">ราคาเฉลี่ยพอร์ต (฿/บาททอง)</div>
        <div class="kpi-val" id="kAvgCost">-</div>
        <div class="kpi-sub">ต้นทุนเฉลี่ยถ่วงน้ำหนัก</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">ราคาหน้าแอปเพื่อเท่าทุน</div>
        <div class="kpi-val c-gold" id="kBreakeven">-</div>
        <div class="kpi-sub" id="kBreakevenSub">Spread ปกติ 80 ฿</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">กำไรสุทธิรวม (บาท)</div>
        <div class="kpi-val" id="kPnl">-</div>
        <div class="kpi-sub" id="kPnlPct">-</div>
      </div>
      <div class="kpi">
        <div class="kpi-lbl">Sell all (ตาม Buyback plan)</div>
        <div class="kpi-val" id="kTargetPnl">-</div>
        <div class="kpi-sub" id="kTargetPct">-</div>
      </div>
    </div>

    <!-- Visual Overview -->
    <div class="panel">
      <div class="viz-grid">
        <div class="donut-wrap">
          <svg id="allocSvg" width="92" height="92" viewBox="0 0 100 100">
            <circle cx="50" cy="50" r="38" fill="none" stroke="#334155" stroke-width="14"></circle>
            <circle id="arcGold" cx="50" cy="50" r="38" fill="none" stroke="#fbbf24" stroke-width="14" stroke-dasharray="0 239" transform="rotate(-90 50 50)"></circle>
            <circle id="arcCash" cx="50" cy="50" r="38" fill="none" stroke="#38bdf8" stroke-width="14" stroke-dasharray="0 239" transform="rotate(-90 50 50)"></circle>
            <text id="donutPct" x="50" y="54" text-anchor="middle" fill="#f8fafc" font-size="16" font-weight="800">0%</text>
          </svg>
          <div class="donut-legend">
            <div style="font-weight:700;color:#f8fafc;">สัดส่วนพอร์ต</div>
            <div><span class="dot" style="background:#fbbf24"></span>ทอง: <b id="legGold">-</b></div>
            <div><span class="dot" style="background:#38bdf8"></span>เงินสด: <b id="legCash">-</b></div>
            <div class="c-muted" style="font-size:10px;">คำนวณจาก เงินลงทุนรวม / ทุน update</div>
          </div>
        </div>

        <div class="range-card">
          <div class="range-row">
            <span><b>เทียบตำแหน่งราคา</b> (ขายคืนจริง vs ต้นทุนเฉลี่ย vs เท่าทุนหน้าแอป)</span>
            <span id="gapToBe">-</span>
          </div>
          <div class="price-track" id="priceTrack">
            <div class="track-pin" id="pinBuyback" style="left:25%;background:#fbbf24;"><span style="color:#fbbf24;">Buyback</span></div>
            <div class="track-pin below" id="pinAvg" style="left:60%;background:#38bdf8;"><span style="color:#38bdf8;">ต้นทุน</span></div>
            <div class="track-pin" id="pinBe" style="left:75%;background:#4ade80;"><span style="color:#4ade80;">เท่าทุน</span></div>
            <div class="track-pin below" id="pinPlan" style="left:50%;background:#f472b6;display:none;"><span style="color:#f472b6;">แผน</span></div>
          </div>
          <div class="track-legend">
            <span>🟡 Buyback: <b id="tlBuy">-</b></span>
            <span>🔵 เฉลี่ยพอร์ต: <b id="tlAvg">-</b></span>
            <span>🟢 เท่าทุนหน้าแอป: <b id="tlBe">-</b></span>
            <span id="tlPlanWrap" style="display:none;">🩷 Buyback Plan เฉลี่ย: <b id="tlPlan">-</b></span>
          </div>
        </div>
      </div>
    </div>

    <!-- Port Check Config + Editable Table -->
    <div class="panel">
      <div class="panel-head">
        <div>
          <div class="panel-title">📋 ตารางตรวจสอบพอร์ต (Port check)</div>
          <div class="panel-sub">แก้ตัวเลขในช่องได้ทันที · คำนวณ P&amp;L เรียลไทม์ · กด "บันทึกพอร์ต" เพื่อจัดเก็บและ Sync ขึ้น GitHub</div>
        </div>
        <button class="mini-btn amber" onclick="jumpToMonitor()">🔔 นำเป้าเท่าทุนไปตั้ง Monitor</button>
      </div>

      <!-- Portfolio Controls -->
      <div class="cfg-grid">
        <div class="field">
          <label>ทุน update (บาท)</label>
          <input type="number" id="inCapital" step="0.01" min="0" oninput="onConfigEdit()">
        </div>
        <div class="field">
          <label>Spread ปกติใช้คำนวณเท่าทุน (บาท)</label>
          <input type="number" id="inNormalSpread" step="10" min="0" max="5000" oninput="onConfigEdit()">
        </div>
        <div class="field">
          <label>ตั้ง Buyback plan ทุกไม้พร้อมกัน</label>
          <div class="input-row">
            <input type="number" id="inApplyPlan" step="10" min="0" placeholder="เช่น 59570">
            <button type="button" class="mini-btn" onclick="applyPlanAll()">ใช้ทุกไม้</button>
          </div>
        </div>
        <div class="field">
          <label>ดึงข้อมูลปัจจุบัน</label>
          <div class="input-row">
            <button type="button" class="mini-btn sky" style="width:100%;height:34px;" onclick="fillLivePriceToAdd()">ดึงราคา HSH ลงช่องเพิ่มไม้</button>
          </div>
        </div>
      </div>

      <!-- Quick Add Form -->
      <div class="add-box">
        <div style="font-size:12px;font-weight:700;color:#38bdf8;margin-bottom:6px;">➕ เพิ่มไม้ซื้อใหม่</div>
        <div class="add-grid">
          <div class="field">
            <label>ราคาซื้อ (บาท/บาททอง)</label>
            <input type="number" id="addBuy" step="10" min="0" placeholder="เช่น 59400">
          </div>
          <div class="field">
            <label>เงินลงทุน (บาท)</label>
            <input type="number" id="addInv" step="100" min="0" placeholder="เช่น 10000">
          </div>
          <div class="field">
            <label>Buyback plan (ไม่บังคับ)</label>
            <input type="number" id="addPlan" step="10" min="0" placeholder="เช่น 59950">
          </div>
          <div class="field">
            <label>หมายเหตุ / วันที่</label>
            <input type="text" id="addNote" maxlength="120" placeholder="เช่น ไม้ที่ 3 (DCA)">
          </div>
          <div class="add-action">
            <button type="button" class="mini-btn green" style="height:34px;padding:0 14px;" onclick="addLot()">+ เพิ่มไม้</button>
          </div>
        </div>
      </div>

      <!-- Main Table -->
      <div class="table-wrap">
        <table class="port">
          <thead>
            <tr>
              <th class="center">#</th>
              <th>ราคาซื้อ</th>
              <th>เงินลงทุน</th>
              <th>น้ำหนักทอง<br><small>(บาททอง)</small></th>
              <th>ราคาตั้งขาย<br><small>(HSH)</small></th>
              <th>ราคาขายจริง<br><small>(BUYBACK)</small></th>
              <th>กำไรสุทธิ<br><small>(บาท)</small></th>
              <th>% กำไร</th>
              <th>Buyback plan</th>
              <th>กำไรเป้าหมาย<br><small>(บาท)</small></th>
              <th class="left">หมายเหตุ</th>
              <th class="center">จัดการ</th>
            </tr>
          </thead>
          <tbody id="portBody"></tbody>
          <tfoot>
            <tr id="portFoot">
              <td class="center">รวม</td>
              <td id="fAvg">-</td>
              <td id="fInv">-</td>
              <td id="fWt">-</td>
              <td id="fSell">-</td>
              <td id="fBuy">-</td>
              <td id="fPnl">-</td>
              <td id="fPnlPct">-</td>
              <td id="fBeApp">-</td>
              <td id="fTargetPnl">-</td>
              <td class="left c-muted" colspan="2">Sell all (ตามแผน)</td>
            </tr>
          </tfoot>
        </table>
      </div>

      <!-- What-If Simulator -->
      <div class="sim-box">
        <div class="sim-left">
          <span>🧪 <b>จำลองราคาขายคืน (What-If Buyback):</b></span>
          <input type="number" id="inSimPrice" step="10" min="0" placeholder="เช่น 60000" oninput="renderAll()">
          <button type="button" class="mini-btn" onclick="document.getElementById('inSimPrice').value='';renderAll();">ล้าง</button>
        </div>
        <div class="sim-result" id="simResult">
          <span class="c-muted">กรอกราคาเพื่อจำลองกำไร/ขาดทุนรวมทั้งพอร์ต</span>
        </div>
      </div>
    </div>

    <!-- Bottom Two Columns: Money Management & Closed History -->
    <div class="two-col">
      <div class="panel">
        <div class="panel-head">
          <div>
            <div class="panel-title">🧮 Money Management &amp; Position Sizing</div>
            <div class="panel-sub">เชื่อมแผน 1H (Entry / SL / TP1) อัตโนมัติจากหน้ากราฟ · ปรับแต่งเองได้</div>
          </div>
          <button type="button" class="mini-btn" onclick="useCapitalForMM()">ใช้งบ = ทุน update</button>
        </div>

        <div class="cfg-grid" style="grid-template-columns:1fr 1fr;">
          <div class="field">
            <label>งบลงทุนคำนวณ (บาท) <small class="c-muted">(0 = ทุน update)</small></label>
            <input type="number" id="inMmBudget" step="100" min="0" oninput="onConfigEdit()">
          </div>
          <div class="field">
            <label>ความเสี่ยงสูงสุดต่อไม้ (%)</label>
            <input type="number" id="inRiskPct" step="0.1" min="0.1" max="100" oninput="onConfigEdit()">
          </div>
        </div>
        <div class="cfg-grid" style="grid-template-columns:1fr 1fr 1fr;">
          <div class="field">
            <label>Entry (ว่าง=สด/แผน 1H)</label>
            <input type="number" id="mmEntry" step="10" min="0" oninput="renderMM()">
          </div>
          <div class="field">
            <label>Stop Loss (SL)</label>
            <input type="number" id="mmSL" step="10" min="0" oninput="renderMM()">
          </div>
          <div class="field">
            <label>TP1 (1.5R)</label>
            <input type="number" id="mmTP1" step="10" min="0" oninput="renderMM()">
          </div>
        </div>

        <div class="mm-grid">
          <div class="mm-card"><div class="mm-lbl">ซื้อทองได้สูงสุด</div><div class="mm-val c-buy" id="mmMaxGold">-</div></div>
          <div class="mm-card"><div class="mm-lbl">ขาดทุนสูงสุดที่รับได้</div><div class="mm-val c-bad" id="mmMaxLoss">-</div></div>
          <div class="mm-card"><div class="mm-lbl">ขนาดไม้แนะนำตาม Stop</div><div class="mm-val c-sell" id="mmRecSize">-</div></div>
          <div class="mm-card"><div class="mm-lbl">กำไรคาดหวังที่ TP1</div><div class="mm-val c-good" id="mmExpTp1">-</div></div>
        </div>
      </div>

      <div class="panel">
        <div class="panel-head">
          <div>
            <div class="panel-title">📜 ประวัติการปิดไม้ (Realized History)</div>
            <div class="panel-sub" id="histSummary">กำไรสะสมที่ปิดแล้ว: 0.00 บาท</div>
          </div>
        </div>
        <div class="hist-list" id="histList">
          <div class="empty-msg">ยังไม่มีประวัติการขายปิดไม้ — กดปุ่ม "ขาย" ที่แต่ละไม้ในตารางเพื่อบันทึกผลจริง</div>
        </div>
      </div>
    </div>

    <div class="backup-bar">
      <div>อัปเดตพอร์ตล่าสุด: <b id="bkUpdated">-</b> · Local Save: <b id="bkLocal">-</b></div>
      <div>GitHub Backup (<code>portfolio_data.json</code>): <b id="bkRemote">-</b></div>
    </div>
  </div>

  <!-- Close/Sell Position Modal -->
  <div class="modal-bg" id="closeModal" onclick="if(event.target===this)closeSellModal()">
    <div class="modal-card">
      <h3>💰 บันทึกการขาย / ปิดไม้</h3>
      <div class="field">
        <label>ราคาขายจริง (BUYBACK บาท/บาททอง)</label>
        <input type="number" id="sellModalPrice" step="10" min="0" oninput="updateSellPreview()">
      </div>
      <div class="field">
        <label>วันที่ขาย</label>
        <input type="date" id="sellModalDate">
      </div>
      <label class="chk-row">
        <input type="checkbox" id="sellModalUpdateCap" checked onchange="updateSellPreview()">
        <span>อัปเดต "ทุน update" อัตโนมัติ (บวกกำไร / ลบขาดทุนสุทธิ)</span>
      </label>
      <div class="modal-preview" id="sellModalPreview">-</div>
      <div class="modal-actions">
        <button type="button" style="background:#334155;color:#fff;" onclick="closeSellModal()">ยกเลิก</button>
        <button type="button" style="background:#16a34a;color:#fff;" onclick="confirmCloseLot()">ยืนยันปิดไม้</button>
      </div>
    </div>
  </div>

  <!-- PWA Install Modal -->
  <div class="modal-bg" id="installModal" onclick="if(event.target===this)this.classList.remove('open')">
    <div class="modal-card">
      <h3>📲 วิธีติดตั้ง TH Gold 96.5 / Port Check</h3>
      <div id="installSteps" style="font-size:13px;line-height:1.6;color:#cbd5e1;margin-bottom:12px;"></div>
      <div class="modal-actions">
        <button type="button" style="background:#0284c7;color:#fff;" onclick="document.getElementById('installModal').classList.remove('open')">ปิด</button>
      </div>
    </div>
  </div>

  <div class="toast" id="toast">OK</div>

  <script>
    const ADMIN_KEY_STORAGE = 'goldnow_admin_key';
    let authRequired = false;
    let isDirty = false;
    let closingLotId = null;

    let market = { sell_price: 0, buy_price: 0, spread: 0, price_ready: false, last_updated: '-', data_status: 'WAITING', plan_entry: null, plan_sl: null, plan_tp1: null, setup: 'WAIT', regime: '-' };
    let draft = { capital: 0, normal_spread: 80, risk_pct: 2, mm_budget: 0, positions: [], realized_pnl: 0, history: [], updated_at: '-' };

    function esc(s) {
      return String(s ?? '').replace(/[&<>"']/g, m => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[m]));
    }
    function n(v) { const x = Number(v); return Number.isFinite(x) ? x : 0; }
    function fmtMoney(v, dec = 2) {
      if (!Number.isFinite(v)) return '-';
      return v.toLocaleString('en-US', { minimumFractionDigits: dec, maximumFractionDigits: dec });
    }
    function fmtSigned(v, dec = 2) {
      if (!Number.isFinite(v)) return '-';
      const prefix = v > 0 ? '+' : '';
      return prefix + fmtMoney(v, dec);
    }
    function fmtPrice(v) {
      if (!Number.isFinite(v) || v <= 0) return '-';
      return Math.round(v).toLocaleString('en-US');
    }
    function fmtWt(v) {
      if (!Number.isFinite(v) || v === 0) return '0.0000';
      return v.toLocaleString('en-US', { minimumFractionDigits: 4, maximumFractionDigits: 6 });
    }
    function pnlCls(v) { return v > 0.004 ? 'c-good' : (v < -0.004 ? 'c-bad' : 'c-muted'); }

    function showToast(msg, isErr = false) {
      const t = document.getElementById('toast');
      t.innerText = msg;
      t.style.background = isErr ? '#dc2626' : '#16a34a';
      t.classList.add('show');
      setTimeout(() => t.classList.remove('show'), 2800);
    }

    function setDirty(flag) {
      isDirty = Boolean(flag);
      document.getElementById('dirtyBar').classList.toggle('show', isDirty);
      const btn = document.getElementById('saveTopBtn');
      btn.classList.toggle('dirty', isDirty);
      btn.innerText = isDirty ? '💾 บันทึกพอร์ต*' : '💾 บันทึกพอร์ต';
    }

    window.addEventListener('beforeunload', (e) => {
      if (isDirty) { e.preventDefault(); e.returnValue = ''; }
    });

    function getAdminHeaders(extra = {}) {
      const key = (localStorage.getItem(ADMIN_KEY_STORAGE) || '').trim();
      const headers = Object.assign({}, extra);
      if (key) headers['X-Admin-Key'] = key;
      return headers;
    }

    async function fetchWithAuth(url, opts = {}, retry = true) {
      opts.headers = getAdminHeaders(opts.headers || {});
      const res = await fetch(url, opts);
      if (res.status === 401 && retry) {
        const entered = window.prompt('กรุณากรอก BACKUP_ADMIN_KEY ของ Render (เก็บไว้เฉพาะเครื่องนี้):');
        if (entered && entered.trim()) {
          localStorage.setItem(ADMIN_KEY_STORAGE, entered.trim());
          return fetchWithAuth(url, opts, false);
        }
      }
      return res;
    }

    function renderMarket() {
      const ready = Boolean(market.price_ready && market.buy_price > 0);
      document.getElementById('mSell').innerText = market.sell_price > 0 ? fmtPrice(market.sell_price) : '-';
      document.getElementById('mBuy').innerText = market.buy_price > 0 ? fmtPrice(market.buy_price) : '-';
      document.getElementById('mSpread').innerText = market.spread > 0 ? fmtPrice(market.spread) + ' ฿' : '-';
      const stEl = document.getElementById('mStatus');
      stEl.innerText = market.data_status || 'WAITING';
      stEl.className = 'pill-sub ' + (String(market.data_status).includes('LIVE') ? 'c-good' : 'c-warn');
      document.getElementById('mUpdated').innerText = 'อัปเดต: ' + (market.last_updated || '-');

      document.getElementById('mSetup').innerText = market.setup || 'WAIT';
      const slTxt = market.plan_sl ? fmtPrice(market.plan_sl) : '-';
      const tpTxt = market.plan_tp1 ? fmtPrice(market.plan_tp1) : '-';
      document.getElementById('mPlanLine').innerText = `SL ${slTxt} | TP1 ${tpTxt}`;
      if (!ready) {
        document.getElementById('mBuy').innerText = 'รอราคา...';
      }
    }

    function computeDraftTotals() {
      const liveSell = n(market.sell_price);
      const liveBuy = n(market.buy_price);
      const liveSpread = (liveSell > 0 && liveBuy > 0) ? Math.max(0, liveSell - liveBuy) : 0;
      const priceReady = liveBuy > 0;
      const normalSpread = Math.max(0, n(draft.normal_spread));
      const capital = Math.max(0, n(draft.capital));

      let totalInv = 0, totalWt = 0, totalVal = 0, totalPnl = 0, totalTargetPnl = 0, totalTargetInv = 0, weightedPlanNum = 0, weightedPlanDen = 0;
      const rows = (draft.positions || []).map(p => {
        const bp = Math.max(0, n(p.buy_price));
        const inv = Math.max(0, n(p.invested));
        const plan = Math.max(0, n(p.buyback_plan));
        const wt = (bp > 0 && inv > 0) ? (inv / bp) : 0;
        const mktVal = (wt > 0 && priceReady) ? (wt * liveBuy) : 0;
        const netPnl = (wt > 0 && priceReady) ? (mktVal - inv) : 0;
        const pnlPct = (inv > 0 && wt > 0 && priceReady) ? (netPnl / inv * 100) : 0;
        const targetPnl = (wt > 0 && plan > 0) ? ((wt * plan) - inv) : 0;
        const targetPct = (inv > 0 && wt > 0 && plan > 0) ? (targetPnl / inv * 100) : 0;

        totalInv += inv;
        totalWt += wt;
        if (wt > 0 && priceReady) { totalVal += mktVal; totalPnl += netPnl; }
        if (wt > 0 && plan > 0) {
          totalTargetPnl += targetPnl;
          totalTargetInv += inv;
          weightedPlanNum += plan * wt;
          weightedPlanDen += wt;
        }
        return { ...p, bp, inv, plan, wt, mktVal, netPnl, pnlPct, targetPnl, targetPct };
      });

      const cash = capital - totalInv;
      const avgCost = totalWt > 0 ? (totalInv / totalWt) : 0;
      const beNormal = totalWt > 0 ? (avgCost + normalSpread) : 0;
      const beLive = totalWt > 0 ? (avgCost + (liveSpread > 0 ? liveSpread : normalSpread)) : 0;
      const pnlPct = (totalInv > 0 && priceReady) ? (totalPnl / totalInv * 100) : 0;
      const targetPct = totalTargetInv > 0 ? (totalTargetPnl / totalTargetInv * 100) : 0;
      const avgPlan = weightedPlanDen > 0 ? (weightedPlanNum / weightedPlanDen) : 0;
      return { rows, capital, cash, totalInv, totalWt, avgCost, normalSpread, liveSpread, beNormal, beLive, totalVal, totalPnl, pnlPct, totalTargetPnl, targetPct, avgPlan, priceReady };
    }

    function renderAll() {
      renderMarket();
      const t = computeDraftTotals();

      // KPIs
      document.getElementById('kCapital').innerText = fmtMoney(t.capital, 2);
      const rp = n(draft.realized_pnl);
      const rpEl = document.getElementById('kRealized');
      rpEl.innerText = 'Realized P&L: ' + fmtSigned(rp, 2) + ' ฿';
      rpEl.className = 'kpi-sub ' + pnlCls(rp);

      const cashEl = document.getElementById('kCash');
      cashEl.innerText = fmtMoney(t.cash, 2);
      cashEl.className = 'kpi-val ' + (t.cash < 0 ? 'c-bad' : 'c-sell');
      document.getElementById('kCashPct').innerText = t.capital > 0 ? `คิดเป็น ${fmtMoney(t.cash / t.capital * 100, 1)}% ของทุน` : '-';

      document.getElementById('kInvested').innerText = fmtMoney(t.totalInv, 2);
      document.getElementById('kLots').innerText = `${t.rows.length} ไม้` + (t.capital > 0 ? ` (${fmtMoney(t.totalInv / t.capital * 100, 1)}%)` : '');
      document.getElementById('kWeight').innerText = fmtWt(t.totalWt);
      document.getElementById('kMktVal').innerText = t.priceReady ? `มูลค่าขายจริง: ${fmtMoney(t.totalVal, 2)} ฿` : 'รอราคา BUYBACK...';
      document.getElementById('kAvgCost').innerText = t.avgCost > 0 ? fmtMoney(t.avgCost, 2) : '-';
      document.getElementById('kBreakeven').innerText = t.beNormal > 0 ? fmtMoney(t.beNormal, 2) : '-';
      const liveDiffNote = t.liveSpread > 0 && Math.abs(t.liveSpread - t.normalSpread) >= 1
        ? `Spread ปกติ ${fmtPrice(t.normalSpread)} | สด ${fmtPrice(t.liveSpread)}: ${fmtMoney(t.beLive, 2)}`
        : `รวม Spread ปกติ ${fmtPrice(t.normalSpread)} ฿`;
      document.getElementById('kBreakevenSub').innerText = liveDiffNote;

      const pnlEl = document.getElementById('kPnl');
      const pnlPctEl = document.getElementById('kPnlPct');
      if (t.priceReady || t.totalInv === 0) {
        pnlEl.innerText = fmtSigned(t.totalPnl, 2);
        pnlEl.className = 'kpi-val ' + pnlCls(t.totalPnl);
        pnlPctEl.innerText = fmtSigned(t.pnlPct, 2) + '%';
        pnlPctEl.className = 'kpi-sub ' + pnlCls(t.totalPnl);
      } else {
        pnlEl.innerText = '-'; pnlEl.className = 'kpi-val c-muted';
        pnlPctEl.innerText = 'รอราคา...'; pnlPctEl.className = 'kpi-sub';
      }

      const tpEl = document.getElementById('kTargetPnl');
      const tpPctEl = document.getElementById('kTargetPct');
      tpEl.innerText = fmtSigned(t.totalTargetPnl, 2);
      tpEl.className = 'kpi-val ' + pnlCls(t.totalTargetPnl);
      tpPctEl.innerText = fmtSigned(t.targetPct, 2) + '% (เทียบไม้ที่ตั้งแผน)';
      tpPctEl.className = 'kpi-sub ' + pnlCls(t.totalTargetPnl);

      // Donut
      const circ = 2 * Math.PI * 38;
      const goldRatio = t.capital > 0 ? Math.max(0, Math.min(1, t.totalInv / t.capital)) : 0;
      const cashRatio = Math.max(0, 1 - goldRatio);
      const goldLen = circ * goldRatio;
      const cashLen = circ * cashRatio;
      const arcG = document.getElementById('arcGold');
      const arcC = document.getElementById('arcCash');
      arcG.setAttribute('stroke-dasharray', `${goldLen.toFixed(1)} ${(circ - goldLen).toFixed(1)}`);
      arcC.setAttribute('stroke-dasharray', `${cashLen.toFixed(1)} ${(circ - cashLen).toFixed(1)}`);
      arcC.setAttribute('stroke-dashoffset', `${(-goldLen).toFixed(1)}`);
      document.getElementById('donutPct').textContent = `${Math.round(goldRatio * 100)}%`;
      document.getElementById('legGold').innerText = `${fmtMoney(t.totalInv, 0)} ฿ (${fmtMoney(goldRatio * 100, 1)}%)`;
      document.getElementById('legCash').innerText = `${fmtMoney(t.cash, 0)} ฿ (${fmtMoney(cashRatio * 100, 1)}%)`;

      // Price track
      const vals = [market.buy_price, t.avgCost, t.beNormal, t.avgPlan].filter(v => v > 0);
      if (vals.length >= 2) {
        const minV = Math.min(...vals);
        const maxV = Math.max(...vals);
        const pad = Math.max(120, (maxV - minV) * 0.22);
        const lo = minV - pad, hi = maxV + pad;
        const pos = v => `${Math.max(4, Math.min(96, ((v - lo) / (hi - lo)) * 100)).toFixed(1)}%`;
        document.getElementById('pinBuyback').style.display = market.buy_price > 0 ? 'block' : 'none';
        document.getElementById('pinBuyback').style.left = pos(market.buy_price);
        document.getElementById('pinAvg').style.display = t.avgCost > 0 ? 'block' : 'none';
        document.getElementById('pinAvg').style.left = pos(t.avgCost);
        document.getElementById('pinBe').style.display = t.beNormal > 0 ? 'block' : 'none';
        document.getElementById('pinBe').style.left = pos(t.beNormal);
        const pPin = document.getElementById('pinPlan');
        if (t.avgPlan > 0) {
          pPin.style.display = 'block'; pPin.style.left = pos(t.avgPlan);
          document.getElementById('tlPlanWrap').style.display = 'inline';
          document.getElementById('tlPlan').innerText = fmtMoney(t.avgPlan, 0) + ' ฿';
        } else {
          pPin.style.display = 'none';
          document.getElementById('tlPlanWrap').style.display = 'none';
        }
        document.getElementById('tlBuy').innerText = market.buy_price > 0 ? fmtPrice(market.buy_price) + ' ฿' : '-';
        document.getElementById('tlAvg').innerText = t.avgCost > 0 ? fmtMoney(t.avgCost, 2) + ' ฿' : '-';
        document.getElementById('tlBe').innerText = t.beNormal > 0 ? fmtMoney(t.beNormal, 2) + ' ฿' : '-';
        if (market.sell_price > 0 && t.beNormal > 0) {
          const diff = t.beNormal - market.sell_price;
          const gEl = document.getElementById('gapToBe');
          gEl.innerText = diff <= 0 ? `✅ เกินเท่าทุนหน้าแอปแล้ว +${fmtMoney(Math.abs(diff), 2)} ฿` : `ห่างเท่าทุนหน้าแอปอีก ${fmtMoney(diff, 2)} ฿`;
          gEl.className = diff <= 0 ? 'c-good' : 'c-warn';
        } else {
          document.getElementById('gapToBe').innerText = '';
        }
      } else {
        document.getElementById('gapToBe').innerText = '';
      }

      // Table body (preserve focus by only rebuilding when row count changes or explicit rebuild)
      renderTableRows(t);

      // Table footer
      document.getElementById('fAvg').innerText = t.avgCost > 0 ? fmtMoney(t.avgCost, 2) : '-';
      document.getElementById('fInv').innerText = fmtMoney(t.totalInv, 2);
      document.getElementById('fWt').innerText = fmtWt(t.totalWt);
      document.getElementById('fSell').innerText = market.sell_price > 0 ? fmtPrice(market.sell_price) : '-';
      document.getElementById('fBuy').innerText = market.buy_price > 0 ? fmtPrice(market.buy_price) : '-';
      const fp = document.getElementById('fPnl');
      fp.innerText = t.priceReady ? fmtSigned(t.totalPnl, 2) : '-';
      fp.className = t.priceReady ? pnlCls(t.totalPnl) : 'c-muted';
      const fpp = document.getElementById('fPnlPct');
      fpp.innerText = t.priceReady ? fmtSigned(t.pnlPct, 2) + '%' : '-';
      fpp.className = t.priceReady ? pnlCls(t.totalPnl) : 'c-muted';
      document.getElementById('fBeApp').innerText = t.beNormal > 0 ? 'เท่าทุน ' + fmtMoney(t.beNormal, 0) : '-';
      const ftp = document.getElementById('fTargetPnl');
      ftp.innerText = fmtSigned(t.totalTargetPnl, 2);
      ftp.className = pnlCls(t.totalTargetPnl);

      // What-If Simulator
      const simVal = n(document.getElementById('inSimPrice').value);
      const simEl = document.getElementById('simResult');
      if (simVal > 0 && t.totalWt > 0) {
        const sVal = t.totalWt * simVal;
        const sPnl = sVal - t.totalInv;
        const sPct = t.totalInv > 0 ? (sPnl / t.totalInv * 100) : 0;
        const newCap = t.capital + sPnl;
        simEl.innerHTML =
          `<span>มูลค่าขาย: <b>${fmtMoney(sVal, 2)} ฿</b></span>` +
          `<span class="${pnlCls(sPnl)}">P&amp;L จำลอง: ${fmtSigned(sPnl, 2)} ฿ (${fmtSigned(sPct, 2)}%)</span>` +
          `<span class="c-gold">ทุนใหม่: ${fmtMoney(newCap, 2)} ฿</span>`;
      } else {
        simEl.innerHTML = '<span class="c-muted">กรอกราคาเพื่อจำลองกำไร/ขาดทุนรวมทั้งพอร์ต</span>';
      }

      renderMM();
      renderHistory();
    }

    function renderTableRows(t) {
      const tbody = document.getElementById('portBody');
      if (!t.rows.length) {
        tbody.innerHTML = '<tr><td colspan="12" class="empty-msg">ยังไม่มีรายการทองในพอร์ต — เพิ่มไม้ซื้อใหม่ด้านบนได้เลย</td></tr>';
        return;
      }

      const activeEl = document.activeElement;
      const canFastUpdate = tbody.querySelectorAll('tr[data-id]').length === t.rows.length &&
        activeEl && tbody.contains(activeEl) && activeEl.tagName === 'INPUT';

      if (canFastUpdate) {
        t.rows.forEach((r) => {
          const tr = tbody.querySelector(`tr[data-id="${CSS.escape(r.id)}"]`);
          if (!tr) return;
          tr.querySelector('.col-wt').innerText = fmtWt(r.wt);
          tr.querySelector('.col-sell').innerText = r.bp > 0 && market.sell_price > 0 ? fmtPrice(market.sell_price) : (market.sell_price > 0 ? fmtPrice(market.sell_price) : '-');
          tr.querySelector('.col-buy').innerText = market.buy_price > 0 ? fmtPrice(market.buy_price) : '-';
          const pnlTd = tr.querySelector('.col-pnl');
          pnlTd.innerText = t.priceReady ? fmtSigned(r.netPnl, 2) : '-';
          pnlTd.className = 'col-pnl ' + (t.priceReady ? pnlCls(r.netPnl) : 'c-muted');
          const pctTd = tr.querySelector('.col-pct');
          pctTd.innerText = t.priceReady ? fmtSigned(r.pnlPct, 2) + '%' : '-';
          pctTd.className = 'col-pct ' + (t.priceReady ? pnlCls(r.netPnl) : 'c-muted');
          const tpTd = tr.querySelector('.col-tpnl');
          tpTd.innerText = r.plan > 0 ? fmtSigned(r.targetPnl, 2) : '0.00';
          tpTd.className = 'col-tpnl ' + (r.plan > 0 ? pnlCls(r.targetPnl) : 'c-muted');
        });
        return;
      }

      tbody.innerHTML = t.rows.map((r, idx) => `
        <tr data-id="${esc(r.id)}">
          <td class="center c-muted">${idx + 1}</td>
          <td><input class="cell-in" type="number" step="10" min="0" value="${r.bp || ''}" onchange="editLot('${esc(r.id)}','buy_price',this.value)" oninput="editLot('${esc(r.id)}','buy_price',this.value)"></td>
          <td><input class="cell-in" type="number" step="100" min="0" value="${r.inv || ''}" onchange="editLot('${esc(r.id)}','invested',this.value)" oninput="editLot('${esc(r.id)}','invested',this.value)"></td>
          <td class="col-wt" title="${r.wt}">${fmtWt(r.wt)}</td>
          <td class="col-sell c-sell">${market.sell_price > 0 ? fmtPrice(market.sell_price) : '-'}</td>
          <td class="col-buy c-buy">${market.buy_price > 0 ? fmtPrice(market.buy_price) : '-'}</td>
          <td class="col-pnl ${t.priceReady ? pnlCls(r.netPnl) : 'c-muted'}">${t.priceReady ? fmtSigned(r.netPnl, 2) : '-'}</td>
          <td class="col-pct ${t.priceReady ? pnlCls(r.netPnl) : 'c-muted'}">${t.priceReady ? fmtSigned(r.pnlPct, 2) + '%' : '-'}</td>
          <td><input class="cell-in" type="number" step="10" min="0" value="${r.plan || ''}" placeholder="-" onchange="editLot('${esc(r.id)}','buyback_plan',this.value)" oninput="editLot('${esc(r.id)}','buyback_plan',this.value)"></td>
          <td class="col-tpnl ${r.plan > 0 ? pnlCls(r.targetPnl) : 'c-muted'}">${r.plan > 0 ? fmtSigned(r.targetPnl, 2) : '0.00'}</td>
          <td class="left"><input class="cell-in txt" type="text" maxlength="120" value="${esc(r.note || '')}" placeholder="หมายเหตุ" onchange="editLot('${esc(r.id)}','note',this.value)"></td>
          <td class="center">
            <div class="row-actions">
              <button type="button" class="mini-btn green" onclick="openSellModal('${esc(r.id)}')" title="ขาย/ปิดไม้นี้และอัปเดตทุน">ขาย</button>
              <button type="button" class="mini-btn red" onclick="deleteLot('${esc(r.id)}')" title="ลบไม้นี้ออก">ลบ</button>
            </div>
          </td>
        </tr>
      `).join('');
    }

    function renderMM() {
      const mmCfgBudget = Math.max(0, n(draft.mm_budget));
      const budget = mmCfgBudget > 0 ? mmCfgBudget : Math.max(0, n(draft.capital));
      const riskPct = Math.max(0, n(draft.risk_pct));

      const eIn = n(document.getElementById('mmEntry').value);
      const slIn = n(document.getElementById('mmSL').value);
      const tpIn = n(document.getElementById('mmTP1').value);

      const entry = eIn > 0 ? eIn : (n(market.plan_entry) || n(market.sell_price));
      const sl = slIn > 0 ? slIn : n(market.plan_sl);
      const tp1 = tpIn > 0 ? tpIn : n(market.plan_tp1);

      const maxGold = (budget > 0 && entry > 0) ? (budget / entry) : 0;
      const maxLoss = budget * (riskPct / 100);
      const riskPerBaht = (entry > 0 && sl > 0) ? Math.abs(entry - sl) : 0;
      const recSize = (riskPerBaht > 0 && maxGold > 0) ? Math.min(maxGold, maxLoss / riskPerBaht) : maxGold;
      const expTp1 = (recSize > 0 && tp1 > 0 && entry > 0) ? (recSize * Math.abs(tp1 - entry)) : 0;

      document.getElementById('mmMaxGold').innerText = maxGold > 0 ? `${fmtWt(maxGold)} บาททอง` : '-';
      document.getElementById('mmMaxLoss').innerText = maxLoss > 0 ? `${fmtMoney(maxLoss, 0)} ฿` : '-';
      document.getElementById('mmRecSize').innerText = recSize > 0 ? `${fmtWt(recSize)} (${fmtMoney(recSize * entry, 0)}฿)` : '-';
      document.getElementById('mmExpTp1').innerText = expTp1 > 0 ? `+${fmtMoney(expTp1, 0)} ฿` : '-';
    }

    function renderHistory() {
      const box = document.getElementById('histList');
      const items = draft.history || [];
      const realized = n(draft.realized_pnl);
      const hs = document.getElementById('histSummary');
      hs.innerText = `กำไรสะสมที่ปิดแล้ว: ${fmtSigned(realized, 2)} บาท (${items.length} รายการ)`;
      hs.className = 'panel-sub ' + pnlCls(realized);

      if (!items.length) {
        box.innerHTML = '<div class="empty-msg">ยังไม่มีประวัติการขายปิดไม้ — กดปุ่ม "ขาย" ที่แต่ละไม้ในตารางเพื่อบันทึกผลจริง</div>';
        return;
      }
      box.innerHTML = items.map(h => `
        <div class="hist-item ${h.pnl >= 0 ? 'win' : 'loss'}">
          <div>
            <div><b>${esc(h.closed_at || '-')}</b> ${h.note ? '· ' + esc(h.note) : ''}</div>
            <div class="c-muted">ซื้อ ${fmtPrice(h.buy_price)} → ขาย ${fmtPrice(h.sell_price)} · ลงทุน ${fmtMoney(h.invested, 0)} ฿ (${fmtWt(h.weight)} บาททอง)</div>
          </div>
          <div style="text-align:right;">
            <div class="${pnlCls(h.pnl)}" style="font-weight:800;">${fmtSigned(h.pnl, 2)} ฿</div>
            <div class="${pnlCls(h.pnl)}" style="font-size:11px;">${fmtSigned(h.pnl_pct, 2)}% <a href="#" onclick="deleteHistory('${esc(h.id)}');return false;" style="color:#64748b;margin-left:6px;text-decoration:none;" title="ลบประวัตินี้">✕</a></div>
          </div>
        </div>
      `).join('');
    }

    function syncInputsFromDraft() {
      document.getElementById('inCapital').value = draft.capital ?? 0;
      document.getElementById('inNormalSpread').value = draft.normal_spread ?? 80;
      document.getElementById('inMmBudget').value = draft.mm_budget ?? 0;
      document.getElementById('inRiskPct').value = draft.risk_pct ?? 2;
    }

    function renderBackup(b, updatedAt) {
      document.getElementById('bkUpdated').innerText = updatedAt || '-';
      if (!b) return;
      document.getElementById('bkLocal').innerText = b.last_local_save || '-';
      const okTxt = b.last_remote_ok === true ? ' (OK)' : (b.last_remote_ok === false ? ' (FAIL)' : '');
      document.getElementById('bkRemote').innerText = (b.remote_configured ? (b.last_remote_backup || 'พร้อม') : 'ยังไม่ตั้ง GITHUB_TOKEN') + okTxt;
    }

    function applyServerPayload(data, forceDraft = false) {
      if (!data) return;
      if (data.market) market = data.market;
      authRequired = Boolean(data.auth_required);
      document.getElementById('authBanner').style.display = authRequired ? 'none' : 'block';
      renderBackup(data.backup, data.config?.updated_at);

      if (forceDraft || !isDirty) {
        draft = {
          capital: n(data.config?.capital),
          normal_spread: n(data.config?.normal_spread ?? 80),
          risk_pct: n(data.config?.risk_pct ?? 2),
          mm_budget: n(data.config?.mm_budget ?? 0),
          positions: (data.positions || []).map(p => ({
            id: p.id,
            buy_price: n(p.buy_price),
            invested: n(p.invested),
            buyback_plan: n(p.buyback_plan),
            note: p.note || '',
            created_at: p.created_at || '',
          })),
          realized_pnl: n(data.summary?.realized_pnl),
          history: data.history || [],
          updated_at: data.config?.updated_at || '-',
        };
        syncInputsFromDraft();
        setDirty(false);
      }
      renderAll();
    }

    async function loadPortfolio(forceDraft = false) {
      try {
        const res = await fetch('/port/api/data');
        if (!res.ok) throw new Error('HTTP ' + res.status);
        const data = await res.json();
        applyServerPayload(data, forceDraft);
      } catch (e) {
        console.error(e);
      }
    }

    function reloadFromServer() {
      loadPortfolio(true);
      showToast('โหลดข้อมูลล่าสุดจากเซิร์ฟเวอร์แล้ว');
    }

    function onConfigEdit() {
      draft.capital = Math.max(0, n(document.getElementById('inCapital').value));
      draft.normal_spread = Math.max(0, n(document.getElementById('inNormalSpread').value));
      draft.mm_budget = Math.max(0, n(document.getElementById('inMmBudget').value));
      draft.risk_pct = Math.max(0, n(document.getElementById('inRiskPct').value));
      setDirty(true);
      renderAll();
    }

    function editLot(id, field, rawVal) {
      const lot = draft.positions.find(p => p.id === id);
      if (!lot) return;
      if (field === 'note') lot.note = String(rawVal || '').slice(0, 120);
      else lot[field] = Math.max(0, n(rawVal));
      setDirty(true);
      renderAll();
    }

    function addLot() {
      const bp = n(document.getElementById('addBuy').value);
      const inv = n(document.getElementById('addInv').value);
      const plan = n(document.getElementById('addPlan').value);
      const note = (document.getElementById('addNote').value || '').trim();
      if (bp <= 0 || inv <= 0) {
        showToast('กรุณากรอกราคาซื้อและเงินลงทุนมากกว่า 0', true);
        return;
      }
      draft.positions.push({
        id: 'tmp-' + Date.now() + '-' + Math.floor(Math.random() * 1000),
        buy_price: bp,
        invested: inv,
        buyback_plan: plan,
        note: note || `ไม้ที่ ${draft.positions.length + 1}`,
        created_at: new Date().toISOString().slice(0, 10),
      });
      document.getElementById('addBuy').value = '';
      document.getElementById('addInv').value = '';
      document.getElementById('addPlan').value = '';
      document.getElementById('addNote').value = '';
      setDirty(true);
      renderAll();
      showToast('เพิ่มไม้ใหม่แล้ว — กด "บันทึกพอร์ต" เพื่อจัดเก็บถาวร');
    }

    function deleteLot(id) {
      if (!window.confirm('ต้องการลบไม้นี้ออกจากตารางใช่หรือไม่? (หากต้องการบันทึกกำไร/ขาดทุนจริง ให้กดปุ่ม "ขาย")')) return;
      draft.positions = draft.positions.filter(p => p.id !== id);
      setDirty(true);
      renderAll();
    }

    function applyPlanAll() {
      const val = n(document.getElementById('inApplyPlan').value);
      if (val <= 0) {
        showToast('กรุณากรอกราคา Buyback plan ก่อน', true);
        return;
      }
      draft.positions.forEach(p => { p.buyback_plan = val; });
      setDirty(true);
      renderAll();
      showToast(`ตั้ง Buyback plan = ${fmtPrice(val)} ให้ทุกไม้แล้ว`);
    }

    function fillLivePriceToAdd() {
      if (market.sell_price > 0) {
        document.getElementById('addBuy').value = Math.round(market.sell_price);
        const t = computeDraftTotals();
        if (t.beNormal > 0 && !document.getElementById('addPlan').value) {
          document.getElementById('addPlan').value = Math.ceil(t.beNormal / 10) * 10;
        }
        showToast('ดึงราคาขายออก HSH ปัจจุบันแล้ว');
      } else {
        showToast('ยังไม่มีราคาสดจาก HSH API', true);
      }
    }

    function useCapitalForMM() {
      draft.mm_budget = 0;
      document.getElementById('inMmBudget').value = 0;
      setDirty(true);
      renderMM();
      showToast('ตั้งงบ MM ให้ผูกกับทุน update แล้ว');
    }

    function jumpToMonitor() {
      const t = computeDraftTotals();
      const msg = t.beNormal > 0 ? `ราคาเท่าทุนหน้าแอปตอนนี้คือ ${fmtMoney(t.beNormal, 2)} ฿ (แนะนำตั้งเป้าขาย Monitor สูงกว่านี้)` : '';
      if (msg) showToast(msg);
      setTimeout(() => { window.location.href = '/monitor'; }, 600);
    }

    async function savePortfolio() {
      try {
        const res = await fetchWithAuth('/port/api/save', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            capital: draft.capital,
            normal_spread: draft.normal_spread,
            risk_pct: draft.risk_pct,
            mm_budget: draft.mm_budget,
            positions: draft.positions,
          })
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) {
          showToast(data.error || 'บันทึกไม่สำเร็จ', true);
          return;
        }
        applyServerPayload(data.portfolio, true);
        showToast('บันทึกพอร์ตเรียบร้อย (กำลัง Sync GitHub)');
      } catch (e) {
        showToast('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้', true);
      }
    }

    // ---- Close / Sell Lot Modal ----
    function openSellModal(id) {
      if (isDirty) {
        showToast('กรุณากด "บันทึกพอร์ต" ก่อนบันทึกการขายปิดไม้', true);
        return;
      }
      const lot = draft.positions.find(p => p.id === id);
      if (!lot) return;
      closingLotId = id;
      document.getElementById('sellModalPrice').value = market.buy_price > 0 ? Math.round(market.buy_price) : Math.round(lot.buyback_plan || lot.buy_price);
      document.getElementById('sellModalDate').value = new Date().toISOString().slice(0, 10);
      document.getElementById('sellModalUpdateCap').checked = true;
      updateSellPreview();
      document.getElementById('closeModal').classList.add('open');
    }

    function closeSellModal() {
      closingLotId = null;
      document.getElementById('closeModal').classList.remove('open');
    }

    function updateSellPreview() {
      const lot = draft.positions.find(p => p.id === closingLotId);
      if (!lot) return;
      const sellP = n(document.getElementById('sellModalPrice').value);
      const updCap = document.getElementById('sellModalUpdateCap').checked;
      const wt = lot.buy_price > 0 ? (lot.invested / lot.buy_price) : 0;
      const proceeds = wt * sellP;
      const pnl = proceeds - lot.invested;
      const pct = lot.invested > 0 ? (pnl / lot.invested * 100) : 0;
      const newCap = draft.capital + (updCap ? pnl : 0);
      document.getElementById('sellModalPreview').innerHTML =
        `<div>ไม้: <b>${esc(lot.note || '-')}</b> · ซื้อ ${fmtPrice(lot.buy_price)} ฿ · ลงทุน ${fmtMoney(lot.invested, 2)} ฿</div>` +
        `<div>น้ำหนัก: <b>${fmtWt(wt)}</b> บาททอง · รับเงินคืน: <b>${fmtMoney(proceeds, 2)} ฿</b></div>` +
        `<div>กำไร/ขาดทุนสุทธิ: <b class="${pnlCls(pnl)}">${fmtSigned(pnl, 2)} ฿ (${fmtSigned(pct, 2)}%)</b></div>` +
        `<div>ทุน update หลังปิดไม้: <b class="c-gold">${fmtMoney(newCap, 2)} ฿</b></div>`;
    }

    async function confirmCloseLot() {
      if (!closingLotId) return;
      const sellP = n(document.getElementById('sellModalPrice').value);
      if (sellP <= 0) {
        showToast('กรุณากรอกราคาขายจริงให้มากกว่า 0', true);
        return;
      }
      const res = await fetchWithAuth('/port/api/close', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          id: closingLotId,
          sell_price: sellP,
          closed_at: document.getElementById('sellModalDate').value,
          update_capital: document.getElementById('sellModalUpdateCap').checked,
        })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showToast(data.error || 'ปิดไม้ไม่สำเร็จ', true);
        return;
      }
      closeSellModal();
      applyServerPayload(data.portfolio, true);
      showToast('บันทึกการขายและอัปเดตพอร์ตเรียบร้อย!');
    }

    async function deleteHistory(histId) {
      if (!window.confirm('ต้องการลบรายการประวัตินี้ออกหรือไม่? (ไม่เปลี่ยนทุน update ปัจจุบัน)')) return;
      const res = await fetchWithAuth('/port/api/history/' + encodeURIComponent(histId), { method: 'DELETE' });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) { showToast(data.error || 'ลบไม่สำเร็จ', true); return; }
      applyServerPayload(data.portfolio, true);
      showToast('ลบรายการประวัติแล้ว');
    }

    async function triggerBackup() {
      showToast('กำลัง Sync พอร์ตขึ้น GitHub...');
      const res = await fetchWithAuth('/port/api/sync-backup', { method: 'POST' });
      const data = await res.json().catch(() => ({}));
      if (res.ok && data.success) showToast('Sync พอร์ตขึ้น GitHub สำเร็จ!');
      else showToast(data.error || 'Sync ไม่สำเร็จ เช็ก GITHUB_TOKEN / Admin Key', true);
      loadPortfolio(false);
    }

    async function importPortfolioFile(input) {
      const file = input.files && input.files[0];
      if (!file) return;
      input.value = '';
      try {
        const text = await file.text();
        const parsed = JSON.parse(text);
        const res = await fetchWithAuth('/port/api/import', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(parsed),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) { showToast(data.error || 'นำเข้าไฟล์ไม่สำเร็จ', true); return; }
        applyServerPayload(data.portfolio, true);
        showToast('นำเข้าข้อมูลพอร์ตเรียบร้อย!');
      } catch (e) {
        showToast('ไฟล์ JSON ไม่ถูกต้อง', true);
      }
    }

    // ---- PWA ----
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
      if (installBtn && !isStandalone) installBtn.classList.add('primary');
    });
    async function installPWA() {
      if (deferredPrompt) {
        deferredPrompt.prompt();
        await deferredPrompt.userChoice;
        deferredPrompt = null;
        return;
      }
      document.getElementById('installSteps').innerHTML =
        '<ol style="padding-left:18px;"><li>เปิดเมนูเบราว์เซอร์ (Chrome / Edge / Safari)</li><li>เลือก <b>ติดตั้งแอป (Install)</b> หรือ <b>Add to Home Screen</b></li><li>เปิดใช้งานจากหน้าจอลัดได้เลย</li></ol>';
      document.getElementById('installModal').classList.add('open');
    }

    loadPortfolio(true);
    setInterval(() => loadPortfolio(false), 5000);
  </script>
</body>
</html>
"""


# ==================== 5. Blueprint Routes (/port/...) ====================
@port_bp.route("/")
@port_bp.route("")
def index():
    return Response(PORT_HTML, mimetype="text/html")


@port_bp.route("/manifest.json")
def manifest():
    return jsonify(build_port_manifest())


@port_bp.route("/sw.js")
def service_worker():
    resp = Response(build_sw_js("thgold-port-v1"), mimetype="application/javascript")
    resp.headers["Service-Worker-Allowed"] = "/port"
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    return resp


@port_bp.route("/api/data")
def get_data():
    market = _get_market_snapshot()
    with state_lock:
        view = compute_portfolio_view(port_state, market)
    return jsonify(view)


@port_bp.route("/api/save", methods=["POST"])
def save_data():
    if not _is_authorized():
        return jsonify({"error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({"error": "Invalid JSON payload"}), 400

    with state_lock:
        merged = dict(port_state)
        for key in ("capital", "normal_spread", "risk_pct", "mm_budget"):
            if key in payload:
                merged[key] = payload[key]
        if "positions" in payload and isinstance(payload["positions"], list):
            merged["positions"] = payload["positions"]
        merged["updated_at"] = _now_str()
        cleaned = _sanitize_portfolio_dict(merged)
        port_state.clear()
        port_state.update(cleaned)
        _save_local_locked()
        market = _get_market_snapshot()
        view = compute_portfolio_view(port_state, market)

    if backup_is_configured():
        threading.Thread(target=backup_portfolio_remote, kwargs={"force": True}, daemon=True).start()

    return jsonify({"status": "OK", "portfolio": view})


@port_bp.route("/api/close", methods=["POST"])
def close_position():
    if not _is_authorized():
        return jsonify({"error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({"error": "Invalid JSON payload"}), 400

    lot_id = str(payload.get("id") or "").strip()
    sell_price = _safe_pos_float(payload.get("sell_price"), 0.0, 10_000_000.0)
    closed_at = str(payload.get("closed_at") or "").strip()[:20] or _today_str()
    update_capital = bool(payload.get("update_capital", True))

    if not lot_id or sell_price <= 0:
        return jsonify({"error": "กรุณาระบุรายการและราคาขายจริงให้ถูกต้อง"}), 400

    with state_lock:
        target = None
        remaining = []
        for p in port_state.get("positions", []):
            if target is None and p.get("id") == lot_id:
                target = p
            else:
                remaining.append(p)

        if target is None:
            return jsonify({"error": "ไม่พบไม้ที่ต้องการปิด"}), 404

        bp = float(target.get("buy_price", 0.0))
        inv = float(target.get("invested", 0.0))
        if bp <= 0 or inv <= 0:
            return jsonify({"error": "ข้อมูลราคาซื้อหรือเงินลงทุนของไม้นี้ไม่สมบูรณ์"}), 400

        weight = inv / bp
        pnl = (weight * sell_price) - inv
        pnl_pct = (pnl / inv) * 100.0

        hist_item = {
            "id": uuid.uuid4().hex[:10],
            "buy_price": round(bp, 2),
            "invested": round(inv, 2),
            "weight": round(weight, 6),
            "sell_price": round(sell_price, 2),
            "pnl": round(pnl, 2),
            "pnl_pct": round(pnl_pct, 4),
            "note": target.get("note", ""),
            "created_at": target.get("created_at", ""),
            "closed_at": closed_at,
            "capital_updated": update_capital,
        }

        port_state["positions"] = remaining
        port_state["history"] = ([hist_item] + list(port_state.get("history", [])))[:MAX_HISTORY]
        port_state["realized_pnl"] = round(float(port_state.get("realized_pnl", 0.0)) + pnl, 2)
        if update_capital:
            port_state["capital"] = round(max(0.0, float(port_state.get("capital", 0.0)) + pnl), 2)

        _save_local_locked()
        market = _get_market_snapshot()
        view = compute_portfolio_view(port_state, market)

    if backup_is_configured():
        threading.Thread(target=backup_portfolio_remote, kwargs={"force": True}, daemon=True).start()

    return jsonify({"status": "OK", "closed": hist_item, "portfolio": view})


@port_bp.route("/api/history/<hist_id>", methods=["DELETE"])
def delete_history(hist_id):
    if not _is_authorized():
        return jsonify({"error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401

    with state_lock:
        old_hist = list(port_state.get("history", []))
        new_hist = [h for h in old_hist if h.get("id") != hist_id]
        if len(new_hist) == len(old_hist):
            return jsonify({"error": "ไม่พบรายการประวัติ"}), 404
        port_state["history"] = new_hist
        port_state["realized_pnl"] = round(sum(float(h.get("pnl", 0.0)) for h in new_hist), 2)
        _save_local_locked()
        market = _get_market_snapshot()
        view = compute_portfolio_view(port_state, market)

    if backup_is_configured():
        threading.Thread(target=backup_portfolio_remote, kwargs={"force": True}, daemon=True).start()

    return jsonify({"status": "OK", "portfolio": view})


@port_bp.route("/api/export")
def export_data():
    with state_lock:
        raw = json.dumps(port_state, ensure_ascii=False, indent=2)
    resp = Response(raw, mimetype="application/json")
    resp.headers["Content-Disposition"] = 'attachment; filename="portfolio_data_backup.json"'
    return resp


@port_bp.route("/api/import", methods=["POST"])
def import_data():
    if not _is_authorized():
        return jsonify({"error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({"error": "Invalid JSON payload"}), 400

    with state_lock:
        cleaned = _sanitize_portfolio_dict(payload)
        port_state.clear()
        port_state.update(cleaned)
        _save_local_locked()
        market = _get_market_snapshot()
        view = compute_portfolio_view(port_state, market)

    if backup_is_configured():
        threading.Thread(target=backup_portfolio_remote, kwargs={"force": True}, daemon=True).start()

    return jsonify({"status": "OK", "portfolio": view})


@port_bp.route("/api/sync-backup", methods=["POST"])
def sync_backup():
    if not _is_authorized():
        return jsonify({"success": False, "error": "กรุณาระบุ Admin Key ให้ถูกต้อง (X-Admin-Key)"}), 401
    if not backup_is_configured():
        return jsonify({"success": False, "error": "ยังไม่ได้ตั้งค่า GITHUB_TOKEN บน Render"}), 400
    ok = backup_portfolio_remote(force=True)
    return jsonify({"success": ok})
