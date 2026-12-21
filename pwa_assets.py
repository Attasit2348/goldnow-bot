import struct
import zlib
import numpy as np

# Cache generated PNG icons in memory so startup stays fast and no external files are required
_ICON_CACHE = {}


def _encode_png_rgba(rgba: np.ndarray) -> bytes:
    """Encode (H, W, 4) uint8 numpy array into a valid PNG byte stream (pure Python + zlib)."""
    h, w, c = rgba.shape
    assert c == 4
    raw = np.concatenate(
        [np.zeros((h, 1), dtype=np.uint8), rgba.reshape(h, w * 4)], axis=1
    ).tobytes()

    def chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)
    idat = zlib.compress(raw, level=9)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", idat) + chunk(b"IEND", b"")


def _smoothstep(edge0: float, edge1: float, x: np.ndarray) -> np.ndarray:
    t = np.clip((x - edge0) / (edge1 - edge0), 0.0, 1.0)
    return t * t * (3.0 - 2.0 * t)


def _blend(dst: np.ndarray, color_rgb: tuple, alpha: np.ndarray):
    a = np.clip(alpha, 0.0, 1.0)[..., None]
    col = np.array(color_rgb, dtype=np.float32).reshape(1, 1, 3)
    dst[..., :3] = dst[..., :3] * (1.0 - a) + col * a
    dst[..., 3] = np.clip(dst[..., 3] + a[..., 0] * (1.0 - dst[..., 3]), 0.0, 1.0)


def _rounded_box_sdf(x: np.ndarray, y: np.ndarray, cx: float, cy: float, hw: float, hh: float, r: float) -> np.ndarray:
    dx = np.abs(x - cx) - (hw - r)
    dy = np.abs(y - cy) - (hh - r)
    outside = np.hypot(np.maximum(dx, 0.0), np.maximum(dy, 0.0))
    inside = np.minimum(np.maximum(dx, dy), 0.0)
    return outside + inside - r


def _segment_dist(x: np.ndarray, y: np.ndarray, x1: float, y1: float, x2: float, y2: float) -> np.ndarray:
    vx, vy = x2 - x1, y2 - y1
    len2 = vx * vx + vy * vy
    t = np.clip(((x - x1) * vx + (y - y1) * vy) / len2, 0.0, 1.0)
    px = x1 + t * vx
    py = y1 + t * vy
    return np.hypot(x - px, y - py)


def _generate_gold_icon(size: int, maskable: bool = False, rounded: bool = True) -> bytes:
    """Render a crisp dark-navy + luminous-gold bar/chart icon for Windows & Android PWA."""
    yy, xx = np.mgrid[0:size, 0:size].astype(np.float32)
    nx = (xx + 0.5) / size
    ny = (yy + 0.5) / size
    px = 1.0 / size

    canvas = np.zeros((size, size, 4), dtype=np.float32)

    # Background navy (#0f172a -> subtle radial glow)
    if maskable or not rounded:
        bg_mask = np.ones((size, size), dtype=np.float32)
    else:
        sd_bg = _rounded_box_sdf(nx, ny, 0.5, 0.5, 0.485, 0.485, 0.19)
        bg_mask = 1.0 - _smoothstep(-px, px, sd_bg)

    canvas[..., 0] = 15.0 / 255.0
    canvas[..., 1] = 23.0 / 255.0
    canvas[..., 2] = 42.0 / 255.0
    canvas[..., 3] = bg_mask

    # Subtle radial glow behind emblem
    dist_c = np.hypot(nx - 0.5, ny - 0.48)
    glow = np.exp(-(dist_c / 0.34) ** 2) * 0.22 * bg_mask
    _blend(canvas, (250 / 255.0, 204 / 255.0, 21 / 255.0), glow)

    # Inner subtle ring border (safe for both rounded and maskable)
    scale = 0.72 if maskable else 0.90
    def sx(v): return 0.5 + (v - 0.5) * scale
    def sy(v): return 0.5 + (v - 0.5) * scale

    ring_r = 0.39 * scale
    ring_w = 0.022 * scale
    ring_d = np.abs(np.hypot(nx - 0.5, ny - 0.5) - ring_r) - ring_w
    ring_a = (1.0 - _smoothstep(-px, px, ring_d)) * 0.92 * bg_mask
    _blend(canvas, (250 / 255.0, 204 / 255.0, 21 / 255.0), ring_a)

    # Subtle dark inner plate inside ring
    plate_d = np.hypot(nx - 0.5, ny - 0.5) - (ring_r - ring_w * 0.9)
    plate_a = (1.0 - _smoothstep(-px, px, plate_d)) * 0.55 * bg_mask
    _blend(canvas, (15 / 255.0, 23 / 255.0, 42.0 / 255.0), plate_a)

    # Stylized gold bar (trapezoid base at bottom)
    bar_cy = sy(0.68)
    bar_hh = 0.072 * scale
    t_row = np.clip((ny - (bar_cy - bar_hh)) / (2.0 * bar_hh), 0.0, 1.0)
    half_w = (0.195 + 0.045 * t_row) * scale
    in_y = np.abs(ny - bar_cy) - bar_hh
    in_x = np.abs(nx - 0.5) - half_w
    bar_sd = np.maximum(in_x, in_y)
    bar_a = (1.0 - _smoothstep(-px * 1.2, px * 1.2, bar_sd)) * bg_mask
    # Gold vertical gradient across bar
    _blend(canvas, (251 / 255.0, 191 / 255.0, 36 / 255.0), bar_a)
    top_hi = (1.0 - _smoothstep(0.0, 0.45, t_row)) * bar_a * 0.55
    _blend(canvas, (254 / 255.0, 240 / 255.0, 138 / 255.0), top_hi)
    bot_sh = _smoothstep(0.55, 1.0, t_row) * bar_a * 0.40
    _blend(canvas, (180 / 255.0, 83 / 255.0, 9 / 255.0), bot_sh)

    # Rising bullish trend line above bar (cyan-emerald accent matching app theme)
    pts = [
        (sx(0.28), sy(0.53)),
        (sx(0.41), sy(0.43)),
        (sx(0.51), sy(0.49)),
        (sx(0.69), sy(0.30)),
    ]
    line_d = np.full((size, size), 999.0, dtype=np.float32)
    for (x1, y1), (x2, y2) in zip(pts, pts[1:]):
        line_d = np.minimum(line_d, _segment_dist(nx, ny, x1, y1, x2, y2))
    # Arrowhead at last point
    ax, ay = pts[-1]
    line_d = np.minimum(line_d, _segment_dist(nx, ny, ax, ay, ax - 0.085 * scale, ay + 0.015 * scale))
    line_d = np.minimum(line_d, _segment_dist(nx, ny, ax, ay, ax - 0.015 * scale, ay + 0.085 * scale))

    line_a = (1.0 - _smoothstep(0.017 * scale - px, 0.024 * scale + px, line_d)) * bg_mask
    _blend(canvas, (56 / 255.0, 189 / 255.0, 248 / 255.0), line_a * 0.45)
    core_a = (1.0 - _smoothstep(0.012 * scale - px, 0.017 * scale + px, line_d)) * bg_mask
    _blend(canvas, (74 / 255.0, 222 / 255.0, 128 / 255.0), core_a)

    # Keep RGB straight (non-premultiplied) for clean PNG transparency
    out_alpha = np.clip(canvas[..., 3], 0.0, 1.0)
    rgb = np.clip(canvas[..., :3], 0.0, 1.0)
    rgba = np.empty((size, size, 4), dtype=np.uint8)
    rgba[..., :3] = (rgb * 255.0 + 0.5).astype(np.uint8)
    rgba[..., 3] = (out_alpha * 255.0 + 0.5).astype(np.uint8)
    return _encode_png_rgba(rgba)


def get_icon_png(name: str) -> bytes:
    """Return cached PNG bytes for known icon names."""
    if name in _ICON_CACHE:
        return _ICON_CACHE[name]

    if name == "favicon.png":
        data = _generate_gold_icon(64, maskable=False, rounded=True)
    elif name == "apple-touch-icon.png":
        data = _generate_gold_icon(180, maskable=False, rounded=False)
    elif name == "icon-192.png":
        data = _generate_gold_icon(192, maskable=False, rounded=True)
    elif name == "icon-512.png":
        data = _generate_gold_icon(512, maskable=False, rounded=True)
    elif name == "icon-maskable-512.png":
        data = _generate_gold_icon(512, maskable=True, rounded=False)
    else:
        return b""

    _ICON_CACHE[name] = data
    return data


def build_root_manifest() -> dict:
    return {
        "id": "/",
        "name": "Thai Gold 96.5% Analyst",
        "short_name": "TH Gold 96.5",
        "description": "วิเคราะห์ราคาทองคำแท่ง 96.5% ฮั่วเซ่งเฮง (MTF 1H/4H/1D) พร้อมระบบแจ้งเตือน GOLD96.5 Monitor",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "display_override": ["standalone", "minimal-ui"],
        "orientation": "any",
        "background_color": "#0f172a",
        "theme_color": "#0f172a",
        "lang": "th",
        "categories": ["finance", "utilities"],
        "icons": [
            {"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
        "shortcuts": [
            {
                "name": "Port Check Dashboard",
                "short_name": "Port Check",
                "url": "/port",
                "icons": [{"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png"}],
            },
            {
                "name": "GOLD96.5 Monitor",
                "short_name": "Monitor",
                "url": "/monitor",
                "icons": [{"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png"}],
            },
            {
                "name": "กราฟ 1H",
                "short_name": "1H",
                "url": "/?tf=1h",
                "icons": [{"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png"}],
            },
            {
                "name": "กราฟ 4H",
                "short_name": "4H",
                "url": "/?tf=4h",
                "icons": [{"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png"}],
            },
            {
                "name": "กราฟ 1D",
                "short_name": "1D",
                "url": "/?tf=1d",
                "icons": [{"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png"}],
            },
        ],
    }


def build_port_manifest() -> dict:
    return {
        "id": "/port",
        "name": "GOLD96.5 Port Check",
        "short_name": "Port Check",
        "description": "ตรวจสอบและอัปเดตพอร์ตทองคำแท่ง 96.5% แบบ Real-time พร้อมคำนวณเท่าทุนและ Money Management",
        "start_url": "/port",
        "scope": "/port",
        "display": "standalone",
        "display_override": ["standalone", "minimal-ui"],
        "orientation": "any",
        "background_color": "#0f172a",
        "theme_color": "#0f172a",
        "lang": "th",
        "categories": ["finance", "utilities"],
        "icons": [
            {"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
    }


def build_monitor_manifest() -> dict:
    return {
        "id": "/monitor",
        "name": "GOLD96.5 Monitor",
        "short_name": "GOLD96.5",
        "description": "เฝ้าราคาเป้าหมายซื้อ/เฝ้าระวัง/ขาย ทองคำแท่ง 96.5% พร้อมเสียงเตือนและ Telegram",
        "start_url": "/monitor",
        "scope": "/monitor",
        "display": "standalone",
        "display_override": ["standalone", "minimal-ui"],
        "orientation": "any",
        "background_color": "#0f172a",
        "theme_color": "#0f172a",
        "lang": "th",
        "categories": ["finance", "utilities"],
        "icons": [
            {"src": "/icons/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/icons/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
    }


OFFLINE_HTML = """<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta name="theme-color" content="#0f172a">
  <title>ออฟไลน์ — TH Gold 96.5</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background: #0f172a; color: #f8fafc; min-height: 100vh; display: flex; align-items: center; justify-content: center; padding: 20px; }
    .box { max-width: 380px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 16px; padding: 24px; text-align: center; }
    h1 { font-size: 20px; color: #facc15; margin-bottom: 10px; }
    p { font-size: 14px; color: #94a3b8; line-height: 1.5; margin-bottom: 18px; }
    button { background: #0284c7; color: #fff; border: none; border-radius: 10px; padding: 12px 20px; font-size: 15px; font-weight: 700; cursor: pointer; width: 100%; }
  </style>
</head>
<body>
  <div class="box">
    <h1>📡 ไม่มีการเชื่อมต่ออินเทอร์เน็ต</h1>
    <p>ไม่สามารถดึงข้อมูลราคาทองคำฮั่วเซ่งเฮงล่าสุดได้ในขณะนี้ กรุณาตรวจสอบสัญญาณแล้วลองใหม่อีกครั้ง</p>
    <button onclick="location.reload()">ลองเชื่อมต่อใหม่</button>
  </div>
</body>
</html>
"""


def build_sw_js(cache_name: str = "thgold-pwa-v3") -> str:
    return f"""const CACHE_NAME = '{cache_name}';
const PRECACHE_URLS = [
  '/offline',
  '/manifest.json',
  '/icons/icon-192.png',
  '/icons/icon-512.png',
  '/icons/icon-maskable-512.png'
];

self.addEventListener('install', (event) => {{
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then((cache) => cache.addAll(PRECACHE_URLS).catch(() => {{}}))
      .then(() => self.skipWaiting())
  );
}});

self.addEventListener('activate', (event) => {{
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
}});

self.addEventListener('fetch', (event) => {{
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  // ห้ามแคช API หรือ Health Check เพื่อให้ได้ราคาจริงเสมอ
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/monitor/api/') || url.pathname.startsWith('/port/api/') || url.pathname === '/healthz') {{
    return;
  }}

  // ไอคอนใช้ Cache-First เพื่อความเร็ว
  if (url.pathname.startsWith('/icons/')) {{
    event.respondWith(
      caches.match(req).then((cached) => cached || fetch(req).then((res) => {{
        if (res && res.ok) {{
          const copy = res.clone();
          caches.open(CACHE_NAME).then((c) => c.put(req, copy));
        }}
        return res;
      }}))
    );
    return;
  }}

  // หน้า HTML ใช้ Network-First และ fallback ไปหน้า /offline
  if (req.mode === 'navigate') {{
    event.respondWith(
      fetch(req).catch(() => caches.match('/offline'))
    );
    return;
  }}
}});
"""
