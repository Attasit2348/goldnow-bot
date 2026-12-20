import os
import time
import base64
import threading
import requests

GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()
GITHUB_REPO = os.environ.get("GITHUB_REPO", "Attasit2348/goldnow-bot").strip()
BACKUP_BRANCH = os.environ.get("BACKUP_BRANCH", "backup-data").strip() or "backup-data"
BACKUP_PREFIX = os.environ.get("BACKUP_PREFIX", "").strip().strip("/")
API_TIMEOUT = int(os.environ.get("GITHUB_API_TIMEOUT", "15"))
UPLOAD_TIMEOUT = int(os.environ.get("GITHUB_UPLOAD_TIMEOUT", "45"))
DOWNLOAD_TIMEOUT = int(os.environ.get("GITHUB_DOWNLOAD_TIMEOUT", "45"))

_state_lock = threading.Lock()
_file_locks = {}
_last_backup_times = {}
_session = requests.Session()


def _log(msg: str):
    print(f"[Backup] {msg}", flush=True)


def _get_file_lock(remote_path: str) -> threading.Lock:
    with _state_lock:
        lock = _file_locks.get(remote_path)
        if lock is None:
            lock = threading.Lock()
            _file_locks[remote_path] = lock
        return lock


def _remote_path(name: str) -> str:
    base = os.path.basename(name)
    return f"{BACKUP_PREFIX}/{base}" if BACKUP_PREFIX else base


def _headers(accept: str = "application/vnd.github+json") -> dict:
    return {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": accept,
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "goldnow-bot-backup/2.0",
    }


def is_configured() -> bool:
    return bool(GITHUB_TOKEN and GITHUB_REPO and "/" in GITHUB_REPO)


def _ensure_branch() -> bool:
    if not is_configured():
        return False

    ref_url = f"https://api.github.com/repos/{GITHUB_REPO}/git/ref/heads/{BACKUP_BRANCH}"
    try:
        r = _session.get(ref_url, headers=_headers(), timeout=API_TIMEOUT)
        if r.status_code == 200:
            return True
        if r.status_code not in (404, 409):
            _log(f"Branch check failed (HTTP {r.status_code})")
            return False

        for base in ("main", "master"):
            base_r = _session.get(
                f"https://api.github.com/repos/{GITHUB_REPO}/git/ref/heads/{base}",
                headers=_headers(),
                timeout=API_TIMEOUT,
            )
            if base_r.status_code == 200:
                sha = base_r.json().get("object", {}).get("sha")
                if not sha:
                    continue
                create_r = _session.post(
                    f"https://api.github.com/repos/{GITHUB_REPO}/git/refs",
                    headers=_headers(),
                    json={"ref": f"refs/heads/{BACKUP_BRANCH}", "sha": sha},
                    timeout=API_TIMEOUT,
                )
                if create_r.status_code in (200, 201):
                    return True
                if create_r.status_code == 422:
                    # อีก thread อาจสร้างสาขาไปแล้ว
                    recheck = _session.get(ref_url, headers=_headers(), timeout=API_TIMEOUT)
                    if recheck.status_code == 200:
                        return True
                _log(f"Branch create failed (HTTP {create_r.status_code})")
                return False
    except Exception as e:
        _log(f"Branch ensure error ({type(e).__name__})")
    return False


def _atomic_write_bytes(local_path: str, raw_bytes: bytes):
    abs_path = os.path.abspath(local_path)
    parent = os.path.dirname(abs_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp_path = f"{abs_path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(tmp_path, "wb") as f:
            f.write(raw_bytes)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp_path, abs_path)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def restore_file(local_path: str, validator=None, remote_name: str = None) -> bool:
    """ดึงไฟล์ Backup จาก GitHub ด้วย raw mode (รองรับไฟล์ใหญ่เกิน 1 MB ได้ถึง 100 MB)

    ป้องกันการเขียนทับไฟล์โลคัลด้วยข้อมูลว่างหรือไฟล์เสียผ่าน validator และ atomic write
    """
    if not is_configured():
        _log("Skip restore: missing GITHUB_TOKEN or GITHUB_REPO")
        return False

    rpath = _remote_path(remote_name or local_path)
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{rpath}?ref={BACKUP_BRANCH}"

    for attempt in range(2):
        try:
            # ใช้ raw media type เพื่อเลี่ยงข้อจำกัด content ว่างเมื่อไฟล์เกิน 1 MB ใน JSON mode
            r = _session.get(
                url,
                headers=_headers(accept="application/vnd.github.raw+json"),
                timeout=DOWNLOAD_TIMEOUT,
            )
            if r.status_code == 404:
                _log(f"No backup found on GitHub for {rpath} (HTTP 404)")
                return False

            if r.status_code in (500, 502, 503, 504) and attempt == 0:
                time.sleep(1.5)
                continue

            if r.status_code != 200:
                _log(f"Restore rejected for {rpath} (HTTP {r.status_code})")
                return False

            raw_bytes = r.content or b""
            # เผื่อกรณี GitHub API/Proxy คืน JSON wrapper แทน raw bytes
            ctype = (r.headers.get("Content-Type") or "").lower()
            if "application/vnd.github" in ctype or (
                raw_bytes.startswith(b'{"name":') and b'"encoding":' in raw_bytes[:1024]
            ):
                try:
                    meta = r.json()
                    enc = meta.get("encoding")
                    content_b64 = meta.get("content", "")
                    if enc == "base64" and content_b64:
                        raw_bytes = base64.b64decode(content_b64)
                    elif meta.get("sha"):
                        # Fallback ดึงผ่าน Git Blobs API ในโหมด raw
                        blob_url = f"https://api.github.com/repos/{GITHUB_REPO}/git/blobs/{meta['sha']}"
                        br = _session.get(
                            blob_url,
                            headers=_headers(accept="application/vnd.github.raw+json"),
                            timeout=DOWNLOAD_TIMEOUT,
                        )
                        if br.status_code == 200 and br.content:
                            raw_bytes = br.content
                        else:
                            _log(f"Blob fallback failed for {rpath} (HTTP {br.status_code})")
                            return False
                    else:
                        _log(f"Empty metadata content for {rpath}")
                        return False
                except Exception as e:
                    _log(f"Metadata decode error for {rpath} ({type(e).__name__})")
                    return False

            if not raw_bytes:
                _log(f"Skip writing empty backup for {rpath}")
                return False

            if validator is not None:
                try:
                    if not validator(raw_bytes):
                        _log(f"Validation failed for restored {rpath}; keeping local file")
                        return False
                except Exception as e:
                    _log(f"Validator error for {rpath} ({type(e).__name__})")
                    return False

            _atomic_write_bytes(local_path, raw_bytes)
            _log(f"Restored {rpath} ({len(raw_bytes):,} bytes) from {BACKUP_BRANCH}")
            return True
        except Exception as e:
            _log(f"Restore error for {rpath} ({type(e).__name__})")
            if attempt == 0:
                time.sleep(1.5)
                continue
    return False


def _get_remote_sha(rpath: str):
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{rpath}?ref={BACKUP_BRANCH}"
    r = _session.get(url, headers=_headers(), timeout=API_TIMEOUT)
    if r.status_code == 200:
        return r.json().get("sha"), True
    if r.status_code == 404:
        return None, True
    return None, False


def backup_bytes(
    remote_name: str,
    raw_bytes: bytes,
    interval_minutes: float = 30,
    force: bool = False,
    commit_message: str = None,
) -> bool:
    """อัปโหลด raw bytes ขึ้น GitHub พร้อมตัวจับเวลาแยกตามชื่อไฟล์ และ retry เมื่อชน 409/5xx"""
    if not is_configured() or not raw_bytes:
        return False

    rpath = _remote_path(remote_name)
    lock = _get_file_lock(rpath)
    acquired = lock.acquire(blocking=force, timeout=20 if force else -1)
    if not acquired:
        return False

    try:
        now = time.time()
        with _state_lock:
            last_ts = _last_backup_times.get(rpath, 0.0)
        if not force and (now - last_ts < interval_minutes * 60.0):
            return False

        if not _ensure_branch():
            return False

        url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{rpath}"
        encoded = base64.b64encode(raw_bytes).decode("ascii")
        message = commit_message or f"Auto backup {os.path.basename(rpath)}"

        for attempt in range(2):
            try:
                sha, ok_meta = _get_remote_sha(rpath)
                if not ok_meta:
                    _log(f"SHA lookup failed for {rpath}")
                    if attempt == 0:
                        time.sleep(1.5)
                        continue
                    return False

                payload = {
                    "message": message,
                    "content": encoded,
                    "branch": BACKUP_BRANCH,
                }
                if sha:
                    payload["sha"] = sha

                put_r = _session.put(url, headers=_headers(), json=payload, timeout=UPLOAD_TIMEOUT)
                if put_r.status_code in (200, 201):
                    with _state_lock:
                        _last_backup_times[rpath] = time.time()
                    _log(f"Saved {rpath} ({len(raw_bytes):,} bytes) to {BACKUP_BRANCH}")
                    return True

                if put_r.status_code in (409, 500, 502, 503, 504) and attempt == 0:
                    _log(f"Retrying upload for {rpath} after HTTP {put_r.status_code}")
                    time.sleep(1.5)
                    continue

                _log(f"Upload rejected for {rpath} (HTTP {put_r.status_code})")
                return False
            except Exception as e:
                _log(f"Upload error for {rpath} ({type(e).__name__})")
                if attempt == 0:
                    time.sleep(1.5)
                    continue
        return False
    finally:
        lock.release()


def backup_file(
    local_path: str,
    interval_minutes: float = 30,
    force: bool = False,
    remote_name: str = None,
    sanitizer=None,
) -> bool:
    """อัปโหลดไฟล์โลคัลขึ้น GitHub โดยเลือกส่งผ่าน sanitizer เพื่อกันข้อมูลลับหลุดได้"""
    if not is_configured() or not os.path.exists(local_path):
        return False
    try:
        with open(local_path, "rb") as f:
            raw_bytes = f.read()
        if not raw_bytes:
            return False
        if sanitizer is not None:
            raw_bytes = sanitizer(raw_bytes)
            if not raw_bytes:
                return False
        return backup_bytes(
            remote_name or os.path.basename(local_path),
            raw_bytes,
            interval_minutes=interval_minutes,
            force=force,
        )
    except Exception as e:
        _log(f"Read error for {os.path.basename(local_path)} ({type(e).__name__})")
        return False


def get_last_backup_epoch(remote_name: str) -> float:
    rpath = _remote_path(remote_name)
    with _state_lock:
        return _last_backup_times.get(rpath, 0.0)
