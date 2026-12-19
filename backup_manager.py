import os
import time
import base64
import requests

GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPO = os.environ.get("GITHUB_REPO", "Attasit2348/goldnow-bot")
BACKUP_BRANCH = os.environ.get("BACKUP_BRANCH", "backup-data")

_last_backup_time = 0

def _headers():
    return {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28"
    }

def _ensure_branch():
    ref_url = f"https://api.github.com/repos/{GITHUB_REPO}/git/ref/heads/{BACKUP_BRANCH}"
    r = requests.get(ref_url, headers=_headers(), timeout=10)
    if r.status_code == 200:
        return True

    for base in ["main", "master"]:
        base_r = requests.get(
            f"https://api.github.com/repos/{GITHUB_REPO}/git/ref/heads/{base}",
            headers=_headers(),
            timeout=10
        )
        if base_r.status_code == 200:
            sha = base_r.json()["object"]["sha"]
            create_r = requests.post(
                f"https://api.github.com/repos/{GITHUB_REPO}/git/refs",
                headers=_headers(),
                json={"ref": f"refs/heads/{BACKUP_BRANCH}", "sha": sha},
                timeout=10
            )
            return create_r.status_code in (200, 201)
    return False

def restore_file(local_path):
    """ดึงไฟล์ Backup จาก GitHub กลับมาคืนค่าตอนเปิดเซิร์ฟเวอร์"""
    if not GITHUB_TOKEN or not GITHUB_REPO:
        print("[Backup] Skip restore: missing GITHUB_TOKEN or GITHUB_REPO")
        return False

    remote_name = os.path.basename(local_path)
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{remote_name}?ref={BACKUP_BRANCH}"
    try:
        r = requests.get(url, headers=_headers(), timeout=15)
        if r.status_code == 200:
            content_b64 = r.json().get("content", "")
            raw_bytes = base64.b64decode(content_b64)
            os.makedirs(os.path.dirname(os.path.abspath(local_path)), exist_ok=True)
            with open(local_path, "wb") as f:
                f.write(raw_bytes)
            print(f"[Backup] Restored {remote_name} ({len(raw_bytes)} bytes) from GitHub")
            return True
        print(f"[Backup] No backup found on GitHub yet ({r.status_code})")
    except Exception as e:
        print(f"[Backup] Restore error: {e}")
    return False

def backup_file(local_path, interval_minutes=30, force=False):
    """อัปโหลดไฟล์ขึ้น GitHub อัตโนมัติตามรอบเวลา"""
    global _last_backup_time
    if not GITHUB_TOKEN or not GITHUB_REPO or not os.path.exists(local_path):
        return False

    now = time.time()
    if not force and (now - _last_backup_time < interval_minutes * 60):
        return False

    if not _ensure_branch():
        return False

    remote_name = os.path.basename(local_path)
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{remote_name}"
    try:
        sha = None
        get_r = requests.get(f"{url}?ref={BACKUP_BRANCH}", headers=_headers(), timeout=10)
        if get_r.status_code == 200:
            sha = get_r.json().get("sha")

        with open(local_path, "rb") as f:
            encoded = base64.b64encode(f.read()).decode("utf-8")

        payload = {
            "message": f"Auto backup {remote_name}",
            "content": encoded,
            "branch": BACKUP_BRANCH
        }
        if sha:
            payload["sha"] = sha

        put_r = requests.put(url, headers=_headers(), json=payload, timeout=15)
        if put_r.status_code in (200, 201):
            _last_backup_time = now
            print(f"[Backup] Saved {remote_name} to GitHub ({BACKUP_BRANCH})")
            return True
        print(f"[Backup] GitHub rejected upload ({put_r.status_code}): {put_r.text}")
    except Exception as e:
        print(f"[Backup] Upload error: {e}")
    return False