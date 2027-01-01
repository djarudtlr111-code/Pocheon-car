# -*- coding: utf-8 -*-
import base64
import gzip
import hashlib
import json
import html
import math
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, urlencode, urlparse

import check

BASE_DIR = Path(__file__).resolve().parent
BOT_SCRIPT = BASE_DIR / "music_bot.py"
RSI_SCRIPT = BASE_DIR / "rsi_loop.py"
TOKEN_FILE = BASE_DIR / "token.txt"
WEBHOOK_FILE = BASE_DIR / "rsi_webhook.txt"
BLOG_WEBHOOK_FILE = BASE_DIR / "blog_webhook.txt"
AGENT_WEBHOOK_FILE = BASE_DIR / "agent_webhook.txt"  # v29: 시스템 알림 전용 #에이전트 방 웹훅
PIN_FILE = BASE_DIR / "pin.txt"
LOG_FILE = BASE_DIR / "bot.log"
RSI_LOG_FILE = BASE_DIR / "rsi.log"
RSI_LATEST_FILE = BASE_DIR / "rsi_latest.json"
RELOAD_FILE = BASE_DIR / "rsi_reload.flag"
CF_BIN = BASE_DIR / "cloudflared"
CF_LOG = BASE_DIR / "cf.log"
CF_TOKEN_FILE = BASE_DIR / "cf_token.txt"
CF_LAST_FILE = BASE_DIR / "cf_last_url.txt"
CF_PID_FILE = BASE_DIR / "cf.pid"
CF_REPORTED_FILE = BASE_DIR / "cf_reported_url.txt"   # v46: 마지막으로 Google Form 에 보고한 터널 주소
NEXON_KEY_FILE = BASE_DIR / "nexon_api_key.txt"
STATE_FILE = BASE_DIR / "panel_state.json"
BLOG_STATE_FILE = BASE_DIR / "blog_state.json"
CIRCUIT_BREAKER_FILE = BASE_DIR / "circuit_breaker.json"   # v45: rsi_loop 이 쓰는 차단기 상태
PORT = int(os.environ.get("SEONSIM_PORT", "8090"))
# v45: 자식 프로세스 이름 ↔ PID 락 파일 이름
PROC_LOCK_NAMES = {"bot": "music_bot", "rsi": "rsi_loop"}

# ---- v34: 📞 문의 메모·사진 (기기 로컬 전용 — 공개 저장소에 절대 올리지 않는다)
INQ_FILE = BASE_DIR / "inquiries.json"
INQ_PHOTO_DIR = BASE_DIR / "inquiry_photos"
INQ_MAX_PHOTOS = 10
INQ_MAX_MEMO = 2000
INQ_MAX_PHOTO_BYTES = 6 * 1024 * 1024
INQ_MAX_BODY_BYTES = 48 * 1024 * 1024
INQ_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,40}$")
INQ_MIME_EXT = {"jpeg": "jpg", "jpg": "jpg", "png": "png", "webp": "webp"}
INQ_EXT_TYPE = {"jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp"}
_inq_lock = threading.Lock()

# ---- GitHub 자동 업데이트 (phone-panel/ 폴더의 version.json 을 60초마다 확인)
UPDATE_BASE_URL = os.environ.get(
    "SEONSIM_UPDATE_URL",
    "https://raw.githubusercontent.com/djarudtlr111-code/Pocheon-car/main/phone-panel",
).rstrip("/")
try:
    UPDATE_CHECK_SECONDS = max(5, int(os.environ.get("SEONSIM_UPDATE_SECONDS", "60") or 60))
except ValueError:
    UPDATE_CHECK_SECONDS = 60
UPDATE_ALLOWED_FILES = ("check.py", "rsi_loop.py", "bot_panel.py", "music_bot.py")
UPDATE_DEFAULT_FILES = ["check.py", "rsi_loop.py", "bot_panel.py", "music_bot.py"]
LOCAL_VERSION_FILE = BASE_DIR / "local_version.txt"
DEFAULT_LOCAL_VERSION = 34
_update_lock = threading.Lock()

# ---- v47: 업데이트 자동 롤백 + 문의·예약 하루 1회 텍스트 백업 + 로그 2MB 자동 자르기
UPDATE_BACKUP_DIR = BASE_DIR / "update_backup"
UPDATE_BACKUP_META = UPDATE_BACKUP_DIR / "meta.json"
UPDATE_BACKUP_TRAP = UPDATE_BACKUP_DIR / "boot_trap.py"
BLOCKED_VERSION_FILE = BASE_DIR / "blocked_version.txt"
UPDATE_ROLLBACK_STATE_FILE = BASE_DIR / "update_rollback_state.json"
try:
    UPDATE_VERIFY_TIMEOUT = max(5.0, float(os.environ.get("SEONSIM_UPDATE_VERIFY_SECONDS", "30") or 30))
except ValueError:
    UPDATE_VERIFY_TIMEOUT = 30.0
UPDATE_VERIFY_INTERVAL = 1.0
UPDATE_VERIFY_CONSECUTIVE = 2       # 연속 이만큼 정상이면 verified 확정
UPDATE_MAX_BOOT_ATTEMPTS = 2        # 같은 새 버전에서 이만큼 기동됐는데도 검증 전이면 롤백
BOOT_TRAP_FLAG = "--boot-trap"
_update_rb_lock = threading.Lock()
_panel_serving = False              # serve_forever 직전에 True (기동 검증용)

INQUIRY_BACKUP_ID = "inquiries_backup"
INQUIRY_BACKUP_HASH_FILE = BASE_DIR / "inquiry_backup_hash.txt"
INQUIRY_BACKUP_STATE_FILE = BASE_DIR / "inquiry_backup_state.json"
INQUIRY_BACKUP_MAX_BYTES = 25 * 1024          # Google Form 1건당 안전 상한
INQUIRY_BACKUP_INTERVAL_SECONDS = 600          # 10분마다 조건만 확인 (평소 발열·용량 0)
INQUIRY_BACKUP_WINDOW_START = 3 * 60 + 30      # KST 03:30 ~ 04:00 하루 1회 창
INQUIRY_BACKUP_WINDOW_END = 4 * 60
INQUIRY_BACKUP_STALE_SECONDS = 24 * 3600
INQUIRY_BACKUP_RETRY_SECONDS = 1800
INQUIRY_BACKUP_TIMEOUT = 20.0
_inq_backup_lock = threading.Lock()
_inq_backup_default_state = {
    "last_backup_at": None, "last_backup_count": 0, "last_backup_status": "",
    "last_hash_prefix": "", "last_attempt_at": None, "last_error": "",
}

LOG_ROTATE_MAX_BYTES = 2 * 1024 * 1024
LOG_ROTATE_KEEP_LINES = 500
LOG_ROTATE_INTERVAL_SECONDS = 6 * 3600
LOG_ROTATE_STATE_FILE = BASE_DIR / "log_rotate_state.json"
_log_rotate_lock = threading.Lock()

_procs: dict[str, subprocess.Popen | None] = {"bot": None, "rsi": None, "cf": None}
_tunnel_url: str = ""
_tunnel_lock = threading.Lock()

# ---- v24: 프로세스 자동 재시작 감시(Watchdog) + 끊김/복구 알림
#  사용자가 리모컨으로 켜 둔(want_*) 프로세스가 비정상 종료하면 최대 1분 안에 다시 켠다.
#  리모컨으로 직접 끈(want_* False) 프로세스는 절대 건드리지 않는다.
try:
    WATCHDOG_INTERVAL_SECONDS = min(60, max(1, int(os.environ.get("SEONSIM_WATCHDOG_SECONDS", "15") or 15)))
except ValueError:
    WATCHDOG_INTERVAL_SECONDS = 15
try:
    WATCHDOG_NOTIFY_COOLDOWN = max(60, int(os.environ.get("SEONSIM_WATCHDOG_COOLDOWN", "300") or 300))
except ValueError:
    WATCHDOG_NOTIFY_COOLDOWN = 300  # 같은 대상 재알림 최소 간격(초) — 기본 5분
WATCHDOG_FAST_FAILURE_UPTIME = 60   # 켠 지 이만큼(초) 안에 또 죽으면 연속 실패로 센다
WATCHDOG_MAX_FAST_FAILURES = 5      # 연속 실패가 이만큼 쌓이면
WATCHDOG_PAUSE_SECONDS = 600        # 10분 동안 자동 재시작을 멈춘다
WATCHDOG_LABELS = {"bot": "선심봇", "rsi": "1분 RSI"}
WATCHDOG_PARTICLES = {"bot": "이", "rsi": "가"}

_state_lock = threading.Lock()
_watchdog_lock = threading.Lock()
_watchdog_state = {
    "started_at": {"bot": None, "rsi": None},      # monotonic — 이번에 켠 시각
    "restarts": {"bot": 0, "rsi": 0},               # 자동 재시작 횟수 (이번 세션)
    "last_restart_kst": {"bot": None, "rsi": None},
    "last_exit_code": {"bot": None, "rsi": None},
    "last_exit_kst": {"bot": None, "rsi": None},
    "notify_at": {"bot": None, "rsi": None},        # monotonic — 마지막 알림 전송 시각
    "notified": {"bot": 0, "rsi": 0},
    "fast_failures": {"bot": 0, "rsi": 0},
    "paused_until": {"bot": 0.0, "rsi": 0.0},       # monotonic
    "last_check_kst": None,
}


def _pid_alive(pid: int, needle: str | None = None) -> bool:
    """PID 가 살아 있는지 (needle 이 있으면 /proc cmdline 에 그 이름이 든 프로세스인지) 확인."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    except OSError:
        return False
    if needle:
        try:
            cmd = Path(f"/proc/{pid}/cmdline").read_bytes().decode("utf-8", "replace")
            if cmd and needle not in cmd:
                return False
        except OSError:
            pass
    return True


def _read_cf_pid() -> int:
    try:
        if CF_PID_FILE.exists():
            return int(CF_PID_FILE.read_text(encoding="utf-8", errors="replace").strip())
    except (OSError, ValueError):
        pass
    return 0


def _normalize_cf_url(text: str) -> str:
    """cf_last_url.txt 값(예전 형식 https://.../?pin=... 포함)에서 뒤에 핀을 뗄고 순수 주소만 뽑는다."""
    t = (text or "").strip()
    if not t:
        return ""
    return t.split("?", 1)[0].rstrip("/")


def read_cf_last_url() -> str:
    try:
        if CF_LAST_FILE.exists():
            return _normalize_cf_url(CF_LAST_FILE.read_text(encoding="utf-8", errors="replace"))
    except OSError:
        pass
    return ""


def _cf_pid_running() -> bool:
    """cf.pid 에 적힌 cloudflared 가 (이전 bot_panel 이 띄운 것이라도) 살아 있으면 True.

    살아 있으면 _tunnel_url 을 cf_last_url.txt 에서 복구한다 (자동 업데이트 때 주소 유지).
    """
    global _tunnel_url
    pid = _read_cf_pid()
    if pid <= 0:
        return False
    if _pid_alive(pid, "cloudflared"):
        with _tunnel_lock:
            if not _tunnel_url and not get_cf_token():
                _tunnel_url = read_cf_last_url()
        return True
    try:
        CF_PID_FILE.unlink(missing_ok=True)
    except OSError:
        pass
    return False


def _note_proc_exit(key: str, code) -> None:
    """프로세스가 스스로(비정상) 끝난 것을 기록한다. 리모컨 OFF(stop_proc)는 여기로 오지 않는다."""
    _watchdog_state["last_exit_code"][key] = code
    _watchdog_state["last_exit_kst"][key] = _now_kst_iso()


def is_running(key: str) -> bool:
    p = _procs.get(key)
    if p is None:
        if key == "cf":
            return _cf_pid_running()
        return False
    rc = p.poll()
    if rc is not None:
        _procs[key] = None
        if key in WATCHDOG_LABELS:
            _note_proc_exit(key, rc)
        if key == "cf":
            return _cf_pid_running()
        return False
    return True


# ---------------------------------------------------------------- 프로세스 watchdog (v24)

def _bot_token_ready() -> bool:
    try:
        return TOKEN_FILE.exists() and bool(TOKEN_FILE.read_text(encoding="utf-8", errors="replace").strip())
    except OSError:
        return False


def _watchdog_webhook() -> str:
    """끊김/자동 재시작 알림을 보낼 디스코드 웹훅 (v29: #에이전트 방 agent_webhook.txt).

    #rsi 웹훅(rsi_webhook.txt)은 check.py 의 주식 RSI·고점대비·급락·지지선 이탈 알림 전용이다.
    """
    return get_agent_webhook()


def _watchdog_notify(key: str, text: str, now_mono: float) -> bool:
    """watchdog 알림 1건. 같은 대상은 쿨다운(기본 300초) 안에 다시 보내지 않는다.

    웹훅 미설정·전송 실패·예외로 bot_panel 이 죽지 않도록 전부 삼킨다.
    """
    last = _watchdog_state["notify_at"].get(key)
    if last is not None and (now_mono - float(last)) < WATCHDOG_NOTIFY_COOLDOWN:
        return False
    webhook = _watchdog_webhook()
    if not webhook:
        return False
    _watchdog_state["notify_at"][key] = now_mono
    payload = {"allowed_mentions": {"parse": []}, "content": text}
    try:
        check.post_discord(webhook, payload)
        _watchdog_state["notified"][key] = int(_watchdog_state["notified"].get(key) or 0) + 1
        return True
    except Exception as exc:  # noqa: BLE001 - 알림 실패가 watchdog/패널을 막지 않게
        print(f"[watchdog] 알림 전송 실패: {exc}")
        return False


def watchdog_check(now: float | None = None) -> list[str]:
    """유지 희망(ON)인데 죽어 있는 선심봇·1분 RSI 를 다시 켠다 (최대 1분 안에).

    · 사용자가 리모컨으로 끈 프로세스(want_* False)는 절대 건드리지 않는다.
    · 다시 켜면 같은 대상 쿨다운(기본 5분) 안에서 디스코드로 짧게 알린다.
    · 켠 지 60초 안에 5번 연속 죽으면 10분 동안 자동 재시작을 멈추고 한 번 알린다.
    now 는 테스트용 monotonic 시각 주입. 반환: 이번에 다시 켠 key 목록.
    """
    now = time.monotonic() if now is None else float(now)
    restarted: list[str] = []
    with _watchdog_lock:
        _watchdog_state["last_check_kst"] = _now_kst_iso()
    for key in ("bot", "rsi"):
        if not get_want(key):
            continue  # 사용자가 직접 OFF → 자동 재시작 안 함
        if is_running(key):
            continue  # 살아 있음 (죽었으면 is_running 이 종료 코드를 기록)
        if now < float(_watchdog_state["paused_until"].get(key) or 0.0):
            continue  # 연속 실패로 잠시 멈춘 상태
        if key == "bot" and not _bot_token_ready():
            continue  # 토큰이 없어 시작 불가
        label = WATCHDOG_LABELS[key]
        particle = WATCHDOG_PARTICLES[key]
        started = _watchdog_state["started_at"].get(key)
        if started is not None and (now - float(started)) < WATCHDOG_FAST_FAILURE_UPTIME:
            _watchdog_state["fast_failures"][key] = int(_watchdog_state["fast_failures"].get(key) or 0) + 1
        else:
            _watchdog_state["fast_failures"][key] = 0
        if _watchdog_state["fast_failures"][key] >= WATCHDOG_MAX_FAST_FAILURES:
            _watchdog_state["paused_until"][key] = now + WATCHDOG_PAUSE_SECONDS
            _watchdog_state["fast_failures"][key] = 0
            _watchdog_state["started_at"][key] = None
            mins = max(1, round(WATCHDOG_PAUSE_SECONDS / 60))
            _watchdog_notify(
                key,
                f"⚠️ [공기계] {label}{particle} 연속으로 멈춰서 자동 재시작을 {mins}분 동안 멈췄어요",
                now,
            )
            continue
        ok, msg = start_proc(key)
        if not ok:
            continue
        _watchdog_state["restarts"][key] = int(_watchdog_state["restarts"].get(key) or 0) + 1
        _watchdog_state["last_restart_kst"][key] = _now_kst_iso()
        _watchdog_state["started_at"][key] = now
        restarted.append(key)
        _watchdog_notify(
            key,
            f"⚠️ [공기계] {label}{particle} 멈춰서 자동으로 다시 켰어요",
            now,
        )
    return restarted


def watchdog_status() -> dict:
    """GET /status 용 watchdog 요약 (가볍게)."""
    now = time.monotonic()
    return {
        "interval_sec": WATCHDOG_INTERVAL_SECONDS,
        "notify_cooldown_sec": WATCHDOG_NOTIFY_COOLDOWN,
        "want": {"bot": get_want("bot"), "rsi": get_want("rsi")},
        "restarts": dict(_watchdog_state["restarts"]),
        "notified": dict(_watchdog_state["notified"]),
        "last_restart_at": dict(_watchdog_state["last_restart_kst"]),
        "last_exit_code": dict(_watchdog_state["last_exit_code"]),
        "last_exit_at": dict(_watchdog_state["last_exit_kst"]),
        "paused": {
            "bot": now < float(_watchdog_state["paused_until"].get("bot") or 0.0),
            "rsi": now < float(_watchdog_state["paused_until"].get("rsi") or 0.0),
        },
        "last_check_at": _watchdog_state["last_check_kst"],
    }


def watchdog_watcher() -> None:
    """WATCHDOG_INTERVAL_SECONDS(기본 15초)마다 watchdog_check — 최대 1분 안에 다시 켠다."""
    while True:
        try:
            watchdog_check()
        except Exception as exc:  # noqa: BLE001 - watchdog 오류가 패널을 막지 않게
            print(f"[watchdog] 점검 오류: {exc}")
        time.sleep(WATCHDOG_INTERVAL_SECONDS)


def start_watchdog() -> None:
    if os.environ.get("SEONSIM_WATCHDOG", "1") == "0":
        print("[watchdog] 자동 재시작 감시 꺼짐 (SEONSIM_WATCHDOG=0)")
        return
    print(f"[watchdog] 자동 재시작 감시 시작 · {WATCHDOG_INTERVAL_SECONDS}초마다 · "
          f"알림 쿨다운 {WATCHDOG_NOTIFY_COOLDOWN}초")
    threading.Thread(target=watchdog_watcher, daemon=True, name="seonsim-watchdog").start()


def get_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _parse_nexon_keys(text: str) -> list[str]:
    """줄바꿈(\n)이나 쉼표(,)로 구분된 API 키를 정리해 목록으로 돌려준다 (공백·빈 줄·중복 제거)."""
    keys: list[str] = []
    seen: set[str] = set()
    for chunk in re.split(r"[\n,]+", text or ""):
        key = chunk.strip().strip('"').strip("'").strip()
        if not key or key in seen:
            continue
        seen.add(key)
        keys.append(key)
    return keys


def read_nexon_keys() -> list[str]:
    try:
        return _parse_nexon_keys(NEXON_KEY_FILE.read_text(encoding="utf-8", errors="replace"))
    except OSError:
        return []


def nexon_key_count() -> int:
    """nexon_api_key.txt 에 저장된 서든어택 API 키 개수."""
    return len(read_nexon_keys())


def has_nexon_key() -> bool:
    """서든어택 !!조회 용 NEXON Open API 키(nexon_api_key.txt)가 저장돼 있는지."""
    return nexon_key_count() > 0


def _load_panel_state() -> dict:
    try:
        if STATE_FILE.exists():
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def _now_kst_iso() -> str:
    return datetime.now(check.KST).isoformat(timespec="seconds")


def _save_panel_state() -> None:
    try:
        # blog 같은 다른 필드는 보존하고 켜짐/꺼짐 상태만 새로 쓴다
        with _state_lock:
            data = _load_panel_state()
            data.update({
                "bot": is_running("bot"),
                "rsi": is_running("rsi"),
                "cf": is_running("cf"),
            })
            STATE_FILE.write_text(json.dumps(data), encoding="utf-8")
    except OSError:
        pass


def _set_want(key: str, value: bool) -> None:
    """리모컨 유지 희망 상태(want_bot / want_rsi)를 panel_state.json 에 저장한다.

    켜짐 상태(bot/rsi)와 따로 둔다 — 프로세스가 비정상 종료해 bot=false 가 되어도
    사용자가 리모컨으로 켜 둔 의도(ON)가 남아 watchdog 가 다시 켤 수 있게 한다.
    """
    try:
        with _state_lock:
            data = _load_panel_state()
            data[f"want_{key}"] = bool(value)
            STATE_FILE.write_text(json.dumps(data), encoding="utf-8")
    except OSError:
        pass


def get_want(key: str) -> bool:
    """리모컨으로 켜 둔(유지 희망) 상태. want_* 가 없으면 예전 파일의 bot/rsi 값으로 본다."""
    state = _load_panel_state()
    wk = f"want_{key}"
    if wk in state:
        return bool(state[wk])
    return bool(state.get(key))


class _PidLockProc:
    """v45: PID 락을 잡고 살아 있는 바깥 인스턴스(예전 패널이 띄운 채 남은 봇)를 _procs 자리에 대신 놓는 어댑터."""

    def __init__(self, pid: int, needle: str):
        self.pid = int(pid)
        self._needle = needle
        self.returncode = None

    def poll(self):
        if _pid_alive(self.pid, self._needle):
            return None
        self.returncode = 0
        return 0

    def wait(self, timeout=None):
        deadline = None if timeout is None else time.time() + float(timeout)
        while self.poll() is None:
            if deadline is not None and time.time() >= deadline:
                raise subprocess.TimeoutExpired("pidlock", timeout)
            time.sleep(0.05)
        return self.returncode

    def kill(self):
        try:
            os.kill(self.pid, signal.SIGKILL)
        except OSError:
            pass


def start_proc(key: str) -> tuple[bool, str]:
    if is_running(key):
        if key in WATCHDOG_LABELS:
            _set_want(key, True)
        return True, "이미 실행 중"
    # v45: PID 락을 다른 인스턴스가 잡고 있으면 새로 띄우지 않는다 (중복 실행 방지)
    lock_name = PROC_LOCK_NAMES.get(key, "")
    if lock_name and hasattr(check, "pid_lock_held") and check.pid_lock_held(lock_name, BASE_DIR):
        pid = check.read_pid_lock_pid(lock_name, BASE_DIR)
        needle = "music_bot" if key == "bot" else "rsi_loop"
        if pid and _pid_alive(pid, needle):
            # 살아 있는 바깥 인스턴스를 가져와 관리한다 (상태·정지·재시작이 그대로 동작)
            _procs[key] = _PidLockProc(pid, needle)
            if key in WATCHDOG_LABELS:
                _set_want(key, True)
                _watchdog_state["started_at"][key] = time.monotonic()
            _save_panel_state()
            return True, "이미 실행 중 (PID 락)"
        return False, "이미 다른 인스턴스가 실행 중이에요 (PID 락)"
    if key == "bot":
        if not TOKEN_FILE.exists() or not TOKEN_FILE.read_text(encoding="utf-8", errors="replace").strip():
            return False, "봇 토큰을 먼저 저장해 주세요."
        script, log_path = BOT_SCRIPT, LOG_FILE
    else:
        script, log_path = RSI_SCRIPT, RSI_LOG_FILE

    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    log_fp = open(log_path, "a", encoding="utf-8")
    _procs[key] = subprocess.Popen(
        [sys.executable, "-u", str(script)],
        cwd=str(BASE_DIR),
        stdout=log_fp,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
    )
    if key in WATCHDOG_LABELS:
        _set_want(key, True)
        _watchdog_state["started_at"][key] = time.monotonic()
    _save_panel_state()
    return True, "켰어요!"


def stop_proc(key: str) -> tuple[bool, str]:
    if key in WATCHDOG_LABELS:
        # 사용자가 리모컨으로 직접 끈 것 → watchdog 는 절대 다시 켜지 않는다
        _set_want(key, False)
        _watchdog_state["paused_until"][key] = 0.0
        _watchdog_state["fast_failures"][key] = 0
        _watchdog_state["started_at"][key] = None
    if key == "cf":
        # v46: 사용자가 리모컨으로 터널을 직접 끈 것 → cf watchdog 는 다시 켜지 않는다
        _set_want("cf", False)
        with _cf_wd_lock:
            _cf_wd["fail_streak"] = 0
            _cf_wd["backoff_step"] = 0
            _cf_wd["next_restart_mono"] = 0.0
            _cf_wd["tunnel_started_mono"] = 0.0
    p = _procs.get(key)
    if not is_running(key):
        if key in WATCHDOG_LABELS or key == "cf":
            _save_panel_state()
        return True, "이미 꺼져 있음"
    if p is not None and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            p.wait(timeout=4)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass
    elif key == "cf":
        # 이전 bot_panel(자동 업데이트 전)이 띄운 cloudflared — cf.pid 로 종료한다
        pid = _read_cf_pid()
        if pid > 0:
            try:
                os.killpg(os.getpgid(pid), signal.SIGTERM)
            except Exception:
                try:
                    os.kill(pid, signal.SIGTERM)
                except Exception:
                    pass
            for _ in range(25):
                if not _pid_alive(pid, "cloudflared"):
                    break
                time.sleep(0.1)
            if _pid_alive(pid, "cloudflared"):
                try:
                    os.kill(pid, signal.SIGKILL)
                except Exception:
                    pass
    _procs[key] = None
    if key == "cf":
        global _tunnel_url, _cf_generation
        with _tunnel_lock:
            _tunnel_url = ""
            _cf_generation += 1
        try:
            CF_PID_FILE.unlink(missing_ok=True)
        except OSError:
            pass
    _save_panel_state()
    return True, "껐어요!"


def ensure_cloudflared() -> bool:
    if CF_BIN.exists() and os.access(CF_BIN, os.X_OK):
        return True
    arch = platform.machine().lower()
    if "aarch64" in arch or "arm64" in arch:
        fname = "cloudflared-linux-arm64"
    elif "arm" in arch:
        fname = "cloudflared-linux-arm"
    else:
        fname = "cloudflared-linux-amd64"
    url = f"https://github.com/cloudflare/cloudflared/releases/latest/download/{fname}"
    try:
        urllib.request.urlretrieve(url, CF_BIN)
        os.chmod(CF_BIN, 0o755)
        return True
    except Exception:
        return False


def get_cf_token() -> str:
    try:
        if CF_TOKEN_FILE.exists():
            return CF_TOKEN_FILE.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        pass
    return ""


def touch_reload() -> None:
    """rsi_loop 가 쉬는 중이어도 변경 사항을 즉시 반영하게 깨운다."""
    try:
        RELOAD_FILE.write_text(str(time.time()), encoding="utf-8")
    except OSError:
        pass


def notify_new_tunnel_url(url: str) -> None:
    """새 trycloudflare 주소가 잡히면 #에이전트 웹훅(v29)으로 접속 링크를 보낸다."""
    pin = get_pin()
    link = url + (f"/?pin={pin}" if pin else "")
    webhook = get_agent_webhook()
    last = read_cf_last_url()
    if last == _normalize_cf_url(url):
        return  # 같은 주소를 이미 알렸다 (자동 업데이트 뒤 주소가 그대로일 때 중복 알림 방지)
    if not webhook:
        try:
            CF_LAST_FILE.write_text(_normalize_cf_url(url), encoding="utf-8")
        except OSError:
            pass
        return
    payload = {
        "allowed_mentions": {"parse": []},
        "content": f"📱 공기계 리모컨 새 주소가 열렸어요!\n{link}",
    }
    try:
        check.post_discord(webhook, payload)
        CF_LAST_FILE.write_text(_normalize_cf_url(url), encoding="utf-8")
    except Exception as exc:
        print(f"[cf] 새 주소 디코 알림 실패: {exc}")


# ---------------------------------------------------------------- v46: cloudflared 자동 재연결 Watchdog
#  Wi-Fi·공유기 재시작으로 cloudflared 가 죽거나 Error 1033(프로세스는 살아 있는데 터널만 죽음)이 돼도
#  사용자가 공기계를 만질 필요 없이 자동으로 다시 연결하고 새 주소를 Google Form 으로 자동 보고한다.

try:
    CF_WATCHDOG_INTERVAL_SECONDS = max(5, int(os.environ.get("SEONSIM_CF_WATCHDOG_SECONDS", "30") or 30))
except ValueError:
    CF_WATCHDOG_INTERVAL_SECONDS = 30
try:
    CF_HEALTH_FAIL_THRESHOLD = max(1, int(os.environ.get("SEONSIM_CF_HEALTH_FAILS", "3") or 3))
except ValueError:
    CF_HEALTH_FAIL_THRESHOLD = 3
try:
    CF_GRACE_SECONDS = max(0.0, float(os.environ.get("SEONSIM_CF_GRACE_SECONDS", "90") or 90))
except ValueError:
    CF_GRACE_SECONDS = 90.0
CF_INTERNET_TIMEOUT = 5.0
CF_HEALTH_TIMEOUT = 8.0
CF_RESTART_BACKOFF_STEPS = (30, 60, 120, 300)   # 재시작 백오프(초) — /health 성공 시 초기화
CF_REPORT_RETRY_SECONDS = 300                   # Google Form 보고 실패 시 5분 뒤 재시도
CF_REPORT_TIMEOUT = 15.0
CF_INTERNET_TRACE_URLS = (
    "https://www.cloudflare.com/cdn-cgi/trace",
    "https://1.1.1.1/cdn-cgi/trace",
)
CF_URL_RE = re.compile(r"^https://[a-z0-9-]+\.trycloudflare\.com$")
# 무료 Google Form(관리자 메모 보관 폼) — admin/index.html 의 메모 스크립트와 같은 폼·항목
CF_FORM_RESPONSE_URL = (
    "https://docs.google.com/forms/d/e/"
    "1FAIpQLSfh402_F9blK1B7JtRe81zPSYbuaI-nN2ANp9fI2T7n7TCO3w/formResponse"
)
CF_FORM_ENTRY_ACT = "entry.870925923"   # 구분(추가/삭제)
CF_FORM_ENTRY_ID = "entry.956834861"    # 번호
CF_FORM_ENTRY_TXT = "entry.639609122"   # 내용

_cf_generation = 0                      # start_tunnel 재호출 때마다 +1 → 옛 _watch_cf_log 무효화
_cf_wd_lock = threading.Lock()
_cf_wd = {
    "restarts": 0,
    "fail_streak": 0,
    "backoff_step": 0,
    "next_restart_mono": 0.0,
    "tunnel_started_mono": 0.0,
    "next_report_retry_mono": 0.0,
    "last_restart_at": None,
    "last_health_ok_at": None,
    "last_health_fail_at": None,
    "last_url": "",
    "last_report_status": "",
    "last_report_at": None,
    "last_report_url": "",
    "last_check_at": None,
    "internet_ok": None,
    "last_action": "",
}


def _get_tunnel_url() -> str:
    with _tunnel_lock:
        return _tunnel_url


def _cf_want_enabled() -> bool:
    """사용자가 터널을 켜 둔 상태인지 — want_cf(또는 예전 state['cf']) 나 고정 도메인 토큰이 있으면 True."""
    if get_cf_token():
        return True
    try:
        return bool(get_want("cf"))
    except Exception:  # noqa: BLE001
        return False


def _terminate_cf_process() -> None:
    """살아 있는 cloudflared 를 깔끔히 종료한다 (panel_state 의 켜짐 의도 want_cf 는 건드리지 않는다)."""
    global _tunnel_url, _cf_generation
    p = _procs.get("cf")
    if p is not None and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:  # noqa: BLE001
            pass
        try:
            p.wait(timeout=4)
        except Exception:  # noqa: BLE001
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception:  # noqa: BLE001
                pass
            try:
                p.wait(timeout=2)
            except Exception:  # noqa: BLE001
                pass
    _procs["cf"] = None
    pid = _read_cf_pid()
    if pid > 0 and _pid_alive(pid, "cloudflared"):
        try:
            os.killpg(os.getpgid(pid), signal.SIGTERM)
        except Exception:  # noqa: BLE001
            try:
                os.kill(pid, signal.SIGTERM)
            except Exception:  # noqa: BLE001
                pass
        for _ in range(25):
            if not _pid_alive(pid, "cloudflared"):
                break
            time.sleep(0.1)
        if _pid_alive(pid, "cloudflared"):
            try:
                os.killpg(os.getpgid(pid), signal.SIGKILL)
            except Exception:  # noqa: BLE001
                try:
                    os.kill(pid, signal.SIGKILL)
                except Exception:  # noqa: BLE001
                    pass
    with _tunnel_lock:
        _tunnel_url = ""
        _cf_generation += 1
    try:
        CF_PID_FILE.unlink(missing_ok=True)
    except OSError:
        pass


def _do_cf_restart(reason: str) -> tuple[bool, str]:
    """cloudflared 를 종료하고 start_tunnel() 로 새로 띄운다. (재시작 횟수·백오프 기록은 호출부에서)"""
    print(f"[cf-watchdog] cloudflared 재시작 ({reason})", flush=True)
    _terminate_cf_process()
    return start_tunnel()


def _cf_mark_restart(now: float, ok: bool = True) -> None:
    """재시작 1회를 기록하고 다음 재시작 허용 시각을 백오프(30→60→120→300초)로 미룬다."""
    with _cf_wd_lock:
        step = int(_cf_wd.get("backoff_step") or 0)
        wait = CF_RESTART_BACKOFF_STEPS[min(step, len(CF_RESTART_BACKOFF_STEPS) - 1)]
        _cf_wd["next_restart_mono"] = float(now) + wait
        _cf_wd["backoff_step"] = min(step + 1, len(CF_RESTART_BACKOFF_STEPS) - 1)
        _cf_wd["fail_streak"] = 0
        if ok:
            _cf_wd["restarts"] = int(_cf_wd.get("restarts") or 0) + 1
            _cf_wd["last_restart_at"] = _now_kst_iso()
            _cf_wd["tunnel_started_mono"] = float(now)


def _internet_reachable(timeout: float = CF_INTERNET_TIMEOUT) -> bool:
    """바깥 인터넷이 실제로 살아 있는지 아주 가볍게 확인한다 (Cloudflare trace)."""
    for url in CF_INTERNET_TRACE_URLS:
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "pocheon-cf-watchdog/1.0",
                "Cache-Control": "no-cache",
                "Accept-Encoding": "identity",
            })
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = int(getattr(resp, "status", 200) or 200)
                resp.read(512)
                if status == 200:
                    return True
        except Exception:  # noqa: BLE001
            continue
    return False


def _cf_health_ok(url: str, timeout: float = CF_HEALTH_TIMEOUT) -> bool:
    """현재 알려진 임시 터널 주소로 /health 를 찔러 본다. HTTP 200 이 아니면 실패(530=Error 1033 등)."""
    url = _normalize_cf_url(url)
    if not CF_URL_RE.match(url):
        return False
    try:
        req = urllib.request.Request(url + "/health", headers={
            "User-Agent": "pocheon-cf-watchdog/1.0",
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "Cache-Control": "no-cache",
        })
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            raw = resp.read(4096)
            if status != 200:
                return False
        try:
            data = json.loads(raw.decode("utf-8", "replace"))
            if isinstance(data, dict) and data.get("ok") is False:
                return False
        except Exception:  # noqa: BLE001
            pass
        return True
    except Exception:  # noqa: BLE001
        return False


def _cf_read_reported_url() -> str:
    try:
        if CF_REPORTED_FILE.exists():
            return _normalize_cf_url(CF_REPORTED_FILE.read_text(encoding="utf-8", errors="replace"))
    except OSError:
        pass
    return ""


def _cf_report_payload(url: str) -> dict:
    """Google Form 으로 보낼 cf_tunnel payload. PIN 원문은 절대 넣지 않고 단방향 해시(sig)만 보낸다."""
    url = _normalize_cf_url(url)
    pin = get_pin()
    sig = hashlib.sha256((pin + "|" + url).encode("utf-8")).hexdigest()[:16]
    return {"op": "cf_tunnel", "url": url, "ts": _now_kst_iso(), "sig": sig}


def _cf_report_url(url: str, timeout: float = CF_REPORT_TIMEOUT) -> tuple[bool, str]:
    """새 터널 주소를 무료 Google Form 으로 1회 보고한다. 실패해도 예외를 삼킨다 (서버를 절대 막지 않게)."""
    url = _normalize_cf_url(url)
    if not CF_URL_RE.match(url):
        return False, "invalid_url"
    body = urlencode({
        CF_FORM_ENTRY_ACT: "추가",
        CF_FORM_ENTRY_ID: "cf_tunnel",
        CF_FORM_ENTRY_TXT: json.dumps(_cf_report_payload(url), ensure_ascii=False, separators=(",", ":")),
    }).encode("utf-8")
    req = urllib.request.Request(CF_FORM_RESPONSE_URL, data=body, method="POST", headers={
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "Mozilla/5.0 (Linux; Android 10) PocheonPanelReport/1.0",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            resp.read(2048)
        if 200 <= status < 400:
            try:
                CF_REPORTED_FILE.write_text(url, encoding="utf-8")
            except OSError:
                pass
            return True, "ok"
        return False, f"fail: HTTP {status}"
    except Exception as exc:  # noqa: BLE001
        return False, f"fail: {str(exc)[:120]}"


def cf_watchdog_tick(now=None, *, want_fn=None, internet_fn=None, running_fn=None,
                     named_fn=None, url_fn=None, health_fn=None, restart_fn=None,
                     report_fn=None, reported_fn=None) -> dict:
    """v46: cloudflared 자동 재연결 점검 1회.

    1) 인터넷이 실제로 살아 있을 때만 장애로 판정한다 (공유기 꺼진 동안 재시작·알림 폭주 방지).
    2) 프로세스가 죽었으면 재시작, 살아 있어도 임시 터널 /health 가 3회 연속 실패하면 반죽음으로 보고 재시작.
    3) 새 터널을 띄운 직후 90초 유예 동안은 절대 죽이지 않는다.
    4) 재시작은 30→60→120→300초 백오프, /health 성공 시 초기화.
    5) 아직 보고하지 않은 새 주소는 Google Form 으로 1회 보고(실패 시 5분 뒤 재시도).
    """
    now = time.monotonic() if now is None else float(now)
    want_fn = want_fn or _cf_want_enabled
    internet_fn = internet_fn or _internet_reachable
    running_fn = running_fn or (lambda: is_running("cf"))
    named_fn = named_fn or (lambda: bool(get_cf_token()))
    url_fn = url_fn or _get_tunnel_url
    health_fn = health_fn or _cf_health_ok
    restart_fn = restart_fn or _do_cf_restart
    report_fn = report_fn or _cf_report_url
    reported_fn = reported_fn or _cf_read_reported_url

    with _cf_wd_lock:
        _cf_wd["last_check_at"] = _now_kst_iso()
    if not bool(want_fn()):
        with _cf_wd_lock:
            _cf_wd["last_action"] = "disabled"
        return {"action": "disabled"}

    # 1) 인터넷 먼저 — 공유기가 꺼져 있으면 아무것도 하지 않는다
    if not bool(internet_fn()):
        with _cf_wd_lock:
            _cf_wd["internet_ok"] = False
            _cf_wd["last_action"] = "no_internet"
        return {"action": "no_internet"}
    with _cf_wd_lock:
        _cf_wd["internet_ok"] = True

    # 2) 새 주소 Google Form 보고 (아직 보고 안 한 주소일 때만 · 실패 5분 뒤 재시도)
    url = _normalize_cf_url(url_fn() or "")
    if url and CF_URL_RE.match(url) and url != _normalize_cf_url(reported_fn() or ""):
        with _cf_wd_lock:
            retry_at = float(_cf_wd.get("next_report_retry_mono") or 0.0)
        if now >= retry_at:
            ok, status = report_fn(url)
            ok = bool(ok)
            with _cf_wd_lock:
                _cf_wd["last_report_status"] = "ok" if ok else str(status or "fail")
                _cf_wd["last_report_at"] = _now_kst_iso()
                if ok:
                    _cf_wd["last_report_url"] = url
                    _cf_wd["next_report_retry_mono"] = 0.0
                else:
                    _cf_wd["next_report_retry_mono"] = now + CF_REPORT_RETRY_SECONDS

    # 3) 프로세스가 죽었는가 → 인터넷이 살아 있으니 재시작 대상
    if not bool(running_fn()):
        with _cf_wd_lock:
            retry_at = float(_cf_wd.get("next_restart_mono") or 0.0)
        if now < retry_at:
            with _cf_wd_lock:
                _cf_wd["last_action"] = "backoff_wait"
            return {"action": "backoff_wait", "reason": "process_dead",
                    "wait_sec": round(retry_at - now, 1)}
        ok, msg = restart_fn("process_dead")
        ok = bool(ok)
        _cf_mark_restart(now, ok)
        with _cf_wd_lock:
            _cf_wd["last_action"] = "restart_process_dead" if ok else "restart_failed"
        return {"action": "restart_process_dead" if ok else "restart_failed",
                "ok": ok, "message": msg}

    # 4) Named Tunnel 은 주소가 고정이라 /health 반죽음 판정 대상이 아니다
    if bool(named_fn()):
        with _cf_wd_lock:
            _cf_wd["fail_streak"] = 0
            _cf_wd["tunnel_started_mono"] = 0.0
            _cf_wd["last_action"] = "named_alive"
        return {"action": "named_alive"}

    # 5) 임시 터널: 새로 띄운 직후 90초 유예 (DNS 전파·연결 대기 존중)
    with _cf_wd_lock:
        started = float(_cf_wd.get("tunnel_started_mono") or 0.0)
    if started > 0.0 and (now - started) < CF_GRACE_SECONDS:
        with _cf_wd_lock:
            _cf_wd["last_action"] = "grace"
        return {"action": "grace", "remaining_sec": round(CF_GRACE_SECONDS - (now - started), 1)}

    if not url:
        with _cf_wd_lock:
            _cf_wd["last_action"] = "waiting_url"
        return {"action": "waiting_url"}

    # 6) /health 확인 — 3회 연속 실패면 반죽음(Error 1033 등)으로 판정
    if bool(health_fn(url)):
        with _cf_wd_lock:
            _cf_wd["fail_streak"] = 0
            _cf_wd["backoff_step"] = 0
            _cf_wd["next_restart_mono"] = 0.0
            _cf_wd["last_health_ok_at"] = _now_kst_iso()
            _cf_wd["last_url"] = url
            _cf_wd["last_action"] = "health_ok"
        return {"action": "health_ok", "url": url}

    with _cf_wd_lock:
        _cf_wd["fail_streak"] = int(_cf_wd.get("fail_streak") or 0) + 1
        streak = _cf_wd["fail_streak"]
        _cf_wd["last_health_fail_at"] = _now_kst_iso()
        retry_at = float(_cf_wd.get("next_restart_mono") or 0.0)
    if streak < CF_HEALTH_FAIL_THRESHOLD:
        with _cf_wd_lock:
            _cf_wd["last_action"] = "health_fail"
        return {"action": "health_fail", "fail_streak": streak,
                "threshold": CF_HEALTH_FAIL_THRESHOLD}
    if now < retry_at:
        with _cf_wd_lock:
            _cf_wd["last_action"] = "backoff_wait"
        return {"action": "backoff_wait", "reason": "health_unhealthy",
                "fail_streak": streak, "wait_sec": round(retry_at - now, 1)}
    ok, msg = restart_fn("health_unhealthy")
    ok = bool(ok)
    _cf_mark_restart(now, ok)
    with _cf_wd_lock:
        _cf_wd["last_action"] = "restart_unhealthy" if ok else "restart_failed"
    return {"action": "restart_unhealthy" if ok else "restart_failed",
            "ok": ok, "fail_streak": streak, "message": msg}


def cf_watchdog_status() -> dict:
    """GET /status 용 cf_watchdog 요약 (v46)."""
    with _cf_wd_lock:
        st = dict(_cf_wd)
    with _tunnel_lock:
        turl = _tunnel_url
    step = int(st.get("backoff_step") or 0)
    backoff_sec = CF_RESTART_BACKOFF_STEPS[min(step, len(CF_RESTART_BACKOFF_STEPS) - 1)]
    return {
        "enabled": _cf_want_enabled(),
        "interval_sec": CF_WATCHDOG_INTERVAL_SECONDS,
        "grace_sec": CF_GRACE_SECONDS,
        "fail_threshold": CF_HEALTH_FAIL_THRESHOLD,
        "restarts": int(st.get("restarts") or 0),
        "fail_streak": int(st.get("fail_streak") or 0),
        "backoff_sec": backoff_sec,
        "last_restart_at": st.get("last_restart_at"),
        "last_health_ok_at": st.get("last_health_ok_at"),
        "last_health_fail_at": st.get("last_health_fail_at"),
        "last_url": st.get("last_url") or turl or read_cf_last_url(),
        "last_report_status": st.get("last_report_status") or "",
        "last_report_at": st.get("last_report_at"),
        "last_report_url": st.get("last_report_url") or "",
        "last_check_at": st.get("last_check_at"),
        "internet_ok": st.get("internet_ok"),
        "last_action": st.get("last_action") or "",
    }


def cf_watchdog_loop() -> None:
    time.sleep(5)
    while True:
        try:
            cf_watchdog_tick()
        except Exception as exc:  # noqa: BLE001 — watchdog 오류가 패널을 막지 않게
            print(f"[cf-watchdog] 점검 오류: {exc}")
        time.sleep(CF_WATCHDOG_INTERVAL_SECONDS)


def start_cf_watchdog() -> None:
    if os.environ.get("SEONSIM_CF_WATCHDOG", "1") == "0":
        print("[cf-watchdog] 자동 재연결 감시 꺼짐 (SEONSIM_CF_WATCHDOG=0)")
        return
    print(f"[cf-watchdog] 자동 재연결 감시 시작 · {CF_WATCHDOG_INTERVAL_SECONDS}초마다 · "
          f"유예 {int(CF_GRACE_SECONDS)}초 · /health 연속실패 {CF_HEALTH_FAIL_THRESHOLD}회 · "
          f"백오프 {list(CF_RESTART_BACKOFF_STEPS)}초")
    threading.Thread(target=cf_watchdog_loop, daemon=True, name="seonsim-cf-watchdog").start()


def _watch_cf_log(gen=None, attempts: int = 90, interval: float = 0.5) -> None:
    global _tunnel_url
    if gen is None:
        gen = _cf_generation
    pat = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")
    found = ""
    for _ in range(attempts):
        if gen != _cf_generation:
            return  # 더 새로운 터널 세대가 시작됨 → 옛 스레드는 아무것도 덮어쓰지 않는다
        if not is_running("cf"):
            break
        if CF_LOG.exists():
            try:
                txt = CF_LOG.read_text(encoding="utf-8", errors="replace")
            except OSError:
                txt = ""
            m = pat.search(txt)
            if m:
                found = m.group(0)
                break
        time.sleep(interval)
    if not found:
        return
    with _tunnel_lock:
        if gen != _cf_generation:
            return
        _tunnel_url = found
    with _cf_wd_lock:
        _cf_wd["last_url"] = found
    if gen != _cf_generation:
        return
    notify_new_tunnel_url(found)


def start_tunnel() -> tuple[bool, str]:
    global _tunnel_url, _cf_generation
    if is_running("cf"):
        with _tunnel_lock:
            u = _tunnel_url or "연결 중..."
        _set_want("cf", True)
        with _cf_wd_lock:
            if not _cf_wd.get("tunnel_started_mono"):
                _cf_wd["tunnel_started_mono"] = time.monotonic()
        return True, u
    if not ensure_cloudflared():
        return False, "cloudflared 다운로드 실패"
    with _tunnel_lock:
        _tunnel_url = ""
        _cf_generation += 1
        gen = _cf_generation
    if CF_LOG.exists():
        CF_LOG.unlink(missing_ok=True)
    token = get_cf_token()
    log_fp = open(CF_LOG, "w", encoding="utf-8")
    if token:
        # Cloudflare Named Tunnel: 재시작해도 주소가 고정된다.
        cmd = [str(CF_BIN), "tunnel", "--no-autoupdate", "run", "--token", token]
    else:
        # 임시 터널(trycloudflare.com)
        cmd = [str(CF_BIN), "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{PORT}"]
    _procs["cf"] = subprocess.Popen(
        cmd,
        cwd=str(BASE_DIR),
        stdout=log_fp,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        CF_PID_FILE.write_text(str(_procs["cf"].pid), encoding="utf-8")
    except OSError:
        pass
    _set_want("cf", True)
    with _cf_wd_lock:
        _cf_wd["tunnel_started_mono"] = time.monotonic()
        _cf_wd["fail_streak"] = 0
    if not token:
        threading.Thread(target=_watch_cf_log, args=(gen,), daemon=True, name="seonsim-cf-log").start()
        _save_panel_state()
        return True, "외부 주소 여는 중..."
    _save_panel_state()
    return True, "고정 도메인 터널 여는 중..."


def read_rsi_latest() -> dict:
    if not RSI_LATEST_FILE.exists():
        return {"updated_at": "", "rows": []}
    try:
        return json.loads(RSI_LATEST_FILE.read_text(encoding="utf-8", errors="replace"))
    except Exception:
        return {"updated_at": "", "rows": []}


def get_pin() -> str:
    if not PIN_FILE.exists():
        return ""
    return PIN_FILE.read_text(encoding="utf-8", errors="replace").strip()


# ---------------------------------------------------------------- GitHub 자동 업데이트

def get_local_version() -> int:
    """로컬에 적용된 리모컨 버전 (local_version.txt, 없으면 기본값 11)."""
    try:
        if LOCAL_VERSION_FILE.exists():
            return int(LOCAL_VERSION_FILE.read_text(encoding="utf-8", errors="replace").strip())
    except (OSError, ValueError):
        pass
    return DEFAULT_LOCAL_VERSION


def fetch_remote_version(base_url: str | None = None, timeout: float = 8.0) -> dict | None:
    """GitHub raw 의 version.json 을 캐시 없이 읽어 dict 로 돌려준다."""
    base = (base_url or UPDATE_BASE_URL).rstrip("/")
    url = f"{base}/version.json?t={int(time.time())}"
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
        "Cache-Control": "no-cache",
    })
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if getattr(resp, "status", 200) != 200:
            return None
        raw = resp.read(65536)
    data = json.loads(raw.decode("utf-8"))
    return data if isinstance(data, dict) else None


def _download_and_verify(files: list[str], base_url: str | None = None) -> tuple[Path, list[Path]]:
    """새 파일들을 임시 폴더에 내려받고 각각 py_compile 문법 검사를 통과해야 돌려준다.

    허용 목록(UPDATE_ALLOWED_FILES)에 없는 파일 이름은 거부한다 (토큰·웹훅·PIN 등 보호).
    """
    base = (base_url or UPDATE_BASE_URL).rstrip("/")
    tmp = Path(tempfile.mkdtemp(prefix="seonsim_update_"))
    downloaded: list[Path] = []
    try:
        for name in files:
            if not isinstance(name, str) or name not in UPDATE_ALLOWED_FILES:
                raise ValueError(f"허용되지 않은 파일: {name!r}")
            url = f"{base}/{name}?t={int(time.time())}"
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = resp.read(2_000_000)
            if not data:
                raise ValueError(f"{name} 빈 파일")
            target = tmp / name
            target.write_bytes(data)
            proc = subprocess.run(
                [sys.executable, "-m", "py_compile", str(target)],
                capture_output=True, text=True, timeout=30,
            )
            if proc.returncode != 0:
                raise ValueError(f"{name} 문법 검사 실패: {(proc.stderr or proc.stdout).strip()[:200]}")
            downloaded.append(target)
        # v47: 문법(py_compile) 검사에 더해 임시 샌드박스에서 실제 import 까지 확인한다 (2중 검사)
        if downloaded:
            sandbox = tmp / "import_sandbox"
            sandbox.mkdir(exist_ok=True)
            for name in UPDATE_ALLOWED_FILES:
                src = BASE_DIR / name
                if src.is_file():
                    try:
                        shutil.copyfile(src, sandbox / name)
                    except OSError:
                        pass
            for src in downloaded:
                shutil.copyfile(src, sandbox / src.name)
            mod_names = [Path(p).stem for p in downloaded]
            env = dict(os.environ)
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            import_code = (
                "import importlib, sys\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "for m in sys.argv[2:]:\n"
                "    importlib.import_module(m)\n"
            )
            proc = subprocess.run(
                [sys.executable, "-c", import_code, str(sandbox)] + mod_names,
                capture_output=True, text=True, timeout=45, env=env, cwd=str(sandbox),
            )
            if proc.returncode != 0:
                raise ValueError(f"import 검사 실패: {(proc.stderr or proc.stdout).strip()[-200:]}")
        return tmp, downloaded
    except Exception:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def notify_update(applied: list[str], remote_version: int) -> bool:
    """업데이트 적용을 #에이전트 웹훅(v29)으로 알린다 (#rsi 웹훅 사용 안 함)."""
    webhook = get_agent_webhook()
    if not webhook:
        print("[업데이트] #에이전트 웹훅 미설정 — 업데이트 알림 건너뜀")
        return False
    payload = {
        "allowed_mentions": {"parse": []},
        "content": f"🔄 공기계 리모컨 v{remote_version} 업데이트 완료 ({', '.join(applied)})",
    }
    try:
        check.post_discord(webhook, payload)
        return True
    except Exception as exc:
        print(f"[업데이트] 디코 알림 실패: {exc}")
        return False


def _reexec_panel(with_trap: bool = False) -> None:
    """현재 프로세스를 bot_panel.py 로 다시 exec 한다 (봇·RSI 종료 · PID 락 해제 · cf 는 유지).

    with_trap=True 이면 exec 전에 v47 기동 트랩을 새 세션으로 띄운다 — 새 코드가 import/런타임
    오류로 30초 안에 검증을 못 남기면 트랩이 직전 백업으로 되돌린다.
    """
    _save_panel_state()  # 지금 켜져 있던 상태(봇·RSI·cf)를 남겨 _restore_state() 가 다시 켜게 한다
    # v45: os.execv 전에 bot_panel PID 락을 먼저 놓는다 (새 프로세스가 락을 다시 잡을 수 있게)
    try:
        check.release_pid_lock("bot_panel")
    except Exception:  # noqa: BLE001
        pass
    for key in ("bot", "rsi"):
        p = _procs.get(key)
        if p is not None and p.poll() is None:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            except Exception:  # noqa: BLE001
                pass
            try:
                p.wait(timeout=4)
            except Exception:  # noqa: BLE001
                try:
                    p.kill()
                except Exception:  # noqa: BLE001
                    pass
        _procs[key] = None
    if with_trap:
        _spawn_boot_trap()
    script = str(Path(__file__).resolve())
    os.execv(sys.executable, [sys.executable, script])


def restart_panel() -> None:
    """자동 업데이트 재시작: bot · rsi 만 끄고 cf(외부 터널)는 살려둔 채 bot_panel.py 만 다시 실행한다.

    cloudflared 는 start_new_session=True 로 띄웠으니 부모가 execv 로 바뀌어도 살아남고,
    새 bot_panel 이 같은 포트를 다시 열면 기존 trycloudflare 주소가 그대로 유지된다.
    """
    _reexec_panel(with_trap=True)


# ---------------------------------------------------------------- v47: 업데이트 자동 롤백

def _read_small_json(path, fallback):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return fallback


def _write_small_json(path, obj) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _read_backup_meta() -> dict | None:
    meta = _read_small_json(UPDATE_BACKUP_META, None)
    return meta if isinstance(meta, dict) else None


def _write_backup_meta(meta: dict) -> None:
    UPDATE_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    _write_small_json(UPDATE_BACKUP_META, meta)


def _read_rollback_state() -> dict:
    st = _read_small_json(UPDATE_ROLLBACK_STATE_FILE, {})
    return st if isinstance(st, dict) else {}


def _update_rollback_state(**fields) -> dict:
    st = _read_rollback_state()
    st.update(fields)
    try:
        _write_small_json(UPDATE_ROLLBACK_STATE_FILE, st)
    except OSError:
        pass
    return st


def get_blocked_version() -> int | None:
    """기동 실패로 롤백된 버전 번호 — 같은 버전은 다시 다운로드하지 않는다."""
    try:
        if BLOCKED_VERSION_FILE.exists():
            raw = BLOCKED_VERSION_FILE.read_text(encoding="utf-8", errors="replace").strip()
            if raw:
                return int(raw.split()[0])
    except (OSError, ValueError):
        pass
    return None


def _set_blocked_version(version) -> None:
    try:
        BLOCKED_VERSION_FILE.write_text(f"{int(version)}\n", encoding="utf-8")
    except (OSError, TypeError, ValueError):
        pass


_BOOT_TRAP_TEMPLATE = r'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# pocheon-managed — v47 공기계 리모컨 업데이트 기동 트랩 (업데이터가 update_backup/ 에 써 둔다)
# 사용: python3 boot_trap.py <panel_dir> <panel_pid> <supervised 0|1> <timeout_sec>
# 새 bot_panel 이 timeout 안에 meta.json verified=true 를 남기지 않거나 프로세스가 죽으면
# 직전 백업 파일로 되돌리고 local_version=prev · blocked_version=new 를 남긴다 (1회 알림).
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

ALLOWED = ("check.py", "rsi_loop.py", "bot_panel.py", "music_bot.py")
KST = timezone(timedelta(hours=9))


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def read_json(path, fallback):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return fallback


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, path)


def pid_alive(pid):
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def notify(panel_dir, prev, new, reason):
    try:
        with open(os.path.join(panel_dir, "agent_webhook.txt"), encoding="utf-8") as f:
            wh = f.read().strip()
        if not (wh.startswith("https://discord.com/api/webhooks/")
                or wh.startswith("https://discordapp.com/api/webhooks/")):
            return False
        msg = "⏪ v%s 기동 실패 → v%s로 자동 롤백 완료 (원인: %s)" % (new, prev, reason)
        body = json.dumps({"content": msg, "allowed_mentions": {"parse": []}}).encode("utf-8")
        req = urllib.request.Request(wh, data=body, method="POST", headers={
            "Content-Type": "application/json", "User-Agent": "PocheonPanelTrap/1.0"})
        with urllib.request.urlopen(req, timeout=15) as r:
            r.read(1024)
        return True
    except Exception:
        return False


def rollback(panel_dir, reason):
    bdir = os.path.join(panel_dir, "update_backup")
    meta_path = os.path.join(bdir, "meta.json")
    meta = read_json(meta_path, None)
    if not isinstance(meta, dict) or meta.get("verified") or meta.get("rolled_back"):
        return False
    restored = []
    for name in (meta.get("files") or []):
        if name not in ALLOWED:
            continue
        src = os.path.join(bdir, name)
        if not os.path.isfile(src):
            continue
        dst = os.path.join(panel_dir, name)
        tmp = dst + ".rbnew"
        try:
            shutil.copyfile(src, tmp)
            try:
                os.chmod(tmp, os.stat(dst).st_mode & 0o777)
            except OSError:
                pass
            os.replace(tmp, dst)
            restored.append(name)
        except OSError:
            pass
    try:
        prev = int(meta.get("prev_version"))
    except Exception:
        prev = None
    try:
        new = int(meta.get("new_version"))
    except Exception:
        new = None
    if prev is not None:
        try:
            with open(os.path.join(panel_dir, "local_version.txt"), "w", encoding="utf-8") as f:
                f.write("%d\n" % prev)
        except OSError:
            pass
    if new is not None:
        try:
            with open(os.path.join(panel_dir, "blocked_version.txt"), "w", encoding="utf-8") as f:
                f.write("%d\n" % new)
        except OSError:
            pass
    notified = False
    lock = os.path.join(bdir, "notify.lock")
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.close(fd)
        if prev is not None and new is not None:
            notified = notify(panel_dir, prev, new, reason)
    except FileExistsError:
        notified = False
    except OSError:
        notified = False
    at = now_iso()
    meta.update({"verified": False, "rolled_back": True, "rollback_at": at,
                 "rollback_reason": reason, "rollback_notified": bool(notified), "restored": restored})
    write_json(meta_path, meta)
    st_path = os.path.join(panel_dir, "update_rollback_state.json")
    st = read_json(st_path, {})
    if not isinstance(st, dict):
        st = {}
    st.update({"last_backup_version": prev, "current_version": prev, "blocked_version": new,
               "verified": False, "last_rollback_at": at, "last_rollback_reason": reason})
    write_json(st_path, st)
    return True


def restart_panel(panel_dir):
    try:
        logf = open(os.path.join(panel_dir, "panel_out.log"), "ab")
        subprocess.Popen([sys.executable, os.path.join(panel_dir, "bot_panel.py")], cwd=panel_dir,
                         stdin=subprocess.DEVNULL, stdout=logf, stderr=subprocess.STDOUT,
                         start_new_session=True)
    except Exception:
        pass


def main(argv):
    if len(argv) < 5:
        return 2
    panel_dir = argv[1]
    try:
        pid = int(argv[2])
        supervised = argv[3] == "1"
        timeout = float(argv[4])
    except ValueError:
        return 2
    bdir = os.path.join(panel_dir, "update_backup")
    meta_path = os.path.join(bdir, "meta.json")
    deadline = time.monotonic() + max(1.0, timeout)
    while time.monotonic() < deadline:
        meta = read_json(meta_path, None)
        if not isinstance(meta, dict):
            return 0
        if meta.get("verified") or meta.get("rolled_back"):
            return 0
        if not pid_alive(pid):
            rollback(panel_dir, "기동 직후 프로세스 종료")
            if not supervised:
                restart_panel(panel_dir)
            return 0
        time.sleep(0.5)
    meta = read_json(meta_path, None)
    if isinstance(meta, dict) and not meta.get("verified") and not meta.get("rolled_back"):
        rollback(panel_dir, "%d초 안에 /health 응답 없음" % int(timeout))
        if pid_alive(pid):
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
            time.sleep(0.5)
            if pid_alive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
        if not supervised:
            restart_panel(panel_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
'''


def create_update_backup(files: list[str], prev_version: int, new_version: int) -> dict:
    """v47: 업데이트 직전 교체 대상 파일을 1세대 백업(update_backup/)으로 복사하고 meta.json 을 쓴다.

    · 매 업데이트마다 update_backup/ 내용은 통째로 새로 덮어쓴다 (약 0.6MB).
    · 독립 기동 트랩(boot_trap.py)도 여기에 함께 써 둔다 — 새 bot_panel 이 import 단계에서
      죽어도 옛 코드가 만든 이 스크립트가 스스로 롤백할 수 있다.
    """
    valid = [str(n) for n in (files or []) if str(n) in UPDATE_ALLOWED_FILES]
    if not valid:
        raise ValueError("백업할 파일이 없습니다")
    UPDATE_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    for old in list(UPDATE_BACKUP_DIR.iterdir()):
        try:
            if old.is_dir():
                shutil.rmtree(old, ignore_errors=True)
            else:
                old.unlink()
        except OSError:
            pass
    copied: list[str] = []
    hashes: dict[str, str] = {}
    for name in valid:
        src = BASE_DIR / name
        if not src.is_file():
            continue
        data = src.read_bytes()
        (UPDATE_BACKUP_DIR / name).write_bytes(data)
        copied.append(name)
        hashes[name] = hashlib.sha256(data).hexdigest()[:16]
    if not copied:
        raise ValueError("백업할 원본 파일이 없습니다")
    try:
        UPDATE_BACKUP_TRAP.write_text(_BOOT_TRAP_TEMPLATE, encoding="utf-8")
    except OSError:
        pass
    meta = {
        "prev_version": int(prev_version),
        "new_version": int(new_version),
        "files": copied,
        "updated_at": _now_kst_iso(),
        "verified": False,
        "rolled_back": False,
        "boot_attempts": 0,
        "backup_sha": hashes,
        "verify_timeout_sec": UPDATE_VERIFY_TIMEOUT,
    }
    _write_backup_meta(meta)
    _update_rollback_state(last_backup_version=int(prev_version), pending_version=int(new_version),
                           verified=False, last_backup_at=meta["updated_at"])
    return meta


def notify_update_rollback(prev, new, reason) -> bool:
    """v47: 자동 롤백 결과를 #에이전트 웹훅으로 1회 알린다."""
    webhook = get_agent_webhook()
    if not webhook:
        return False
    payload = {
        "allowed_mentions": {"parse": []},
        "content": f"⏪ v{new} 기동 실패 → v{prev}로 자동 롤백 완료 (원인: {reason})",
    }
    try:
        check.post_discord(webhook, payload)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"[롤백] 디코 알림 실패: {exc}")
        return False


def perform_update_rollback(reason: str, *, notify: bool = True, restart: bool = True) -> dict:
    """v47: 기동 실패한 새 버전을 직전 백업으로 되돌리고 blocked_version 을 남긴다 (1회 알림)."""
    with _update_rb_lock:
        meta = _read_backup_meta()
        if not meta:
            return {"ok": False, "reason": "no_meta"}
        if meta.get("rolled_back"):
            return {"ok": False, "reason": "already_rolled_back"}
        restored: list[str] = []
        for name in meta.get("files") or []:
            if name not in UPDATE_ALLOWED_FILES:
                continue
            src = UPDATE_BACKUP_DIR / name
            if not src.is_file():
                continue
            dst = BASE_DIR / name
            tmp = dst.with_name(dst.name + ".rbnew")
            try:
                tmp.write_bytes(src.read_bytes())
                try:
                    os.chmod(tmp, os.stat(dst).st_mode & 0o777)
                except OSError:
                    pass
                os.replace(tmp, dst)
                restored.append(name)
            except OSError:
                pass
        try:
            prev = int(meta.get("prev_version"))
        except (TypeError, ValueError):
            prev = None
        try:
            new = int(meta.get("new_version"))
        except (TypeError, ValueError):
            new = None
        if prev is not None:
            try:
                LOCAL_VERSION_FILE.write_text(f"{prev}\n", encoding="utf-8")
            except OSError:
                pass
        if new is not None:
            _set_blocked_version(new)
        now = _now_kst_iso()
        notified = False
        if notify:
            lock = UPDATE_BACKUP_DIR / "notify.lock"
            try:
                fd = os.open(str(lock), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.close(fd)
                notified = notify_update_rollback(prev, new, reason)
            except FileExistsError:
                notified = False
            except OSError:
                notified = False
        meta.update({"verified": False, "rolled_back": True, "rollback_at": now,
                     "rollback_reason": reason, "rollback_notified": bool(notified),
                     "restored": restored})
        _write_backup_meta(meta)
        _update_rollback_state(last_backup_version=prev, current_version=prev, blocked_version=new,
                               verified=False, last_rollback_at=now, last_rollback_reason=reason)
    print(f"[롤백] v{new} → v{prev} 자동 롤백 완료 (원인: {reason}) 복원: {', '.join(restored)}", flush=True)
    if restart:
        _reexec_panel()
    return {"ok": True, "prev_version": prev, "new_version": new, "restored": restored,
            "notified": notified, "reason": reason}


def _spawn_boot_trap() -> bool:
    """v47: 업데이트 미검증 상태면 독립 기동 트랩(boot_trap.py)을 새 세션으로 띄운다 (execv 뒤에도 살아남는다)."""
    try:
        meta = _read_backup_meta()
        if not meta or meta.get("verified") or meta.get("rolled_back"):
            return False
        trap = UPDATE_BACKUP_TRAP
        if not trap.is_file():
            UPDATE_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
            trap.write_text(_BOOT_TRAP_TEMPLATE, encoding="utf-8")
        supervised = "1" if os.environ.get("POCHEON_SUPERVISED") == "1" else "0"
        logf = open(UPDATE_BACKUP_DIR / "trap.log", "ab")
        subprocess.Popen(
            [sys.executable, str(trap), str(BASE_DIR), str(os.getpid()), supervised,
             str(int(UPDATE_VERIFY_TIMEOUT))],
            stdin=subprocess.DEVNULL, stdout=logf, stderr=subprocess.STDOUT,
            start_new_session=True, cwd=str(BASE_DIR), close_fds=True,
        )
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"[업데이트] 기동 트랩 실행 실패: {exc}")
        return False


def update_rollback_on_boot() -> dict:
    """v47: 새 버전으로 막 exec 된 직후 1회 호출.

    · update_backup/meta.json 이 '미검증' 상태로 남아 있으면 이번 기동을 시도 횟수에 +1.
    · 같은 새 버전에서 두 번째 기동이면(첫 기동이 검증 전에 죽었다는 뜻) 즉시 롤백 후 재기동.
    · 첫 기동이면 30초 안에 /health 정상 응답 + 메인 루프 생존을 확인하는 검증 스레드를 시작한다.
    """
    meta = _read_backup_meta()
    if not meta:
        return {"action": "none"}
    if meta.get("verified"):
        return {"action": "already_verified"}
    if meta.get("rolled_back"):
        return {"action": "already_rolled_back"}
    try:
        newv = int(meta.get("new_version"))
    except (TypeError, ValueError):
        return {"action": "invalid_meta"}
    if newv != get_local_version():
        return {"action": "not_current", "new_version": newv, "local": get_local_version()}
    attempts = int(meta.get("boot_attempts") or 0) + 1
    meta["boot_attempts"] = attempts
    meta["last_boot_at"] = _now_kst_iso()
    _write_backup_meta(meta)
    if attempts >= UPDATE_MAX_BOOT_ATTEMPTS:
        res = perform_update_rollback(f"기동 연속 실패 {attempts}회", notify=True, restart=True)
        return {"action": "rolled_back", "attempts": attempts, "result": res}
    threading.Thread(target=_update_verify_loop, args=(newv,), daemon=True,
                     name="seonsim-update-verify").start()
    return {"action": "verifying", "attempts": attempts, "new_version": newv}


def _local_health_ok(port: int | None = None, timeout: float = 3.0) -> bool:
    """로컬 http://127.0.0.1:<PORT>/health 가 HTTP 200 + {"ok": true} 인지 (v47 기동 검증용)."""
    try:
        url = f"http://127.0.0.1:{int(port or PORT)}/health"
        req = urllib.request.Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if int(getattr(resp, "status", 200) or 200) != 200:
                return False
            raw = resp.read(1024)
        data = json.loads(raw.decode("utf-8", "replace"))
        return isinstance(data, dict) and data.get("ok") is True
    except Exception:  # noqa: BLE001
        return False


def _mark_update_verified(new_version: int) -> bool:
    meta = _read_backup_meta()
    if not meta or meta.get("rolled_back"):
        return False
    now = _now_kst_iso()
    meta["verified"] = True
    meta["verified_at"] = now
    _write_backup_meta(meta)
    _update_rollback_state(last_backup_version=meta.get("prev_version"), current_version=int(new_version),
                           verified=True, last_verified_at=now, verified_version=int(new_version))
    print(f"[업데이트] v{new_version} 기동 검증 완료 (/health 정상 · 메인 루프 생존) → verified", flush=True)
    return True


def _update_verify_loop(new_version: int, *, health_fn=None, alive_fn=None, serving_fn=None,
                        timeout: float | None = None, interval: float | None = None,
                        consecutive_needed: int | None = None, rollback_fn=None) -> dict:
    """v47: 새 버전 기동 후 최대 30초 동안 로컬 /health 와 메인 루프 생존을 확인한다.

    · 연속 2회(기본 1초 간격) 정상 → meta.json verified=true 확정.
    · 30초 안에 확인 못 하면 직전 백업으로 자동 롤백 + 재기동.
    """
    health_fn = health_fn or _local_health_ok
    alive_fn = alive_fn or (lambda: bool(threading.main_thread().is_alive()))
    serving_fn = serving_fn or (lambda: bool(_panel_serving))
    timeout = UPDATE_VERIFY_TIMEOUT if timeout is None else float(timeout)
    interval = UPDATE_VERIFY_INTERVAL if interval is None else float(interval)
    need = UPDATE_VERIFY_CONSECUTIVE if consecutive_needed is None else int(consecutive_needed)
    deadline = time.monotonic() + timeout
    ok_streak = 0
    while time.monotonic() < deadline:
        time.sleep(interval)
        meta = _read_backup_meta()
        if not meta or meta.get("rolled_back"):
            return {"ok": False, "action": "aborted"}
        if meta.get("verified"):
            return {"ok": True, "action": "already_verified"}
        try:
            good = bool(alive_fn()) and bool(serving_fn()) and bool(health_fn())
        except Exception:  # noqa: BLE001
            good = False
        if good:
            ok_streak += 1
            if ok_streak >= need:
                _mark_update_verified(new_version)
                return {"ok": True, "action": "verified"}
        else:
            ok_streak = 0
    fn = rollback_fn or perform_update_rollback
    res = fn("30초 안에 /health 정상 응답 없음", notify=True, restart=True)
    return {"ok": False, "action": "rolled_back", "result": res}


def update_rollback_status() -> dict:
    """v47: GET /status 용 업데이트 자동 롤백 요약."""
    meta = _read_backup_meta() or {}
    st = _read_rollback_state()
    blocked = get_blocked_version()

    def _pick(key, alt=None):
        v = meta.get(key)
        if v is None and alt:
            v = st.get(alt)
        return v

    return {
        "last_backup_version": _pick("prev_version", "last_backup_version"),
        "new_version": _pick("new_version", "pending_version"),
        "current_version": get_local_version(),
        "verified": bool(meta.get("verified")) if meta else False,
        "verified_at": meta.get("verified_at") or st.get("last_verified_at") or "",
        "blocked_version": blocked,
        "last_rollback_at": st.get("last_rollback_at") or "",
        "last_rollback_reason": st.get("last_rollback_reason") or "",
        "last_backup_at": meta.get("updated_at") or st.get("last_backup_at") or "",
        "boot_attempts": int(meta.get("boot_attempts") or 0),
        "backup_files": list(meta.get("files") or []),
        "verify_timeout_sec": UPDATE_VERIFY_TIMEOUT,
    }


def check_for_update(base_url: str | None = None, restart: bool = True) -> dict:
    """원격 version.json 이 로컬 버전보다 높으면 받아서 검증 후 교체·재시작한다.

    v47: 적용 직전 직전 파일을 update_backup/ 에 백업하고, 기동 검증(30초)에 실패하면 자동 롤백.
    롤백으로 차단된 버전(blocked_version)은 다시 받지 않는다 — 더 높은 새 버전이 오면 정상 업데이트.
    """
    with _update_lock:
        try:
            remote = fetch_remote_version(base_url)
        except Exception as exc:
            return {"updated": False, "reason": f"버전 확인 실패: {exc}"}
        if not remote:
            return {"updated": False, "reason": "version.json 형식 오류"}
        try:
            remote_version = int(remote.get("version"))
        except (TypeError, ValueError):
            return {"updated": False, "reason": "version 값 오류"}
        local_version = get_local_version()
        if remote_version <= local_version:
            return {"updated": False, "version": local_version, "remote": remote_version}
        blocked = get_blocked_version()
        if blocked is not None and remote_version == blocked:
            return {"updated": False, "version": local_version, "remote": remote_version,
                    "blocked": blocked,
                    "reason": f"v{remote_version} 기동 실패 이력으로 차단됨 — 다음 버전 대기"}
        files = remote.get("files")
        if not isinstance(files, list) or not files:
            files = list(UPDATE_DEFAULT_FILES)
        try:
            tmp, downloaded = _download_and_verify(files, base_url)
        except Exception as exc:
            return {"updated": False, "reason": f"다운로드·검증 실패: {exc}"}
        applied: list[str] = []
        try:
            backup_names = [p.name for p in downloaded if (BASE_DIR / p.name).is_file()]
            create_update_backup(backup_names, local_version, remote_version)
            for src in downloaded:
                dst = BASE_DIR / src.name
                if dst.name in ("token.txt", "rsi_webhook.txt", "blog_webhook.txt", "pin.txt"):
                    continue
                staged = dst.with_name(dst.name + ".new")
                staged.write_bytes(src.read_bytes())
                os.replace(staged, dst)
                applied.append(dst.name)
            LOCAL_VERSION_FILE.write_text(f"{remote_version}\n", encoding="utf-8")
        except Exception as exc:  # noqa: BLE001
            return {"updated": False, "reason": f"백업·적용 실패: {exc}"}
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        notify_update(applied, remote_version)
        print(f"[업데이트] v{local_version} → v{remote_version} 적용: {', '.join(applied)}")
        if restart:
            restart_panel()
        return {"updated": True, "from": local_version, "to": remote_version, "files": applied}


def update_watcher() -> None:
    """60초마다 GitHub version.json 을 확인하는 백그라운드 스레드 본체."""
    while True:
        try:
            res = check_for_update()
            if not res.get("updated") and res.get("reason"):
                print(f"[업데이트] {res['reason']}")
        except Exception as exc:
            print(f"[업데이트] 확인 오류: {exc}")
        time.sleep(UPDATE_CHECK_SECONDS)


def start_update_watcher() -> None:
    if os.environ.get("SEONSIM_AUTO_UPDATE", "1") == "0":
        print("[업데이트] 자동 업데이트 감시 꺼짐 (SEONSIM_AUTO_UPDATE=0)")
        return
    print(f"[업데이트] 자동 업데이트 감시 시작 · 로컬 v{get_local_version()} · {UPDATE_CHECK_SECONDS}초마다 확인")
    threading.Thread(target=update_watcher, daemon=True, name="seonsim-update").start()


# ---------------------------------------------------------------- 네이버 블로그 댓글·공감 감시 (KST 09~19시 2시간 간격)

BLOG_ID = os.environ.get("SEONSIM_BLOG_ID", "dja980")
BLOG_POST_COUNT = 15
BLOG_WATCH_SECONDS = 7200          # 2시간 간격 (09·11·13·15·17·19시)
BLOG_WINDOW_START_HOUR = 9         # KST 09:00 부터
BLOG_WINDOW_END_HOUR = 19          # KST 19:00 까지 (19:00~19:00:59 포함 · 19:01~08:59 는 조회 안 함)
try:
    BLOG_WATCH_SECONDS = max(60, int(os.environ.get("SEONSIM_BLOG_WATCH_SECONDS", "7200") or 7200))
except ValueError:
    BLOG_WATCH_SECONDS = 7200
BLOG_RETRY_SECONDS = 300  # 조회 실패 / 일시 차단 시 재시도 간격
BLOG_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1",
    "Accept": "application/json, text/plain, */*",
}
_blog_wake = threading.Event()

# 블로그 전용 디스코드 웹훅 (비어 있거나 없으면 rsi_webhook.txt 로 폴백)
BLOG_WEBHOOK_USERNAME = "네이버 블로그"
BLOG_WEBHOOK_AVATAR_URL = "https://djarudtlr111-code.github.io/Pocheon-car/assets/avatar-naver-blog.png"
_DISCORD_WEBHOOK_PATH_RE = re.compile(r"/api/(?:v\d+/)?webhooks/\d+/[A-Za-z0-9_\-]+/?")


def is_valid_webhook_url(url: str) -> bool:
    """디스코드 웹훅 주소 형식(https://discord.com/api/webhooks/{id}/{token})인지 검사."""
    u = (url or "").strip()
    if not u or len(u) > 512:
        return False
    try:
        p = urlparse(u)
    except ValueError:
        return False
    if p.scheme != "https":
        return False
    host = (p.hostname or "").lower()
    if host not in ("discord.com", "discordapp.com", "ptb.discord.com", "canary.discord.com"):
        return False
    return _DISCORD_WEBHOOK_PATH_RE.fullmatch(p.path or "") is not None


def get_agent_webhook() -> str:
    """v29: 시스템 알림(버전 업데이트·Watchdog 재시작/끊김·새 리모컨 주소) 전용 #에이전트 웹훅.

    공개 저장소에 웹훅 주소를 올리지 않도록 기기 파일 agent_webhook.txt 에만 저장한다
    (POST /agent_webhook 으로 원격 설정, 환경변수 SEONSIM_AGENT_WEBHOOK 우선).
    """
    env = os.environ.get("SEONSIM_AGENT_WEBHOOK", "").strip()
    if env:
        return env
    try:
        if AGENT_WEBHOOK_FILE.exists():
            val = AGENT_WEBHOOK_FILE.read_text(encoding="utf-8", errors="replace").strip()
            if val and is_valid_webhook_url(val):
                return val
    except OSError:
        pass
    return ""


def has_agent_webhook() -> bool:
    return bool(get_agent_webhook())


def get_blog_webhook() -> str:
    """blog_webhook.txt 에 저장된 유효한 디스코드 웹훅 URL (없거나 형식이 틀리면 빈 문자열)."""
    try:
        if BLOG_WEBHOOK_FILE.exists():
            val = BLOG_WEBHOOK_FILE.read_text(encoding="utf-8", errors="replace").strip()
            if is_valid_webhook_url(val):
                return val
    except OSError:
        pass
    return ""


def has_blog_webhook() -> bool:
    return bool(get_blog_webhook())


def get_blog_webhook_target() -> tuple[str, bool]:
    """블로그 알림을 보낼 (웹훅 URL, 블로그 전용 여부).

    blog_webhook.txt 에 유효한 URL 이 있으면 그 주소로만 보내고(전용),
    없거나 비어 있으면 기존 rsi_webhook.txt 로 폴백한다.
    """
    bw = get_blog_webhook()
    if bw:
        return bw, True
    try:
        if WEBHOOK_FILE.exists():
            return WEBHOOK_FILE.read_text(encoding="utf-8", errors="replace").strip(), False
    except OSError:
        pass
    return "", False


def blog_is_on() -> bool:
    """블로그 감시 ON/OFF. panel_state.json 에 'blog' 키가 없으면 기본값 True (v10 첫 기동 켜짐)."""
    state = _load_panel_state()
    if "blog" in state:
        return bool(state.get("blog"))
    return True


def ensure_blog_default() -> None:
    """v10 첫 기동: panel_state.json 에 blog 키가 아직 없으면 기본값 True(켜짐)로 저장한다."""
    state = _load_panel_state()
    if "blog" not in state:
        state["blog"] = True
        try:
            STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
        except OSError:
            pass


def blog_set_on(on: bool) -> None:
    state = _load_panel_state()
    state["blog"] = bool(on)
    try:
        STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
    except OSError:
        pass
    _blog_wake.set()


def toggle_blog() -> bool:
    """블로그 감시 ON/OFF 를 반대로 바꾸고 새 상태를 돌려준다."""
    on = not blog_is_on()
    blog_set_on(on)
    return on


# ---------------------------------------------------------------- 릴스 업로드 요청 (v23)
# 상단 '릴스' 버튼 → 확인 팝업 → POST /trigger_reels 이면 panel_state.json 의 reels_request 에
# {"requested": true, "requested_at": ISO시각, "request_id": ...} 를 저장한다.
# 공기계 프로세스를 새로 띄우지 않고 상태만 남기며, 피클(예약 작업)이 /status 로 읽어
# 업로드를 시작·마친 뒤 POST /clear_reels_request 로 비울 수 있다.

REELS_REQUEST_DEFAULT: dict = {"requested": False, "requested_at": None, "request_id": None}
REELS_KST = timezone(timedelta(hours=9))


def _reels_request_from_state(state: dict) -> dict:
    raw = state.get("reels_request") if isinstance(state, dict) else None
    if not isinstance(raw, dict):
        raw = {}
    return {
        "requested": bool(raw.get("requested")),
        "requested_at": raw.get("requested_at"),
        "request_id": raw.get("request_id"),
    }


def reels_request_state() -> dict:
    """현재 릴스 업로드 요청 상태 {requested, requested_at, request_id}."""
    return _reels_request_from_state(_load_panel_state())


def ensure_reels_default() -> None:
    """panel_state.json 에 reels_request 가 아직 없으면 기본값(요청 없음)으로 저장한다."""
    state = _load_panel_state()
    if not isinstance(state.get("reels_request"), dict):
        state["reels_request"] = dict(REELS_REQUEST_DEFAULT)
        try:
            STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
        except OSError:
            pass


def trigger_reels_request() -> dict:
    """릴스 업로드 요청을 저장한다. 이미 requested=true 면 중복으로 쌓지 않고 기존 요청을 돌려준다."""
    state = _load_panel_state()
    current = _reels_request_from_state(state)
    if current["requested"]:
        current["already"] = True
        return current
    now_kst = datetime.now(REELS_KST)
    new = {
        "requested": True,
        "requested_at": now_kst.isoformat(timespec="seconds"),
        "request_id": f"{now_kst.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}",
    }
    state["reels_request"] = dict(new)
    try:
        STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
    except OSError:
        pass
    result = dict(new)
    result["already"] = False
    return result


def clear_reels_request() -> dict:
    """릴스 업로드 요청을 비운다 (피클이 업로드를 시작하거나 마친 뒤 호출)."""
    state = _load_panel_state()
    state["reels_request"] = dict(REELS_REQUEST_DEFAULT)
    try:
        STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
    except OSError:
        pass
    return dict(REELS_REQUEST_DEFAULT)


# ---------------------------------------------------------------- 인스타 릴스 대기열 개수 (v28)
# 상단 '릴스' 버튼 제목 옆에 대기열 개수를 숫자만 표기한다(예: 릴스 10).
# admin/index.html 의 `var IG_QUEUE = [ ... ]` 배열 항목 수를 GitHub raw 에서 읽어
# TTL(120초) 동안 캐시하고, /trigger_reels · /clear_reels_request 때는 즉시 새로 읽는다.

IG_QUEUE_URL = os.environ.get(
    "SEONSIM_IG_QUEUE_URL",
    "https://raw.githubusercontent.com/djarudtlr111-code/Pocheon-car/main/admin/index.html",
)
REELS_QUEUE_TTL_SECONDS = 120
REELS_QUEUE_TIMEOUT_SEC = 5.0
_reels_queue_lock = threading.Lock()
_reels_queue_cache = {"count": None, "fetched_at": 0.0, "ok_at": 0.0}


def parse_ig_queue_count(html_text):
    """admin/index.html 의 `var IG_QUEUE = [ ... ];` 배열에 든 항목(object) 개수를 센다.

    주석을 걷어낸 뒤 `IG_QUEUE = [` 선언을 찾고, 문자열 안의 괄호는 무시하면서
    배열 바로 안쪽(깊이 1)의 `{` 수를 센다. 배열을 못 찾거나 닫히지 않았으면 None.
    """
    text = str(html_text or "")
    # JS 주석 제거 (문자열 안 // 는 잘릴 수 있지만 IG_QUEUE 선언과 무관)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    text = re.sub(r"(?m)//.*$", "", text)
    m = re.search(r"IG_QUEUE\s*=\s*\[", text)
    if not m:
        return None
    i = m.end()
    n = len(text)
    depth = 1
    brace = 0
    count = 0
    quote = ""
    esc = False
    while i < n:
        ch = text[i]
        if quote:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == quote:
                quote = ""
            i += 1
            continue
        if ch in "'\"`":
            quote = ch
            i += 1
            continue
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return count
        elif ch == "{":
            if depth == 1 and brace == 0:
                count += 1
            brace += 1
        elif ch == "}":
            brace = max(0, brace - 1)
        i += 1
    return None


def _fetch_ig_queue_count():
    """GitHub raw 의 admin/index.html 을 받아 IG_QUEUE 항목 수를 센다. 실패하면 None."""
    try:
        req = urllib.request.Request(IG_QUEUE_URL, headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "text/html",
            "Cache-Control": "no-cache",
        })
        with urllib.request.urlopen(req, timeout=REELS_QUEUE_TIMEOUT_SEC) as resp:
            raw = resp.read(3_000_000)
        return parse_ig_queue_count(raw.decode("utf-8", errors="replace"))
    except Exception as exc:  # noqa: BLE001 - 대기열 조회 실패가 리모컨을 막지 않게
        print(f"[릴스 대기열] 조회 실패: {exc}")
        return None


def reels_queue_count(force: bool = False):
    """인스타 릴스 대기열 개수 (admin/index.html IG_QUEUE 길이) — TTL 캐시.

    · TTL(120초)이 지났거나 force=True 면 지금 새로 읽는다.
    · 못 읽으면 직전에 성공한 값을 그대로 돌려준다 (한 번도 못 읽었으면 None).
    """
    now = time.time()
    with _reels_queue_lock:
        fetched_at = float(_reels_queue_cache.get("fetched_at") or 0.0)
        if not force and fetched_at > 0 and (now - fetched_at) < REELS_QUEUE_TTL_SECONDS:
            return _reels_queue_cache.get("count")
    count = _fetch_ig_queue_count()
    with _reels_queue_lock:
        _reels_queue_cache["fetched_at"] = time.time()
        if count is not None:
            _reels_queue_cache["count"] = int(count)
            _reels_queue_cache["ok_at"] = time.time()
        return _reels_queue_cache.get("count")


def load_blog_state() -> dict | None:
    """blog_state.json → {logNo: {title, comments, likes}}. 파일이 없거나 깨졌으면 None(첫 실행)."""
    try:
        if BLOG_STATE_FILE.exists():
            data = json.loads(BLOG_STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except (OSError, ValueError):
        pass
    return None


def save_blog_state(state: dict) -> None:
    tmp = BLOG_STATE_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, BLOG_STATE_FILE)


def fetch_blog_posts(blog_id: str | None = None, count: int = BLOG_POST_COUNT, timeout: float = 15.0) -> list[dict]:
    """네이버 블로그 모바일 글 목록 API 로 최신 글의 댓글 수(commentCnt)·공감 수(sympathyCnt)를 읽는다.

    로그인 없이 공개 접근 가능: https://m.blog.naver.com/api/blogs/{blogId}/post-list
    """
    bid = blog_id or BLOG_ID
    url = f"https://m.blog.naver.com/api/blogs/{quote(bid)}/post-list?categoryNo=0&itemCount={int(count)}&page=1"
    headers = dict(BLOG_HEADERS)
    headers["Referer"] = f"https://m.blog.naver.com/{quote(bid)}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(2_000_000)
    data = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(data, dict) or not data.get("isSuccess"):
        raise ValueError("네이버 블로그 목록 응답 오류")
    items = (data.get("result") or {}).get("items")
    if not isinstance(items, list) or not items:
        raise ValueError("네이버 블로그 글 목록이 비어 있음")
    posts: list[dict] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        log_no = str(it.get("logNo") or "").strip()
        if not log_no:
            continue
        title = html.unescape(str(it.get("titleWithInspectMessage") or "").strip()) or log_no
        try:
            comments = max(0, int(it.get("commentCnt") or 0))
        except (TypeError, ValueError):
            comments = 0
        try:
            likes = max(0, int(it.get("sympathyCnt") or 0))
        except (TypeError, ValueError):
            likes = 0
        posts.append({
            "logNo": log_no,
            "title": title,
            "comments": comments,
            "likes": likes,
            "blogId": str(it.get("domainIdOrBlogId") or bid),
        })
    if not posts:
        raise ValueError("네이버 블로그 글 목록 파싱 결과 없음")
    return posts


def diff_blog_posts(old_state: dict | None, posts: list[dict]) -> tuple[dict, list[dict]]:
    """이전 상태와 현재 글 목록을 비교해 새 상태와 알림 목록을 만든다.

    · old_state 가 None(첫 실행)이면 기준선만 만들고 알림은 없다.
    · 기존 글: comments 또는 likes 가 증가하면 알림.
    · 새 글: comments > 0 또는 likes > 0 이면 알림.
    """
    new_state: dict = {}
    alerts: list[dict] = []
    first = old_state is None
    for p in posts:
        key = str(p["logNo"])
        entry = {"title": p["title"], "comments": int(p["comments"]), "likes": int(p["likes"])}
        new_state[key] = entry
        if first:
            continue
        prev = old_state.get(key) if isinstance(old_state, dict) else None
        blog_id = p.get("blogId") or BLOG_ID
        if prev is None:
            if entry["comments"] > 0 or entry["likes"] > 0:
                alerts.append({
                    "logNo": key, "title": entry["title"], "blogId": blog_id, "new_post": True,
                    "dc": entry["comments"], "dl": entry["likes"],
                    "comments": entry["comments"], "likes": entry["likes"],
                })
            continue
        if not isinstance(prev, dict):
            prev = {}
        try:
            pc = int(prev.get("comments", 0) or 0)
        except (TypeError, ValueError):
            pc = 0
        try:
            pl = int(prev.get("likes", 0) or 0)
        except (TypeError, ValueError):
            pl = 0
        dc = entry["comments"] - pc
        dl = entry["likes"] - pl
        if dc > 0 or dl > 0:
            alerts.append({
                "logNo": key, "title": entry["title"] or str(prev.get("title") or key),
                "blogId": blog_id, "new_post": False,
                "dc": max(dc, 0), "dl": max(dl, 0),
                "comments": entry["comments"], "likes": entry["likes"],
            })
    return new_state, alerts


def _blog_clean_title(title: str, limit: int = 70) -> str:
    t = " ".join(str(title or "").split())
    if len(t) > limit:
        t = t[: limit - 1] + "…"
    return t


def build_blog_alert_message(alerts: list[dict]) -> str:
    """디스코드 알림 본문. 예) 💬 네이버 블로그 새 반응! / • **제목** — 댓글 +1 (총 2) · 공감 +1 (총 3) / 글 링크"""
    lines = ["💬 네이버 블로그 새 반응!"]
    for a in alerts[:10]:
        title = _blog_clean_title(a.get("title") or a.get("logNo") or "")
        parts = []
        if a.get("new_post"):
            if a.get("dc"):
                parts.append(f"댓글 {a['dc']}")
            if a.get("dl"):
                parts.append(f"공감 {a['dl']}")
            head = f"• 🆕 **{title}** — 새 글 · " + " · ".join(parts)
        else:
            if a.get("dc"):
                parts.append(f"댓글 +{a['dc']} (총 {a['comments']})")
            if a.get("dl"):
                parts.append(f"공감 +{a['dl']} (총 {a['likes']})")
            head = f"• **{title}** — " + " · ".join(parts)
        lines.append(head)
        blog_id = a.get("blogId") or BLOG_ID
        lines.append(f"https://blog.naver.com/{blog_id}/{a['logNo']}")
    if len(alerts) > 10:
        lines.append(f"… 외 {len(alerts) - 10}건")
    return "\n".join(lines)


def blog_check_once(fetcher=None, sender=None) -> dict:
    """블로그 글 목록을 1회 확인해 blog_state.json 을 갱신하고 새 반응이 있으면 디스코드로 알린다.

    · 첫 실행(상태 파일 없음)은 기준선만 저장하고 알림을 보내지 않는다.
    · 조회 실패 시 예외 → 직전 blog_state.json 유지.
    · 알림 전송 실패 시에도 상태를 저장하지 않아 다음 주기에 다시 시도한다.
    """
    posts = (fetcher or fetch_blog_posts)()
    old_state = load_blog_state()
    new_state, alerts = diff_blog_posts(old_state, posts)
    sent = 0
    if alerts:
        webhook, dedicated = get_blog_webhook_target()
        if webhook:
            # 블로그 전용 방(blog_webhook.txt)이든, 주식 웹훅(rsi_webhook.txt) 폴백이든
            # 주식 알림과 구분되는 '네이버 블로그' 이름·아이콘으로 보낸다.
            payload = {
                "username": BLOG_WEBHOOK_USERNAME,
                "avatar_url": BLOG_WEBHOOK_AVATAR_URL,
                "allowed_mentions": {"parse": []},
                "content": build_blog_alert_message(alerts)[:1900],
            }
            (sender or check.post_discord)(webhook, payload)
            sent = len(alerts)
        else:
            print("[블로그] 웹훅 미설정 — 알림은 건너뛰고 상태만 갱신")
    save_blog_state(new_state)
    return {"posts": len(posts), "alerts": len(alerts), "sent": sent, "first": old_state is None}


def _as_kst(now: datetime | None = None) -> datetime:
    """KST aware datetime 으로 (naive 면 KST 로 간주)."""
    t = now if now is not None else datetime.now(check.KST)
    if t.tzinfo is None:
        return t.replace(tzinfo=check.KST)
    return t.astimezone(check.KST)


def blog_in_window(now: datetime | None = None) -> bool:
    """KST 09:00~19:00 사이인지. 19:00:00~19:00:59 는 포함, 19:01~08:59 는 False(조회 안 함)."""
    t = _as_kst(now)
    mins = t.hour * 60 + t.minute
    return BLOG_WINDOW_START_HOUR * 60 <= mins <= BLOG_WINDOW_END_HOUR * 60


def blog_slots(day: date) -> list[datetime]:
    """그 KST 날짜의 블로그 확인 슬롯 시각들.

    09:00 부터 BLOG_WATCH_SECONDS(7200초=2시간) 간격으로 19:00 까지.
    기본값이면 09:00 · 11:00 · 13:00 · 15:00 · 17:00 · 19:00 — 하루 최대 6회.
    """
    start = datetime(day.year, day.month, day.day, BLOG_WINDOW_START_HOUR, 0, tzinfo=check.KST)
    end = start.replace(hour=BLOG_WINDOW_END_HOUR)
    step = timedelta(seconds=BLOG_WATCH_SECONDS)
    slots: list[datetime] = []
    cur = start
    while cur <= end:
        slots.append(cur)
        cur = cur + step
    return slots


def blog_next_check_at(now: datetime | None = None) -> datetime:
    """now(KST) 다음에 오는 블로그 확인 슬롯 시각. 19:00 슬롯 뒤에는 다음 날 09:00."""
    t = _as_kst(now)
    for offset in (0, 1):
        for slot in blog_slots(t.date() + timedelta(days=offset)):
            if slot > t:
                return slot
    day = t.date() + timedelta(days=1)
    return datetime(day.year, day.month, day.day, BLOG_WINDOW_START_HOUR, 0, tzinfo=check.KST)


def blog_watch_loop() -> None:
    """KST 09:00~19:00 사이 2시간 간격(09·11·13·15·17·19시)으로 네이버 블로그 새 댓글·공감을 확인하는 스레드 본체.

    · 19:01~08:59 창 밖에서는 API 를 부르지 않고 다음 09:00 슬롯까지 대기한다.
    · 블로그 토글이 꺼져 있으면 슬롯 시각에도 조회하지 않고 넘긴다.
    · 조회 실패 시에는 창 안이고 다음 정규 슬롯보다 이르면 BLOG_RETRY_SECONDS 뒤 재시도한다.
    """
    next_check = blog_next_check_at()
    while True:
        now = datetime.now(check.KST)
        wait_for = (next_check - now).total_seconds()
        if wait_for > 0:
            woken = _blog_wake.wait(wait_for)
            if woken:
                # 토글 등으로 깨면 일정을 다시 계산 (창 밖이면 다음 09:00 까지)
                _blog_wake.clear()
                next_check = blog_next_check_at(datetime.now(check.KST))
                continue
            now = datetime.now(check.KST)
            if now < next_check:  # 아직 슬롯 전이면 남은 시간만큼 다시 대기
                continue
        if blog_is_on():
            try:
                res = blog_check_once()
                tag = " (첫 기준선 저장)" if res.get("first") else ""
                print(f"[블로그] 확인 완료: 글 {res['posts']}개 · 새 반응 {res['alerts']}건 · 알림 {res['sent']}건{tag}")
                next_check = blog_next_check_at(now)
            except Exception as exc:
                print(f"[블로그] 확인 실패 (다음에 재시도): {exc}")
                retry_at = now + timedelta(seconds=BLOG_RETRY_SECONDS)
                nxt = blog_next_check_at(now)
                next_check = retry_at if (blog_in_window(retry_at) and retry_at < nxt) else nxt
        else:
            next_check = blog_next_check_at(now)


def start_blog_watcher() -> None:
    if os.environ.get("SEONSIM_BLOG_WATCH", "1") == "0":
        print("[블로그] 감시 꺼짐 (SEONSIM_BLOG_WATCH=0)")
        return
    print(f"[블로그] 감시 스레드 시작 · {'켜짐' if blog_is_on() else '꺼짐'} · "
          f"KST {BLOG_WINDOW_START_HOUR:02d}:00~{BLOG_WINDOW_END_HOUR:02d}:00 {BLOG_WATCH_SECONDS}초 간격")
    threading.Thread(target=blog_watch_loop, daemon=True, name="seonsim-blog").start()


# ---------------------------------------------------------------- v40: 네이버 블로그 상위노출 숫자 (통합검색 첫 페이지)
#  · 공기계가 하루 1~2회(기동 60초 후 1회 + 매일 KST 09:20 · 18:20) 로그인 없이 PC 통합검색
#    첫 페이지를 읽어, '블로그' 결과 목록 + '이미지' 블록에 걸린 우리 블로그 글(dja980 =
#    blog.naver.com/pocheon_car)을 고유 글번호로 합산해 blog_rank.json 에 저장한다.
#    (관리자 타일 `블로그 N` 과 같은 기준 — 블로그 홈 프로필 카드는 글번호가 없어 세지 않는다)
#  · v51: 핵심 키워드 4개(포천 차유리 · 포천 자동차유리 · 포천 중장비유리 · 포천 굴삭기유리)를
#    순차 조회해 키워드별 건수(keywords)와 합계(count)를 저장한다.
#  · 공개 저장소에 토큰·웹훅·PIN 은 넣지 않는다. blog_rank.json 은 기기 로컬 파일에만 둔다.
BLOG_RANK_FILE = BASE_DIR / "blog_rank.json"


# v51: 핵심 키워드 여러 개를 순차 조회해 합계(count)와 키워드별 건수(keywords)를 함께 저장한다.
#  · SEONSIM_BLOG_RANK_KEYWORDS (쉼표 구분)로 목록을 바꿀 수 있고, 기본값은 핵심 4개.
#  · 예전 SEONSIM_BLOG_RANK_KEYWORD(단일)만 지정된 환경은 그 키워드 1개로 하위 호환 동작한다.
BLOG_RANK_DEFAULT_KEYWORDS = ("포천 차유리", "포천 자동차유리", "포천 중장비유리", "포천 굴삭기유리")


def _blog_rank_env_keywords() -> tuple:
    multi = os.environ.get("SEONSIM_BLOG_RANK_KEYWORDS")
    if multi is not None:
        items = tuple(x.strip() for x in multi.split(",") if x.strip())
        if items:
            return items
    legacy = (os.environ.get("SEONSIM_BLOG_RANK_KEYWORD") or "").strip()
    if legacy and multi is None:
        return (legacy,)
    return BLOG_RANK_DEFAULT_KEYWORDS


BLOG_RANK_KEYWORDS = _blog_rank_env_keywords()
BLOG_RANK_LABEL = (BLOG_RANK_KEYWORDS[0] if len(BLOG_RANK_KEYWORDS) == 1
                   else f"핵심 {len(BLOG_RANK_KEYWORDS)}개")
BLOG_RANK_KEYWORD = BLOG_RANK_LABEL          # 하위 호환 별칭 (요약 라벨)
BLOG_RANK_KEYWORD_GAP = 1.0                   # 키워드 사이 간격(초) — 네이버 부하 방지
# v52: 네이버 PC 통합검색 1페이지의 '블로그 결과' 영역 코드.
#  2027-01-01 실측: 같은 페이지라도 키워드에 따라 우리 글이 urB_b1R 뿐 아니라
#  urB_boR · urB_coR 에 놓인다(셋 다 블로그 글 카드). 셋 다 세어야 실제 1페이지 노출과 맞는다.
BLOG_RANK_BLOG_AREAS = ("urB_b1R", "urB_boR", "urB_coR")
# v52: 측정 규칙 버전 — 규칙이 바뀌기 전 기록(rules 다름·없음)과는 변동을 비교하지 않는다.
BLOG_RANK_RULES_REV = 2
BLOG_RANK_BLOG_IDS = ("pocheon_car", "dja980")     # 블로그 주소(pocheon_car) · 네이버 아이디(dja980)
BLOG_RANK_SLOT_TIMES = ((9, 20), (18, 20))         # KST 09:20 · 18:20 하루 2회
BLOG_RANK_STARTUP_DELAY = 60                        # 기동 60초 후 1회
BLOG_RANK_TIMEOUT = 20.0
BLOG_RANK_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_BLOG_RANK_AREA_RE = re.compile(r'data-meta-area="([^"]+)"')
_BLOG_RANK_IMG_RE = re.compile(r'data-image-viewer-list="([^"]*)"')
_BLOG_RANK_LINK_RE = re.compile(r'blog\.naver\.com/([A-Za-z0-9_]+)/(\d+)')
_BLOG_RANK_POSTVIEW_RE = re.compile(r'blogId=([A-Za-z0-9_]+)[^"\']*?logNo=(\d+)')
_blog_rank_lock = threading.Lock()
_blog_rank_wake = threading.Event()
_blog_rank_last_slot = ""   # 중복 실행 방지 — 마지막으로 실행한 슬롯 키 (YYYY-MM-DDTHH:MM)

# v45: 상위노출 확인 연속 실패 차단기 — 3번 연속 실패하면 30분 → 1시간 → 2시간(상한) 쉰다.
#  · 쉬는 동안에는 네이버를 아예 부르지 않고 직전 값을 유지한다.
#  · 차단기가 열리는 순간 #에이전트 웹훅으로 1건만 알린다 (6시간 쿨다운).
BLOG_RANK_CB_THRESHOLD = 3
BLOG_RANK_CB_COOLDOWNS = (1800.0, 3600.0)   # 30분 → 60분 → 2배씩(상한 2시간)
BLOG_RANK_CB_MAX_COOLDOWN = 7200.0
BLOG_RANK_CB_NOTIFY_COOLDOWN = 6 * 3600.0
_BLOG_RANK_CB = check.CircuitBreaker(
    "blog_rank", BLOG_RANK_CB_THRESHOLD, BLOG_RANK_CB_COOLDOWNS, BLOG_RANK_CB_MAX_COOLDOWN)
_blog_rank_notify_state = {"last_at": 0.0, "count": 0}


def reset_blog_rank_breaker() -> None:
    """v45: 블로그 순위 차단기·알림 상태를 초기화 (테스트·수동 복구용)."""
    _BLOG_RANK_CB.reset()
    _blog_rank_notify_state["last_at"] = 0.0
    _blog_rank_notify_state["count"] = 0


def blog_rank_breaker_status(now=None) -> dict:
    """GET /status 용 블로그 순위 연속 실패 차단기 요약."""
    st = _BLOG_RANK_CB.snapshot(now)
    st["notify_count"] = int(_blog_rank_notify_state["count"])
    return st


def _notify_blog_rank_breaker(reason: str, cooldown_sec: float, sender=None) -> bool:
    """차단기가 열렸을 때 #에이전트 웹훅으로 1건만 알린다 (6시간 쿨다운)."""
    now = _BLOG_RANK_CB.clock_now()
    last = float(_blog_rank_notify_state.get("last_at") or 0.0)
    if last > 0 and (now - last) < BLOG_RANK_CB_NOTIFY_COOLDOWN:
        return False
    webhook = get_agent_webhook()
    if sender is None and not webhook:
        print("[블로그순위] #에이전트 웹훅 미설정 — 차단기 알림 건너뜀")
        return False
    mins = max(1, int(round(cooldown_sec / 60.0)))
    payload = {
        "allowed_mentions": {"parse": []},
        "content": (f"📝 블로그 순위 확인이 {BLOG_RANK_CB_THRESHOLD}번 연속 실패해 "
                    f"{mins}분간 쉬었다가 다시 확인합니다 · {str(reason or '')[:120]}"),
    }
    try:
        if sender is not None:
            sender(webhook, payload)
        else:
            check.post_discord(webhook, payload)
    except Exception as exc:  # noqa: BLE001
        print(f"[블로그순위] 차단기 알림 실패: {exc}")
        return False
    _blog_rank_notify_state["last_at"] = now
    _blog_rank_notify_state["count"] = int(_blog_rank_notify_state.get("count") or 0) + 1
    return True


def _blog_rank_breakdown(keywords) -> str:
    """v51: {키워드: 건수} → '포천 차유리 0 · 포천 자동차유리 2 · ...' 한 줄 요약."""
    if not isinstance(keywords, dict) or not keywords:
        return ""
    parts = []
    for k, v in keywords.items():
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            continue
        parts.append(f"{k} {int(v)}")
    return " · ".join(parts)


def _notify_blog_rank_change(keyword: str, prev_count: int, new_count: int,
                             checked_at: str, sender=None, keywords=None) -> bool:
    """v50: 상위노출 건수가 바뀌면 #네이버 방(블로그 웹훅)으로 한 줄만 알린다.

    · 블로그 댓글·공감 알림과 같은 대상(get_blog_webhook_target — 블로그 전용 웹훅,
      없으면 기존 주식 웹훅 폴백)으로 보낸다. #에이전트(get_agent_webhook)는 쓰지 않는다.
    · 증가/하락 문구는 실측 count 기준(prev_count → new_count). 실패해도 예외를 밖으로
      던지지 않아 blog_rank.json 저장을 막지 않는다.
    · v51: 키워드가 2개 이상이면 둘째 줄에 키워드별 건수를 덧붙인다.
      예) 📈 **블로그 노출 증가** · `핵심 4개` **6건 → 8건 (+2)** · 01-01 18:20
          포천 차유리 0 · 포천 자동차유리 2 · 포천 중장비유리 2 · 포천 굴삭기유리 2
    """
    try:
        diff = int(new_count) - int(prev_count)
        if diff > 0:
            head = f"📈 **블로그 노출 증가** · `{keyword}` **{prev_count}건 → {new_count}건 (+{diff})** · {checked_at}"
        elif diff < 0:
            head = f"📉 **블로그 노출 하락** · `{keyword}` **{prev_count}건 → {new_count}건 ({diff})** · {checked_at}"
        else:
            return False
        detail = _blog_rank_breakdown(keywords) if isinstance(keywords, dict) and len(keywords) > 1 else ""
        content = head + ("\n" + detail if detail else "")
        webhook, _dedicated = get_blog_webhook_target()
        if sender is None and not webhook:
            print("[블로그순위] 블로그 웹훅 미설정 — 노출 변동 알림 건너뜀")
            return False
        payload = {
            "username": BLOG_WEBHOOK_USERNAME,
            "avatar_url": BLOG_WEBHOOK_AVATAR_URL,
            "allowed_mentions": {"parse": []},
            "content": content[:1900],
        }
        if sender is not None:
            sender(webhook, payload)
        else:
            check.post_discord(webhook, payload)
        return True
    except Exception as exc:  # noqa: BLE001 — 디스코드 오류가 순위 저장을 막지 않는다
        print(f"[블로그순위] 노출 변동 알림 실패: {exc}")
        return False


def load_blog_rank() -> dict:
    """blog_rank.json → {count, checked_at, keyword, keywords, ok, error}. 없거나 깨졌으면 기본값.

    v51: keywords({키워드: 건수}) 를 함께 읽는다. keywords 가 없던 v50 이전 파일도
         빈 dict 로 안전하게 읽는다.
    v52: rules(측정 규칙 버전, 없으면 0) 도 읽는다.
    """
    base = {"count": None, "checked_at": "", "keyword": BLOG_RANK_LABEL,
            "keywords": {}, "rules": 0, "ok": False, "error": ""}
    try:
        if BLOG_RANK_FILE.exists():
            data = json.loads(BLOG_RANK_FILE.read_text(encoding="utf-8", errors="replace"))
            if isinstance(data, dict):
                out = dict(base)
                out["keywords"] = {}
                c = data.get("count")
                if isinstance(c, bool):
                    c = None
                if isinstance(c, (int, float)) and math.isfinite(c):
                    out["count"] = int(c)
                out["checked_at"] = str(data.get("checked_at") or "")
                out["keyword"] = str(data.get("keyword") or BLOG_RANK_LABEL)
                kw_raw = data.get("keywords")
                if isinstance(kw_raw, dict):
                    clean = {}
                    for k, v in kw_raw.items():
                        ks = str(k or "").strip()
                        if not ks or isinstance(v, bool):
                            continue
                        if isinstance(v, (int, float)) and math.isfinite(v) and v >= 0:
                            clean[ks] = int(v)
                    out["keywords"] = clean
                rv = data.get("rules")
                if not isinstance(rv, bool) and isinstance(rv, (int, float)) and math.isfinite(rv) and rv >= 0:
                    out["rules"] = int(rv)
                out["ok"] = bool(data.get("ok"))
                out["error"] = str(data.get("error") or "")
                return out
    except (OSError, ValueError):
        pass
    return base


def save_blog_rank(record: dict) -> None:
    tmp = BLOG_RANK_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, BLOG_RANK_FILE)


def blog_rank_public(record: dict | None = None) -> dict:
    """GET /blog_rank 공개 응답 — 숫자·시각·키워드·키워드별 건수만 (개인정보·문의·메모 등 없음)."""
    rec = record if record is not None else load_blog_rank()
    kws = rec.get("keywords")
    return {
        "ok": bool(rec.get("ok")),
        "count": rec.get("count"),
        "checked_at": str(rec.get("checked_at") or ""),
        "keyword": str(rec.get("keyword") or BLOG_RANK_LABEL),
        "keywords": dict(kws) if isinstance(kws, dict) else {},
    }


def blog_rank_status() -> dict:
    """GET /status 에 넣는 요약 (PIN 인증 필요 — error 포함)."""
    rec = load_blog_rank()
    kws = rec.get("keywords")
    return {
        "ok": bool(rec.get("ok")),
        "count": rec.get("count"),
        "checked_at": str(rec.get("checked_at") or ""),
        "keyword": str(rec.get("keyword") or BLOG_RANK_LABEL),
        "keywords": dict(kws) if isinstance(kws, dict) else {},
        "error": str(rec.get("error") or ""),
    }


def fetch_blog_rank_html(keyword: str | None = None, timeout: float = BLOG_RANK_TIMEOUT) -> str:
    """네이버 PC 통합검색 첫 페이지 HTML (로그인 없이 공개). 모바일 m.search 는 403 이라 PC 주소를 쓴다."""
    kw = (keyword or BLOG_RANK_KEYWORDS[0]).strip()
    url = "https://search.naver.com/search.naver?query=" + quote(kw)
    req = urllib.request.Request(url, headers={
        "User-Agent": BLOG_RANK_UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
        "Referer": "https://search.naver.com/",
    })
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        if status != 200:
            raise ValueError(f"네이버 검색 응답 오류 ({status})")
        raw = resp.read(4_000_000)
        if "gzip" in (resp.headers.get("Content-Encoding") or "").lower():
            raw = gzip.decompress(raw)
    text = raw.decode("utf-8", "replace")
    if len(text) < 20000 or "<html" not in text.lower():
        raise ValueError("네이버 검색 페이지가 비어 있음")
    return text


def _blog_rank_id_from_link(link: str, ids: set[str]) -> str:
    """링크에서 우리 블로그면 글번호를, 아니면 빈 문자열을 돌려준다."""
    m = _BLOG_RANK_LINK_RE.search(link or "")
    if m and m.group(1).lower() in ids:
        return m.group(2)
    m = _BLOG_RANK_POSTVIEW_RE.search(link or "")
    if m and m.group(1).lower() in ids:
        return m.group(2)
    return ""


def parse_blog_rank(html_text: str, blog_ids: tuple | list = BLOG_RANK_BLOG_IDS) -> list[str]:
    """네이버 통합검색 첫 페이지 HTML 에서 우리 블로그 글 노출 목록(고유 글번호)을 뽑는다.

    기준(관리자 타일 `블로그 N` 과 동일):
      · 첫 페이지 '블로그' 결과 영역(urB_b1R · v52 보완: urB_boR · urB_coR) 의 글 링크
      · 같은 페이지 '이미지' 블록(data-image-viewer-list, data-meta-area="urB_imM") 에 걸린 우리 글
    고유 글번호로 합산한다. 블로그 홈 프로필 카드(글번호 없음)는 세지 않는다.
    """
    ids = {str(x).lower() for x in (blog_ids or BLOG_RANK_BLOG_IDS)}
    text = html_text or ""
    posts: list[str] = []

    def add(pid: str) -> None:
        pid = str(pid or "").strip()
        if pid and pid not in posts:
            posts.append(pid)

    areas = [(m.start(), m.group(1)) for m in _BLOG_RANK_AREA_RE.finditer(text)]

    def area_at(pos: int) -> str:
        last = ""
        for p, a in areas:
            if p > pos:
                break
            last = a
        return last

    # 1) '블로그' 결과 목록 앵커 (글 링크만 — 프로필 카드 링크는 글번호가 없어 걸리지 않는다)
    #    v52: 통합검색 1페이지의 블로그 결과 영역(urB_b1R · urB_boR · urB_coR)을 모두 센다
    for m in re.finditer(r'<a\b[^>]*?href=["\']https?://(?:www\.)?blog\.naver\.com/([A-Za-z0-9_]+)/(\d+)["\']', text):
        if m.group(1).lower() not in ids:
            continue
        if areas and area_at(m.start()) not in BLOG_RANK_BLOG_AREAS:
            continue
        add(m.group(2))

    # 2) '이미지' 블록(data-image-viewer-list) — HTML 엔티티로 인코딩된 JSON 배열
    for m in _BLOG_RANK_IMG_RE.finditer(text):
        if areas and area_at(m.start()) != "urB_imM":
            continue
        raw = html.unescape(m.group(1))
        try:
            arr = json.loads(raw)
        except ValueError:
            arr = None
        if isinstance(arr, list):
            for it in arr:
                if isinstance(it, dict):
                    add(_blog_rank_id_from_link(str(it.get("link") or ""), ids))
        else:
            for lm in _BLOG_RANK_LINK_RE.finditer(raw):
                if lm.group(1).lower() in ids:
                    add(lm.group(2))
            for lm in _BLOG_RANK_POSTVIEW_RE.finditer(raw):
                if lm.group(1).lower() in ids:
                    add(lm.group(2))
    return posts


def blog_rank_slots(day: date) -> list[datetime]:
    """그 KST 날짜의 상위노출 확인 슬롯 시각들 — 기본 09:20 · 18:20 하루 2회."""
    return [datetime(day.year, day.month, day.day, h, m, tzinfo=check.KST) for h, m in BLOG_RANK_SLOT_TIMES]


def blog_rank_slot_key(dt: datetime) -> str:
    return _as_kst(dt).strftime("%Y-%m-%dT%H:%M")


def blog_rank_next_slot(now: datetime | None = None) -> datetime:
    """now(KST) 보다 엄격히 뒤에 오는 다음 09:20 · 18:20 슬롯."""
    t = _as_kst(now)
    for offset in (0, 1):
        for slot in blog_rank_slots(t.date() + timedelta(days=offset)):
            if slot > t:
                return slot
    d = t.date() + timedelta(days=1)
    h, m = BLOG_RANK_SLOT_TIMES[0]
    return datetime(d.year, d.month, d.day, h, m, tzinfo=check.KST)


def blog_rank_slot_due(next_slot: datetime, now: datetime | None, last_slot_key: str) -> str | None:
    """예약한 슬롯 시각이 됐고 아직 그 슬롯을 실행하지 않았으면 슬롯 키, 아니면 None (중복 실행 방지)."""
    if _as_kst(now) < _as_kst(next_slot):
        return None
    key = blog_rank_slot_key(next_slot)
    return None if key == (last_slot_key or "") else key


def blog_rank_check_once(fetcher=None, now: datetime | None = None, sender=None, sleep_fn=None) -> dict:
    """상위노출 1회 확인 → blog_rank.json 저장. 실패하면 직전 성공 값(count·checked_at·keywords)을 유지한다.

    v45: 연속 3번 실패하면 차단기가 열려 30분 → 1시간 → 2시간(상한) 쉰다.
         쉬는 동안에는 네이버를 아예 부르지 않고 직전 값을 그대로 돌려준다.
         차단기가 열리는 순간 #에이전트 웹훅으로 1건만 알린다 (6시간 쿨다운).
    v51: 핵심 키워드(BLOG_RANK_KEYWORDS)를 순서대로 하나씩 조회해(사이 1초) 키워드별 건수
         keywords 를 만들고, 합계 count 를 저장한다. 하나라도 실패하면 그 자리에서 멈추고
         전체를 실패(ok=False)로 본다 — 일부만 잡힌 합계로 가짜 하락 알림이 가지 않게 한다.
    """
    with _blog_rank_lock:
        prev = load_blog_rank()
        t = _as_kst(now)
        keywords = tuple(BLOG_RANK_KEYWORDS)
        label = BLOG_RANK_LABEL
        sleep = sleep_fn if sleep_fn is not None else (None if fetcher is not None else time.sleep)
        if not _BLOG_RANK_CB.allow():
            retry = int(math.ceil(_BLOG_RANK_CB.retry_after()))
            rec = {
                "count": prev.get("count"),
                "checked_at": prev.get("checked_at") or "",
                "keyword": prev.get("keyword") or label,
                "keywords": dict(prev.get("keywords") or {}),
                "rules": int(prev.get("rules") or 0),
                "ok": False,
                "error": (prev.get("error") or f"차단기 열림 ({_BLOG_RANK_CB.reason})")[:200],
                "skipped": True,
                "circuit_open": True,
                "retry_after_sec": retry,
            }
            print(f"[블로그순위] 차단기 열림 — {retry}초 동안 확인을 건너뜁니다 ({_BLOG_RANK_CB.reason})")
            return rec
        measured = False
        failed_kw = ""
        try:
            counts: dict = {}
            for idx, kw in enumerate(keywords):
                if idx > 0 and sleep is not None:
                    sleep(BLOG_RANK_KEYWORD_GAP)
                failed_kw = kw
                page = (fetcher or fetch_blog_rank_html)(kw)
                posts = parse_blog_rank(page, BLOG_RANK_BLOG_IDS)
                counts[kw] = len(posts)
                failed_kw = ""
            total = sum(counts.values())
            record = {
                "count": total,
                "checked_at": t.strftime("%m-%d %H:%M"),
                "keyword": label,
                "keywords": counts,
                "rules": BLOG_RANK_RULES_REV,
                "ok": True,
                "error": "",
            }
            measured = True
            _BLOG_RANK_CB.record_success()
            detail = _blog_rank_breakdown(counts) if len(counts) > 1 else ""
            print(f"[블로그순위] '{label}' 상위노출 {total}건 ({t.strftime('%m-%d %H:%M')})"
                  + (f" · {detail}" if detail else ""))
        except Exception as exc:  # noqa: BLE001 — 실패해도 패널을 막지 않는다
            err = f"{failed_kw}: {exc}" if failed_kw else str(exc)
            record = {
                "count": prev.get("count"),
                "checked_at": prev.get("checked_at") or "",
                "keyword": prev.get("keyword") or label,
                "keywords": dict(prev.get("keywords") or {}),
                "rules": int(prev.get("rules") or 0),
                "ok": False,
                "error": err[:200],
            }
            just_opened = _BLOG_RANK_CB.record_failure(record["error"])
            if just_opened:
                cooldown = _BLOG_RANK_CB.retry_after() or BLOG_RANK_CB_COOLDOWNS[0]
                record["circuit_open"] = True
                record["retry_after_sec"] = int(math.ceil(cooldown))
                _notify_blog_rank_breaker(record["error"], cooldown, sender=sender)
            print(f"[블로그순위] 확인 실패 (직전 값 유지): {record['error']}")
        try:
            save_blog_rank(record)
        except OSError as exc:
            record["error"] = (record.get("error") or f"저장 실패: {exc}")[:200]
        # v50: 성공적으로 측정됐고, 직전 성공값(같은 키워드·정수 count)이 있으며, 건수가 바뀐 경우에만 알린다.
        #  · 첫 측정(prev.count None)·같은 값·조회/파싱 실패·키워드 변경 때는 보내지 않는다.
        #  · v51: 라벨이 '포천 차유리' → '핵심 4개' 로 바뀌는 첫 전환은 키워드 불일치라 알림이 나가지 않는다.
        #  · v52: 측정 규칙(rules)이 바뀌기 전 기록과도 비교하지 않는다(같은 라벨이라도 기준이 달라 가짜 변동 방지).
        prev_count = prev.get("count")
        prev_ok = bool(prev.get("ok"))
        prev_keyword = str(prev.get("keyword") or "")
        prev_rules = int(prev.get("rules") or 0)
        if (measured and prev_ok and isinstance(prev_count, int) and not isinstance(prev_count, bool)
                and prev_keyword == label and prev_rules == BLOG_RANK_RULES_REV
                and record.get("count") != prev_count):
            try:
                _notify_blog_rank_change(label, prev_count, record["count"], record["checked_at"],
                                         sender=sender, keywords=record.get("keywords"))
            except Exception as exc:  # noqa: BLE001
                print(f"[블로그순위] 노출 변동 알림 오류: {exc}")
        return record


def blog_rank_watch_loop() -> None:
    """v40: 기동 60초 후 1회 + 매일 KST 09:20 · 18:20 상위노출 확인 스레드 본체.

    · 슬롯 시각을 넘겨 깨어나면(기기 잠자기 등) 한 번 보정 확인하고 다음 슬롯으로 넘어간다.
    · 같은 슬롯 키로는 두 번 실행하지 않는다(중복 실행 방지).
    · v45: 연속 실패 차단기가 열리면 쉼이 끝날 때까지 아무것도 안 하고 잔다.
           쉼이 끝나면 확인 요청 1번만 보내 성공하면 초기화, 실패하면 쉼을 한 단계 늘린다.
    """
    global _blog_rank_last_slot
    if BLOG_RANK_STARTUP_DELAY > 0:
        if _blog_rank_wake.wait(BLOG_RANK_STARTUP_DELAY):
            _blog_rank_wake.clear()
    try:
        blog_rank_check_once()
    except Exception as exc:  # noqa: BLE001
        print(f"[블로그순위] 기동 확인 오류: {exc}")
    next_slot = blog_rank_next_slot(datetime.now(check.KST))
    while True:
        now = _as_kst()
        retry_wait = _BLOG_RANK_CB.retry_after()   # 차단기가 열려 있으면 남은 쉼(초)
        if retry_wait > 0:
            woken = _blog_rank_wake.wait(min(retry_wait, 3600.0))
            if woken:
                _blog_rank_wake.clear()
            continue
        if _BLOG_RANK_CB.needs_probe():
            # 쉼이 끝난 뒤 확인 요청 1회 — 성공하면 초기화, 실패하면 쉼을 한 단계 늘린다
            try:
                blog_rank_check_once()
            except Exception as exc:  # noqa: BLE001
                print(f"[블로그순위] 차단기 확인 요청 오류: {exc}")
            next_slot = blog_rank_next_slot(datetime.now(check.KST))
            continue
        wait = (next_slot - now).total_seconds()
        if wait > 0:
            woken = _blog_rank_wake.wait(min(wait, 3600.0))
            if woken:
                _blog_rank_wake.clear()
            continue
        key = blog_rank_slot_due(next_slot, now, _blog_rank_last_slot)
        if key:
            try:
                blog_rank_check_once()
            except Exception as exc:  # noqa: BLE001
                print(f"[블로그순위] 예약 확인 오류: {exc}")
            _blog_rank_last_slot = key
        next_slot = blog_rank_next_slot(max(now, next_slot) + timedelta(seconds=1))


def start_blog_rank_watcher() -> None:
    if os.environ.get("SEONSIM_BLOG_RANK_WATCH", "1") == "0":
        print("[블로그순위] 감시 꺼짐 (SEONSIM_BLOG_RANK_WATCH=0)")
        return
    print(f"[블로그순위] 스레드 시작 · {BLOG_RANK_LABEL}({' · '.join(BLOG_RANK_KEYWORDS)}) · 기동 {BLOG_RANK_STARTUP_DELAY}초 후 1회 + 매일 KST "
          + " · ".join(f"{h:02d}:{m:02d}" for h, m in BLOG_RANK_SLOT_TIMES))
    threading.Thread(target=blog_rank_watch_loop, daemon=True, name="seonsim-blog-rank").start()


# ---------------------------------------------------------------- v17 백테스팅 데이터 캐시 (ticker, tf) 별 15분

BT_CACHE_TTL = 900  # 15분
BT_CACHE_MAX = 120
_bt_cache: dict[tuple[str, str], tuple[float, dict]] = {}
_bt_cache_lock = threading.Lock()


def _bt_fetch_bars(symbol: str, tf: str) -> dict:
    """(티커, tf) 별 야후 과거 봉 데이터를 15분 동안 메모리에 캐시해 둔다.

    tf: 240m · 1d · 1wk · 1mo (고점 대비 하락률 백테스팅도 1d 데이터를 같이 쓴다)
    같은 종목·봉을 다시 눌러도 야후를 다시 부르지 않아 빠르게 응답한다.
    """
    key = (symbol, tf)
    now = time.time()
    with _bt_cache_lock:
        hit = _bt_cache.get(key)
        if hit is not None and now - hit[0] < BT_CACHE_TTL:
            return hit[1]
    data = check.fetch_backtest_bars(symbol, tf)
    with _bt_cache_lock:
        _bt_cache[key] = (time.time(), data)
        if len(_bt_cache) > BT_CACHE_MAX:
            for old_key in sorted(_bt_cache, key=lambda k: _bt_cache[k][0])[:len(_bt_cache) - BT_CACHE_MAX]:
                _bt_cache.pop(old_key, None)
    return data


HTML_PAGE = """<!doctype html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<title>선심 · RSI 리모컨</title>
<style>
  *{box-sizing:border-box;font-family:-apple-system,BlinkMacSystemFont,"Noto Sans KR",sans-serif}
  body{margin:0;background:#111318;color:#f1f3f5;min-height:100vh;display:flex;justify-content:center;padding:12px}
  .wrap{width:100%;max-width:460px}
  .card{background:#1b1f27;border:1px solid #2b313d;border-radius:18px;padding:12px;margin-bottom:10px}
  .bar{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px}
  .mini{display:flex;align-items:center;gap:3px;border-radius:12px;padding:8px 4px;cursor:pointer;border:1.5px solid #2b313d;background:#151820;text-align:left;color:#f1f3f5;transition:.12s;min-width:0;-webkit-touch-callout:none;-webkit-user-select:none;user-select:none}
  .mini:active{transform:scale(.97)}
  .mini.on{background:#143524;border-color:#22c55e}
  .mini.off{background:#241c21;border-color:#ef444488}
  .mini.idle{background:#151820;border-color:#2b313d}
  .ico{width:22px;height:22px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-weight:800;font-size:11px;flex-shrink:0}
  .mini.on .ico{background:#22c55e;color:#052e16}
  .mini.off .ico{background:#ef4444;color:#fff}
  .mini.idle .ico{background:#3b4557;color:#e2e8f0}
  .mini .mtx{min-width:0}
  .m-name{font-size:11px;font-weight:800;line-height:1.2;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .m-row{display:flex;align-items:baseline;gap:3px;min-width:0}
  .m-cnt{font-size:11px;font-weight:800;line-height:1.2;color:#60a5fa;flex-shrink:0}
  .m-cnt:empty{display:none}
  .m-st{font-size:9px;margin-top:1px;white-space:nowrap}
  .mini.idle .m-st{color:#9ca3af}
  @media (max-width:345px){
    .bar{gap:3px}
    .mini{padding:7px 3px;gap:2px}
    .ico{width:17px;height:17px;font-size:9px}
    .m-name{font-size:9.5px}
    .m-cnt{font-size:9.5px}
    .m-st{font-size:8.5px}
  }
  .autohint{font-size:9.5px;color:#6b7280;text-align:right;margin-top:5px;line-height:1.2;letter-spacing:-.1px}
  .mini.on .m-st{color:#4ade80}
  .mini.off .m-st{color:#f87171}
  .head{display:flex;justify-content:space-between;align-items:center;margin-bottom:2px}
  .title{font-size:15px;font-weight:800}
  .muted{font-size:11px;color:#9ca3af}
  .cfg{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
  .cfg-row{display:flex;align-items:center;gap:4px;background:#141821;border:1px solid #2b313d;border-radius:10px;padding:4px 6px;flex:1 1 158px;min-width:0}
  .cfg-row.full{flex:1 1 100%}
  .cfg-row label{font-size:10px;color:#9ca3af;white-space:nowrap}
  .cfg-row input{width:44px;padding:6px 2px;border-radius:7px;border:1px solid #374151;background:#0f1217;color:#fff;font-size:12px;text-align:center;margin:0;min-width:0}
  .cfg-row input.wide{width:100%;flex:1;text-align:left;padding:6px 7px}
  .cfg-row button{border:0;border-radius:7px;background:#2b313d;color:#e5e7eb;padding:6px 7px;font-size:11px;font-weight:700;cursor:pointer;white-space:nowrap;flex-shrink:0}
  .cfg-row button.blue{background:#2563eb;color:#fff}
  table{width:100%;border-collapse:collapse;margin-top:6px;font-size:11px;table-layout:fixed}
  col.c-tk{width:94px}
  col.c-del{width:18px}
  th,td{padding:4px 1px;text-align:right;border-bottom:1px solid #262b35;white-space:nowrap;overflow:hidden}
  th:first-child,td:first-child{text-align:left}
  th{color:#9ca3af;font-size:10px;font-weight:700;padding-bottom:4px}
  td{vertical-align:middle}
  .rnum{line-height:1.15}
  .rdiff{font-size:9.5px;color:#9ca3af;line-height:1.1;margin-top:1px}
  @media (max-width:345px){
    col.c-tk{width:86px}
    col.c-del{width:15px}
    th,td{padding:4px 0}
    .rdiff{font-size:8.5px;letter-spacing:-.2px}
    .rnum{font-size:10.5px}
  }
  .tk{display:inline-block;padding:2px 4px;border-radius:6px;font-weight:800;font-size:11px;line-height:1.25;max-width:100%;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;vertical-align:middle}
  .delbtn{border:0;background:transparent;color:#6b7280;font-size:15px;font-weight:700;cursor:pointer;padding:2px 3px;line-height:1}
  .delbtn:active{color:#ef4444}
  input{width:100%;padding:10px;border-radius:10px;border:1px solid #374151;background:#0f1217;color:#fff;font-size:12px;margin:6px 0}
  textarea#nexonKeyInput{width:100%;box-sizing:border-box;padding:10px;border-radius:10px;border:1px solid #374151;background:#0f1217;color:#fff;font-size:11px;line-height:1.45;margin:6px 0;resize:vertical;min-height:52px;font-family:monospace;word-break:break-all}
  .btn-sub{width:100%;border:0;border-radius:10px;background:#2b313d;color:#e5e7eb;padding:10px;font-size:12px;font-weight:700;cursor:pointer}
  .link-row{display:flex;justify-content:space-between;align-items:center;gap:8px;font-size:11px;color:#9ca3af;margin-top:6px}
  .link-row a{color:#60a5fa;text-decoration:none;word-break:break-all}
  .pill{border:0;border-radius:8px;background:#2b313d;color:#e5e7eb;padding:5px 9px;font-size:11px;font-weight:700;cursor:pointer;flex-shrink:0}
  .cfgmsg{font-size:11px;color:#93c5fd;min-height:15px;margin-top:4px}
  details.cfset{background:#1b1f27;border:1px solid #2b313d;border-radius:14px;padding:8px 12px;margin-bottom:10px}
  details.cfset summary{cursor:pointer;font-size:12px;color:#9ca3af;font-weight:700;list-style:none;padding:2px 0;user-select:none}
  details.cfset summary::-webkit-details-marker{display:none}
  details.cfset summary::before{content:"▸ ";color:#6b7280}
  details.cfset[open] summary::before{content:"▾ "}
  details.cfset summary.cfsum{display:flex;align-items:center;gap:6px}
  details.cfset summary.cfsum .cfsum-title{flex:1;color:#d1d5db;font-size:12.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .cfstate{font-size:10.5px;font-weight:700;color:#6b7280;white-space:nowrap;flex-shrink:0}
  .cfstate.on{color:#4ade80}
  .cfstate.off{color:#f87171}
  .cfbtns{display:flex;justify-content:flex-end;margin-top:6px}
  details.cfset .cfbody{margin-top:6px}
  details.cfset .hint{font-size:10.5px;color:#9ca3af;line-height:1.5;margin:2px 0 4px}
  .blogwh{margin-top:8px}
  .blogwh-label{font-size:10px;color:#9ca3af;line-height:1.3;margin-bottom:3px}
  .blogwh-label .muted{color:#6b7280;font-size:9.5px}
  .blogwh-dot{font-weight:800;color:#6b7280}
  .blogwh-dot.on{color:#4ade80}
  .blogwh-row{display:flex;align-items:center;gap:6px}
  .blogwh-row input{flex:1;width:auto;min-width:0;margin:0;padding:8px;font-size:11px}
  .blogwh-row input.saved{border-color:#22c55e}
  .blogwh-row .pill{padding:8px 9px}
  /* v49: RSI 헤더 탭으로 수동 펼침/접힘 · rsi_running 에 따라 자동 접힘 */
  .rsihead{cursor:pointer;user-select:none;-webkit-user-select:none;-webkit-tap-highlight-color:transparent}
  .rsihead:active{opacity:.7}
  .rchev{display:inline-block;width:13px;color:#6b7280;font-size:12px;font-weight:700}
  .rsihead-r{display:flex;align-items:center;gap:6px;flex-shrink:0}
  .rstate{font-size:10px;font-weight:700;white-space:nowrap;color:#9ca3af}
  .rstate.off{color:#f87171}
  .rstate.on{color:#4ade80}
  #rsiBody[hidden]{display:none}
  /* v49: 블로그 버튼 롱프레스 → 블로그 전용 웹훅 모달 */
  .bwhmodal .bwhico{font-size:22px;line-height:1;margin-bottom:4px}
  .bwhstate{display:inline-flex;align-items:center;gap:4px;margin-top:7px;font-size:11.5px;font-weight:800;color:#9ca3af}
  .bwhstate.on{color:#4ade80}
  .bwhmodal input{margin:10px 0 0;text-align:left;font-size:12px}
  .bwhmodal input.saved{border-color:#22c55e}
  .bwhmodal .rldesc{margin-top:5px}
  .bwhmodal .cfgmsg{text-align:left;margin-top:4px}
  .toast{position:fixed;left:50%;bottom:26px;transform:translateX(-50%) translateY(8px);max-width:86vw;background:#1f2937;border:1px solid #374151;color:#e5e7eb;font-size:12px;font-weight:700;padding:9px 14px;border-radius:999px;box-shadow:0 8px 24px rgba(0,0,0,.5);opacity:0;pointer-events:none;transition:opacity .18s,transform .18s;z-index:80;text-align:center;line-height:1.35}
  .toast.show{opacity:1;transform:translateX(-50%) translateY(0)}
  button.tk.tkc{appearance:none;-webkit-appearance:none;background:transparent;border:0;margin:0;padding:2px 4px;color:inherit;font-family:inherit;font-weight:800;font-size:11px;line-height:1.25;box-shadow:none;cursor:pointer;-webkit-tap-highlight-color:transparent}
  button.tk.tkc:active{opacity:.65}
  button.rcell{appearance:none;-webkit-appearance:none;display:block;width:100%;margin:0;padding:0;border:0;border-radius:0;background:transparent;color:inherit;font:inherit;line-height:inherit;text-align:right;box-shadow:none;cursor:pointer;-webkit-tap-highlight-color:transparent}
  button.rcell:active{opacity:.55}
  body.btopen{overflow:hidden}
  .btov{position:fixed;inset:0;z-index:60;background:rgba(5,8,14,.8);display:none;align-items:center;justify-content:center;padding:12px}
  .btov.show{display:flex}
  .btmodal{width:100%;max-width:430px;max-height:88vh;background:#141a24;border:1px solid #2e3644;border-radius:16px;display:flex;flex-direction:column;overflow:hidden;box-shadow:0 18px 50px rgba(0,0,0,.6)}
  .bthead{display:flex;align-items:flex-start;gap:8px;padding:11px 12px 9px;border-bottom:1px solid #232a36;flex-shrink:0}
  .bttitle{flex:1;min-width:0;font-size:13.5px;font-weight:800;line-height:1.3;color:#f1f3f5;word-break:keep-all}
  .btclose{border:0;background:#232a36;color:#cbd5e1;font-size:11px;font-weight:700;border-radius:9px;padding:6px 9px;cursor:pointer;flex-shrink:0;white-space:nowrap;font-family:inherit}
  .btclose:active{background:#334155}
  .btbody{padding:10px 12px 14px;overflow-y:auto;-webkit-overflow-scrolling:touch;font-size:12px;color:#e5e7eb;line-height:1.45}
  .btloading{padding:26px 0;text-align:center;color:#93c5fd;font-size:12.5px;font-weight:700}
  .btloading span{display:block;margin-top:5px;color:#6b7280;font-size:10.5px;font-weight:400}
  .btmsg{margin:8px 0 2px;padding:8px 10px;border-radius:10px;background:#1d2635;border:1px solid #2b3a52;color:#bfdbfe;font-size:11.5px;line-height:1.45;word-break:keep-all}
  .btsub{font-size:11.5px;font-weight:700;color:#e5e7eb;line-height:1.4}
  .btcond{margin-top:2px;font-size:10.5px;color:#9ca3af;line-height:1.45}
  .btcounts{margin-top:1px;font-size:10.5px;color:#6b7280}
  .btbest{margin-top:9px;padding:9px 10px;border-radius:12px;background:linear-gradient(180deg,#14251c,#111a16);border:1px solid #1f5138}
  .btbest-h{font-size:11px;color:#86efac;font-weight:700}
  .btbest-h span{font-size:15px;font-weight:900;color:#4ade80;margin-left:3px}
  .btbest-g{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;margin-top:7px}
  .btbest-g div{min-width:0}
  .btbest-g b{display:block;font-size:15px;font-weight:900;color:#f8fafc;line-height:1.2;white-space:nowrap}
  .btbest-g b.pos{color:#4ade80}
  .btbest-g b.neg{color:#f87171}
  .btbest-g span{display:block;margin-top:1px;font-size:9.5px;color:#9ca3af;white-space:nowrap}
  .btbest-r{margin-top:7px;font-size:10.5px;color:#cbd5e1;white-space:nowrap}
  .bttab{width:100%;border-collapse:collapse;table-layout:fixed;margin-top:8px;font-size:11px}
  .bttab th,.bttab td{padding:5px 2px;border-bottom:1px solid #222a36;text-align:right;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;vertical-align:middle}
  .bttab th{color:#9ca3af;font-size:9.5px;font-weight:700;padding-top:2px}
  .bttab th:first-child,.bttab td:first-child{text-align:left}
  .bttab tr.rec td{background:#16241d}
  .bttab td:first-child{padding-left:3px}
  .bttab td:last-child,.bttab th:last-child{padding-right:3px}
  .bttab .btstar{color:#4ade80;margin-right:2px}
  .bttab .btmin{font-size:9px;color:#6b7280;line-height:1.15}
  .bttab td.pos{color:#4ade80}
  .bttab td.neg{color:#f87171}
  .btsect{margin-top:12px;font-size:11.5px;font-weight:800;color:#e5e7eb}
  .btsect span{font-weight:400;font-size:10px;color:#6b7280}
  .btex{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:5px 1px;border-bottom:1px solid #1e2530;font-size:11.5px}
  .btex span{color:#9ca3af;font-variant-numeric:tabular-nums}
  .btex b{font-weight:800;white-space:nowrap}
  .btex b.win{color:#4ade80}
  .btex b.loss{color:#f87171}
  .btex b.open{color:#93c5fd}
  .btnote{margin-top:10px;font-size:10px;color:#6b7280;line-height:1.4}
  .btfoot{margin-top:10px;padding-top:8px;border-top:1px dashed #232a36;font-size:9.5px;color:#6b7280;line-height:1.5;word-break:keep-all}
  .rlov{position:fixed;inset:0;z-index:70;background:rgba(5,8,14,.8);display:none;align-items:center;justify-content:center;padding:18px}
  .rlov.show{display:flex}
  .rlmodal{width:100%;max-width:320px;background:#141a24;border:1px solid #2e3644;border-radius:16px;padding:18px 16px 14px;box-shadow:0 18px 50px rgba(0,0,0,.6);text-align:center}
  .rlico{font-size:26px;line-height:1;margin-bottom:6px}
  .rltitle{font-size:15px;font-weight:800;color:#f1f3f5;line-height:1.3;word-break:keep-all}
  .rldesc{margin-top:6px;font-size:11.5px;color:#9ca3af;line-height:1.5;word-break:keep-all}
  .rlbtns{display:flex;gap:8px;margin-top:14px}
  .rlbtns button{flex:1;border:0;border-radius:11px;padding:11px 8px;font-size:13px;font-weight:800;cursor:pointer;font-family:inherit}
  .rlcancel{background:#2b313d;color:#e5e7eb}
  .rlok{background:#22c55e;color:#052e16}
  .rlok:disabled{opacity:.6}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div class="bar">
      <button id="botMini" class="mini off" onclick="toggle('bot')">
        <div class="ico">♪</div>
        <div class="mtx"><div class="m-name">선심봇</div><div id="botSt" class="m-st">● 꺼짐</div></div>
      </button>
      <button id="rsiMini" class="mini off" onclick="toggle('rsi')">
        <div class="ico">R</div>
        <div class="mtx"><div class="m-name">1분 RSI</div><div id="rsiSt" class="m-st">● 꺼짐</div></div>
      </button>
      <button id="blogMini" class="mini off" type="button" aria-label="블로그 켜기/끄기 · 길게 누르면 웹훅 설정">
        <div class="ico">B</div>
        <div class="mtx"><div class="m-name">블로그</div><div id="blogSt" class="m-st">● 꺼짐</div></div>
      </button>
      <button id="reelsMini" class="mini idle" onclick="askReels()">
        <div class="ico">▶</div>
        <div class="mtx"><div class="m-row"><div class="m-name">릴스</div><div id="reelsCnt" class="m-cnt"></div></div><div id="reelsSt" class="m-st">● 대기</div></div>
      </button>
    </div>
    <div class="autohint">블로그 09~19시 2시간마다 확인<span id="blogRankHint"></span></div>
    <div id="tokenBox" style="margin-top:8px;display:none">
      <input id="tokenInput" type="password" placeholder="디스코드 봇 토큰 붙여넣기 (1회)">
      <button class="btn-sub" onclick="saveSecret('token')">토큰 저장</button>
    </div>
  </div>

  <div class="card" id="rsiCard">
    <div class="head rsihead" id="rsiHead" role="button" tabindex="0" aria-expanded="true" aria-controls="rsiBody" onclick="toggleRsiBody()">
      <div class="title"><span id="rsiChev" class="rchev">▾</span>📈 1분 주식 RSI</div>
      <div class="rsihead-r"><span id="rsiBodyState" class="rstate"></span><span id="rsiTime" class="muted">대기 중</span></div>
    </div>
    <div id="rsiBody">
      <div class="cfg">
        <div class="cfg-row">
          <label for="thInput">알림 기준</label>
          <input id="thInput" type="number" inputmode="decimal" step="0.5" min="1" max="99" aria-label="RSI 알림 기준">
          <button onclick="saveThreshold()">저장</button>
        </div>
        <div class="cfg-row">
          <label for="ddInput">고점대비</label>
          <input id="ddInput" type="number" inputmode="decimal" step="0.5" max="0" placeholder="-10" title="고점 대비 -10%부터 5%마다 계단식 알림 (0/빈칸이면 끔)" aria-label="고점 대비 하락 알림 시작 기준">
          <label>%</label>
          <button onclick="saveDdThreshold()">저장</button>
        </div>
        <div class="cfg-row full">
          <input id="symInput" class="wide" type="text" placeholder="종목 추가 (예: 삼성전자, TSLA)" autocapitalize="characters" aria-label="종목 이름·티커 입력">
          <button class="blue" onclick="addSymbol()">+ 추가</button>
        </div>
      </div>
      <div id="cfgMsg" class="cfgmsg"></div>
      <div id="rsiTable"></div>
      <div id="whBox" style="margin-top:8px;display:none">
        <input id="whInput" type="password" placeholder="디스코드 웹훅 주소 (고점대비 알림용 1회)">
        <button class="btn-sub" onclick="saveSecret('webhook')">웹훅 저장</button>
      </div>
    </div>
  </div>

  <details class="cfset" id="cfSet">
    <summary class="cfsum">
      <span class="cfsum-title">📱 접속 주소 · 고정 도메인 설정</span>
      <span id="cfSumState" class="cfstate off">외부주소 꺼짐</span>
    </summary>
    <div class="cfbody">
      <div class="link-row">
        <span>와이파이: <a id="lanLink" href="#">-</a></span>
      </div>
      <div class="link-row" id="cfRow" style="display:none">
        <span>밖에서: <a id="cfLink" href="#" target="_blank">-</a></span>
        <button class="pill" onclick="copyCf()">복사</button>
      </div>
      <div class="cfbtns">
        <button id="cfBtn" class="pill" onclick="toggleTunnel()">외부주소 켜기</button>
      </div>
      <div class="hint">Cloudflare Named Tunnel 토큰을 넣으면 주소가 바뀌지 않는 고정 도메인으로 연결해요. 비우고 저장하면 임시 주소(trycloudflare.com)로 돌아갑니다.</div>
      <input id="cfTokenInput" type="password" placeholder="Cloudflare 터널 토큰 붙여넣기" autocomplete="off">
      <button class="btn-sub" onclick="saveCfToken()">토큰 저장</button>
      <div id="cfTokenState" class="muted" style="margin-top:6px">○ 미설정 (임시 주소 사용)</div>
      <div class="nexset">
        <div class="hint" style="margin-top:12px;padding-top:10px;border-top:1px solid #2b313d">🎮 서든어택 <b>!!조회</b> 에 쓰는 NEXON Open API 키예요. 여러 개면 줄바꿈이나 쉼표로 구분해 한 번에 넣으면 키마다 나눠 병렬로 조회해요. 저장하면 선심봇을 다시 켜지 않아도 바로 적용됩니다. 비우고 저장하면 지워집니다.</div>
        <textarea id="nexonKeyInput" rows="2" placeholder="NEXON Open API 키 붙여넣기 (여러 개는 줄바꿈·쉼표로 구분)" autocomplete="off" autocapitalize="off" spellcheck="false" aria-label="서든어택 NEXON Open API 키 (여러 개 가능)"></textarea>
        <button class="btn-sub" onclick="saveNexonKey()">서든 키 저장</button>
        <div id="nexonKeyState" class="muted" style="margin-top:6px">○ 미설정</div>
      </div>
    </div>
  </details>
</div>

<div id="reelsOverlay" class="rlov" role="presentation">
  <div class="rlmodal" role="dialog" aria-modal="true" aria-labelledby="reelsTitle">
    <div class="rlico">🎬</div>
    <div class="rltitle" id="reelsTitle">릴스를 올리시겠습니까?</div>
    <div class="rldesc" id="reelsDesc">지금 올릴 릴스를 업로드하도록 요청을 보내요.</div>
    <div class="rlbtns">
      <button type="button" class="rlcancel" onclick="closeReels()">취소</button>
      <button type="button" class="rlok" id="reelsOk" onclick="confirmReels()">올리기</button>
    </div>
  </div>
</div>

<div id="btOverlay" class="btov" role="presentation">
  <div class="btmodal" role="dialog" aria-modal="true" aria-labelledby="btTitle">
    <div class="bthead">
      <div class="bttitle" id="btTitle">백테스팅</div>
      <button type="button" class="btclose" onclick="closeBt()" aria-label="백테스팅 닫기">✕ 닫기</button>
    </div>
    <div id="btBody" class="btbody"></div>
  </div>
</div>

<div id="blogWhOverlay" class="rlov" role="presentation">
  <div class="rlmodal bwhmodal" role="dialog" aria-modal="true" aria-labelledby="blogWhTitle">
    <div class="bwhico">🔗</div>
    <div class="rltitle" id="blogWhTitle">블로그 전용 웹훅</div>
    <div id="blogWhStateWrap" class="bwhstate"><span id="blogWhDot" class="blogwh-dot">○</span><span id="blogWhState">미등록 — 기존 방</span></div>
    <div class="rldesc">비워두고 저장하면 해제(기존 방 사용)</div>
    <input id="blogWhInput" type="password" placeholder="디스코드 웹훅 주소 붙여넣기" autocomplete="off" autocapitalize="off" spellcheck="false" aria-label="블로그 전용 디스코드 웹훅 주소">
    <div id="blogWhMsg" class="cfgmsg"></div>
    <div class="rlbtns">
      <button type="button" class="rlcancel" onclick="closeBlogWh()">취소</button>
      <button type="button" class="rlok" id="blogWhSave" onclick="saveBlogWebhook()">저장</button>
    </div>
  </div>
</div>

<div id="toast" class="toast" role="status" aria-live="polite"></div>

<script>
let st = {bot:false, rsi:false, cf:false, blog:true};
let reelsReq = {requested:false};
let cfg = {threshold:34, symbols:["QQQ","VOO","DIA","SOXX","EWY"], dd_start:10, dd_step:5};
let hasCfToken = false;
let hasNexonKey = false;
let blogWhSaved = false;

function setMini(key, on) {
  const el = document.getElementById(key+'Mini');
  const tx = document.getElementById(key+'St');
  el.className = 'mini ' + (on ? 'on' : 'off');
  tx.textContent = on ? '● 켜짐' : '● 꺼짐';
}
/* v49: RSI 본문 자동 접힘/펼침 — rsi_running 값이 바뀔 때(또는 첫 로드)만 자동 전환,
   헤더를 탭하면 수동으로도 펼치고 접을 수 있다. */
let lastRsiRunning = null;
let rsiBodyOpen = true;
function applyRsiBodyOpen() {
  const body = document.getElementById('rsiBody');
  const head = document.getElementById('rsiHead');
  const chev = document.getElementById('rsiChev');
  const badge = document.getElementById('rsiBodyState');
  if (!body || !head) return;
  body.hidden = !rsiBodyOpen;
  head.setAttribute('aria-expanded', rsiBodyOpen ? 'true' : 'false');
  if (chev) chev.textContent = rsiBodyOpen ? '▾' : '▸';
  if (badge) {
    const running = !!st.rsi;
    if (rsiBodyOpen) {
      // 켜짐 상태로 펼쳐져 있을 땐 표시를 비워 원래 화면 그대로
      badge.textContent = running ? '' : '꺼짐 · 눌러서 접기';
      badge.className = 'rstate ' + (running ? '' : 'off');
    } else {
      badge.textContent = (running ? '켜짐' : '꺼짐') + ' · 눌러서 펼치기';
      badge.className = 'rstate ' + (running ? 'on' : 'off');
    }
  }
}
function toggleRsiBody() {
  rsiBodyOpen = !rsiBodyOpen;
  applyRsiBodyOpen();
}
function syncRsiBodyAuto(running) {
  const r = !!running;
  if (lastRsiRunning === null || lastRsiRunning !== r) {
    rsiBodyOpen = r;
    lastRsiRunning = r;
  }
  applyRsiBodyOpen();
}
document.getElementById('rsiHead').addEventListener('keydown', function(ev) {
  if (ev.key === 'Enter' || ev.key === ' ') { ev.preventDefault(); toggleRsiBody(); }
});
function setReelsMini(req, cnt) {
  const el = document.getElementById('reelsMini');
  const tx = document.getElementById('reelsSt');
  const on = !!(req && req.requested);
  el.className = 'mini ' + (on ? 'on' : 'idle');
  tx.textContent = on ? '● 요청됨' : '● 대기';
  // v28: 릴스 제목 옆에 대기열 개수를 숫자만 표시 (없으면 비움)
  const cEl = document.getElementById('reelsCnt');
  if (cEl) cEl.textContent = (cnt === null || cnt === undefined) ? '' : String(cnt);
}
function esc(s) {
  return String(s).replace(/[&<>"']/g, function(c) {
    return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];
  });
}
function rsiColor(v, T) {
  if (v <= T - 4) return '#ef4444';
  if (v <= T - 2) return '#fb923c';
  if (v <= T) return '#facc15';
  return '#e5e7eb';
}
function tickerStyle(chg) {
  if (chg === null || chg === undefined || !isFinite(Number(chg))) return {bg:'', fg:'#ffffff'};
  const c = Number(chg);
  if (c >= 3.0) return {bg:'#7e22ce', fg:'#ffffff'};
  if (c >= 2.0) return {bg:'#1d4ed8', fg:'#ffffff'};
  if (c >= 1.0) return {bg:'#15803d', fg:'#ffffff'};
  if (c > -1.0) return {bg:'', fg:'#ffffff'};
  if (c > -2.0) return {bg:'', fg:'#facc15'};
  if (c > -3.0) return {bg:'', fg:'#fb923c'};
  return {bg:'', fg:'#ef4444'};
}
function msg(t) {
  const el = document.getElementById('cfgMsg');
  el.textContent = t || '';
  clearTimeout(msg._t);
  if (t) msg._t = setTimeout(function() { el.textContent = ''; }, 4000);
}
/* v39: 표 왼쪽 종목 칸에만 쓰는 짧은 표시명 — cfg.names(원래 이름)·디스코드 알림·백테스팅 팝업 이름은 그대로 둔다 */
const SHORT_NAME_MAP = {
  '226490.KS': '코스피',
  '229200.KS': '코스닥'
};
function renderTable(rsi) {
  const T = Number(cfg.threshold);
  const syms = (cfg.symbols && cfg.symbols.length) ? cfg.symbols : [];
  const names = cfg.names || {};
  const rowsBySym = {};
  for (const row of (rsi.rows || [])) rowsBySym[row.symbol] = row;
  if (!syms.length) {
    document.getElementById('rsiTable').innerHTML = '<div class="muted" style="padding:10px 0">종목이 없어요. 위에서 티커를 추가해 주세요.</div>';
    return;
  }
  let h = '<table><colgroup><col class="c-tk"><col><col><col><col><col class="c-del"></colgroup>';
  h += '<tr><th>종목</th><th>240분</th><th>일봉</th><th>주봉</th><th>월봉</th><th></th></tr>';
  for (const sym of syms) {
    const row = rowsBySym[sym];
    const chg = row ? row.chg_pct : null;
    const dd = (row && row.dd_pct !== null && row.dd_pct !== undefined) ? row.dd_pct : null;
    const nm = names[sym] || (row && row.name && row.name !== sym ? row.name : sym);
    const shortNm = SHORT_NAME_MAP[sym] || nm;
    const label = dd === null ? shortNm : (shortNm + ' ' + dd);
    const ts = tickerStyle(chg);
    const bg = ts.bg ? ('background:' + ts.bg + ';') : '';
    const ddNum = (dd === null || dd === undefined) ? null : Math.abs(Number(dd));
    const tk = (ddNum === null)
      ? '<span class="tk" style="' + bg + 'color:' + ts.fg + '">' + esc(label) + '</span>'
      : '<button type="button" class="tk tkc" style="' + bg + 'color:' + ts.fg + '" data-bt-dd="' + esc(sym) + '" data-bt-dd-val="' + ddNum + '" data-bt-name="' + esc(nm) + '" aria-label="' + esc(nm) + ' 고점대비 하락률 백테스팅">' + esc(label) + '</button>';
    const t = row ? (row.tfs || {}) : {};
    const supP = row ? (row.support_period || {}) : {};
    const supPct = row ? (row.support_pct || {}) : {};
    const cell = function(v, tf) {
      if (v === null || v === undefined) return '<span style="color:#4b5563">-</span>';
      const c = rsiColor(Number(v), T);
      const bold = (Number(v) <= T) ? 'font-weight:800;' : '';
      // v25: RSI 숫자 밑에 가장 가까운 아래 지지선(MA60/120/200) 표기 — 예) 60 -3.2%, 없으면 -
      let dtx = '-';
      const sp = supP[tf], sc = supPct[tf];
      if (sp !== null && sp !== undefined && sc !== null && sc !== undefined && sc !== '' && isFinite(Number(sc))) {
        dtx = Number(sp) + ' ' + Number(sc).toFixed(1) + '%';
      }
      return '<button type="button" class="rcell" data-bt-rsi="' + esc(sym) + '" data-bt-tf="' + tf + '" data-bt-val="' + Number(v) + '" data-bt-name="' + esc(nm) + '" aria-label="' + esc(nm) + ' ' + (TF_KO[tf] || tf) + ' RSI 백테스팅">'
        + '<div class="rnum" style="' + bold + 'color:' + c + '">' + Number(v).toFixed(1) + '</div>'
        + '<div class="rdiff">' + dtx + '</div></button>';
    };
    h += '<tr><td>' + tk + '</td><td>' + cell(t['240m'], '240m') + '</td><td>' + cell(t['1d'], '1d') + '</td><td>' + cell(t['1wk'], '1wk') + '</td><td>' + cell(t['1mo'], '1mo') + '</td>'
       + '<td style="text-align:center;padding:2px 0"><button class="delbtn" onclick="removeSymbol(&quot;' + esc(sym) + '&quot;)" aria-label="' + esc(sym) + ' 삭제">×</button></td></tr>';
  }
  h += '</table>';
  document.getElementById('rsiTable').innerHTML = h;
}
document.getElementById('rsiTable').addEventListener('click', function(ev) {
  const el = ev.target;
  if (!el || !el.closest) return;
  const ddB = el.closest('[data-bt-dd]');
  if (ddB) {
    openDd(ddB.getAttribute('data-bt-dd'), Number(ddB.getAttribute('data-bt-dd-val')), ddB.getAttribute('data-bt-name') || '');
    return;
  }
  const rB = el.closest('[data-bt-rsi]');
  if (rB) {
    openRsi(rB.getAttribute('data-bt-rsi'), rB.getAttribute('data-bt-tf'), Number(rB.getAttribute('data-bt-val')), rB.getAttribute('data-bt-name') || '');
  }
});
async function refresh() {
  try {
    const r = await fetch('/status');
    if (r.status === 401) { location.reload(); return; }
    const d = await r.json();
    st.bot = d.bot_running; st.rsi = d.rsi_running; st.cf = d.cf_running;
    st.blog = !!d.blog_on;
    setMini('bot', st.bot);
    setMini('rsi', st.rsi);
    setMini('blog', st.blog);
    syncRsiBodyAuto(st.rsi);
    const br = d.blog_rank || {};
    const brEl = document.getElementById('blogRankHint');
    if (brEl) {
      if (typeof br.count === 'number' && isFinite(br.count)) {
        brEl.textContent = ' · 상위노출 ' + br.count + (br.checked_at ? ' (' + br.checked_at + ')' : '');
        var brKw = '';
        if (br.keywords && typeof br.keywords === 'object') {
          brKw = Object.keys(br.keywords).map(function(k){ return k + ' ' + br.keywords[k]; }).join(' · ');
        }
        if (!brKw) brKw = (br.keyword || '포천 차유리') + ' 통합검색 첫 페이지 기준';
        brEl.title = brKw + (br.checked_at ? ' · ' + br.checked_at + ' 확인' : '');
      } else {
        brEl.textContent = '';
      }
    }
    reelsReq = d.reels_request || {requested:false};
    setReelsMini(reelsReq, d.reels_queue_count);
    document.getElementById('tokenBox').style.display = d.has_token ? 'none' : 'block';
    document.getElementById('whBox').style.display = d.has_webhook ? 'none' : 'block';
    blogWhSaved = !!d.blog_webhook_saved;
    updateBlogWhUi();
    if (d.rsi_config) cfg = d.rsi_config;
    const thEl = document.getElementById('thInput');
    if (document.activeElement !== thEl) thEl.value = String(Number(cfg.threshold));
    const ddEl = document.getElementById('ddInput');
    if (document.activeElement !== ddEl) ddEl.value = Number(cfg.dd_start) ? String(-Number(cfg.dd_start)) : '';
    hasCfToken = !!d.has_cf_token;
    const cts = document.getElementById('cfTokenState');
    cts.textContent = hasCfToken ? '● 고정 도메인 토큰 저장됨' : '○ 미설정 (임시 주소 사용)';
    cts.style.color = hasCfToken ? '#4ade80' : '#9ca3af';
    hasNexonKey = !!d.has_nexon_key;
    const nexonKeyCount = Number(d.nexon_key_count || 0);
    const nks = document.getElementById('nexonKeyState');
    nks.textContent = hasNexonKey ? ('● 서든어택 조회 API 키 ' + nexonKeyCount + '개 저장됨' + (nexonKeyCount > 1 ? ' (분산 조회)' : '')) : '○ 미설정';
    nks.style.color = hasNexonKey ? '#4ade80' : '#9ca3af';
    const nkEl = document.getElementById('nexonKeyInput');
    if (document.activeElement !== nkEl) {
      nkEl.placeholder = hasNexonKey ? '저장됨 (변경 시 새 키 입력 · 여러 개는 줄바꿈·쉼표로 구분)' : 'NEXON Open API 키 붙여넣기 (여러 개는 줄바꿈·쉼표로 구분)';
    }
    const rsi = d.rsi_latest || {};
    document.getElementById('rsiTime').textContent = rsi.updated_at ? rsi.updated_at : (st.rsi ? '갱신 대기 중' : '켜면 1분마다 갱신');
    renderTable(rsi);
    const lan = 'http://' + d.lan_ip + ':' + (d.port || 8090);
    const lanEl = document.getElementById('lanLink');
    lanEl.textContent = lan; lanEl.href = lan;
    document.getElementById('cfBtn').textContent = st.cf ? '외부주소 끄기' : '외부주소 켜기';
    const sumState = document.getElementById('cfSumState');
    sumState.textContent = st.cf ? '외부주소 켜짐' : '외부주소 꺼짐';
    sumState.className = 'cfstate ' + (st.cf ? 'on' : 'off');
    const cfRow = document.getElementById('cfRow');
    const cfEl = document.getElementById('cfLink');
    if (d.tunnel_url) {
      cfRow.style.display = 'flex';
      const full = d.pin_suffix ? (d.tunnel_url + d.pin_suffix) : d.tunnel_url;
      cfEl.textContent = full; cfEl.href = full;
    } else if (st.cf && d.cf_mode === 'named') {
      cfRow.style.display = 'flex';
      cfEl.textContent = '고정 도메인으로 연결 중'; cfEl.href = '#';
    } else if (st.cf) {
      cfRow.style.display = 'flex';
      cfEl.textContent = '주소 생성 중...'; cfEl.href = '#';
    } else {
      cfRow.style.display = 'none';
    }
  } catch (e) {}
}
async function toggle(key) {
  const act = st[key] ? 'stop' : 'start';
  await fetch('/' + key + '/' + act, {method:'POST'});
  await refresh();
}
/* v49: 블로그 버튼 — 짧은 탭 = 기존 ON/OFF 토글 · 0.6초 롱프레스 = 블로그 전용 웹훅 팝업 */
let blogLongPressFired = false;
let blogLpTimer = null, blogLpDown = false, blogLpX = 0, blogLpY = 0;
const BLOG_LP_MS = 600;
function updateBlogWhUi() {
  const bwEl = document.getElementById('blogWhInput');
  if (bwEl) {
    if (document.activeElement !== bwEl) {
      bwEl.placeholder = blogWhSaved ? '저장됨 (변경 시 새 주소 입력)' : '디스코드 웹훅 주소 붙여넣기';
    }
    bwEl.classList.toggle('saved', blogWhSaved);
  }
  const bwDot = document.getElementById('blogWhDot');
  if (bwDot) {
    bwDot.textContent = blogWhSaved ? '●' : '○';
    bwDot.className = 'blogwh-dot' + (blogWhSaved ? ' on' : '');
  }
  const bwWrap = document.getElementById('blogWhStateWrap');
  if (bwWrap) bwWrap.className = 'bwhstate' + (blogWhSaved ? ' on' : '');
  const bwState = document.getElementById('blogWhState');
  if (bwState) bwState.textContent = blogWhSaved ? '저장됨' : '미등록 — 기존 방';
}
let blogWhOpenTs = 0;
function openBlogWh() {
  const ov = document.getElementById('blogWhOverlay');
  if (!ov) return;
  const el = document.getElementById('blogWhInput');
  if (el) el.value = '';
  blogMsg('');
  updateBlogWhUi();
  blogWhOpenTs = Date.now();
  ov.classList.add('show');
  document.body.classList.add('btopen');
}
function closeBlogWh() {
  const ov = document.getElementById('blogWhOverlay');
  if (!ov) return;
  ov.classList.remove('show');
  document.body.classList.remove('btopen');
  const el = document.getElementById('blogWhInput');
  if (el) el.blur();
}
function blogLpCancel() {
  if (blogLpTimer) { clearTimeout(blogLpTimer); blogLpTimer = null; }
  blogLpDown = false;
}
function blogLpStart(x, y) {
  if (blogLpDown) return;
  blogLpDown = true;
  blogLongPressFired = false;
  blogLpX = x; blogLpY = y;
  blogLpTimer = setTimeout(function() {
    blogLpTimer = null;
    if (!blogLpDown) return;
    blogLpDown = false;
    blogLongPressFired = true;
    try { if (navigator.vibrate) navigator.vibrate(15); } catch (e) {}
    openBlogWh();
  }, BLOG_LP_MS);
}
function blogLpMove(x, y) {
  if (!blogLpDown) return;
  // 10px 이상 움직이면 스크롤로 보고 롱프레스 취소
  if (Math.abs(x - blogLpX) > 10 || Math.abs(y - blogLpY) > 10) blogLpCancel();
}
function blogLpEnd() {
  if (blogLpTimer) { clearTimeout(blogLpTimer); blogLpTimer = null; }
  blogLpDown = false;
}
(function bindBlogButton() {
  const btn = document.getElementById('blogMini');
  if (!btn) return;
  btn.addEventListener('touchstart', function(ev) {
    if (ev.touches && ev.touches.length > 1) { blogLpCancel(); return; }
    const t = (ev.touches && ev.touches[0]) || ev;
    blogLpStart(t.clientX, t.clientY);
  }, {passive:true});
  btn.addEventListener('touchmove', function(ev) {
    const t = ev.touches && ev.touches[0];
    if (t) blogLpMove(t.clientX, t.clientY);
  }, {passive:true});
  btn.addEventListener('touchend', function() { blogLpEnd(); }, {passive:true});
  btn.addEventListener('touchcancel', function() { blogLpEnd(); blogLongPressFired = false; }, {passive:true});
  btn.addEventListener('pointerdown', function(ev) {
    if (ev.pointerType === 'mouse') blogLpStart(ev.clientX, ev.clientY);
  });
  btn.addEventListener('pointermove', function(ev) {
    if (ev.pointerType === 'mouse') blogLpMove(ev.clientX, ev.clientY);
  });
  btn.addEventListener('pointerup', function(ev) { if (ev.pointerType === 'mouse') blogLpEnd(); });
  btn.addEventListener('pointerleave', function(ev) { if (ev.pointerType === 'mouse') blogLpEnd(); });
  btn.addEventListener('pointercancel', function(ev) { if (ev.pointerType === 'mouse') { blogLpEnd(); blogLongPressFired = false; } });
  btn.addEventListener('contextmenu', function(ev) { ev.preventDefault(); });
  btn.addEventListener('click', function(ev) {
    // 롱프레스로 팝업이 열렸으면 손 뗄 때의 click(토글)을 차단
    if (blogLongPressFired) { ev.preventDefault(); ev.stopPropagation(); blogLongPressFired = false; return; }
    toggleBlog();
  });
})();
document.getElementById('blogWhOverlay').addEventListener('click', function(ev) {
  // 롱프레스로 열리자마자 손을 뗄 때 생기는 click 이 배경을 눌러 바로 닫히지 않게 0.45초 보호
  if (ev.target === this && (Date.now() - blogWhOpenTs) > 450) closeBlogWh();
});
document.addEventListener('keydown', function(ev) {
  if (ev.key === 'Escape' && document.getElementById('blogWhOverlay').classList.contains('show')) closeBlogWh();
});
async function toggleBlog() {
  await fetch('/toggle/blog', {method:'POST'});
  await refresh();
}
function askReels() {
  const on = !!(reelsReq && reelsReq.requested);
  document.getElementById('reelsTitle').textContent = on ? '이미 릴스 업로드를 요청했어요' : '릴스를 올리시겠습니까?';
  document.getElementById('reelsDesc').textContent = on
    ? ('요청 시각 ' + (reelsReq.requested_at || '-') + ' · 피클이 올리면 다시 대기로 바뀌어요')
    : '지금 올릴 릴스를 업로드하도록 요청을 보내요.';
  document.getElementById('reelsOk').style.display = on ? 'none' : '';
  document.getElementById('reelsOverlay').classList.add('show');
}
function closeReels() {
  document.getElementById('reelsOverlay').classList.remove('show');
}
async function confirmReels() {
  const okBtn = document.getElementById('reelsOk');
  okBtn.disabled = true;
  const d = await postForm('/trigger_reels', {});
  okBtn.disabled = false;
  closeReels();
  if (!d.ok) msg(d.message || '릴스 요청에 실패했어요.');
  await refresh();
}
document.getElementById('reelsOverlay').addEventListener('click', function(ev) {
  if (ev.target === this) closeReels();
});
document.addEventListener('keydown', function(ev) {
  if (ev.key === 'Escape' && document.getElementById('reelsOverlay').classList.contains('show')) closeReels();
});
async function toggleTunnel() {
  const act = st.cf ? 'stop' : 'start';
  await fetch('/cf/' + act, {method:'POST'});
  await refresh();
}
function copyCf() {
  const t = document.getElementById('cfLink').textContent;
  if (t && t.startsWith('http')) navigator.clipboard.writeText(t);
}
async function saveSecret(kind) {
  const id = kind === 'token' ? 'tokenInput' : 'whInput';
  const val = document.getElementById(id).value.trim();
  if (!val) return;
  await fetch('/' + kind, {method:'POST', body: new URLSearchParams({val: val})});
  document.getElementById(id).value = '';
  await refresh();
}
let toastTimer = null;
function toast(t) {
  const el = document.getElementById('toast');
  if (!el) return;
  el.textContent = t || '';
  el.classList.toggle('show', !!t);
  clearTimeout(toastTimer);
  if (t) toastTimer = setTimeout(function() { el.classList.remove('show'); }, 2600);
}
function blogMsg(t) {
  const el = document.getElementById('blogWhMsg');
  if (!el) return;
  el.textContent = t || '';
  clearTimeout(blogMsg._t);
  if (t) blogMsg._t = setTimeout(function() { el.textContent = ''; }, 4000);
}
let blogWhBusy = false;
async function saveBlogWebhook() {
  if (blogWhBusy) return;
  const el = document.getElementById('blogWhInput');
  const v = el.value.trim();
  if (!v && !blogWhSaved) { blogMsg('해제할 웹훅이 없어요. 주소를 입력해 주세요.'); return; }
  blogWhBusy = true;
  const btn = document.getElementById('blogWhSave');
  if (btn) btn.disabled = true;
  const d = await postForm('/blog_webhook', {val: v});
  blogWhBusy = false;
  if (btn) btn.disabled = false;
  if (d.ok) {
    el.value = '';
    blogMsg('');
    closeBlogWh();
    toast(d.message || '저장 완료');
  } else {
    blogMsg(d.message || '저장 실패');
  }
  await refresh();
}
async function postForm(url, data) {
  try {
    const r = await fetch(url, {method:'POST', body: new URLSearchParams(data)});
    let d = {};
    try { d = await r.json(); } catch (e) {}
    if (d.ok === undefined) d = {ok: r.ok, message: r.ok ? '저장 완료' : '저장 실패'};
    return d;
  } catch (e) {
    return {ok:false, message:'연결 오류'};
  }
}
async function saveThreshold() {
  const el = document.getElementById('thInput');
  const v = el.value.trim();
  if (v === '') { msg('기준선 숫자를 입력해 주세요.'); return; }
  const d = await postForm('/rsi_threshold', {val: v});
  if (d.ok) el.blur();
  msg(d.message || (d.ok ? '저장됨' : '저장 실패'));
  await refresh();
}
async function saveDdThreshold() {
  const el = document.getElementById('ddInput');
  const v = el.value.trim();
  const d = await postForm('/rsi_dd_start', {val: v});
  if (d.ok) el.blur();
  msg(d.message || (d.ok ? '저장됨' : '저장 실패'));
  await refresh();
}
async function addSymbol() {
  const el = document.getElementById('symInput');
  const v = el.value.trim().toUpperCase();
  if (!v) { el.focus(); return; }
  msg('종목 확인 중...');
  const d = await postForm('/rsi_symbols/add', {symbol: v});
  if (d.ok) el.value = '';
  msg(d.message || (d.ok ? '추가 완료' : '추가 실패'));
  await refresh();
}
async function removeSymbol(sym) {
  const d = await postForm('/rsi_symbols/remove', {symbol: sym});
  msg(d.message || (d.ok ? '삭제 완료' : '삭제 실패'));
  await refresh();
}
async function saveCfToken() {
  const el = document.getElementById('cfTokenInput');
  const v = el.value.trim();
  if (!v && !hasCfToken) { msg('토큰을 입력해 주세요.'); return; }
  const d = await postForm('/cf_token', {val: v});
  if (d.ok) el.value = '';
  msg(d.message || (d.ok ? '저장 완료' : '저장 실패'));
  await refresh();
}
async function saveNexonKey() {
  const el = document.getElementById('nexonKeyInput');
  const stEl = document.getElementById('nexonKeyState');
  const v = el.value.trim();
  if (!v && !hasNexonKey) {
    stEl.textContent = '○ API 키를 입력해 주세요.';
    stEl.style.color = '#f87171';
    return;
  }
  const d = await postForm('/nexon_key', {val: v});
  if (d.ok) el.value = '';
  msg(d.message || (d.ok ? '저장 완료' : '저장 실패'));
  await refresh();
  if (d.message) {
    stEl.textContent = (d.ok ? '● ' : '⚠️ ') + d.message;
    stEl.style.color = d.ok ? '#4ade80' : '#f87171';
  }
}
// ---------------------------------------------------------------- v17 백테스팅 팝업
const TF_KO = {'240m':'240분봉','1d':'일봉','1wk':'주봉','1mo':'월봉'};
let btSeq = 0;
function btRate(v) {
  if (v === null || v === undefined || !isFinite(Number(v))) return '-';
  return (Math.round(Number(v) * 10) / 10).toFixed(1).replace(/\\.0$/, '') + '%';
}
function btSigned(v, digits) {
  if (v === null || v === undefined || !isFinite(Number(v))) return '-';
  const n = Number(v);
  const s = Math.abs(n).toFixed(digits === undefined ? 1 : digits);
  return (n > 0 ? '+' : (n < 0 ? '-' : '')) + s + '%';
}
function btBars(v, unit) {
  if (v === null || v === undefined || !isFinite(Number(v))) return '-';
  return (Math.round(Number(v) * 10) / 10).toFixed(1).replace(/\\.0$/, '') + unit;
}
function btVal(v) {
  if (v === null || v === undefined || !isFinite(Number(v))) return '-';
  const n = Number(v);
  return (Math.abs(n - Math.round(n)) < 1e-9) ? String(Math.round(n)) : n.toFixed(1);
}
function btCls(v) {
  if (v === null || v === undefined || !isFinite(Number(v))) return '';
  return Number(v) > 0 ? 'pos' : (Number(v) < 0 ? 'neg' : '');
}
function btTargetTable(p) {
  const t = p.targets || [];
  if (!t.length) return '';
  let h = '<table class="bttab"><colgroup><col style="width:18%"><col style="width:17%"><col style="width:21%"><col style="width:20%"><col style="width:24%"></colgroup>';
  h += '<thead><tr><th>타점</th><th>승률</th><th>평균 기간</th><th>기대수익</th><th>MDD</th></tr></thead><tbody>';
  for (const x of t) {
    const isRec = (x.target === p.recommended);
    const has = !!x.n;
    h += '<tr class="' + (isRec ? 'rec' : '') + '">'
      + '<td>' + (isRec ? '<span class="btstar">★</span>' : '') + btSigned(x.target, 0) + '</td>'
      + '<td>' + (has ? btRate(x.win_rate) : '-') + '</td>'
      + '<td>' + (has ? btBars(x.avg_bars, p.unit) : '-') + '</td>'
      + '<td class="' + (has ? btCls(x.avg_return) : '') + '">' + (has ? btSigned(x.avg_return) : '-') + '</td>'
      + '<td><div>' + (has ? btSigned(x.avg_mdd) : '-') + '</div><div class="btmin">' + (has ? '최대 ' + btSigned(x.max_mdd) : '&nbsp;') + '</div></td>'
      + '</tr>';
  }
  h += '</tbody></table>';
  return h;
}
function btExampleRow(e) {
  let txt, cls;
  if (e.status === 'win') { txt = btSigned(e.ret_pct) + ' · ' + btBars(e.bars, e.unit); cls = 'win'; }
  else if (e.status === 'loss') { txt = btSigned(e.ret_pct) + ' · ' + btBars(e.bars, e.unit) + ' 만료'; cls = 'loss'; }
  else if (e.bars > 0) { txt = '진행 중 ' + btSigned(e.ret_pct) + ' · ' + e.bars + e.unit + ' 경과'; cls = 'open'; }
  else { txt = '오늘 진입 · 진행 중'; cls = 'open'; }
  return '<div class="btex"><span>' + esc(e.date) + '</span><b class="' + cls + '">' + esc(txt) + '</b></div>';
}
function btStatsHtml(p) {
  let h = '';
  const t = p.targets || [];
  const rec = (p.recommended !== null && p.recommended !== undefined) ? t.find(function(x) { return x.target === p.recommended; }) : null;
  if (rec && rec.n) {
    h += '<div class="btbest">'
      + '<div class="btbest-h">★ 추천 익절 타점 <span>' + btSigned(rec.target, 0) + '</span></div>'
      + '<div class="btbest-g">'
      + '<div><b>' + btRate(rec.win_rate) + '</b><span>승률 ' + rec.wins + '/' + rec.n + '</span></div>'
      + '<div><b>' + btBars(rec.avg_bars, p.unit) + '</b><span>평균 기간</span></div>'
      + '<div><b class="' + btCls(rec.avg_return) + '">' + btSigned(rec.avg_return) + '</b><span>기대수익</span></div>'
      + '</div>'
      + '<div class="btbest-r">MDD 평균 ' + btSigned(rec.avg_mdd) + ' · 최대 ' + btSigned(rec.max_mdd) + '</div>'
      + '</div>';
  }
  h += btTargetTable(p);
  const ex = p.examples || [];
  if (ex.length) {
    h += '<div class="btsect">최근 실제 사례 <span>(' + btSigned(ex[0].target, 0) + ' 타점 기준)</span></div>';
    h += ex.map(btExampleRow).join('');
  }
  return h;
}
function btRender(d) {
  const body = document.getElementById('btBody');
  let h = '';
  h += '<div class="btsub">' + esc(d.name || d.symbol) + ' · ' + esc(d.tf_label) + ' ' + esc(d.period_label) + ' (' + esc(d.data_from) + ' ~ ' + esc(d.data_to) + ')</div>';
  h += '<div class="btcond">' + esc(d.entry_note) + '</div>';
  h += '<div class="btcounts">중복 방지 ' + esc(String(d.cooldown)) + esc(d.unit) + ' 쿨다운 · 최대 보유 ' + esc(String(d.max_hold)) + esc(d.unit) + ' · 조건 진입 ' + d.n_events + '건(완료 ' + d.n_complete + '건)' + ((d.n_complete > 0 && d.n_complete < 3) ? ' · 표본이 적어 참고용' : '') + '</div>';
  if (d.message) h += '<div class="btmsg">' + esc(d.message) + '</div>';
  if (d.n_events > 0) h += btStatsHtml(d);
  if (d.compare && d.compare.length) {
    h += '<div class="btsect">참고 구간 비교 <span>(현재 -' + btVal(d.value) + '%는 고점 부근)</span></div>';
    h += '<table class="bttab"><colgroup><col style="width:17%"><col style="width:16%"><col style="width:20%"><col style="width:21%"><col style="width:26%"></colgroup>';
    h += '<thead><tr><th>구간</th><th>표본</th><th>추천</th><th>승률</th><th>기대수익</th></tr></thead><tbody>';
    for (const c of d.compare) {
      const has = c.n_events > 0;
      h += '<tr><td>-' + btVal(c.drop) + '%</td><td>' + c.n_events + '건</td><td>'
        + (c.recommended !== null && c.recommended !== undefined ? btSigned(c.recommended, 0) : '-') + '</td><td>'
        + (has && c.win_rate !== null && c.win_rate !== undefined ? btRate(c.win_rate) : '-') + '</td><td class="' + (has ? btCls(c.avg_return) : '') + '">'
        + (has && c.avg_return !== null && c.avg_return !== undefined ? btSigned(c.avg_return) : '-') + '</td></tr>';
    }
    h += '</tbody></table>';
  }
  if (d.nearest) {
    const n = d.nearest;
    h += '<div class="btsect">가장 가까운 구간 <span>' + esc(d.nearest_label || '') + '</span></div>';
    h += '<div class="btcond">' + esc(n.entry_note) + '</div>';
    h += '<div class="btcounts">조건 진입 ' + n.n_events + '건(완료 ' + n.n_complete + '건)</div>';
    if (n.n_events > 0) h += btStatsHtml(n);
  }
  if (d.note) h += '<div class="btnote">' + esc(d.note) + '</div>';
  h += '<div class="btfoot">과거 데이터 기준 통계예요 · 진입은 신호 봉 종가 1회 매수, 익절은 목표가 도달(봉 고가), 기간 만료는 마지막 봉 종가 기준이에요. 미래 수익을 보장하지 않아요.</div>';
  body.innerHTML = h;
  body.scrollTop = 0;
}
async function openBacktest(params, title) {
  const ov = document.getElementById('btOverlay');
  const body = document.getElementById('btBody');
  document.getElementById('btTitle').textContent = title;
  body.innerHTML = '<div class="btloading">백테스팅 계산 중...<span>야후 과거 데이터를 불러와요</span></div>';
  ov.classList.add('show');
  document.body.classList.add('btopen');
  const my = ++btSeq;
  try {
    const r = await fetch('/backtest?' + new URLSearchParams(params).toString());
    let d = {};
    try { d = await r.json(); } catch (e) {}
    if (my !== btSeq) return;
    if (!r.ok || !d.ok) {
      body.innerHTML = '<div class="btmsg">' + esc(d.message || '백테스팅을 불러오지 못했어요. 잠시 후 다시 눌러 주세요.') + '</div>';
      return;
    }
    btRender(d);
  } catch (e) {
    if (my !== btSeq) return;
    body.innerHTML = '<div class="btmsg">연결 오류로 백테스팅을 불러오지 못했어요.</div>';
  }
}
function openDd(sym, dd, nm) {
  const v = Math.abs(Number(dd));
  const show = (nm && nm !== sym) ? (nm + ' (' + sym + ')') : sym;
  openBacktest({mode: 'dd', symbol: sym, value: String(v)}, show + ' · 고점대비 -' + btVal(v) + '% 진입 백테스팅');
}
function openRsi(sym, tf, val, nm) {
  const show = (nm && nm !== sym) ? (nm + ' (' + sym + ')') : sym;
  openBacktest({mode: 'rsi', symbol: sym, tf: tf, value: String(val)}, show + ' · ' + (TF_KO[tf] || tf) + ' RSI ' + Number(val).toFixed(1) + ' 이하 백테스팅');
}
function closeBt() {
  btSeq++;
  document.getElementById('btOverlay').classList.remove('show');
  document.body.classList.remove('btopen');
}
document.getElementById('btOverlay').addEventListener('click', function(ev) {
  if (ev.target === this) closeBt();
});
document.addEventListener('keydown', function(ev) {
  if (ev.key === 'Escape' && document.getElementById('btOverlay').classList.contains('show')) closeBt();
});
refresh();
setInterval(refresh, 2500);
</script>
</body>
</html>
"""

LOCK_PAGE = """<!doctype html>
<html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>잠금</title><style>body{margin:0;background:#111318;color:#fff;font-family:sans-serif;display:flex;align-items:center;justify-content:center;height:100vh}
form{background:#1b1f27;padding:24px;border-radius:16px;width:280px;text-align:center}input{width:100%;padding:12px;border-radius:10px;border:1px solid #374151;background:#0f1217;color:#fff;font-size:18px;text-align:center;margin:12px 0;box-sizing:border-box}
button{width:100%;padding:12px;border:0;border-radius:10px;background:#22c55e;color:#052e16;font-weight:800;font-size:15px}</style></head>
<body><form method="GET"><div style="font-weight:700">🔒 비밀번호 입력</div><input name="pin" type="password" inputmode="numeric" placeholder="4자리 숫자" autofocus><button>열기</button></form></body></html>"""


# ---------------------------------------------------------------- 📞 문의 메모·사진 저장소 (v34)
# 문의 내용·사진은 공개 GitHub 저장소에 절대 올리지 않고 기기 로컬에만 둔다:
#   inquiries.json + inquiry_photos/  (BASE_DIR)
# v39: 문의(status=inquiry) / 예약(status=reserved) 구분 + 예약 필드
INQ_STATUSES = ("inquiry", "reserved")
_INQ_KST = timezone(timedelta(hours=9))
_INQ_APPT_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"
)


def _inq_now_dt() -> datetime:
    return datetime.now(_INQ_KST)


def _inq_now_iso() -> str:
    # 밀리초까지 남겨 같은 초에 수정해도 작성/수정 일시가 구분되게 한다
    return _inq_now_dt().isoformat(timespec="milliseconds")


def _inq_parse_appt(value: object) -> datetime | None:
    """작업 일시 문자열 → KST 기준 datetime. '2026-12-31T14:00' · '2026-12-31 14:00'

    · ISO(+09:00) 모두 허용한다. 형식이 틀리면 None.
    """
    if not isinstance(value, str):
        return None
    m = _INQ_APPT_RE.match(value.strip())
    if not m:
        return None
    y, mo, d, hh, mm = (int(m.group(i)) for i in range(1, 6))
    ss = int(m.group(6) or 0)
    try:
        return datetime(y, mo, d, hh, mm, ss, tzinfo=_INQ_KST)
    except ValueError:
        return None


def _inq_norm_appt(value: object) -> str:
    """작업 일시를 'YYYY-MM-DDTHH:MM' (KST) 로 정규화. 없거나 잘못됐으면 ''."""
    dt = _inq_parse_appt(value)
    return dt.strftime("%Y-%m-%dT%H:%M") if dt else ""


def _inq_num(value: object) -> int | None:
    """금액 값 → 0 이상 정수 또는 None(빈 값). 저장된 값을 읽을 때 쓴다."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(value) or value < 0:
            return None
        return int(round(value))
    s = re.sub(r"[^0-9.]", "", str(value))
    if not s:
        return None
    try:
        f = float(s)
    except ValueError:
        return None
    if not math.isfinite(f) or f < 0:
        return None
    return int(round(f))


def _inq_parse_price(value: object) -> tuple[bool, int | None]:
    """POST 로 들어온 금액 값 검증 → (ok, 값). 빈 값·None 은 (True, None), 숫자가 아니면 (False, None)."""
    if value is None:
        return True, None
    if isinstance(value, bool):
        return False, None
    if isinstance(value, (int, float)):
        if math.isfinite(value) and value >= 0:
            return True, int(round(value))
        return False, None
    s = str(value).strip().replace(",", "").replace("원", "").strip()
    if s == "":
        return True, None
    if not re.match(r"^\d+(\.\d+)?$", s):
        return False, None
    return True, int(round(float(s)))


def _inq_status(it: dict) -> str:
    """레코드 상태 — status 가 없던 기존 문의(v38 이하)는 'inquiry' 로 취급한다."""
    st = str(it.get("status") or "").strip()
    return st if st in INQ_STATUSES else "inquiry"


def _inq_load() -> dict:
    try:
        with open(INQ_FILE, encoding="utf-8") as f:
            st = json.load(f)
        if isinstance(st, dict) and isinstance(st.get("items"), list):
            return st
    except (OSError, ValueError):
        pass
    return {"items": []}


def _inq_save(st: dict) -> None:
    tmp = INQ_FILE.with_name(INQ_FILE.name + ".tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, INQ_FILE)


def _inq_public(it: dict) -> dict:
    pin = get_pin()
    q = f"pin={quote(pin)}&" if pin else ""
    photos = []
    for p in it.get("photos") or []:
        if not isinstance(p, dict) or not p.get("id"):
            continue
        pid = str(p["id"])
        photos.append({"id": pid, "url": f"/inquiry_photo?{q}id={quote(pid)}"})
    return {
        "id": it.get("id") or "",
        "back4": it.get("back4") or "",
        "memo": it.get("memo") or "",
        "created_at": it.get("created_at") or "",
        "updated_at": it.get("updated_at") or it.get("created_at") or "",
        "photos": photos,
        "status": _inq_status(it),
        "appt_at": _inq_norm_appt(it.get("appt_at")),
        "location": str(it.get("location") or ""),
        "price_glass": _inq_num(it.get("price_glass")),
        "price_tint": _inq_num(it.get("price_tint")),
        "price_trip": _inq_num(it.get("price_trip")),
        "price_total": _inq_num(it.get("price_total")),
        "reserved_at": str(it.get("reserved_at") or ""),
    }


def _inq_sort(items: list) -> None:
    items.sort(key=lambda x: (x.get("updated_at") or "", x.get("created_at") or "", x.get("id") or ""), reverse=True)


def _inq_reserved_key(it: dict, now: datetime) -> tuple:
    """예약 정렬 키 — 다가올 예약(가까운 순) → 이미 지난 예약(최근에 지난 순) → 일시 없는 예약."""
    dt = _inq_parse_appt(it.get("appt_at"))
    if dt is None:
        return (2, 0.0, str(it.get("id") or ""))
    gap = (dt - now).total_seconds()
    if gap >= 0:
        return (0, gap, str(it.get("id") or ""))
    return (1, -gap, str(it.get("id") or ""))


def _inq_sort_reserved(items: list, now: datetime | None = None) -> None:
    """v39: 예약 탭 정렬 — 현재 시각(now) 기준 가장 가까이 남은 예약이 맨 위, 지난 예약은 그 아래."""
    now = now or _inq_now_dt()
    items.sort(key=lambda x: _inq_reserved_key(x, now))


def _inq_list_payload(now: datetime | None = None) -> dict:
    """GET /inquiries — 예약(다가올 순 → 지난 순)을 먼저, 그 아래 문의(최근 수정순)를 돌려준다."""
    now = now or _inq_now_dt()
    with _inq_lock:
        items = [_inq_public(it) for it in _inq_load()["items"]]
    reserved = [x for x in items if x.get("status") == "reserved"]
    inquiry = [x for x in items if x.get("status") != "reserved"]
    _inq_sort_reserved(reserved, now)
    _inq_sort(inquiry)
    merged = reserved + inquiry
    return {
        "ok": True, "items": merged, "count": len(merged),
        "reserved_count": len(reserved), "inquiry_count": len(inquiry),
    }


def _inq_decode_photo(data_url: object) -> tuple[bytes, str]:
    """base64 data URL 사진 한 장을 검증해 (원본 바이트, 확장자)로 돌려준다."""
    m = re.match(r"^data:image/(jpeg|jpg|png|webp);base64,([A-Za-z0-9+/=\s]+)$", str(data_url or ""), re.S)
    if not m:
        raise ValueError("사진은 JPEG·PNG·WEBP 이미지만 올릴 수 있어요.")
    ext = INQ_MIME_EXT[m.group(1)]
    try:
        raw = base64.b64decode(m.group(2), validate=False)
    except Exception:
        raise ValueError("사진 데이터가 손상됐어요.")
    if not raw or len(raw) > INQ_MAX_PHOTO_BYTES:
        raise ValueError("사진 한 장은 6MB 이하여야 해요.")
    if ext == "jpg" and not raw.startswith(b"\xff\xd8"):
        raise ValueError("사진 데이터가 손상됐어요.")
    if ext == "png" and not raw.startswith(b"\x89PNG"):
        raise ValueError("사진 데이터가 손상됐어요.")
    if ext == "webp" and not (raw[:4] == b"RIFF" and raw[8:12] == b"WEBP"):
        raise ValueError("사진 데이터가 손상됐어요.")
    return raw, ext


def _inq_upsert(payload: object) -> tuple[dict, int]:
    """POST /inquiries — 새 문의 저장 또는 id 기준 수정.

    photos 는 원하는 최종 목록: 기존 사진은 {"id": "p_..."} 로 유지, 새 사진은
    {"data": "data:image/jpeg;base64,..."} 로 보내면 된다. 목록에서 빠진 기존 사진은 지운다.
    v39: photos 키를 아예 보내지 않으면 기존 사진을 그대로 둔다.

    v39 예약 필드: status("inquiry" 기본 | "reserved"), appt_at, location,
    price_glass, price_tint, price_trip, price_total(reserved 확정 시 필수), reserved_at.
    status 없이 수정해도 기존 status·예약 필드는 보존되고, 각 필드를 안 보내면 기존 값을 유지한다.
    """
    if not isinstance(payload, dict):
        return {"ok": False, "message": "잘못된 요청"}, 400
    back4 = re.sub(r"\D", "", str(payload.get("back4") or ""))[:4]
    memo = str(payload.get("memo") or "").strip()[:INQ_MAX_MEMO]
    if not back4 and not memo:
        return {"ok": False, "message": "뒷번호 4자리나 메모 내용 중 하나는 꼭 적어 주세요."}, 400
    if back4 and len(back4) != 4:
        return {"ok": False, "message": "뒷번호는 숫자 4자리로 적어 주세요."}, 400
    photo_key_given = ("photos" in payload) and (payload.get("photos") is not None)
    raw_photos = payload.get("photos") if photo_key_given else []
    if not isinstance(raw_photos, list):
        return {"ok": False, "message": "사진 형식이 올바르지 않아요."}, 400
    if len(raw_photos) > INQ_MAX_PHOTOS:
        return {"ok": False, "message": f"사진은 최대 {INQ_MAX_PHOTOS}장까지 저장할 수 있어요."}, 400

    # ---- 예약 상태·금액 입력값 검증 (payload 에 없는 필드는 "건드리지 않음" 표시로 None) ----
    new_status_req = None
    if "status" in payload and payload.get("status") not in (None, ""):
        new_status_req = str(payload.get("status")).strip()
        if new_status_req not in INQ_STATUSES:
            return {"ok": False, "message": "상태는 문의(inquiry) 또는 예약(reserved)만 가능해요."}, 400
    _PRICE_KEYS = ("price_glass", "price_tint", "price_trip", "price_total")
    price_given: dict[str, bool] = {}
    price_val: dict[str, int | None] = {}
    for k in _PRICE_KEYS:
        if k in payload:
            ok, val = _inq_parse_price(payload.get(k))
            if not ok:
                return {"ok": False, "message": "금액은 0 이상의 숫자로 입력해 주세요."}, 400
            price_given[k] = True
            price_val[k] = val
        else:
            price_given[k] = False
            price_val[k] = None

    with _inq_lock:
        st = _inq_load()
        items = st["items"]
        iid = str(payload.get("id") or "").strip()
        old = None
        if iid:
            for it in items:
                if it.get("id") == iid:
                    old = it
                    break
        now = _inq_now_iso()
        if old is None:
            iid = iid if INQ_ID_RE.match(iid) else ("inq_" + uuid.uuid4().hex[:12])
            old = {"id": iid, "created_at": now}

        old_status = _inq_status(old)
        new_status = new_status_req or old_status

        # 작업 일시 — 보내면 검증·정규화, 안 보내면 기존 값 유지
        if "appt_at" in payload:
            appt_raw = payload.get("appt_at")
            if appt_raw not in (None, "") and _inq_parse_appt(appt_raw) is None:
                return {"ok": False, "message": "작업 일시는 날짜와 시간(Y-m-d H:M)을 올바르게 입력해 주세요."}, 400
            appt_norm = _inq_norm_appt(appt_raw)
        else:
            appt_norm = _inq_norm_appt(old.get("appt_at"))

        if "location" in payload:
            location = str(payload.get("location") or "").strip()[:200]
        else:
            location = str(old.get("location") or "")[:200]

        prices: dict[str, int | None] = {}
        for k in _PRICE_KEYS:
            prices[k] = price_val[k] if price_given[k] else _inq_num(old.get(k))

        if new_status_req == "reserved" or (new_status_req is None and old_status == "reserved"):
            if not appt_norm:
                return {"ok": False, "message": "예약할 작업 일자와 시간을 입력해 주세요."}, 400
            if prices["price_total"] is None:
                return {"ok": False, "message": "확정 금액(총액)을 입력해 주세요."}, 400

        if new_status == "reserved":
            # 확정 시각: 새로예약 확정일 때만 새로 찍고, 이미 예약이던 항목은 기존 값을 유지한다
            if old_status == "reserved" and str(old.get("reserved_at") or ""):
                reserved_at = str(old.get("reserved_at"))
            else:
                reserved_at = str(payload.get("reserved_at") or "") or now
        else:
            reserved_at = ""

        old_photos = {p.get("id"): p for p in (old.get("photos") or []) if isinstance(p, dict) and p.get("id")}
        new_photos: list[dict] = []
        kept: set[str] = set()
        written: list[Path] = []
        if photo_key_given:
            try:
                INQ_PHOTO_DIR.mkdir(parents=True, exist_ok=True)
                for rp in raw_photos:
                    if not isinstance(rp, dict):
                        continue
                    pid = str(rp.get("id") or "").strip()
                    if pid and pid in old_photos and pid not in kept:
                        p = old_photos[pid]
                        if (INQ_PHOTO_DIR / f"{pid}.{p.get('ext', 'jpg')}").exists():
                            new_photos.append({"id": pid, "ext": p.get("ext", "jpg")})
                            kept.add(pid)
                            continue
                    data = rp.get("data")
                    if not data:
                        continue
                    raw, ext = _inq_decode_photo(data)
                    npid = "p_" + uuid.uuid4().hex[:14]
                    fp = INQ_PHOTO_DIR / f"{npid}.{ext}"
                    fp.write_bytes(raw)
                    written.append(fp)
                    new_photos.append({"id": npid, "ext": ext})
            except (ValueError, OSError) as exc:
                for fp in written:
                    try:
                        fp.unlink(missing_ok=True)
                    except OSError:
                        pass
                msg = str(exc) if isinstance(exc, ValueError) else "사진을 저장하지 못했어요."
                return {"ok": False, "message": msg}, 400
            # 수정하며 목록에서 뺀 기존 사진 파일은 정리
            for pid, p in old_photos.items():
                if pid not in kept:
                    try:
                        (INQ_PHOTO_DIR / f"{pid}.{p.get('ext', 'jpg')}").unlink(missing_ok=True)
                    except OSError:
                        pass
        else:
            # v39: photos 키 미전달 → 기존 사진 목록·파일을 100% 그대로 유지 (문의↔예약 이동 시 사진 보존)
            for pid, p in old_photos.items():
                new_photos.append({"id": pid, "ext": p.get("ext", "jpg")})
                kept.add(pid)
        new_item = {
            "id": old.get("id") or iid,
            "back4": back4,
            "memo": memo,
            "created_at": old.get("created_at") or now,
            "updated_at": now,
            "photos": new_photos,
            "status": new_status,
            "appt_at": appt_norm,
            "location": location,
            "price_glass": prices["price_glass"],
            "price_tint": prices["price_tint"],
            "price_trip": prices["price_trip"],
            "price_total": prices["price_total"],
            "reserved_at": reserved_at,
        }
        replaced = False
        for idx, it in enumerate(items):
            if it.get("id") == new_item["id"]:
                items[idx] = new_item
                replaced = True
                break
        if not replaced:
            items.append(new_item)
        _inq_sort(items)
        _inq_save(st)
        return {"ok": True, "item": _inq_public(new_item), "count": len(items)}, 200


def _inq_delete(iid: str) -> tuple[dict, int]:
    """DELETE /inquiries?id=... · POST /inquiries/delete — 문의와 연결 사진 파일을 지운다."""
    iid = (iid or "").strip()
    if not iid:
        return {"ok": False, "message": "삭제할 문의 id가 없어요."}, 400
    with _inq_lock:
        st = _inq_load()
        items = st["items"]
        target = None
        rest = []
        for it in items:
            if it.get("id") == iid and target is None:
                target = it
            else:
                rest.append(it)
        if target is None:
            return {"ok": False, "message": "이미 삭제된 문의예요."}, 404
        for p in target.get("photos") or []:
            if not isinstance(p, dict):
                continue
            pid = str(p.get("id") or "")
            ext = str(p.get("ext") or "jpg")
            if INQ_ID_RE.match(pid) and ext in INQ_EXT_TYPE:
                try:
                    (INQ_PHOTO_DIR / f"{pid}.{ext}").unlink(missing_ok=True)
                except OSError:
                    pass
        st["items"] = rest
        _inq_save(st)
        return {"ok": True, "deleted": iid, "count": len(rest)}, 200


def _inq_photo_lookup(pid: str) -> tuple[Path, str] | None:
    if not INQ_ID_RE.match(pid or ""):
        return None
    with _inq_lock:
        st = _inq_load()
    for it in st["items"]:
        for p in it.get("photos") or []:
            if isinstance(p, dict) and p.get("id") == pid:
                ext = str(p.get("ext") or "jpg")
                if ext not in INQ_EXT_TYPE:
                    ext = "jpg"
                fp = INQ_PHOTO_DIR / f"{pid}.{ext}"
                if fp.exists():
                    return fp, INQ_EXT_TYPE[ext]
    return None


# ---------------------------------------------------------------- PIN 오입력 감시 (v34 보안)
# PIN 을 연속으로 틀리면 #에이전트 웹훅(get_agent_webhook)으로 경고를 보내고, 10회째에 10분 잠근다.
PIN_WARN_AT = 3            # 3회마다 경고 알림
PIN_LOCK_AT = 10           # 10회 연속 오입력 → 잠금
PIN_LOCK_SECONDS = 600     # 10분
PIN_ALERT_COOLDOWN = 60    # 같은 경고 최소 간격(초) — 스팸 방지
_pin_guard_lock = threading.Lock()
_pin_guard = {
    "fails": 0,              # 연속 오입력 횟수 (올바른 PIN 성공 시 0으로 초기화)
    "locked_until": 0.0,     # time.time() 기준 잠금 해제 시각
    "last_warn_alert": 0.0,
    "last_lock_alert": 0.0,
    "last_page_alert": 0.0,  # POST /pin_alert 쿨다운
    "warn_sent": 0,
    "lock_sent": 0,
    "page_alert_sent": 0,
}


def reset_pin_guard() -> None:
    """테스트·수동 복구용: PIN 오입력 카운터와 잠금을 깨끗이 0으로 초기화."""
    with _pin_guard_lock:
        _pin_guard.update({"fails": 0, "locked_until": 0.0})


def pin_guard_status() -> dict:
    now = time.time()
    with _pin_guard_lock:
        rem = int(math.ceil(_pin_guard["locked_until"] - now)) if _pin_guard["locked_until"] > now else 0
        return {
            "fails": int(_pin_guard["fails"]),
            "locked": rem > 0,
            "locked_remaining": rem,
            "warn_sent": int(_pin_guard["warn_sent"]),
            "lock_sent": int(_pin_guard["lock_sent"]),
            "page_alert_sent": int(_pin_guard["page_alert_sent"]),
        }


def _kst_short() -> str:
    return datetime.now(timezone(timedelta(hours=9))).strftime("%m/%d %H:%M:%S")


def _send_agent_alert(text: str) -> bool:
    """#에이전트 웹훅(get_agent_webhook)으로 보안 경고 1건을 보낸다. 실패해도 조용히 False.

    웹훅 주소는 기기 파일 agent_webhook.txt 에만 있고 공개 저장소·HTML 에는 절대 넣지 않는다.
    """
    webhook = get_agent_webhook()
    if not webhook:
        print("[보안경고] #에이전트 웹훅 미설정 — 알림 건너뜀")
        return False
    payload = {"allowed_mentions": {"parse": []}, "content": text}
    try:
        check.post_discord(webhook, payload)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"[보안경고] 디코 알림 실패: {exc}")
        return False


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _is_authed(self) -> tuple[bool, bool, bool, int]:
        """(인증됨, 쿠키 설정 필요, 잠김, 남은 잠금 초) — v34: PIN 연속 오입력 감시 포함.

        · pin 쿼리 값을 실제로 보낸 요청이 틀리면 연속 오입력으로 센다 (잠금 화면을 여는 맨 요청은 제외).
        · 3회마다(3·6·9) #에이전트 웹훅으로 경고 (쿨다운 60초).
        · 10회째에 10분간 잠그고(429) #에이전트 로 잠금 알림.
        · 올바른 PIN(쿼리·쿠키)으로 성공하면 카운트를 0으로 초기화.
        """
        pin = get_pin()
        if not pin:
            return True, False, False, 0
        parsed = urlparse(self.path)
        qpin = (parse_qs(parsed.query).get("pin") or [""])[0].strip()
        cookie = self.headers.get("Cookie", "")
        now = time.time()
        alert = ""
        lock_left = 0
        with _pin_guard_lock:
            if _pin_guard["locked_until"] > now:
                return False, False, True, int(math.ceil(_pin_guard["locked_until"] - now))
            if qpin == pin:
                # 올바른 PIN 을 직접 입력해 성공 → 연속 오입력 카운트 초기화
                _pin_guard["fails"] = 0
                return True, True, False, 0
            if f"panel_pin={pin}" in cookie:
                # 이미 로그인된 세션 쿠키(리모컨 2.5초 /status 폴링 등)는 새 PIN 입력이 아니므로
                # 카운트를 건드리지 않는다 — 폴링이 오입력 누적을 지워 버리지 않게.
                return True, False, False, 0
            if qpin:
                _pin_guard["fails"] += 1
                n = _pin_guard["fails"]
                if n >= PIN_LOCK_AT:
                    _pin_guard["locked_until"] = now + PIN_LOCK_SECONDS
                    _pin_guard["fails"] = 0
                    lock_left = PIN_LOCK_SECONDS
                    if now - _pin_guard["last_lock_alert"] >= PIN_ALERT_COOLDOWN:
                        _pin_guard["last_lock_alert"] = now
                        _pin_guard["lock_sent"] += 1
                        alert = (f"🚨 [보안 경고] 공기계 서버 PIN {PIN_LOCK_AT}회 연속 오입력 감지! "
                                 f"{PIN_LOCK_SECONDS // 60}분간 접속을 차단했어요. ({_kst_short()})")
                elif n >= PIN_WARN_AT and n % PIN_WARN_AT == 0:
                    if now - _pin_guard["last_warn_alert"] >= PIN_ALERT_COOLDOWN:
                        _pin_guard["last_warn_alert"] = now
                        _pin_guard["warn_sent"] += 1
                        alert = (f"🚨 [보안 경고] 공기계 서버 PIN {n}회 연속 오입력 감지! "
                                 f"({_kst_short()})")
        if alert:
            _send_agent_alert(alert)
        if lock_left > 0:
            return False, False, True, lock_left
        return False, False, False, 0

    def _send_json(self, obj: dict, code: int = 200, extra_headers: dict | None = None) -> None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        # v34: 관리자 페이지(github.io)에서 문의 API 를 직접 부를 수 있게 CORS 허용
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for hk, hv in extra_headers.items():
                self.send_header(str(hk), str(hv))
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_locked(self, retry: int, want_json: bool) -> None:
        """v34: PIN 10회 연속 오입력으로 잠긴 동안의 429 응답."""
        mins = max(1, int(math.ceil(retry / 60.0)))
        if want_json:
            self._send_json({"ok": False, "locked": True, "retry_after": retry,
                             "message": f"PIN을 {PIN_LOCK_AT}회 연속 틀려 {mins}분 동안 잠겼어요."}, 429,
                            extra_headers={"Retry-After": str(retry)})
            return
        body = ("<!doctype html><html lang=\"ko\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
                "<title>잠금</title></head><body style=\"margin:0;background:#111318;color:#fff;font-family:sans-serif;display:flex;align-items:center;justify-content:center;height:100vh\">"
                f"<div style=\"background:#1b1f27;padding:24px;border-radius:16px;width:280px;text-align:center\">🔒 PIN을 {PIN_LOCK_AT}회 연속 틀려<br>{mins}분 동안 잠겼어요.</div></body></html>").encode("utf-8")
        self.send_response(429)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Retry-After", str(retry))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass

    def _handle_pin_alert(self) -> None:
        """POST /pin_alert — 관리자 페이지 PIN 3회 이상 오입력 알림 (공개 호출, 60초 쿨다운)."""
        try:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if 0 < length <= 8192:
                self.rfile.read(length)
        except (ValueError, OSError):
            pass
        now = time.time()
        with _pin_guard_lock:
            wait = int(math.ceil(PIN_ALERT_COOLDOWN - (now - _pin_guard["last_page_alert"])))
            if wait <= 0:
                _pin_guard["last_page_alert"] = now
                _pin_guard["page_alert_sent"] += 1
        if wait > 0:
            self._send_json({"ok": True, "throttled": True, "sent": False, "retry_after": wait,
                             "message": "방금 경고를 보내 잠시 쉬는 중이에요."})
            return
        ok = _send_agent_alert("🚨 [보안 경고] 관리자 페이지 비밀번호 3회 이상 오입력 감지!")
        self._send_json({"ok": True, "throttled": False, "sent": bool(ok),
                         "message": "경고 알림을 보냈어요." if ok else "웹훅이 설정되지 않아 알림을 보내지 못했어요."})

    def do_OPTIONS(self) -> None:
        """v34: 문의 API CORS 프리플라이트(JSON POST·DELETE)."""
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Max-Age", "86400")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_DELETE(self) -> None:
        authed, _, locked, retry = self._is_authed()
        if locked:
            self._send_locked(retry, True)
            return
        if not authed:
            self._send_json({"ok": False, "message": "unauthorized"}, 401)
            return
        parsed = urlparse(self.path)
        if parsed.path == "/inquiries":
            q = parse_qs(parsed.query)
            iid = (q.get("id") or [""])[0].strip()
            res, code = _inq_delete(iid)
            self._send_json(res, code)
            return
        self._send_json({"ok": False, "message": "not found"}, 404)

    def _send_html(self, text: str, set_cookie: bool = False) -> None:
        data = text.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        if set_cookie:
            self.send_header("Set-Cookie", f"panel_pin={get_pin()}; Path=/; Max-Age=2592000")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/health":
            # v45: 반죽음(deadlock) 자가 점검용 — PIN·잠금 카운트를 건드리지 않는 초경량 응답
            self._send_json({"ok": True})
            return
        if path == "/blog_rank":
            # v40: 공개 읽기 전용 — 숫자·시각·키워드만 (관리자 페이지가 PIN 없이 읽는다. 개인정보 없음)
            self._send_json(blog_rank_public())
            return
        authed, set_cookie, locked, retry = self._is_authed()
        if locked:
            self._send_locked(retry, path in ("/status", "/inquiries", "/inquiry_photo", "/backtest"))
            return
        if not authed:
            if path in ("/status", "/inquiries", "/inquiry_photo"):
                self._send_json({"ok": False, "message": "unauthorized"}, 401)
                return
            self._send_html(LOCK_PAGE)
            return

        if path == "/status":
            try:
                has_token = TOKEN_FILE.exists() and bool(TOKEN_FILE.read_text(encoding="utf-8", errors="replace").strip())
            except OSError:
                has_token = False
            try:
                has_wh = WEBHOOK_FILE.exists() and bool(WEBHOOK_FILE.read_text(encoding="utf-8", errors="replace").strip())
            except OSError:
                has_wh = False
            pin = get_pin()
            cf_token = get_cf_token()
            cf_running = is_running("cf")
            with _tunnel_lock:
                turl = _tunnel_url
            cfg = check.load_config()
            rsi_latest = read_rsi_latest()
            self._send_json({
                "bot_running": is_running("bot"),
                "rsi_running": is_running("rsi"),
                "cf_running": cf_running,
                "blog_on": blog_is_on(),
                "blog_watch_seconds": BLOG_WATCH_SECONDS,
                "blog_rank": blog_rank_status(),
                "blog_webhook_saved": has_blog_webhook(),
                "reels_request": reels_request_state(),
                "has_token": has_token,
                "has_webhook": has_wh,
                "has_agent_webhook": has_agent_webhook(),
                "wakelock": dict(_wakelock_state),
                "has_cf_token": bool(cf_token),
                "has_nexon_key": has_nexon_key(),
                "nexon_key_count": nexon_key_count(),
                "cf_mode": "named" if cf_token else "quick",
                "lan_ip": get_lan_ip(),
                "port": PORT,
                "version": get_local_version(),
                "pin_guard": pin_guard_status(),
                "watchdog": watchdog_status(),
                "cf_watchdog": cf_watchdog_status(),
                # v47: 업데이트 자동 롤백 · 문의·예약 텍스트 백업 · 로그 2MB 자동 자르기
                "update_rollback": update_rollback_status(),
                "inquiry_backup": inquiry_backup_status(),
                "log_rotate": log_rotate_status(),
                "tunnel_url": turl,
                "pin_suffix": f"/?pin={pin}" if pin else "",
                "rsi_config": cfg,
                "rsi_latest": rsi_latest,
                # v45: 감독 스크립트·부팅 자동시작·배터리 온도·연속 오류 차단기·고아 정리·주간 리프레시·자가 점검
                "stability": stability_status(rsi_latest),
                "reels_queue_count": reels_queue_count(),
            })
            return

        if path == "/backtest":
            self._handle_backtest(parsed)
            return

        if path == "/inquiries":
            self._handle_inquiries_list()
            return

        if path == "/inquiry_photo":
            self._handle_inquiry_photo(parsed)
            return

        self._send_html(HTML_PAGE, set_cookie=set_cookie)

    def _handle_inquiries_list(self) -> None:
        """v34: GET /inquiries?pin=... — 저장된 문의 목록(사진은 /inquiry_photo 주소로)."""
        try:
            self._send_json(_inq_list_payload())
        except Exception as exc:  # noqa: BLE001 — 문의 오류가 패널을 막지 않게
            self._send_json({"ok": False, "message": f"문의 목록 오류: {exc}"}, 500)

    def _handle_inquiry_photo(self, parsed) -> None:
        """v34: GET /inquiry_photo?pin=...&id=... — 기기 로컬(inquiry_photos/)의 문의 사진."""
        q = parse_qs(parsed.query)
        pid = (q.get("id") or [""])[0].strip()
        found = _inq_photo_lookup(pid)
        if not found:
            self._send_json({"ok": False, "message": "not found"}, 404)
            return
        fp, ctype = found
        try:
            data = fp.read_bytes()
        except OSError:
            self._send_json({"ok": False, "message": "not found"}, 404)
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "private, max-age=86400")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            self.wfile.write(data)
        except OSError:
            pass

    def _handle_backtest(self, parsed) -> None:
        """GET /backtest?mode=dd&symbol=SOXX&value=12 · mode=rsi&symbol=SOXX&tf=1d&value=27.3

        v17: 표에서 종목(티커)이나 RSI 숫자를 누르면 이 API 로 과거 통계를 계산해 돌려준다.
        야후 과거 봉 데이터는 _bt_fetch_bars 가 (티커, 봉) 별로 15분 동안 메모리 캐시한다.
        """
        q = parse_qs(parsed.query)
        mode = (q.get("mode") or [""])[0].strip().lower()
        sym = check._clean_symbol((q.get("symbol") or [""])[0])
        cfg = check.load_config()
        names = cfg.get("names") if isinstance(cfg.get("names"), dict) else {}
        if not sym or sym not in (cfg.get("symbols") or []):
            self._send_json({"ok": False, "message": "감시 목록에 있는 종목만 백테스팅할 수 있어요."}, 400)
            return
        name = names.get(sym) or sym
        try:
            if mode == "dd":
                try:
                    val = float((q.get("value") or [""])[0])
                except (TypeError, ValueError):
                    self._send_json({"ok": False, "message": "하락률을 숫자로 보내 주세요."}, 400)
                    return
                if not math.isfinite(val) or abs(val) >= 99:
                    self._send_json({"ok": False, "message": "하락률 기준은 99% 미만이어야 해요."}, 400)
                    return
                data = _bt_fetch_bars(sym, "1d")
                payload = check.backtest_drawdown(sym, name, data["bars"], data["tz_offset"], abs(val))
            elif mode == "rsi":
                tf = (q.get("tf") or [""])[0].strip()
                if tf not in check.BACKTEST_TFS:
                    self._send_json({"ok": False, "message": "봉 종류가 올바르지 않아요."}, 400)
                    return
                try:
                    val = float((q.get("value") or [""])[0])
                except (TypeError, ValueError):
                    self._send_json({"ok": False, "message": "RSI 값을 숫자로 보내 주세요."}, 400)
                    return
                if not math.isfinite(val) or val <= 0 or val > 100:
                    self._send_json({"ok": False, "message": "RSI 값은 0보다 크고 100 이하여야 해요."}, 400)
                    return
                data = _bt_fetch_bars(sym, tf)
                payload = check.backtest_rsi(sym, name, tf, data["bars"], data["tz_offset"], val)
            else:
                self._send_json({"ok": False, "message": "백테스팅 종류가 올바르지 않아요."}, 400)
                return
        except ValueError as exc:
            self._send_json({"ok": False, "message": f"백테스팅 계산 실패: {exc}"}, 502)
            return
        except Exception as exc:  # noqa: BLE001 - 백테스팅 오류가 패널을 막지 않게
            self._send_json({"ok": False, "message": f"백테스팅 오류: {exc}"}, 500)
            return
        self._send_json(payload)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        # v34: 관리자 페이지 PIN 3회 이상 오입력 알림 — 로그인 없이(공개) 호출 가능, 60초 쿨다운
        if path == "/pin_alert":
            self._handle_pin_alert()
            return
        authed, _, locked, retry = self._is_authed()
        if locked:
            self._send_locked(retry, True)
            return
        if not authed:
            self._send_json({"ok": False, "message": "unauthorized"}, 401)
            return
        try:
            length = int(self.headers.get("Content-Length", "0") or "0")
        except (ValueError, OSError):
            self._send_json({"ok": False, "message": "잘못된 요청"}, 400)
            return
        if length > INQ_MAX_BODY_BYTES and path in ("/inquiries", "/inquiries/delete"):
            self._send_json({"ok": False, "message": "요청이 너무 커요."}, 413)
            return
        try:
            body = self.rfile.read(length).decode("utf-8", errors="replace")
        except (ValueError, OSError):
            self._send_json({"ok": False, "message": "잘못된 요청"}, 400)
            return

        # ---------------------------------------------------------- 📞 문의 메모·사진 (v34)
        if path == "/inquiries":
            try:
                payload = json.loads(body) if body else None
            except ValueError:
                self._send_json({"ok": False, "message": "잘못된 JSON"}, 400)
                return
            res, code = _inq_upsert(payload)
            self._send_json(res, code)
            return
        if path == "/inquiries/delete":
            iid = ""
            try:
                jb = json.loads(body) if body else {}
                if isinstance(jb, dict):
                    iid = str(jb.get("id") or "")
            except ValueError:
                iid = str((parse_qs(body).get("id") or [""])[0])
            res, code = _inq_delete(iid)
            self._send_json(res, code)
            return

        if path == "/bot/start":
            ok, msg = start_proc("bot")
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/bot/stop":
            ok, msg = stop_proc("bot")
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/rsi/start":
            ok, msg = start_proc("rsi")
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/rsi/stop":
            ok, msg = stop_proc("rsi")
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/cf/start":
            ok, msg = start_tunnel()
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/cf/stop":
            ok, msg = stop_proc("cf")
            self._send_json({"ok": ok, "message": msg})
            return
        if path == "/toggle/blog":
            on = toggle_blog()
            self._send_json({"ok": True, "on": on,
                             "message": "블로그 감시 켜짐" if on else "블로그 감시 꺼짐"})
            return
        if path == "/blog_rank/check":
            # v40: 상위노출 즉시 재확인 (PIN 필요) — 결과는 비공개 error 포함으로 돌려준다
            # v51: 키워드별 건수(keywords)도 함께 돌려준다
            rec = blog_rank_check_once()
            self._send_json({
                "ok": bool(rec.get("ok")),
                "count": rec.get("count"),
                "checked_at": rec.get("checked_at") or "",
                "keyword": rec.get("keyword") or BLOG_RANK_LABEL,
                "keywords": dict(rec.get("keywords") or {}),
                "error": rec.get("error") or "",
            })
            return
        if path == "/trigger_reels":
            req = trigger_reels_request()
            already = bool(req.pop("already", False))
            qcount = reels_queue_count(force=True)
            self._send_json({
                "ok": True,
                "already_requested": already,
                "reels_request": req,
                "reels_queue_count": qcount,
                "message": "이미 릴스 업로드 요청이 있어요" if already else "릴스 업로드 요청을 보냈어요",
            })
            return
        if path == "/clear_reels_request":
            req = clear_reels_request()
            qcount = reels_queue_count(force=True)
            self._send_json({"ok": True, "reels_request": req,
                             "reels_queue_count": qcount,
                             "message": "릴스 업로드 요청을 비웠어요"})
            return
        if path in ("/token", "/webhook"):
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            if not val:
                self._send_json({"ok": False, "message": "값을 입력해 주세요."}, 400)
                return
            target = TOKEN_FILE if path == "/token" else WEBHOOK_FILE
            target.write_text(val + "\n", encoding="utf-8")
            self._send_json({"ok": True, "message": "저장 완료!"})
            return

        # ---------------------------------------------------------- 블로그 전용 웹훅
        if path == "/blog_webhook":
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            if not val:
                # 빈 문자열이면 해제 → 기존 rsi_webhook.txt 로 폴백
                try:
                    BLOG_WEBHOOK_FILE.unlink(missing_ok=True)
                except OSError as exc:
                    self._send_json({"ok": False, "message": f"삭제 오류: {exc}"}, 500)
                    return
                self._send_json({"ok": True, "blog_webhook_saved": False,
                                 "message": "블로그 전용 웹훅 해제됨 · 기존 방으로 알림"})
                return
            if not is_valid_webhook_url(val):
                self._send_json({"ok": False,
                                 "message": "디스코드 웹훅 주소 형식이 아니에요. (https://discord.com/api/webhooks/...)"}, 400)
                return
            try:
                BLOG_WEBHOOK_FILE.write_text(val + "\n", encoding="utf-8")
            except OSError as exc:
                self._send_json({"ok": False, "message": f"저장 오류: {exc}"}, 500)
                return
            self._send_json({"ok": True, "blog_webhook_saved": True, "message": "블로그 전용 웹훅 저장됨!"})
            return

        # ---------------------------------------------------------- #에이전트 시스템 알림 웹훅 (v29)
        if path == "/agent_webhook":
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            if not val:
                try:
                    AGENT_WEBHOOK_FILE.unlink(missing_ok=True)
                except OSError as exc:
                    self._send_json({"ok": False, "message": f"삭제 오류: {exc}"}, 500)
                    return
                self._send_json({"ok": True, "agent_webhook_saved": False,
                                 "message": "#에이전트 웹훅 해제됨 · 시스템 알림은 보내지 않아요"})
                return
            if not is_valid_webhook_url(val):
                self._send_json({"ok": False,
                                 "message": "디스코드 웹훅 주소 형식이 아니에요. (https://discord.com/api/webhooks/...)"}, 400)
                return
            try:
                AGENT_WEBHOOK_FILE.write_text(val + "\n", encoding="utf-8")
            except OSError as exc:
                self._send_json({"ok": False, "message": f"저장 오류: {exc}"}, 500)
                return
            self._send_json({"ok": True, "agent_webhook_saved": True,
                             "message": "#에이전트 웹훅 저장됨! 업데이트·Watchdog 알림이 여기로 가요"})
            return

        # ---------------------------------------------------------- RSI 기준선
        if path == "/rsi_threshold":
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            try:
                v = float(val)
            except ValueError:
                self._send_json({"ok": False, "message": "숫자를 입력해 주세요."}, 400)
                return
            if not math.isfinite(v) or v <= 0 or v >= 100:
                self._send_json({"ok": False, "message": "기준선은 0보다 크고 100보다 작은 숫자여야 해요."}, 400)
                return
            cfg = check.load_config()
            cfg["threshold"] = v
            check.save_config(cfg)
            touch_reload()
            self._send_json({"ok": True, "threshold": v, "message": f"RSI 기준선 {v:g} 저장됨"})
            return

        # ---------------------------------------------------------- 고점 대비 하락 알림 시작 기준
        if path in ("/rsi_dd_start", "/rsi_dd_threshold"):
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            if val == "":
                ds = 0.0
            else:
                try:
                    dv = float(val)
                except ValueError:
                    self._send_json({"ok": False, "message": "숫자를 입력해 주세요."}, 400)
                    return
                if not math.isfinite(dv) or abs(dv) >= 100:
                    self._send_json({"ok": False, "message": "고점 대비 기준은 -99 ~ 99 사이 숫자여야 해요."}, 400)
                    return
                ds = abs(dv) if dv != 0 else 0.0
            cfg = check.load_config()
            cfg["dd_start"] = ds
            check.save_config(cfg)
            touch_reload()
            m = (f"고점 대비 -{ds:g}%부터 {cfg['dd_step']:g}%마다 알림 저장됨"
                 if ds > 0 else "고점 대비 알림 꺼짐")
            self._send_json({"ok": True, "dd_start": ds, "message": m})
            return

        # ---------------------------------------------------------- 종목 추가 / 삭제
        if path == "/rsi_symbols/add":
            parsed = parse_qs(body)
            raw_query = (parsed.get("symbol") or [""])[0].strip()
            disp_name = ""
            if check.has_hangul(raw_query):
                # 한글 종목명(예: 삼성전자) → 네이버/Yahoo 검색으로 티커 자동 변환 + 시세 조회 검증
                sym, disp_name = check.lookup_korean_symbol(raw_query)
                if not sym:
                    self._send_json({"ok": False, "message": f"'{raw_query}' 종목을 찾을 수 없어요. 종목명을 정확히 입력해 주세요."}, 400)
                    return
            else:
                sym = check._clean_symbol(raw_query)
                if not sym:
                    self._send_json({"ok": False, "message": "티커 형식이 올바르지 않아요. (예: 삼성전자, TSLA, 005930.KS)"}, 400)
                    return
            cfg = check.load_config()
            syms = list(cfg["symbols"])
            names = dict(cfg.get("names") or {})
            if sym in syms:
                if disp_name and names.get(sym) != disp_name:
                    names[sym] = disp_name
                    cfg["names"] = names
                    check.save_config(cfg)
                    touch_reload()
                self._send_json({"ok": True, "symbols": syms, "symbol": sym,
                                 "message": f"{disp_name or sym} ({sym}) 은(는) 이미 있어요."})
                return
            if len(syms) >= 30:
                self._send_json({"ok": False, "message": "종목은 최대 30개까지 넣을 수 있어요."}, 400)
                return
            if not disp_name and not check.probe_symbol(sym):
                self._send_json({"ok": False, "message": f"{sym} 종목을 시세에서 찾을 수 없어요."}, 400)
                return
            syms.append(sym)
            cfg["symbols"] = syms
            if disp_name:
                names[sym] = disp_name
            cfg["names"] = names
            check.save_config(cfg)
            touch_reload()
            label = f"{disp_name} ({sym})" if disp_name else sym
            self._send_json({"ok": True, "symbols": syms, "symbol": sym, "name": disp_name,
                             "message": f"{label} 추가됨!"})
            return

        if path == "/rsi_symbols/remove":
            parsed = parse_qs(body)
            sym = check._clean_symbol((parsed.get("symbol") or [""])[0])
            cfg = check.load_config()
            syms = list(cfg["symbols"])
            if sym not in syms:
                self._send_json({"ok": True, "symbols": syms, "message": "이미 없는 종목이에요."})
                return
            if len(syms) <= 1:
                self._send_json({"ok": False, "message": "종목은 최소 1개는 남아 있어야 해요."}, 400)
                return
            syms.remove(sym)
            cfg["symbols"] = syms
            names = dict(cfg.get("names") or {})
            names.pop(sym, None)
            cfg["names"] = names
            check.save_config(cfg)
            check.clear_symbol_dd_step(sym)
            check.clear_symbol_rsi_hits(sym)
            check.clear_symbol_rsi_high_hits(sym)
            check.clear_symbol_drop3_alert(sym)
            check.clear_symbol_ma_support(sym)
            check.clear_symbol_cache(sym)  # v27: 차트 캐시 파일(chart_cache/{SYM}_*.json) 정리
            touch_reload()
            self._send_json({"ok": True, "symbols": syms, "message": f"{sym} 삭제됨"})
            return

        # ---------------------------------------------------------- 서든어택 !!조회 NEXON API 키
        if path == "/nexon_key":
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            if not val:
                try:
                    NEXON_KEY_FILE.unlink(missing_ok=True)
                except OSError as exc:
                    self._send_json({"ok": False, "message": f"삭제 오류: {exc}"}, 500)
                    return
                self._send_json({"ok": True, "has_nexon_key": False, "nexon_key_count": 0,
                                 "message": "서든어택 조회 API 키를 지웠어요."})
                return
            keys = _parse_nexon_keys(val)
            if not keys or any(len(k) > 512 or any(ch.isspace() for ch in k) for k in keys):
                self._send_json({"ok": False, "nexon_key_count": nexon_key_count(),
                                 "message": "API 키 형식이 올바르지 않아요. 키를 다시 복사해 주세요."}, 400)
                return
            try:
                NEXON_KEY_FILE.write_text("\n".join(keys) + "\n", encoding="utf-8")
            except OSError as exc:
                self._send_json({"ok": False, "message": f"저장 오류: {exc}"}, 500)
                return
            self._send_json({"ok": True, "has_nexon_key": True, "nexon_key_count": len(keys),
                             "message": f"서든어택 조회 API 키 {len(keys)}개 저장됨! !!조회 로 바로 확인해 보세요."})
            return

        # ---------------------------------------------------------- 고정 도메인 토큰
        if path == "/cf_token":
            parsed = parse_qs(body)
            val = (parsed.get("val") or [""])[0].strip()
            was_running = is_running("cf")
            try:
                if val:
                    CF_TOKEN_FILE.write_text(val + "\n", encoding="utf-8")
                else:
                    CF_TOKEN_FILE.unlink(missing_ok=True)
            except OSError as exc:
                self._send_json({"ok": False, "message": f"저장 오류: {exc}"}, 500)
                return
            if was_running:
                stop_proc("cf")
                time.sleep(0.3)
            if val:
                ok, m = start_tunnel()
                self._send_json({"ok": True, "message": f"고정 도메인 토큰 저장됨! {m}"})
            elif was_running:
                ok, m = start_tunnel()
                self._send_json({"ok": True, "message": f"토큰을 지웠어요. 임시 주소로 다시 연결 중... ({m})"})
            else:
                self._send_json({"ok": True, "message": "토큰을 지웠어요. 이제 임시 주소로 동작해요."})
            return

        self._send_json({"ok": False, "message": "not found"}, 404)


def _restore_state() -> None:
    """패널이 재시작되면 직전에 켜져 있던 1분 RSI · 선심봇 · 외부 터널을 다시 켠다.

    v24: 유지 희망(want_rsi/want_bot, 없으면 예전 파일의 rsi/bot)을 기준으로 켜고,
    꺼 둔 프로세스는 want_* False 로 남겨 watchdog 가 다시 켜지 않게 한다.
    """
    state = _load_panel_state()
    want_rsi = bool(state.get("want_rsi", state.get("rsi")))
    want_bot = bool(state.get("want_bot", state.get("bot")))
    _set_want("rsi", want_rsi)
    _set_want("bot", want_bot)
    if want_rsi:
        ok, m = start_proc("rsi")
        print(f"[자동시작] 1분 RSI: {m}")
    if want_bot:
        ok, m = start_proc("bot")
        print(f"[자동시작] 선심봇: {m}")
    if get_want("cf") or state.get("cf") or get_cf_token():
        ok, m = start_tunnel()
        print(f"[자동시작] 외부 터널: {m}")


# ---------------------------------------------------------------- v47: 💾 문의·예약 하루 1회 텍스트 백업
# 사진 데이터 제외 · 글자 JSON 만 · sha256 변경이 있을 때만 비공개 Google Form(본인 응답)으로 1회 전송.
# 수신은 tools/memo_sync.py 가 로컬 work/airphone_backups/ 에만 저장한다 — 공개 GitHub 에는 절대 올리지 않는다.

def _load_inq_backup_state() -> dict:
    st = _read_small_json(INQUIRY_BACKUP_STATE_FILE, {})
    out = dict(_inq_backup_default_state)
    if isinstance(st, dict):
        out.update(st)
    return out


def _save_inq_backup_state(st: dict) -> None:
    try:
        _write_small_json(INQUIRY_BACKUP_STATE_FILE, st)
    except OSError:
        pass


def _inq_backup_items() -> list[dict]:
    """사진을 뺀 문의·예약 글자 항목 (최신순). 사진은 개수(photo_count)만 남긴다."""
    st = _inq_load()
    out = []
    for it in st.get("items") or []:
        if not isinstance(it, dict):
            continue
        item = {k: v for k, v in it.items()
                if k not in ("photos", "photo_data") and not str(k).startswith("photo_data")}
        item["photo_count"] = len(it.get("photos") or [])
        out.append(item)
    out.sort(key=lambda x: (str(x.get("updated_at") or ""), str(x.get("created_at") or ""),
                            str(x.get("id") or "")), reverse=True)
    return out


def inq_backup_digest(items: list) -> str:
    canon = json.dumps(items, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def inq_backup_sig(pin: str, digest: str) -> str:
    return hashlib.sha256((str(pin) + "|inq|" + str(digest)).encode("utf-8")).hexdigest()[:16]


def build_inquiry_backup_payload(items: list | None = None, pin: str | None = None,
                                 max_bytes: int | None = None, now_iso: str | None = None) -> dict:
    """문의·예약 텍스트만 담은 백업 payload. 25KB 상한을 넘으면 오래된 항목부터 잘라낸다(최신순 절단)."""
    items = list(items if items is not None else _inq_backup_items())
    items.sort(key=lambda x: (str(x.get("updated_at") or ""), str(x.get("created_at") or ""),
                              str(x.get("id") or "")), reverse=True)
    pin = get_pin() if pin is None else pin
    max_bytes = INQUIRY_BACKUP_MAX_BYTES if max_bytes is None else int(max_bytes)
    total = len(items)
    kept = items
    while True:
        digest = inq_backup_digest(kept)
        payload = {
            "op": INQUIRY_BACKUP_ID,
            "ts": now_iso or _now_kst_iso(),
            "count": len(kept),
            "total": total,
            "truncated": len(kept) < total,
            "items": kept,
            "digest": digest,
            "sig": inq_backup_sig(pin, digest),
        }
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        if len(body.encode("utf-8")) <= max_bytes or len(kept) <= 1:
            return payload
        kept = kept[:-1]  # 가장 오래된 항목부터 버린다


def send_inquiry_backup(payload: dict, timeout: float = INQUIRY_BACKUP_TIMEOUT) -> tuple[bool, str]:
    """비공개 Google Form 응답(본인 계정 전용)으로 문의·예약 텍스트 백업 1건을 POST 한다."""
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if len(text.encode("utf-8")) > INQUIRY_BACKUP_MAX_BYTES:
        return False, "too_large"
    body = urlencode({
        CF_FORM_ENTRY_ACT: "추가",
        CF_FORM_ENTRY_ID: INQUIRY_BACKUP_ID,
        CF_FORM_ENTRY_TXT: text,
    }).encode("utf-8")
    req = urllib.request.Request(CF_FORM_RESPONSE_URL, data=body, method="POST", headers={
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "Mozilla/5.0 (Linux; Android 10) PocheonPanelInquiryBackup/1.0",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = int(getattr(resp, "status", 200) or 200)
            resp.read(1024)
        if 200 <= status < 400:
            return True, "ok"
        return False, f"HTTP {status}"
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)[:120]


def _parse_iso_kst(text) -> datetime | None:
    try:
        dt = datetime.fromisoformat(str(text))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_INQ_KST)
        return dt.astimezone(_INQ_KST)
    except Exception:  # noqa: BLE001
        return None


def inquiry_backup_due(now_dt: datetime, digest: str, last_hash: str,
                       last_at: datetime | None) -> tuple[bool, str]:
    """변경이 없으면 절대 보내지 않는다. 변경이 있을 때만 첫 기동 · 하루 1회(KST 03:30~04:00) · 24시간 경과에 보낸다."""
    if not digest or digest == (last_hash or ""):
        return False, "unchanged"
    minutes = now_dt.hour * 60 + now_dt.minute
    in_window = INQUIRY_BACKUP_WINDOW_START <= minutes < INQUIRY_BACKUP_WINDOW_END
    last_day = last_at.date() if isinstance(last_at, datetime) else None
    if in_window and last_day != now_dt.date():
        return True, "daily_window"
    if last_at is None:
        return True, "first_boot"
    if (now_dt - last_at).total_seconds() >= INQUIRY_BACKUP_STALE_SECONDS:
        return True, "stale_24h"
    return False, "waiting_window"


def inquiry_backup_tick(now_dt: datetime | None = None, *, sender=None, force: bool = False) -> dict:
    """v47: 문의·예약 텍스트 백업 1회 점검 — 변경 없으면 전송 없이 끝난다 (발열·용량 0)."""
    sender = sender or send_inquiry_backup
    now_dt = now_dt or _inq_now_dt()
    with _inq_backup_lock:
        st = _load_inq_backup_state()
        try:
            items = _inq_backup_items()
        except Exception as exc:  # noqa: BLE001
            return {"sent": False, "reason": f"load_error: {exc}"}
        if not items:
            return {"sent": False, "reason": "empty"}
        digest = inq_backup_digest(items)
        try:
            last_hash = INQUIRY_BACKUP_HASH_FILE.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            last_hash = ""
        last_at = _parse_iso_kst(st.get("last_backup_at") or "")
        due, why = inquiry_backup_due(now_dt, digest, last_hash, last_at)
        if force and digest != last_hash:
            due, why = True, "forced"
        if not due:
            if why != "unchanged":
                st["last_skip_reason"] = why
                st["last_check_at"] = now_dt.isoformat(timespec="seconds")
                _save_inq_backup_state(st)
            return {"sent": False, "reason": why, "digest_prefix": digest[:12], "count": len(items)}
        # 실패 직후 30분은 다시 시도하지 않는다
        last_attempt = _parse_iso_kst(st.get("last_attempt_at") or "")
        if (not force and last_attempt is not None
                and (now_dt - last_attempt).total_seconds() < INQUIRY_BACKUP_RETRY_SECONDS
                and str(st.get("last_backup_status") or "").startswith("fail")):
            return {"sent": False, "reason": "retry_wait", "digest_prefix": digest[:12]}
        payload = build_inquiry_backup_payload(items, now_iso=now_dt.isoformat(timespec="seconds"))
        ok, msg = sender(payload)
        st["last_attempt_at"] = now_dt.isoformat(timespec="seconds")
        st["last_check_at"] = now_dt.isoformat(timespec="seconds")
        if ok:
            try:
                INQUIRY_BACKUP_HASH_FILE.write_text(digest + "\n", encoding="utf-8")
            except OSError:
                pass
            st.update({
                "last_backup_at": now_dt.isoformat(timespec="seconds"),
                "last_backup_count": int(payload.get("count") or 0),
                "last_backup_status": "ok_truncated" if payload.get("truncated") else "ok",
                "last_hash_prefix": digest[:12],
                "last_error": "",
            })
            print(f"[문의백업] {payload.get('count')}건 텍스트 백업 전송 ({why}) hash={digest[:12]}", flush=True)
            _save_inq_backup_state(st)
            return {"sent": True, "reason": why, "count": payload.get("count"),
                    "digest_prefix": digest[:12], "truncated": bool(payload.get("truncated"))}
        st["last_backup_status"] = f"fail: {msg}"[:200]
        st["last_error"] = str(msg)[:200]
        _save_inq_backup_state(st)
        print(f"[문의백업] 전송 실패: {msg}", flush=True)
        return {"sent": False, "reason": f"fail: {msg}", "digest_prefix": digest[:12]}


def inquiry_backup_status() -> dict:
    """v47: GET /status 용 문의·예약 텍스트 백업 요약."""
    st = _load_inq_backup_state()
    return {
        "enabled": os.environ.get("SEONSIM_INQ_BACKUP", "1") != "0",
        "last_backup_at": st.get("last_backup_at"),
        "last_backup_count": int(st.get("last_backup_count") or 0),
        "last_backup_status": st.get("last_backup_status") or "never",
        "last_hash_prefix": st.get("last_hash_prefix") or "",
        "last_check_at": st.get("last_check_at") or "",
        "last_skip_reason": st.get("last_skip_reason") or "",
        "interval_sec": INQUIRY_BACKUP_INTERVAL_SECONDS,
        "window": "03:30-04:00 KST",
        "max_bytes": INQUIRY_BACKUP_MAX_BYTES,
    }


def inquiry_backup_loop() -> None:
    time.sleep(5)
    while True:
        try:
            inquiry_backup_tick()
        except Exception as exc:  # noqa: BLE001 — 백업 오류가 패널을 막지 않게
            print(f"[문의백업] 점검 오류: {exc}")
        time.sleep(INQUIRY_BACKUP_INTERVAL_SECONDS)


def start_inquiry_backup() -> None:
    if os.environ.get("SEONSIM_INQ_BACKUP", "1") == "0":
        print("[문의백업] 문의·예약 텍스트 백업 꺼짐 (SEONSIM_INQ_BACKUP=0)")
        return
    print(f"[문의백업] 문의·예약 텍스트 백업 시작 · {INQUIRY_BACKUP_INTERVAL_SECONDS}초마다 점검 · "
          f"하루 1회(03:30~04:00 KST)/변경 시 · 상한 {INQUIRY_BACKUP_MAX_BYTES // 1024}KB")
    threading.Thread(target=inquiry_backup_loop, daemon=True, name="seonsim-inq-backup").start()


# ---------------------------------------------------------------- v47: 로그 2MB 자동 자르기

def _tail_lines_bytes(path: Path, keep_lines: int) -> bytes:
    """파일 끝에서 최근 keep_lines 줄만 읽는다 (inode 유지를 위해 in-place 로 다시 쓰려고)."""
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        window = 256 * 1024
        while True:
            start = max(0, size - window)
            f.seek(start)
            data = f.read(size - start)
            lines = data.splitlines(keepends=True)
            if start > 0 and lines:
                lines = lines[1:]  # 창 앞이 잘린 첫 줄은 버린다
            if len(lines) >= keep_lines or start == 0:
                return b"".join(lines[-keep_lines:])
            window *= 2


def rotate_logs_once(base_dir: Path | None = None, max_bytes: int | None = None,
                     keep_lines: int | None = None) -> dict:
    """BASE_DIR 의 모든 *.log 를 점검해 2MB 초과한 파일만 최근 500줄로 in-place 자른다.

    · 2MB 이하 파일은 열지도 않는다 (발열·용량 0).
    · r+b 로 같은 inode 에 덮어쓰고 truncate → nohup 리다이렉트(>>)로 열려 있는 파일도 끊기지 않는다.
    """
    base = Path(base_dir) if base_dir is not None else BASE_DIR
    max_bytes = LOG_ROTATE_MAX_BYTES if max_bytes is None else int(max_bytes)
    keep_lines = LOG_ROTATE_KEEP_LINES if keep_lines is None else int(keep_lines)
    rotated: list[str] = []
    with _log_rotate_lock:
        try:
            logs = sorted(p for p in base.glob("*.log") if p.is_file())
        except OSError:
            logs = []
        for lp in logs:
            try:
                size = lp.stat().st_size
                if size <= max_bytes:
                    continue
                kept = _tail_lines_bytes(lp, keep_lines)
                with open(lp, "r+b") as f:
                    f.seek(0)
                    f.write(kept)
                    f.truncate()
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except OSError:
                        pass
                rotated.append(lp.name)
                print(f"[로그정리] {lp.name} {round(size / 1048576, 2)}MB → 최근 {keep_lines}줄만 유지", flush=True)
            except OSError as exc:
                print(f"[로그정리] {lp.name} 자르기 실패: {exc}", flush=True)
        total_bytes = 0
        for lp in logs:
            try:
                total_bytes += lp.stat().st_size
            except OSError:
                pass
        prev = _read_small_json(LOG_ROTATE_STATE_FILE, {})
        if not isinstance(prev, dict):
            prev = {}
        state = {
            "last_check_at": _now_kst_iso(),
            "rotated_count": len(rotated),
            "last_rotated_files": rotated,
            "total_rotated": int(prev.get("total_rotated") or 0) + len(rotated),
            "total_log_mb": round(total_bytes / 1048576, 2),
        }
        try:
            _write_small_json(LOG_ROTATE_STATE_FILE, state)
        except OSError:
            pass
    return state


def log_rotate_status() -> dict:
    """v47: GET /status 용 로그 정리 요약 (가벼운 stat 만)."""
    st = _read_small_json(LOG_ROTATE_STATE_FILE, {})
    if not isinstance(st, dict):
        st = {}
    total = 0
    try:
        for lp in BASE_DIR.glob("*.log"):
            try:
                total += lp.stat().st_size
            except OSError:
                pass
    except OSError:
        pass
    return {
        "last_check_at": st.get("last_check_at") or "",
        "rotated_count": int(st.get("rotated_count") or 0),
        "last_rotated_files": list(st.get("last_rotated_files") or []),
        "total_rotated": int(st.get("total_rotated") or 0),
        "total_log_mb": round(total / 1048576, 2),
        "max_mb": round(LOG_ROTATE_MAX_BYTES / 1048576, 1),
        "keep_lines": LOG_ROTATE_KEEP_LINES,
        "interval_sec": LOG_ROTATE_INTERVAL_SECONDS,
    }


def log_rotate_loop() -> None:
    time.sleep(2)
    while True:
        try:
            rotate_logs_once()
        except Exception as exc:  # noqa: BLE001 — 로그 정리 오류가 패널을 막지 않게
            print(f"[로그정리] 오류: {exc}")
        time.sleep(LOG_ROTATE_INTERVAL_SECONDS)


def start_log_rotate() -> None:
    if os.environ.get("SEONSIM_LOG_ROTATE", "1") == "0":
        print("[로그정리] 로그 자동 자르기 꺼짐 (SEONSIM_LOG_ROTATE=0)")
        return
    print(f"[로그정리] 로그 2MB 초과 시 최근 {LOG_ROTATE_KEEP_LINES}줄만 유지 · 기동 1회 + "
          f"{LOG_ROTATE_INTERVAL_SECONDS // 3600}시간마다")
    threading.Thread(target=log_rotate_loop, daemon=True, name="seonsim-log-rotate").start()


class PanelServer(ThreadingHTTPServer):
    allow_reuse_address = True  # 자동 업데이트 재시작 때 같은 포트를 바로 다시 열 수 있게
    daemon_threads = True


# ---------------------------------------------------------------- Termux wake lock (v33)
# 화면 꺼짐·Doze 로 공기계가 깊이 잠들면 1분 RSI 의 네트워크 대기와 60초 대기가 벽시계로
# 몇 배까지 늘어난다(v31~v32 실측: 활성 11초인데 벽시계는 105초). Termux wake lock 을 한 번
# 잡아 기기가 잠들지 않게 한다. termux-wake-lock 이 없으면 조용히 건너뛴다.
_wakelock_state = {"attempted": False, "ok": False, "detail": ""}
WAKELOCK_PATHS = ("/data/data/com.termux/files/usr/bin/termux-wake-lock",)


def acquire_termux_wakelock() -> dict:
    """v33: Termux wake lock 을 best-effort 로 한 번 잡는다. 결과는 /status.wakelock 으로 보인다."""
    if _wakelock_state["attempted"]:
        return dict(_wakelock_state)
    _wakelock_state["attempted"] = True
    cands: list[str] = []
    w = shutil.which("termux-wake-lock")
    if w:
        cands.append(w)
    for p in WAKELOCK_PATHS:
        if os.path.exists(p) and p not in cands:
            cands.append(p)
    if not cands:
        _wakelock_state["detail"] = "termux-wake-lock 없음"
        return dict(_wakelock_state)
    last = ""
    for exe in cands:
        try:
            proc = subprocess.run([exe], capture_output=True, text=True, timeout=10)
            if proc.returncode == 0:
                _wakelock_state["ok"] = True
                _wakelock_state["detail"] = f"ok: {exe}"
                print(f"[wakelock] Termux wake lock 잡음 ({exe})")
                return dict(_wakelock_state)
            last = f"rc={proc.returncode} {(proc.stderr or proc.stdout or '').strip()[:100]}"
        except Exception as exc:  # noqa: BLE001
            last = str(exc)[:100]
    _wakelock_state["detail"] = last or "실패"
    print(f"[wakelock] 건너뜀: {_wakelock_state['detail']}")
    return dict(_wakelock_state)


# ---------------------------------------------------------------- v45: 안정성 강화 팩
#  #2 감독 루프(supervisor.sh) · #3 연속 오류 차단기(blog_rank, check.py 의 야후 차단기) ·
#  #5 Termux:Boot 부팅 자동 시작 · 배터리 온도 가벼운 경고 · 고아 ffmpeg/yt-dlp 정리 ·
#  임시 음원 찌꺼기 정리 · 주 1회 일요일 새벽 클린 리프레시 · /health 반죽음 자가 점검

POCHEON_MANAGED_MARKER = "# pocheon-managed"
SUPERVISOR_SCRIPT_NAME = "supervisor.sh"
BOOT_SCRIPT_NAME = "start_pocheon_boot.sh"
TERMUX_BOOT_SCRIPT_NAME = "start_pocheon.sh"

_stability_state_lock = threading.RLock()
_stability_state = {
    "supervisor": {},
    "boot": {},
    "orphan_reaper": {"last_run_at": "", "last_count": 0, "reaped_total": 0, "last_reaped": []},
    "temp_cleanup": {"at": "", "files_removed": 0, "bytes_freed": 0, "last_day_kst": "", "removed": []},
    "weekly_refresh": {"last_skipped_at": "", "last_skipped_reason": "", "last_result": ""},
}


def _script_ready(path) -> bool:
    try:
        return os.path.isfile(path) and os.access(path, os.X_OK)
    except OSError:
        return False


def _bash_dq(text: str) -> str:
    """쌍따옴표 안에 넣을 경로를 bash 안전하게 이스케이프."""
    return (str(text).replace("\\", "\\\\").replace('"', '\\"')
            .replace("$", "\\$").replace("`", "\\`"))


_SUPERVISOR_TEMPLATE = """#!/data/data/com.termux/files/usr/bin/bash
# pocheon-managed — v45 공기계 리모컨 감독 루프 (bot_panel.py 자동 재시작)
# · 정상 종료(exit 0) 또는 stop_supervisor 파일이 생기면 깔끔히 끝낸다.
# · 일반 비정상 종료: 3초 뒤 다시 시작.
# · 60초 안에 5번 넘게 비정상 종료하면 과열·연속 충돌 방지를 위해 60초 쉰다.
# · POCHEON_SUPERVISED=1 — 이 감독 아래일 때만 /health 자가 점검이 os._exit(2) 로 재시작을 요청한다.
cd "@@PANEL_DIR@@" || exit 1
export POCHEON_SUPERVISED=1
STOP_FILE="stop_supervisor"
CRASH_WINDOW=60
CRASH_LIMIT=5
CRASH_COUNT=0
WINDOW_START=$(date +%s)

while true; do
  if [ -f "$STOP_FILE" ]; then
    echo "[supervisor] stop_supervisor 감지 — 종료합니다 ($(date '+%Y-%m-%d %H:%M:%S'))"
    exit 0
  fi
  echo "[supervisor] bot_panel.py 시작 ($(date '+%Y-%m-%d %H:%M:%S'))"
  python3 bot_panel.py
  rc=$?
  if [ "$rc" -eq 0 ]; then
    echo "[supervisor] 정상 종료(exit 0) — 감독 루프 종료"
    exit 0
  fi
  if [ -f "$STOP_FILE" ]; then
    echo "[supervisor] stop_supervisor 감지 — 종료합니다 ($(date '+%Y-%m-%d %H:%M:%S'))"
    exit 0
  fi
  now=$(date +%s)
  if [ $((now - WINDOW_START)) -ge "$CRASH_WINDOW" ]; then
    WINDOW_START=$now
    CRASH_COUNT=0
  fi
  CRASH_COUNT=$((CRASH_COUNT + 1))
  if [ "$CRASH_COUNT" -ge "$CRASH_LIMIT" ]; then
    echo "[supervisor] ${CRASH_WINDOW}초 안에 ${CRASH_COUNT}회 비정상 종료(exit $rc) — 과열 방지 ${CRASH_WINDOW}초 대기"
    sleep "$CRASH_WINDOW"
    CRASH_COUNT=0
    WINDOW_START=$(date +%s)
  else
    echo "[supervisor] 비정상 종료(exit $rc) — 3초 후 재시작"
    sleep 3
  fi
done
"""

_BOOT_TEMPLATE = """#!/data/data/com.termux/files/usr/bin/bash
# pocheon-managed — v45 Termux:Boot 부팅 자동 시작
# 부팅 직후 와이파이가 붙을 때까지 15초 기다렸다가 감독 루프(supervisor.sh)를 백그라운드로 띄운다.
termux-wake-lock >/dev/null 2>&1
sleep 15
cd "@@PANEL_DIR@@" || exit 1
nohup ./supervisor.sh >> supervisor.log 2>&1 &
echo "[boot] supervisor.sh 시작 ($(date '+%Y-%m-%d %H:%M:%S'))" >> supervisor.log
exit 0
"""


def build_supervisor_script(panel_dir=None) -> str:
    """v45: bot_panel.py 를 감싸는 감독 루프(supervisor.sh) 본문."""
    d = panel_dir if panel_dir is not None else BASE_DIR
    return _SUPERVISOR_TEMPLATE.replace("@@PANEL_DIR@@", _bash_dq(str(d)))


def build_boot_script(panel_dir=None) -> str:
    """v45: Termux:Boot 부팅 자동 시작 스크립트 본문."""
    d = panel_dir if panel_dir is not None else BASE_DIR
    return _BOOT_TEMPLATE.replace("@@PANEL_DIR@@", _bash_dq(str(d)))


def _write_script_file(path: Path, content: str) -> tuple[bool, str]:
    """스크립트를 0755 로 원자적으로 쓴다. '# pocheon-managed' 표시가 없는 남의 파일은 건드리지 않는다."""
    try:
        if path.exists():
            try:
                cur = path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                cur = ""
            if cur == content:
                try:
                    os.chmod(path, 0o755)
                except OSError:
                    pass
                return False, "unchanged"
            if POCHEON_MANAGED_MARKER not in cur:
                return False, "user-file"
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(content, encoding="utf-8")
        os.chmod(tmp, 0o755)
        os.replace(tmp, path)
        return True, "written"
    except OSError as exc:
        return False, f"error: {exc}"


def ensure_supervisor_script(panel_dir=None) -> dict:
    """v45: bot_panel.py 옆에 supervisor.sh (0755) 를 최신 내용으로 맞춘다."""
    d = Path(panel_dir) if panel_dir is not None else BASE_DIR
    path = d / SUPERVISOR_SCRIPT_NAME
    changed, detail = _write_script_file(path, build_supervisor_script(d))
    ready = _script_ready(path)
    if changed:
        print(f"[안정성] supervisor.sh 생성/갱신 ({path})")
    return {"path": str(path), "ready": ready, "changed": changed, "detail": detail}


def ensure_boot_scripts(panel_dir=None, home=None) -> dict:
    """v45: Termux:Boot 자동 시작 스크립트를 안전하게 배치한다.

    · ~/start_pocheon_boot.sh 는 항상 최신 내용으로 맞춘다 (우리 표시 없는 남의 파일은 보존).
    · ~/.termux/boot 폴더가 이미 있으면(Termux:Boot 앱이 만든 폴더) 그 안에도 start_pocheon.sh 로 둔다.
      폴더는 우리가 새로 만들지 않는다. 남의 파일(# pocheon-managed 없음)은 절대 덮어쓰지 않는다.
    """
    d = Path(panel_dir) if panel_dir is not None else BASE_DIR
    h = Path(home) if home is not None else Path.home()
    content = build_boot_script(d)
    home_script = h / BOOT_SCRIPT_NAME
    home_changed, home_detail = ((False, "no-home") if not h.is_dir()
                                 else _write_script_file(home_script, content))
    boot_dir = h / ".termux" / "boot"
    boot_script = boot_dir / TERMUX_BOOT_SCRIPT_NAME
    boot_changed, boot_detail = False, "no-boot-dir"
    if boot_dir.is_dir():
        boot_changed, boot_detail = _write_script_file(boot_script, content)
    if home_changed or boot_changed:
        print(f"[안정성] 부팅 스크립트 배치 ({home_script}"
              + (f", {boot_script}" if boot_changed else "") + ")")
    return {
        "home_script_path": str(home_script),
        "home_script_ready": _script_ready(home_script),
        "home_script_detail": home_detail,
        "boot_script_path": str(boot_script),
        "boot_script_ready": _script_ready(boot_script),
        "boot_script_detail": boot_detail,
        "termux_boot_installed": bool(boot_dir.is_dir() and _script_ready(boot_script)),
    }


def ensure_stability_artifacts(panel_dir=None, home=None) -> dict:
    """v45: 기동 때 supervisor.sh · 부팅 스크립트를 최신으로 맞춘다 (내용이 같으면 아무것도 안 씀)."""
    sup = ensure_supervisor_script(panel_dir)
    boot = ensure_boot_scripts(panel_dir, home)
    with _stability_state_lock:
        _stability_state["supervisor"] = sup
        _stability_state["boot"] = boot
    return {"supervisor": sup, "boot": boot}


# ---- v45: 배터리 온도 가벼운 경고 (termux-battery-status 가 있을 때만)

BATTERY_POLL_SECONDS = 300          # 5분마다 1회 (CPU 거의 0)
BATTERY_CMD_TIMEOUT = 5
BATTERY_TEMP_ALERT_C = 40.0
BATTERY_HOT_STREAK_NEEDED = 2       # 40°C 이상이 2번 연속이면 경고 (순간 튐 방지)
BATTERY_ALERT_COOLDOWN = 3600.0     # 같은 경고는 1시간에 1번
BATTERY_BIN_FALLBACK_PATHS = ("/data/data/com.termux/files/usr/bin/termux-battery-status",)

_battery_lock = threading.Lock()
_battery_state = {
    "available": None,
    "temperature_c": None,
    "percentage": None,
    "plugged": "",
    "status": "",
    "checked_at": "",
    "hot_streak": 0,
    "alerts_sent": 0,
    "last_alert_at": "",
    "last_alert_mono": 0.0,
    "error": "",
}


def _find_battery_cmd():
    """termux-battery-status 실행 파일 경로 (PATH → Termux 기본 경로). 없으면 None."""
    w = shutil.which("termux-battery-status")
    if w:
        return w
    for p in BATTERY_BIN_FALLBACK_PATHS:
        if os.path.exists(p) and os.access(p, os.X_OK):
            return p
    return None


def _run_battery_status(cmd: str) -> dict:
    proc = subprocess.run([cmd], capture_output=True, text=True, timeout=BATTERY_CMD_TIMEOUT)
    if proc.returncode != 0:
        raise RuntimeError(f"rc={proc.returncode} {(proc.stderr or proc.stdout or '').strip()[:100]}")
    data = json.loads(proc.stdout or "{}")
    if not isinstance(data, dict):
        raise ValueError("battery status not dict")
    return data


def _battery_number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def battery_status() -> dict:
    with _battery_lock:
        st = dict(_battery_state)
    st.pop("last_alert_mono", None)
    return st


def check_battery_once(runner=None, sender=None, now_mono=None) -> dict:
    """v45: termux-battery-status 를 1회 실행해 온도를 기록하고, 40°C 이상이 2번 연속이면 1회 경고.

    · 바이너리가 없으면 조용히 available=False 로 두고 끝낸다 (termux-api 없는 환경).
    · runner 를 주면 그걸 실행한다 (테스트용).
    """
    if runner is None:
        cmd = _find_battery_cmd()
        if not cmd:
            with _battery_lock:
                _battery_state["available"] = False
                _battery_state["error"] = "termux-battery-status 없음"
            return battery_status()

        def runner():
            return _run_battery_status(cmd)
    try:
        data = runner()
    except FileNotFoundError:
        with _battery_lock:
            _battery_state["available"] = False
            _battery_state["error"] = "termux-battery-status 없음"
        return battery_status()
    except Exception as exc:  # noqa: BLE001
        with _battery_lock:
            _battery_state["error"] = str(exc)[:120]
        return battery_status()

    if not isinstance(data, dict):
        with _battery_lock:
            _battery_state["error"] = "battery status not dict"
        return battery_status()
    temp = _battery_number(data.get("temperature"))
    pct = _battery_number(data.get("percentage"))
    with _battery_lock:
        _battery_state["available"] = True
        _battery_state["temperature_c"] = round(temp, 1) if temp is not None else None
        _battery_state["percentage"] = int(pct) if pct is not None else None
        _battery_state["plugged"] = str(data.get("plugged") or "")
        _battery_state["status"] = str(data.get("status") or "")
        _battery_state["checked_at"] = _now_kst_iso()
        _battery_state["error"] = ""
        if temp is not None and temp >= BATTERY_TEMP_ALERT_C:
            _battery_state["hot_streak"] = int(_battery_state.get("hot_streak") or 0) + 1
        else:
            _battery_state["hot_streak"] = 0
        hot_streak = _battery_state["hot_streak"]
        temp_c = _battery_state["temperature_c"]
        pct_val = _battery_state["percentage"]

    now = time.monotonic() if now_mono is None else float(now_mono)
    if hot_streak >= BATTERY_HOT_STREAK_NEEDED:
        with _battery_lock:
            last = float(_battery_state.get("last_alert_mono") or 0.0)
            can_alert = last <= 0 or (now - last) >= BATTERY_ALERT_COOLDOWN
        if can_alert:
            text = f"🌡️ 공기계 배터리 온도 주의: {temp_c}°C (충전: {pct_val}%)"
            if _send_agent_text(text, sender=sender):
                with _battery_lock:
                    _battery_state["alerts_sent"] = int(_battery_state.get("alerts_sent") or 0) + 1
                    _battery_state["last_alert_mono"] = now
                    _battery_state["last_alert_at"] = _now_kst_iso()
    return battery_status()


def battery_watch_loop() -> None:
    """v45: 5분마다 termux-battery-status 로 배터리 온도를 읽는 가벼운 감시 스레드."""
    time.sleep(30)  # 기동 직후 다른 초기화가 끝난 뒤 첫 확인
    while True:
        try:
            check_battery_once()
        except Exception as exc:  # noqa: BLE001
            print(f"[배터리] 확인 오류: {exc}")
        time.sleep(BATTERY_POLL_SECONDS)


def start_battery_watcher() -> None:
    if os.environ.get("SEONSIM_BATTERY_WATCH", "1") == "0":
        print("[배터리] 온도 감시 꺼짐 (SEONSIM_BATTERY_WATCH=0)")
        return
    cmd = _find_battery_cmd()
    if not cmd:
        with _battery_lock:
            _battery_state["available"] = False
            _battery_state["error"] = "termux-battery-status 없음"
        print("[배터리] termux-battery-status 없음 — 온도 경고 건너뜀")
        return
    print(f"[배터리] 온도 감시 시작 · {BATTERY_POLL_SECONDS}초마다 · {cmd}")
    threading.Thread(target=battery_watch_loop, daemon=True, name="seonsim-battery").start()


def _send_agent_text(text: str, sender=None) -> bool:
    """#에이전트 웹훅으로 짧은 알림 1건. sender(webhook, payload) 를 주면 그걸로 보낸다 (테스트용)."""
    if sender is not None:
        try:
            sender(get_agent_webhook(), {"allowed_mentions": {"parse": []}, "content": text})
            return True
        except Exception:  # noqa: BLE001
            return False
    return _send_agent_alert(text)


# ---- v45: /health 반죽음(deadlock) 자가 점검

HEALTH_PROBE_INTERVAL_SEC = 60
HEALTH_PROBE_TIMEOUT_SEC = 5
HEALTH_PROBE_MAX_FAILURES = 3
HEALTH_ALERT_COOLDOWN_SEC = 3600.0

_health_lock = threading.Lock()
_health_state = {
    "consecutive_failures": 0,
    "supervised": False,
    "last_ok_at": "",
    "last_fail_at": "",
    "last_probe_at": "",
    "alerts_sent": 0,
    "last_alert_mono": 0.0,
    "exit_requested": 0,
}


def _probe_health(port=None, timeout=HEALTH_PROBE_TIMEOUT_SEC) -> bool:
    """http://127.0.0.1:<PORT>/health 를 아주 가볍게 1번 찔러 본다."""
    url = f"http://127.0.0.1:{int(port or PORT)}/health"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "pocheon-health-probe/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if int(getattr(resp, "status", 0) or 0) != 200:
                return False
            data = json.loads(resp.read(4096).decode("utf-8", "replace"))
            return isinstance(data, dict) and bool(data.get("ok"))
    except Exception:  # noqa: BLE001
        return False


def health_probe_status() -> dict:
    return {
        "consecutive_failures": int(_health_state.get("consecutive_failures") or 0),
        "supervised": os.environ.get("POCHEON_SUPERVISED") == "1",
        "last_ok_at": _health_state.get("last_ok_at", ""),
        "last_fail_at": _health_state.get("last_fail_at", ""),
        "last_probe_at": _health_state.get("last_probe_at", ""),
        "alerts_sent": int(_health_state.get("alerts_sent") or 0),
        "exit_requested": int(_health_state.get("exit_requested") or 0),
    }


def health_probe_once(probe=None, sender=None, now_mono=None, exiter=None) -> dict:
    """v45: /health 자가 확인 1회.

    · 3번 연속 실패하면 #에이전트 경고 (1시간 쿨다운).
    · supervisor.sh 아래(POCHEON_SUPERVISED=1)일 때만 os._exit(2) 로 스스로 끝나 재시작을 부탁한다.
      감독 없이 돌고 있으면 절대 종료하지 않는다 (서버가 영영 죽는다).
    """
    ok = bool((probe or _probe_health)())
    now = time.monotonic() if now_mono is None else float(now_mono)
    supervised = os.environ.get("POCHEON_SUPERVISED") == "1"
    alert_text = ""
    should_exit = False
    with _health_lock:
        _health_state["supervised"] = supervised
        _health_state["last_probe_at"] = _now_kst_iso()
        if ok:
            _health_state["consecutive_failures"] = 0
            _health_state["last_ok_at"] = _now_kst_iso()
        else:
            _health_state["consecutive_failures"] = int(_health_state.get("consecutive_failures") or 0) + 1
            _health_state["last_fail_at"] = _now_kst_iso()
            fails = _health_state["consecutive_failures"]
            if fails >= HEALTH_PROBE_MAX_FAILURES:
                last = float(_health_state.get("last_alert_mono") or 0.0)
                if last <= 0 or (now - last) >= HEALTH_ALERT_COOLDOWN_SEC:
                    tail = ("감독 루프가 자동으로 다시 켭니다" if supervised
                            else "감독(supervisor.sh) 없이 실행 중이라 종료하지 않았어요")
                    alert_text = f"⚠️ 공기계 리모컨 응답 없음 — /health {fails}번 연속 실패 · {tail}"
                    _health_state["last_alert_mono"] = now
                if supervised:
                    should_exit = True
    if alert_text and _send_agent_text(alert_text, sender=sender):
        with _health_lock:
            _health_state["alerts_sent"] = int(_health_state.get("alerts_sent") or 0) + 1
    if should_exit:
        with _health_lock:
            _health_state["exit_requested"] = int(_health_state.get("exit_requested") or 0) + 1
        print("[health] /health 3회 연속 실패 + 감독 중 → os._exit(2) 로 재시작 요청", flush=True)
        (exiter or os._exit)(2)
    return health_probe_status()


def health_probe_loop() -> None:
    time.sleep(HEALTH_PROBE_INTERVAL_SEC)
    while True:
        try:
            health_probe_once()
        except Exception as exc:  # noqa: BLE001
            print(f"[health] 자가 점검 오류: {exc}")
        time.sleep(HEALTH_PROBE_INTERVAL_SEC)


def start_health_probe() -> None:
    if os.environ.get("SEONSIM_HEALTH_PROBE", "1") == "0":
        print("[health] 자가 점검 꺼짐 (SEONSIM_HEALTH_PROBE=0)")
        return
    sup = "예" if os.environ.get("POCHEON_SUPERVISED") == "1" else "아니오"
    print(f"[health] 자가 점검 시작 · {HEALTH_PROBE_INTERVAL_SEC}초마다 http://127.0.0.1:{PORT}/health · 감독 중: {sup}")
    threading.Thread(target=health_probe_loop, daemon=True, name="seonsim-health").start()


# ---- v45: 고아/멈춘 ffmpeg · yt-dlp 정리 (재생 중은 절대 건드리지 않는다)

ORPHAN_YTDLP_MAX_AGE_SEC = 600          # yt-dlp 10분 넘게 붙잡고 있으면 멈춘 것
ORPHAN_FFMPEG_MAX_AGE_SEC = 4 * 3600    # ffmpeg 4시간 넘게 살아 있으면 비정상
ORPHAN_REAP_INTERVAL_SEC = 12 * 60      # 12분마다 점검
ORPHAN_ALERT_MIN_COUNT = 3              # 한 번에 3개 넘게 치웠을 때만 #에이전트 알림
ORPHAN_ALERT_COOLDOWN_SEC = 6 * 3600.0


def _read_proc_stat(proc_root, pid):
    """(ppid, starttime_ticks) — /proc/<pid>/stat 의 'pid (comm) state ppid ...' 형식."""
    try:
        raw = Path(proc_root, str(pid), "stat").read_text(encoding="utf-8", errors="replace")
        rp = raw.rfind(")")
        if rp < 0:
            return None, None
        rest = raw[rp + 2:].split()
        ppid = int(rest[1])
        start_ticks = int(rest[19]) if len(rest) > 19 else None
        return ppid, start_ticks
    except (OSError, ValueError, IndexError):
        return None, None


def _proc_btime(proc_root="/proc"):
    try:
        text = Path(proc_root, "stat").read_text(encoding="utf-8", errors="replace")
        for line in text.splitlines():
            if line.startswith("btime "):
                return float(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def _proc_elapsed_sec(proc_root, pid, start_ticks, now, btime=None):
    """프로세스가 살아온 시간(초). starttime + 부팅시각 우선, 안 되면 /proc/<pid> 폴더 mtime."""
    try:
        hz = float(os.sysconf("SC_CLK_TCK"))
    except (ValueError, OSError, AttributeError):
        hz = 100.0
    if start_ticks is not None and btime is not None and hz > 0:
        elapsed = now - (btime + start_ticks / hz)
        if elapsed >= 0:
            return elapsed
    try:
        return max(0.0, now - os.path.getmtime(Path(proc_root, str(pid))))
    except OSError:
        return None


def scan_youtube_processes(proc_root="/proc", now=None, self_pid=None):
    """ffmpeg · yt-dlp 프로세스 목록 — [{pid, kind, name, ppid, elapsed_sec, cmdline}].

    /proc 를 못 읽거나 항목이 사라졌으면 조용히 건너뛴다 (Termux /proc 권한 안전).
    """
    now = time.time() if now is None else float(now)
    self_pid = os.getpid() if self_pid is None else int(self_pid)
    btime = _proc_btime(proc_root)
    out = []
    try:
        entries = os.listdir(proc_root)
    except OSError:
        return out
    for d in entries:
        if not d.isdigit():
            continue
        pid = int(d)
        if pid == self_pid or pid <= 1:
            continue
        pdir = Path(proc_root, d)
        try:
            raw = (pdir / "cmdline").read_bytes()
            args = [a.decode("utf-8", "replace") for a in raw.split(b"\0") if a]
        except OSError:
            continue
        try:
            comm = (pdir / "comm").read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            comm = ""
        if not comm and not args:
            continue
        joined = " ".join(args)
        low_comm = comm.lower()
        low_args = [os.path.basename(a).lower() for a in args[:3]]
        kind = ""
        if "ffmpeg" in low_comm or any("ffmpeg" in a for a in low_args):
            kind = "ffmpeg"
        elif ("yt-dlp" in low_comm or "yt-dlp" in joined.lower() or "yt_dlp" in low_comm
              or any("yt_dlp" in a or "yt-dlp" in a for a in low_args)):
            kind = "yt-dlp"
        if not kind:
            continue
        ppid, start_ticks = _read_proc_stat(proc_root, pid)
        elapsed = _proc_elapsed_sec(proc_root, pid, start_ticks, now, btime)
        out.append({
            "pid": pid,
            "kind": kind,
            "name": comm or (args[0] if args else ""),
            "ppid": ppid,
            "elapsed_sec": round(elapsed, 1) if elapsed is not None else None,
            "cmdline": joined[:300],
        })
    return out


def select_orphan_targets(procs, now=None):
    """정리해도 안전한 ffmpeg · yt-dlp 만 고른다.

    · 부모가 죽어 ppid==1 (고아) → 재생 중일 수 없으니 정리
    · yt-dlp 가 10분 넘게, ffmpeg 가 4시간 넘게 붙잡고 있으면 → 비정상(멈춤)으로 보고 정리
    · 그 밖(음악봇 자식으로 재생 중인 ffmpeg 등)은 절대 건드리지 않는다.
    """
    targets = []
    for p in procs or []:
        kind = p.get("kind")
        if kind not in ("ffmpeg", "yt-dlp"):
            continue
        ppid = p.get("ppid")
        elapsed = p.get("elapsed_sec")
        reason = ""
        if ppid == 1:
            reason = "orphan(ppid=1)"
        elif kind == "yt-dlp" and elapsed is not None and elapsed > ORPHAN_YTDLP_MAX_AGE_SEC:
            reason = f"stuck yt-dlp {int(elapsed)}s"
        elif kind == "ffmpeg" and elapsed is not None and elapsed > ORPHAN_FFMPEG_MAX_AGE_SEC:
            reason = f"stuck ffmpeg {int(elapsed)}s"
        if reason:
            t = dict(p)
            t["reason"] = reason
            targets.append(t)
    return targets


def _terminate_pid(pid, killer=None) -> bool:
    pid = int(pid)
    if killer is not None:
        try:
            killer(pid)
            return True
        except Exception:  # noqa: BLE001
            return False
    if pid <= 1 or pid == os.getpid():
        return False
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    for _ in range(15):
        time.sleep(0.1)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except OSError:
            break
    try:
        os.kill(pid, signal.SIGKILL)
        return True
    except OSError:
        return False


def reap_orphan_processes(procs=None, killer=None, now=None, proc_root="/proc", sender=None) -> dict:
    """v45: 고아·장시간 멈춘 ffmpeg/yt-dlp 프로세스를 안전하게 정리한다."""
    now_ts = time.time() if now is None else float(now)
    if procs is None:
        procs = scan_youtube_processes(proc_root=proc_root, now=now_ts)
    targets = select_orphan_targets(procs, now=now_ts)
    reaped, failed = [], []
    for t in targets:
        if _terminate_pid(t["pid"], killer=killer):
            reaped.append(t)
        else:
            failed.append(t)
    with _stability_state_lock:
        rs = _stability_state["orphan_reaper"]
        rs["last_run_ts"] = now_ts
        rs["last_run_at"] = _now_kst_iso()
        rs["last_count"] = len(reaped)
        rs["reaped_total"] = int(rs.get("reaped_total") or 0) + len(reaped)
        if reaped:
            rs["last_reaped"] = [
                {"pid": t["pid"], "kind": t["kind"], "reason": t["reason"],
                 "elapsed_sec": t.get("elapsed_sec")} for t in reaped]
    for t in reaped:
        print(f"[안정성] {t['kind']} pid={t['pid']} 정리 ({t['reason']})")
    if len(reaped) >= ORPHAN_ALERT_MIN_COUNT:
        last = float(_stability_state["orphan_reaper"].get("last_notify_mono") or 0.0)
        now_mono = time.monotonic()
        if last <= 0 or (now_mono - last) >= ORPHAN_ALERT_COOLDOWN_SEC:
            kinds = ", ".join(sorted({t["kind"] for t in reaped}))
            txt = f"🧹 공기계 고아 프로세스 {len(reaped)}개 정리 ({kinds})"
            if _send_agent_text(txt, sender=sender):
                _stability_state["orphan_reaper"]["last_notify_mono"] = now_mono
    return {"checked": len(procs), "reaped": len(reaped), "failed": len(failed),
            "targets": [{"pid": t["pid"], "kind": t["kind"], "reason": t["reason"]} for t in reaped]}


# ---- v45: 임시 음원 찌꺼기 파일 자동 청소

TEMP_CLEANUP_AGE_SEC = 6 * 3600     # 최근 6시간 안에 만진 파일은 절대 건드리지 않는다
TEMP_BOT_PREFIXES = ("seonsim_", "pocheon_", "music_", "ytdl", "ffmpeg_")
TEMP_NEVER_EXTS = (".json", ".py", ".pyc", ".txt", ".sh", ".log", ".pid", ".flag",
                   ".db", ".md", ".html", ".png", ".jpg", ".jpeg", ".webp", ".lock")
TEMP_ARTIFACT_SUFFIXES = (".part", ".ytdl")
TEMP_ARTIFACT_MARKERS = (".part-frag", ".temp.")
TEMP_AUDIO_EXTS = (".webm", ".m4a", ".mp3", ".opus", ".ogg", ".wav")


def _is_temp_cleanup_candidate(name: str, mtime: float, now: float, *, allow_audio: bool) -> bool:
    """지워도 안전한 임시 음원 찌꺼기인지 판단한다 (이름 규칙 + 마지막 수정 6시간 이상 경과)."""
    lname = str(name or "").lower()
    if not lname or lname.startswith("."):
        return False
    if any(lname.endswith(ext) for ext in TEMP_NEVER_EXTS):
        return False
    if (now - float(mtime)) < TEMP_CLEANUP_AGE_SEC:
        return False  # 최근에 만진 파일 = 다운로드·재생 중일 수 있으니 절대 건드리지 않는다
    if any(lname.endswith(s) for s in TEMP_ARTIFACT_SUFFIXES):
        return True
    if any(m in lname for m in TEMP_ARTIFACT_MARKERS):
        return True
    if allow_audio and lname.endswith(TEMP_AUDIO_EXTS):
        return True
    return False


def cleanup_temp_artifacts(now=None, panel_dir=None, temp_dir=None) -> dict:
    """v45: 임시 음원 찌꺼기 파일을 안전하게 정리한다.

    · BASE_DIR: 이름이 *.part · *.ytdl · *.part-Frag* · *.temp.* 인 것만 (json·py·txt·sh·오디오는 보존)
    · BASE_DIR/music_cache · BASE_DIR/downloads · <tmp>/seonsim_music_cache: 오디오 확장자도 포함
    · <tmp> 바로 아래: 이름이 봇 접두사(seonsim_ · pocheon_ · music_ · ytdl · ffmpeg_)인 파일만
    · 최근 6시간 안에 수정된 파일은 절대 지우지 않는다 (다운로드·재생 중 보호)
    """
    now_ts = time.time() if now is None else float(now)
    base = Path(panel_dir) if panel_dir is not None else BASE_DIR
    tdir = Path(temp_dir) if temp_dir is not None else Path(tempfile.gettempdir())
    removed, freed, errors = [], 0, 0

    def sweep(dir_path: Path, *, allow_audio: bool, prefix_only: bool = False) -> None:
        nonlocal freed, errors
        try:
            with os.scandir(dir_path) as it:
                entries = list(it)
        except OSError:
            return
        for ent in entries:
            try:
                if not ent.is_file(follow_symlinks=False):
                    continue
                name = ent.name
                if prefix_only and not name.startswith(TEMP_BOT_PREFIXES):
                    continue
                st = ent.stat(follow_symlinks=False)
                if not _is_temp_cleanup_candidate(name, st.st_mtime, now_ts, allow_audio=allow_audio):
                    continue
                size = int(st.st_size or 0)
                os.remove(ent.path)
                removed.append(name)
                freed += size
            except OSError:
                errors += 1

    sweep(base, allow_audio=False)
    for sub in ("music_cache", "downloads"):
        sweep(base / sub, allow_audio=True)
    if str(tdir) not in ("/", str(Path.home())) and tdir.is_dir():
        sweep(tdir / "seonsim_music_cache", allow_audio=True)
        sweep(tdir, allow_audio=True, prefix_only=True)
    return {"files_removed": len(removed), "bytes_freed": int(freed), "errors": int(errors),
            "removed": removed[:30], "at": _now_kst_iso()}


def run_temp_cleanup(now=None, panel_dir=None, temp_dir=None) -> dict:
    """v45: 임시 찌꺼기 정리 1회 실행 + stability 상태에 기록."""
    ts = time.time() if now is None else float(now)
    res = cleanup_temp_artifacts(now=ts, panel_dir=panel_dir, temp_dir=temp_dir)
    now_kst = datetime.fromtimestamp(ts, check.KST)
    with _stability_state_lock:
        _stability_state["temp_cleanup"] = {
            "at": res["at"],
            "files_removed": res["files_removed"],
            "bytes_freed": res["bytes_freed"],
            "last_day_kst": now_kst.strftime("%Y-%m-%d"),
            "removed": res["removed"],
        }
    if res["files_removed"]:
        print(f"[안정성] 임시 찌꺼기 {res['files_removed']}개 정리 ({res['bytes_freed']} bytes)")
    return res


# ---- v45: 주 1회 일요일 새벽 클린 리프레시 (04:20~04:50 KST, 재생 중 아니면)

WEEKLY_REFRESH_WINDOW_START = (4, 20)   # 일요일 KST 04:20
WEEKLY_REFRESH_WINDOW_END = (4, 50)     # 일요일 KST 04:50 전까지


def weekly_refresh_week_key(now_kst: datetime) -> str:
    """ISO 주 키 — 예: '2027-W01'. 한 주에 한 번만 리프레시 하도록 기록한다."""
    iso = now_kst.isocalendar()
    year = int(getattr(iso, "year", iso[0]))
    week = int(getattr(iso, "week", iso[1]))
    return f"{year}-W{week:02d}"


def in_weekly_refresh_window(now_kst: datetime) -> bool:
    t = _as_kst(now_kst)
    if t.weekday() != 6:  # Sunday
        return False
    hm = (t.hour, t.minute)
    return WEEKLY_REFRESH_WINDOW_START <= hm < WEEKLY_REFRESH_WINDOW_END


def is_music_active(proc_root="/proc", now=None) -> bool:
    """음악이 실제로 재생/다운로드 중인지 — 고아가 아닌 ffmpeg · yt-dlp 프로세스가 살아 있으면 True."""
    for p in scan_youtube_processes(proc_root=proc_root, now=now):
        if p.get("ppid") != 1:
            return True
    return False


def _set_panel_state_key(key: str, value) -> None:
    """panel_state.json 의 다른 필드는 보존하고 key 하나만 갱신."""
    with _state_lock:
        data = _load_panel_state()
        data[key] = value
        STATE_FILE.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


def _restart_proc_clean(key: str) -> tuple[bool, str]:
    """v45: 유지 희망(want_*)을 건드리지 않고 프로세스만 깔끔히 껐다 켠다."""
    p = _procs.get(key)
    if p is not None and p.poll() is None:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
        except Exception:  # noqa: BLE001
            pass
        try:
            p.wait(timeout=5)
        except Exception:  # noqa: BLE001
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except Exception:  # noqa: BLE001
                pass
            try:
                p.wait(timeout=2)
            except Exception:  # noqa: BLE001
                pass
        _procs[key] = None
    ok, msg = start_proc(key)
    if ok:
        _watchdog_state["restarts"][key] = int(_watchdog_state["restarts"].get(key) or 0) + 1
        _watchdog_state["last_restart_kst"][key] = _now_kst_iso()
        _watchdog_state["started_at"][key] = time.monotonic()
    return ok, msg


def weekly_refresh_tick(now=None, playing_checker=None, restart_fn=None, sender=None) -> dict:
    """v45: 일요일 04:20~04:50 KST, 한 주에 1번만, 음악 재생 중이 아닐 때 bot · rsi 를 깔끔히 재시작.

    · 음악이 재생 중이면 이번 창은 깔끔히 건너뛴다 (다음 주에 다시).
    · 사용자가 꺼 둔 프로세스(want_* False)는 켜지 않는다.
    · 완료되면 #에이전트 웹훅으로 한 줄 알린다.
    """
    now_kst = _as_kst(now) if now is not None else _as_kst()
    if not in_weekly_refresh_window(now_kst):
        return {"action": "outside_window"}
    week_key = weekly_refresh_week_key(now_kst)
    state = _load_panel_state()
    if str(state.get("last_weekly_refresh_week") or "") == week_key:
        return {"action": "already_done", "week": week_key}
    checker = playing_checker or is_music_active
    try:
        playing = bool(checker())
    except Exception:  # noqa: BLE001 — 확인 실패 시 안전하게 건너뛴다
        playing = True
    if playing:
        with _stability_state_lock:
            _stability_state["weekly_refresh"]["last_skipped_at"] = now_kst.strftime("%Y-%m-%d %H:%M KST")
            _stability_state["weekly_refresh"]["last_skipped_reason"] = "playing"
        print("[주간리프레시] 음악 재생 중 — 이번 일요일 창은 건너뜁니다")
        return {"action": "skipped_playing", "week": week_key}
    fn = restart_fn or _restart_proc_clean
    results = {}
    for key in ("bot", "rsi"):
        if not get_want(key):
            results[key] = "off"
            continue
        try:
            ok, msg = fn(key)
        except Exception as exc:  # noqa: BLE001
            ok, msg = False, str(exc)[:120]
        results[key] = "ok" if ok else f"fail:{msg}"
    if not any(v == "ok" for v in results.values()):
        return {"action": "failed", "week": week_key, "results": results}
    try:
        _set_panel_state_key("last_weekly_refresh_week", week_key)
        _set_panel_state_key("last_weekly_refresh_at", now_kst.strftime("%Y-%m-%d %H:%M KST"))
    except OSError:
        pass
    with _stability_state_lock:
        _stability_state["weekly_refresh"]["last_result"] = ", ".join(f"{k}:{v}" for k, v in results.items())
    text = "🧹 주간 새벽 리프레시 완료 (bot/rsi 메모리 초기화)"
    _send_agent_text(text, sender=sender)
    print(f"[주간리프레시] 완료 {week_key} {results}")
    return {"action": "done", "week": week_key, "results": results}


def weekly_refresh_status() -> dict:
    state = _load_panel_state()
    with _stability_state_lock:
        info = dict(_stability_state.get("weekly_refresh") or {})
    return {
        "last_week": str(state.get("last_weekly_refresh_week") or ""),
        "last_at": str(state.get("last_weekly_refresh_at") or ""),
        "last_result": info.get("last_result", ""),
        "last_skipped_at": info.get("last_skipped_at", ""),
        "last_skipped_reason": info.get("last_skipped_reason", ""),
        "window": "Sun 04:20-04:50 KST",
    }


# ---- v45: 주기 안정성 점검 (30초마다 깨어 시각이 된 일만 실행)

STABILITY_TICK_SECONDS = 30


def stability_tick(now=None) -> dict:
    """v45: 주기 안정성 점검 1회 — 시각이 된 일만 아주 가볍게 실행한다."""
    now_kst = _as_kst(now) if now is not None else _as_kst()
    ts = now_kst.timestamp()
    out = {}
    with _stability_state_lock:
        last_reap = float((_stability_state.get("orphan_reaper") or {}).get("last_run_ts") or 0.0)
    if ts - last_reap >= ORPHAN_REAP_INTERVAL_SEC:
        out["reap"] = reap_orphan_processes(now=ts)
    today = now_kst.strftime("%Y-%m-%d")
    with _stability_state_lock:
        last_day = str((_stability_state.get("temp_cleanup") or {}).get("last_day_kst") or "")
    if last_day != today:
        out["temp_cleanup"] = run_temp_cleanup(now=ts)
    out["weekly"] = weekly_refresh_tick(now_kst)
    return out


def stability_loop() -> None:
    time.sleep(5)
    while True:
        try:
            stability_tick()
        except Exception as exc:  # noqa: BLE001
            print(f"[안정성] 점검 오류: {exc}")
        time.sleep(STABILITY_TICK_SECONDS)


def start_stability_loop() -> None:
    if os.environ.get("SEONSIM_STABILITY_LOOP", "1") == "0":
        print("[안정성] 주기 점검 꺼짐 (SEONSIM_STABILITY_LOOP=0)")
        return
    print(f"[안정성] 주기 점검 시작 · {STABILITY_TICK_SECONDS}초마다 "
          f"(고아 정리 {ORPHAN_REAP_INTERVAL_SEC // 60}분 · 임시 정리 하루 1회 · 일요일 04:20~04:50 주간 리프레시)")
    threading.Thread(target=stability_loop, daemon=True, name="seonsim-stability").start()


def _read_circuit_breaker_file() -> dict:
    """v45: rsi_loop 이 남기는 circuit_breaker.json (작은 파일) → dict. 없거나 깨졌으면 {}."""
    try:
        if CIRCUIT_BREAKER_FILE.exists():
            data = json.loads(CIRCUIT_BREAKER_FILE.read_text(encoding="utf-8", errors="replace"))
            if isinstance(data, dict) and data:
                return data
    except (OSError, ValueError):
        pass
    return {}


def stability_status(rsi_latest: dict | None = None) -> dict:
    """GET /status 의 v45 stability 요약 — 전부 가벼운 메모리·파일 stat 조회."""
    file_cb = _read_circuit_breaker_file()
    if isinstance(rsi_latest, dict):
        # rsi_latest 의 circuit_breaker 가 더 최신이면 그것을 쓴다
        cb_in_latest = rsi_latest.get("circuit_breaker") or {}
        if cb_in_latest and str(cb_in_latest.get("updated_at") or "") >= str(file_cb.get("updated_at") or ""):
            file_cb = cb_in_latest
    with _stability_state_lock:
        sup_path = str((_stability_state.get("supervisor") or {}).get("path")
                       or (BASE_DIR / SUPERVISOR_SCRIPT_NAME))
        home_script = str((_stability_state.get("boot") or {}).get("home_script_path")
                          or (Path.home() / BOOT_SCRIPT_NAME))
        boot_script = str((_stability_state.get("boot") or {}).get("boot_script_path")
                          or (Path.home() / ".termux" / "boot" / TERMUX_BOOT_SCRIPT_NAME))
        reaper = dict(_stability_state.get("orphan_reaper") or {})
        temp = dict(_stability_state.get("temp_cleanup") or {})
    boot_dir = Path(boot_script).parent
    yahoo_cb = file_cb
    if not yahoo_cb:
        fn = getattr(check, "yahoo_circuit_status", None)
        if callable(fn):
            try:
                yahoo_cb = fn()
            except Exception:  # noqa: BLE001
                yahoo_cb = {}
    blog_cb = blog_rank_breaker_status()
    reaper.pop("last_notify_mono", None)
    reaper.pop("last_run_ts", None)
    temp.pop("last_day_kst", None)
    _owned = getattr(check, "pid_lock_owned", None)
    _held = getattr(check, "pid_lock_held", None)
    pid_locks = {
        "bot_panel": bool(_owned("bot_panel")) if callable(_owned) else False,
        "music_bot": bool(_held("music_bot", BASE_DIR)) if callable(_held) else False,
        "rsi_loop": bool(_held("rsi_loop", BASE_DIR)) if callable(_held) else False,
    }
    return {
        "pid_lock_active": pid_locks["bot_panel"],
        "pid_locks": pid_locks,
        "supervisor_script_ready": _script_ready(sup_path),
        "supervisor_script_path": sup_path,
        "boot_script_ready": _script_ready(home_script),
        "boot_script_path": home_script,
        "termux_boot_installed": bool(boot_dir.is_dir() and _script_ready(boot_script)),
        "termux_boot_dir": str(boot_dir),
        "termux_boot_script_ready": _script_ready(boot_script),
        "battery": battery_status(),
        "circuit_breakers": {"yahoo": yahoo_cb, "blog_rank": blog_cb},
        "blog_rank_breaker": blog_cb,
        "orphan_reaper": reaper,
        "last_temp_cleanup": temp,
        "last_weekly_refresh": weekly_refresh_status(),
        "health_probe": health_probe_status(),
    }


if __name__ == "__main__":
    # v45: PID 락 — 이미 다른 bot_panel 이 돌고 있으면 깔끔히 종료(exit 0 — 크래시 아님)
    _pid_ok, _panel_lock_fp = check.acquire_pid_lock("bot_panel", BASE_DIR)
    if not _pid_ok:
        print("[잠금] bot_panel 이 이미 다른 곳에서 실행 중 — 중복 실행을 종료합니다 (exit 0)")
        sys.exit(0)
    try:
        # v47: 업데이트로 막 exec 된 경우 — 검증 시작(30초) 또는 연속 기동 실패 시 자동 롤백
        _rb_boot = update_rollback_on_boot()
        if _rb_boot.get("action") not in ("none", "already_verified"):
            print(f"[업데이트] 기동 검증: {_rb_boot.get('action')}")
    except Exception as exc:  # noqa: BLE001 — 검증 오류가 기동을 막지 않게
        print(f"[업데이트] 기동 검증 오류: {exc}")
    ensure_blog_default()
    ensure_reels_default()
    ensure_stability_artifacts()   # v45: supervisor.sh · Termux:Boot 부팅 스크립트 배치
    acquire_termux_wakelock()
    _restore_state()
    try:
        run_temp_cleanup()         # v45: 기동 시 임시 음원 찌꺼기 1회 정리
    except Exception as exc:  # noqa: BLE001
        print(f"[안정성] 기동 임시 정리 오류: {exc}")
    print(f"[리모컨] http://localhost:{PORT} 에서 실행 중! (와이파이: http://{get_lan_ip()}:{PORT})")
    start_update_watcher()
    start_blog_watcher()
    start_blog_rank_watcher()
    start_watchdog()
    start_cf_watchdog()         # v46: cloudflared 자동 재연결 + 새 주소 Google Form 자동 보고
    start_battery_watcher()        # v45: 배터리 온도 가벼운 경고 (termux-battery-status 있을 때만)
    start_health_probe()           # v45: /health 반죽음 자가 점검 (감독 중일 때만 재시작)
    start_stability_loop()         # v45: 고아 프로세스 · 임시 정리 · 주간 리프레시
    start_log_rotate()             # v47: 기동 1회 + 6시간마다 2MB 넘은 *.log 를 최근 500줄로 in-place 자르기
    start_inquiry_backup()         # v47: 문의·예약 텍스트 하루 1회/변경 시 백업 (사진 제외)
    _srv = PanelServer(("0.0.0.0", PORT), Handler)
    _panel_serving = True
    _srv.serve_forever()
