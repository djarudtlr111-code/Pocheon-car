#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""공기계 1분 RSI · 고점 대비 하락 알림 엔진 (Yahoo Finance 정식 차트 데이터).

기존 Pickle 예약 작업 `scheduled-actions/📉-soxx-qqq-rsi-34-이하-알림/check.sh` 와
같은 Yahoo Finance 정식 차트 데이터(query1.finance.yahoo.com/v8/finance/chart)와
같은 RSI(14, Wilder) 계산식을 쓴다.

  · 종목: rsi_config.json 의 symbols (기본 QQQ · VOO · DIA · SOXX · EWY, 웹에서 추가/삭제 가능)
  · 봉:   240분봉 · 일봉 · 주봉 · 월봉 (v16부터 60분봉·120분봉 제외)
  · 240분봉은 60분봉(프리·애프터마켓 봉 포함 · Yahoo Chart API includePrePost=true) 4개를 묶어 계산
  · RSI 기준선: rsi_config.json 의 threshold (기본 34.0) — 화면 숫자색 구분에 사용
  · 고점 대비 하락 알림: dd_start(기본 10%)부터 dd_step(기본 5%) 계단식
    (예: -10% 도달 → 알림, 다음은 -15% 도달 시 → 알림 ... 종목별 dd_last_step 영구 저장)
  · RSI 30 이하 터치 알림(rsi_loop.py): 봉별 RSI 가 30 이하로 처음 내려오면 1번 알림,
    35 이상 회복하면 다시 알림 가능하도록 rsi_hit_state(종목:봉 별 True/False) 영구 저장
  · RSI 70 이상 과매수(익절) 알림(rsi_loop.py): 봉별 RSI 가 70 이상으로 처음 올라가면 1번 알림,
    65 이하 회복하면 다시 알림 가능하도록 rsi_high_state(종목:봉 별 True/False) 영구 저장
  · 비밀값: 웹훅 주소는 환경변수 DISCORD_WEBHOOK_URL 또는 rsi_webhook.txt 에서만 읽는다.

사용법:
  DISCORD_WEBHOOK_URL=... python3 check.py         확인 후 새로 걸린 게 있으면 디스코드로 알림
  DISCORD_WEBHOOK_URL=... python3 check.py --test  현재 종목 RSI 스냅샷으로 연결 테스트 메시지 1건 전송
  python3 check.py --dry-run                       네트워크 조회 + 콘솔 출력만 (전송·상태 저장 안 함)
"""

import argparse
import http.client
try:
    import fcntl  # v45: PID 락(fcntl.flock) — Termux·Linux 에서만
except ImportError:  # pragma: no cover - 윈도우 개발 PC
    fcntl = None
import json
import math
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEFAULT_SYMBOLS = ["QQQ", "VOO", "DIA", "SOXX", "EWY"]
LABELS = {
    "QQQ": "QQQ (나스닥100)",
    "VOO": "VOO (S&P500)",
    "DIA": "DIA (다우존스)",
    "SOXX": "SOXX (반도체 ETF)",
    "EWY": "EWY (한국 지수 ETF)",
}
SYMBOLS = [(sym, LABELS[sym]) for sym in DEFAULT_SYMBOLS]

# (key, 라벨, Yahoo interval, Yahoo range, 60분봉에서 n개씩 묶어 만들지)
# v16: 60분봉·120분봉 제거 → 240분·일·주·월 4개 봉만 계산한다.
# v25: MA60/120/200 지지선까지 계산하도록 조회 범위를 넓혔다.
# v26: 240m용 60m 봉을 2y → 1y 로 조정(공기계 회선 실측 주기 개선). 1y 로도 미국 종목 ~1,030개·
#      한국 종목 ~360개의 240분봉이 모여 MA200 까지 넉넉히 계산된다.
#      240m = 60m 1y · 1d = 2y · 1wk = 5y · 1mo = max
TFS = [
    ("240m", "240분봉", "60m", "1y", 4),
    ("1d", "일봉", "1d", "2y", 0),
    ("1wk", "주봉", "1wk", "5y", 0),
    ("1mo", "월봉", "1mo", "max", 0),
]
TF_LABELS = {tf_code: tf_label for tf_code, tf_label, *_ in TFS}

# v27: 차트 캐시 + 증분(델타) 조회
#   · 평소 사이클: chart_cache/ 에 저장해 둔 과거 차트에 짧은 범위(델타)만 받아 timestamp 기준으로 병합한다.
#   · 하루 1회(KST 날짜가 바뀐 첫 조회 · 마지막 Full 갱신 후 24시간 경과): 전체 범위(Full)로 새로 받아 교체한다.
#     배당락·액면분할 같은 수정주가 반영을 위해 하루 한 번은 전체 차트를 다시 받는다.
DELTA_RANGES = {
    "240m": "5d",    # 60m 5d
    "1d": "1mo",
    "1wk": "3mo",
    "1mo": "6mo",
}
FULL_REFRESH_MAX_AGE_SEC = 24 * 3600
# v28: 종목×봉 차트 요청을 병렬로 받는 일꾼 수 — 느린 회선에서도 요청 지연(연결·TLS)을 겹치게 해
#      한 바퀴 갱신 주기를 줄인다. (32요청을 4개씩 나누어 동시에 받음 → v30: 6)
FETCH_WORKERS = 6
# v29: 직전 collect_snapshot 의 차트 조회 집계 — rsi_latest.fetch_stats 로 노출 (공기계 실측 진단용)
# {"full": n, "delta": n, "errors": n, "seconds": 조회 소요초, "http_requests": 실제 HTTP 요청 수, "connects": 새 연결 수}
LAST_FETCH_STATS = {}
_metrics_lock = threading.Lock()
_FETCH_METRICS = {"http_requests": 0, "connects": 0}


def _bump_metric(name, n=1):
    with _metrics_lock:
        _FETCH_METRICS[name] = int(_FETCH_METRICS.get(name, 0)) + n


def _reset_metrics():
    with _metrics_lock:
        for k in _FETCH_METRICS:
            _FETCH_METRICS[k] = 0


# ---------------------------------------------------------------- v45: PID 락 (중복 실행 방지)
#  fcntl.flock(LOCK_EX | LOCK_NB) — 같은 이름의 프로세스가 이미 돌고 있으면 새 인스턴스는
#  (False, None) 을 받고 exit 0 으로 깔끔히 끝난다. 락은 OS 가 잡고 있으므로 SIGKILL 로 죽어도
#  즉시 풀린다(오래된 락 파일 문제 없음). 파일 디스크립터는 PEP 446(CLOEXEC)이라 os.execv·자식으로
#  상속되지 않는다 — bot_panel 자가 재시작(execv) 때 락이 자동으로 풀려 새 프로세스가 다시 잡는다.
_PID_LOCK_HANDLES = {}


def pid_lock_path(name: str, lock_dir=None) -> Path:
    root = Path(lock_dir) if lock_dir is not None else Path(__file__).resolve().parent
    return root / f"{name}.lock"


def acquire_pid_lock(name: str, lock_dir=None):
    """v45: PID 락을 잡는다. 성공 (True, 파일핸들) · 이미 실행 중이면 (False, None)."""
    if fcntl is None:
        return True, None
    path = pid_lock_path(name, lock_dir)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fp = open(path, "a+", encoding="utf-8")
    except OSError as exc:
        print(f"[잠금] {path.name} 파일을 열 수 없어 잠금을 건너뜁니다: {exc}")
        return True, None
    try:
        fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        try:
            fp.close()
        except OSError:
            pass
        return False, None
    try:
        fp.seek(0)
        fp.truncate()
        fp.write(f"{os.getpid()}\n")
        fp.flush()
    except OSError:
        pass
    _PID_LOCK_HANDLES[name] = fp
    return True, fp


def release_pid_lock(name: str) -> bool:
    """같은 이름의 PID 락을 놓는다 (자가 재시작 직전 등)."""
    fp = _PID_LOCK_HANDLES.pop(name, None)
    if fp is None:
        return False
    if fcntl is not None:
        try:
            fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
    try:
        fp.close()
    except OSError:
        pass
    return True


def pid_lock_owned(name: str) -> bool:
    """이 프로세스가 그 이름의 PID 락을 잡고 있는지."""
    return name in _PID_LOCK_HANDLES


def pid_lock_held(name: str, lock_dir=None) -> bool:
    """다른 프로세스가 그 이름의 PID 락을 잡고 있는지 (잠깐 확인만 하고 바로 놓는다)."""
    if fcntl is None:
        return False
    path = pid_lock_path(name, lock_dir)
    if not path.exists():
        return False
    try:
        fp = open(path, "a+", encoding="utf-8")
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        try:
            fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        return False
    finally:
        try:
            fp.close()
        except OSError:
            pass


def read_pid_lock_pid(name: str, lock_dir=None) -> int:
    """락 파일에 적힌 PID (없거나 깨졌으면 0). 락을 잡고 있는지는 pid_lock_held 로 확인한다."""
    try:
        raw = pid_lock_path(name, lock_dir).read_text(encoding="utf-8", errors="replace").strip()
        return int(raw.splitlines()[0].strip())
    except (OSError, ValueError, IndexError):
        return 0
# 봉 캐시 스펙: tf_code → {api_iv: 야후 interval, full_range: 하루 1회 전체 범위, delta_range: 평소 짧은 범위}
TF_CACHE_SPECS = {
    tf_code: {"api_iv": api_iv, "full_range": rng, "delta_range": DELTA_RANGES.get(tf_code)}
    for tf_code, _tf_label, api_iv, rng, _group_n in TFS
}
# v37: 차트 캐시 스키마 버전 — 스키마가 다르거나 값이 없는 이전(오염 가능) 캐시는 무효로 보고
#      v37 첫 기동에 전 종목 Full 로 다시 받는다.
CACHE_SCHEMA_VERSION = 2
# v37: 주봉·월봉 캐시에 다른 봉 간격(60분봉 등)이 섞였는지 감지하는 기준
#   · 최근 봉(window)들 사이 인접 간격이 min_gap_days 보다 짧은 쌍이 CACHE_GAP_BAD_PAIRS 개 이상이면 오염
CACHE_MIN_GAP_DAYS = {"1wk": 2.0, "1mo": 10.0}
CACHE_GAP_WINDOW = {"1wk": 30, "1mo": 12}
CACHE_GAP_BAD_PAIRS = 2
# v37: 캐시 오염 시절 잘못 기록된 ma_support_state 를 한 번 비우고 다시 판정하기 위한 스키마 버전
MA_SUPPORT_SCHEMA_VERSION = 2
# v37: 주봉·월봉 델타는 timestamp 병합 대신 꼬리 교체 — 야후가 진행 중인 봉을 '마지막 거래 시각'
#      타임스탬프로 내려줘서, 그 시각이 바뀔 때마다 같은 진행 봉이 새 봉처럼 쌓이는 것을 막는다.
DELTA_TAIL_REPLACE_TFS = ("1wk", "1mo")

MA_SUPPORT_PERIODS = (60, 120, 200)  # 지지선으로 쓰는 단순이동평균 기간
# v48: 지지선 이탈 알림 완화 — "2번3번 / 2펀 2프로"
MA_SUPPORT_BREAK_RATIO = 0.995       # -0.5% 이상 아래로 빠져야 확정 이탈 (지지선 근처 ±0.1~0.4% 스침 무시)
MA_SUPPORT_RECOVER_RATIO = 1.020     # +2.0% 이상 위로 회복해야 broken 해제
MA_SUPPORT_ALERT_REPEAT = 1          # 이탈 알림은 1회만 발송 (v48부터)
MA_SUPPORT_ALERT_GAP_SEC = 0.4       # 반복 발송 시 간격(초) — v48 기본 1회라 쓰이지 않음
THRESHOLD = 34.0
RSI_PERIOD = 14
RSI_MA_PERIOD = 14  # RSI(14) 의 이동평균 기간 (트레이딩뷰·토스 RSI (14, 14) 의 파란 선)
UA = "Mozilla/5.0"
KST = timezone(timedelta(hours=9))
ROOT = Path(__file__).resolve().parent
DEFAULT_STATE = ROOT / "state" / "rsi_state.json"
CONFIG_FILE = ROOT / "rsi_config.json"
CHART_CACHE_DIR = ROOT / "chart_cache"  # v27: 차트 봉 캐시 폴더 (런타임 생성 · git 미커밋)
DISCORD_HOSTS = {"discord.com", "discordapp.com", "canary.discord.com", "ptb.discord.com"}
# v12부터 주식 알림에는 username/avatar_url 을 넣지 않는다 (디스코드 웹훅 자체에 설정된 이름·프로필 사진 사용).
# 예전 코드 호환용으로 값만 남겨 둔다.
WEBHOOK_USERNAME = "🇺🇸"
WEBHOOK_AVATAR_URL = "https://djarudtlr111-code.github.io/Pocheon-car/assets/avatar-us.png"


# ---------------------------------------------------------------- 설정 (rsi_config.json)

def _clean_symbol(value):
    """티커 문자열을 정리한다 (대문자, 허용 문자만)."""
    s = str(value or "").strip().upper().replace(" ", "")
    if not s or len(s) > 15:
        return ""
    allowed = set("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-^=")
    if any(ch not in allowed for ch in s):
        return ""
    return s


def load_config():
    """rsi_config.json 을 읽는다. 없거나 깨져 있으면 기본값.

    · threshold : RSI 기준선 (기본 34) — 화면 숫자색(노랑/주황/빨강) 기준
    · symbols   : 감시 종목 (기본 QQQ·VOO·DIA·SOXX·EWY)
    · dd_start  : 고점 대비 하락 알림 시작 % (기본 10, 0 이면 끔)
    · dd_step   : 추가 하락 알림 간격 % (기본 5)
    """
    cfg = {"threshold": THRESHOLD, "symbols": list(DEFAULT_SYMBOLS),
           "dd_start": 10.0, "dd_step": 5.0, "names": {}}
    try:
        if CONFIG_FILE.exists():
            raw = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                # 종목 표시 이름 맵 (한글 종목명으로 추가한 경우: {"005930.KS": "삼성전자"})
                nm = raw.get("names")
                if isinstance(nm, dict):
                    clean_nm = {}
                    for k, v in nm.items():
                        k2 = _clean_symbol(k)
                        if k2 and isinstance(v, str) and v.strip():
                            clean_nm[k2] = v.strip()[:24]
                    cfg["names"] = clean_nm
                # RSI 기준선
                try:
                    t = float(raw.get("threshold", THRESHOLD))
                    if math.isfinite(t) and 0 < t < 100:
                        cfg["threshold"] = t
                except (TypeError, ValueError):
                    pass
                # 감시 종목
                syms = raw.get("symbols")
                if isinstance(syms, list):
                    clean = []
                    for s in syms:
                        s2 = _clean_symbol(s)
                        if s2 and s2 not in clean:
                            clean.append(s2)
                    if clean:
                        cfg["symbols"] = clean
                # 고점 대비 하락 알림 시작 % (음수로 넣어도 abs 로 정규화, 0/빈칸이면 끔)
                try:
                    d = raw.get("dd_start")
                    if d is not None and str(d).strip() != "":
                        dv = abs(float(d))
                        if math.isfinite(dv) and dv < 100:
                            cfg["dd_start"] = dv
                except (TypeError, ValueError):
                    pass
                # 추가 하락 간격 %
                try:
                    stp = float(raw.get("dd_step", 5.0))
                    if math.isfinite(stp) and 0 < stp < 100:
                        cfg["dd_step"] = stp
                except (TypeError, ValueError):
                    pass
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        pass
    return cfg


def save_config(cfg):
    """rsi_config.json 에 원자적으로 저장한다."""
    out = {
        "threshold": float(cfg.get("threshold", THRESHOLD)),
        "symbols": list(cfg.get("symbols") or DEFAULT_SYMBOLS),
        "dd_start": abs(float(cfg.get("dd_start") or 0.0)),
        "dd_step": float(cfg.get("dd_step") or 5.0),
        "names": {str(k): str(v) for k, v in (cfg.get("names") or {}).items() if str(v).strip()},
    }
    tmp = CONFIG_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, CONFIG_FILE)
    return out


# ---------------------------------------------------------------- 고점 대비 하락 단계 상태 (rsi_state.json)

PHONE_STATE_FILE = ROOT / "rsi_state.json"


def load_dd_state(state_path=None):
    """rsi_state.json 의 dd_last_step(종목별 마지막 알림 단계, 영구 보관)을 읽는다."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    raw = state.get("dd_last_step")
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            try:
                iv = int(v)
            except (TypeError, ValueError):
                continue
            if iv > 0:
                out[str(k)] = iv
    return out


def save_dd_state(steps, state_path=None, extra=None):
    """dd_last_step 을 rsi_state.json 에 저장한다 (다른 필드는 유지)."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    state["dd_last_step"] = {str(k): int(v) for k, v in steps.items() if int(v) > 0}
    if extra:
        state.update(extra)
    save_state(path, state)
    return state


def clear_symbol_dd_step(symbol, state_path=None):
    """종목을 표에서 삭제할 때 dd_last_step 에서도 그 종목 기록을 지운다."""
    steps = load_dd_state(state_path)
    if symbol in steps:
        steps.pop(symbol, None)
        save_dd_state(steps, state_path)
        return True
    return False


# ---------------------------------------------------------------- RSI 30 이하 터치 알림 상태 (rsi_hit_state)

def load_rsi_hit_state(state_path=None):
    """rsi_state.json 의 rsi_hit_state({종목:봉: True/False})를 읽는다."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    raw = state.get("rsi_hit_state")
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(v, bool):
                out[str(k)] = v
    return out


def save_rsi_hit_state(hit_state, state_path=None, extra=None):
    """rsi_hit_state 를 rsi_state.json 에 저장한다 (다른 필드는 유지)."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    state["rsi_hit_state"] = {str(k): bool(v) for k, v in hit_state.items()}
    if extra:
        state.update(extra)
    save_state(path, state)
    return state


def clear_symbol_rsi_hits(symbol, state_path=None):
    """종목을 표에서 삭제할 때 rsi_hit_state 에서 그 종목('SYM:봉') 기록을 지운다."""
    hits = load_rsi_hit_state(state_path)
    prefix = f"{symbol}:"
    removed = [k for k in hits if k.startswith(prefix)]
    if not removed:
        return False
    for k in removed:
        hits.pop(k, None)
    save_rsi_hit_state(hits, state_path)
    return True


# ---------------------------------------------------------------- RSI 70 이상 과매수(익절) 알림 상태 (rsi_high_state)

RSI_HIGH_TRIGGER = 70.0  # 이 값 이상으로 처음 올라가면 과매수(익절) 알림 1회
RSI_HIGH_RECOVER = 65.0  # 이 값 이하로 회복하면 상태를 꺼서 다음 돌파에 다시 알림


def load_rsi_high_state(state_path=None):
    """rsi_state.json 의 rsi_high_state({종목:봉: True/False})를 읽는다."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    raw = state.get("rsi_high_state")
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(v, bool):
                out[str(k)] = v
    return out


def save_rsi_high_state(high_state, state_path=None, extra=None):
    """rsi_high_state 를 rsi_state.json 에 저장한다 (다른 필드는 유지)."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    state["rsi_high_state"] = {str(k): bool(v) for k, v in high_state.items()}
    if extra:
        state.update(extra)
    save_state(path, state)
    return state


def clear_symbol_rsi_high_hits(symbol, state_path=None):
    """종목을 표에서 삭제할 때 rsi_high_state 에서 그 종목('SYM:봉') 기록을 지운다."""
    hits = load_rsi_high_state(state_path)
    prefix = f"{symbol}:"
    removed = [k for k in hits if k.startswith(prefix)]
    if not removed:
        return False
    for k in removed:
        hits.pop(k, None)
    save_rsi_high_state(hits, state_path)
    return True


# ---------------------------------------------------------------- 당일 -3% 하락 알림 상태 (drop3_alert_date)

DROP3_TRIGGER = -3.0  # 당일 등락률(%)이 이 값 이하이면 하루 1회 알림


def load_drop3_alert_date(state_path=None):
    """rsi_state.json 의 drop3_alert_date({종목: 'YYYY-MM-DD'})를 읽는다."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    raw = state.get("drop3_alert_date")
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(v, str) and v.strip():
                out[str(k)] = v.strip()
    return out


def save_drop3_alert_date(alerted, state_path=None, extra=None):
    """drop3_alert_date 를 rsi_state.json 에 저장한다 (다른 필드는 유지)."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    state["drop3_alert_date"] = {str(k): str(v) for k, v in alerted.items() if str(v).strip()}
    if extra:
        state.update(extra)
    save_state(path, state)
    return state


def clear_symbol_drop3_alert(symbol, state_path=None):
    """종목을 표에서 삭제할 때 drop3_alert_date 에서도 그 종목 기록을 지운다."""
    alerted = load_drop3_alert_date(state_path)
    if symbol in alerted:
        alerted.pop(symbol, None)
        save_drop3_alert_date(alerted, state_path)
        return True
    return False


def prune_drop3_alert(alerted, symbols) -> bool:
    """설정 종목 목록에 없는 종목의 drop3_alert_date 기록을 지운다."""
    sym_set = set(symbols)
    removed = False
    for k in list(alerted.keys()):
        if k not in sym_set:
            alerted.pop(k, None)
            removed = True
    return removed


def update_drop3_alerts(alerted, by_sym, today_kst, trigger=DROP3_TRIGGER):
    """fresh 종목 중 당일 등락률 chg_pct <= trigger 인 종목에 하루 1회만 알림.

    · alerted: {'SYM': 'YYYY-MM-DD'} — 마지막으로 알림 보낸 KST 날짜 (영구 저장)
    · stale 행(조회 실패로 직전 값 유지)은 건너뛴다.
    · chg_pct 가 None 인 종목은 건너뛴다.
    · alerted.get(sym) == today 이면 이미 오늘 알림을 보냈으므로 재알림 없음.
    · 날짜가 바뀌면(어제 날짜) 다시 알림 대상이 된다. 지난 날짜 기록은 정리한다.
    반환: (hits, changed)
    """
    hits = []
    changed = False
    today = today_kst if isinstance(today_kst, str) else today_kst.strftime("%Y-%m-%d")
    # 날짜가 바뀌면 이전 날짜 기록은 자동 초기화
    for sym in list(alerted.keys()):
        if alerted.get(sym) != today:
            alerted.pop(sym, None)
            changed = True
    for row in by_sym.values():
        if row.get("stale"):
            continue
        chg = row.get("chg_pct")
        if chg is None or isinstance(chg, bool):
            continue
        try:
            chg_f = float(chg)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(chg_f) or chg_f > trigger:
            continue
        sym = row["symbol"]
        if alerted.get(sym) == today:
            continue
        alerted[sym] = today
        changed = True
        hits.append({
            "symbol": sym,
            "name": row.get("name") or sym,
            "chg_pct": round(chg_f, 2),
            "price": row.get("price"),
            "dd_pct": row.get("dd_pct"),
        })
    return hits, changed


# ---------------------------------------------------------------- MA60/120/200 지지선 이탈 상태 (ma_support_state)

def load_ma_support_state(state_path=None):
    """rsi_state.json 의 ma_support_state({'종목:봉:기간': broken True/False})를 읽는다."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    raw = state.get("ma_support_state")
    out = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(v, bool):
                out[str(k)] = v
    return out


def save_ma_support_state(ma_state, state_path=None, extra=None):
    """ma_support_state 를 rsi_state.json 에 저장한다 (다른 필드는 유지)."""
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    state["ma_support_state"] = {str(k): bool(v) for k, v in ma_state.items()}
    if extra:
        state.update(extra)
    save_state(path, state)
    return state


def ensure_ma_support_schema(state_path=None):
    """v37: 캐시 오염 시절 잘못 기록된 ma_support_state 를 한 번 깨끗이 비운다.

    rsi_state.json 에 ma_support_schema(MA_SUPPORT_SCHEMA_VERSION=2)가 없으면
    ma_support_state 를 {} 로 비우고 ma_support_schema = 2 를 저장한다.
    다음 update_ma_support_alerts 가 키 없는 '최초 관측'으로 현재 정상 MA 기준의 상태만 조용히 저장한다.
    drop3_alert_date · rsi_hit_state · rsi_high_state · dd_last_step 등 다른 상태는 그대로 보존한다.
    반환: 이번에 비웠으면 True.
    """
    path = Path(state_path) if state_path else PHONE_STATE_FILE
    state = load_state(path)
    if state.get("ma_support_schema") == MA_SUPPORT_SCHEMA_VERSION:
        return False
    state["ma_support_state"] = {}
    state["ma_support_schema"] = MA_SUPPORT_SCHEMA_VERSION
    save_state(path, state)
    return True


def clear_symbol_ma_support(symbol, state_path=None):
    """종목을 표에서 삭제할 때 ma_support_state 에서 그 종목('SYM:봉:기간') 기록을 지운다."""
    ma_state = load_ma_support_state(state_path)
    prefix = f"{symbol}:"
    removed = [k for k in ma_state if k.startswith(prefix)]
    if not removed:
        return False
    for k in removed:
        ma_state.pop(k, None)
    save_ma_support_state(ma_state, state_path)
    return True


def update_ma_support_alerts(ma_state, by_sym, recover_ratio=MA_SUPPORT_RECOVER_RATIO,
                             break_ratio=MA_SUPPORT_BREAK_RATIO):
    """fresh 종목의 봉별 MA60/120/200 지지선 이탈을 감지한다 (v25 · v48 기준 완화).

    · ma_state: {'SYM:tf:period': broken(True/False)} — 영구 저장
    · 키가 없으면(최초 관측) 알림 없이 현재 상태(broken = p <= ma * break_ratio)만 저장
    · broken == False 상태에서 price <= ma * break_ratio(0.995, -0.5% 이상 아래) 가 되면
      → True 저장 + hits 추가(1회 알림, MA_SUPPORT_ALERT_REPEAT = 1)
      (지지선에 닿거나 -0.1~-0.4% 스치는 정도로는 broken 되지 않음. broken == True 이면 계속 아래여도 재알림 없음)
    · broken == True 이고 price >= ma * recover_ratio(1.020, +2.0% 이상 회복) 이면 → False 로 조용히 리셋
      (이후 다시 price <= ma * break_ratio 가 되면 재알림)
    · stale 행과 ma 가 없는 봉·기간은 건너뛴다
    · break_ratio 는 맨 뒤 기본 인자라 기존 호출(인자 3개)과 100% 하위 호환된다
    반환: (hits, changed)
    """
    hits = []
    changed = False
    for row in by_sym.values():
        if row.get("stale"):
            continue
        sym = row["symbol"]
        price = row.get("price")
        if price is None or isinstance(price, bool):
            continue
        try:
            p = float(price)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(p) or p <= 0:
            continue
        mas = row.get("mas") if isinstance(row.get("mas"), dict) else {}
        for tf_code in TF_LABELS:
            tf_mas = mas.get(tf_code)
            if not isinstance(tf_mas, dict):
                continue
            for period in MA_SUPPORT_PERIODS:
                raw_ma = tf_mas.get(str(period), tf_mas.get(period))
                if raw_ma is None or isinstance(raw_ma, bool):
                    continue
                try:
                    ma = float(raw_ma)
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(ma) or ma <= 0:
                    continue
                key = f"{sym}:{tf_code}:{period}"
                broken = p <= ma * float(break_ratio)
                if key not in ma_state:
                    # 최초 관측: 알림 폭탄 없이 현재 상태만 조용히 저장
                    ma_state[key] = bool(broken)
                    changed = True
                    continue
                cur = bool(ma_state.get(key))
                if not cur and broken:
                    ma_state[key] = True
                    changed = True
                    hits.append({
                        "symbol": sym,
                        "name": row.get("name") or sym,
                        "tf_code": tf_code,
                        "tf": TF_LABELS.get(tf_code, tf_code),
                        "period": period,
                        "price": round(p, 2),
                        "ma": round(ma, 2),
                        "diff_pct": round((p / ma - 1.0) * 100.0, 1),
                    })
                elif cur and p >= ma * float(recover_ratio):
                    # +2.0% 이상 회복 → 조용히 해제 (다음 이탈 때 재알림)
                    ma_state[key] = False
                    changed = True
    return hits, changed


# ---------------------------------------------------------------- v45: 연속 오류 차단기 (Circuit Breaker)
#
# 야후 파이낸스가 429/403(요청 제한·차단)을 돌려주거나 같은 종목이 연달아 실패하면
# 정해진 쉼(5분 → 15분 → 최대 30분) 동안 야후를 아예 부르지 않는다.
#   · 전역(request-limit) 차단기: 429/403 이 연속 3번 → 열림
#   · 종목 차단기: 한 종목이 연속 5번 실패 → 열림
#   · 쉼이 끝나면 확인 요청 1개만 보낸다(반열림): 성공 → 즉시 닫힘, 실패 → 쉼을 한 단계 늘림
#   · 차단 중에는 기존 차트 캐시·직전 정상 RSI 값을 건드리지 않는다 (호출부가 그대로 유지)
YAHOO_CB_RATE_LIMIT_THRESHOLD = 3
YAHOO_CB_SYMBOL_THRESHOLD = 5
YAHOO_CB_COOLDOWNS = (300.0, 900.0)   # 열림 1단계 5분 · 2단계 15분 · 그 다음은 2배씩(상한 30분)
YAHOO_CB_MAX_COOLDOWN = 1800.0
YAHOO_CB_RATE_LIMIT_STATUSES = (429, 403)


class YahooHTTPError(ValueError):
    """야후 차트 API 가 200 이 아닌 HTTP 상태를 돌려줬을 때 (429/403 판별용)."""

    def __init__(self, status):
        try:
            self.status = int(status)
        except (TypeError, ValueError):
            self.status = 0
        super().__init__(f"HTTP {self.status}")


class CircuitOpenError(ValueError):
    """차단기가 열려 실제 요청을 보내지 않고 바로 실패를 돌려준다."""

    def __init__(self, retry_after_sec=0.0, reason=""):
        self.retry_after_sec = max(0.0, float(retry_after_sec or 0.0))
        self.reason = str(reason or "")
        super().__init__(
            f"circuit open ({self.reason or 'cool-off'}) — retry in {int(self.retry_after_sec)}s")


class CircuitBreaker:
    """가벼운 3상태(닫힘 · 열림 · 반열림) 연속 오류 차단기.

    · allow(): 요청을 보내도 되는가. 열림이면 False, 쉼이 끝났으면 확인 요청 1개만 True(반열림).
    · record_success(): 즉시 닫고 연속 실패·단계 초기화.
    · record_failure(): 실패 1건 기록. 이번 호출로 차단기가 '열리면' True.
    · retry_after(): 열려 있는 동안 남은 쉼(초).
    """

    def __init__(self, name, fail_threshold, cooldowns=YAHOO_CB_COOLDOWNS,
                 max_cooldown=YAHOO_CB_MAX_COOLDOWN, clock=None):
        self.name = str(name)
        self.fail_threshold = max(1, int(fail_threshold))
        self.cooldowns = tuple(float(c) for c in (cooldowns or (300.0,)))
        self.max_cooldown = float(max_cooldown)
        self._clock = clock or time.monotonic
        self._lock = threading.RLock()
        self._reset_locked()

    def _reset_locked(self):
        self.state = "closed"
        self.failures = 0
        self.level = 0
        self.open_until = 0.0
        self.reason = ""
        self.probe_in_flight = False
        self.opened_count = 0
        self.last_failure_at = 0.0
        self.last_opened_at = 0.0

    def reset(self):
        """닫힌 상태로 완전히 초기화 (테스트·수동 복구용)."""
        with self._lock:
            self._reset_locked()

    def clock_now(self):
        return self._clock()

    def _cooldown_for_level(self, level):
        idx = max(0, int(level) - 1)
        if idx < len(self.cooldowns):
            return min(self.cooldowns[idx], self.max_cooldown)
        c = self.cooldowns[-1] if self.cooldowns else self.max_cooldown
        for _ in range(idx - len(self.cooldowns) + 1):
            c *= 2.0
        return min(c, self.max_cooldown)

    def allow(self, now=None):
        """요청을 보내도 되는가. 쉼이 끝났으면 확인 요청 1개만 통과시킨다(반열림)."""
        t = self._clock() if now is None else now
        with self._lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if t < self.open_until:
                    return False
                # 쉼이 끝났다 — 확인 요청 1개만 통과
                self.state = "half_open"
                self.probe_in_flight = True
                return True
            # half_open: 이미 확인 요청이 나가 있으면 나머지는 거절
            if self.probe_in_flight:
                return False
            self.probe_in_flight = True
            return True

    def cancel_probe(self):
        """확인 요청이 실제로 나가지 못했을 때(다른 차단기가 막음 등) 반열림 표시만 푼다."""
        with self._lock:
            if self.state == "half_open":
                self.probe_in_flight = False
                self.state = "open"
                self.open_until = 0.0

    def record_success(self):
        with self._lock:
            self._reset_locked()

    def record_failure(self, reason="", now=None, count=True):
        """실패 1건 기록. 이번 호출로 차단기가 열리면 True.

        count=False 는 '연속 실패 수'에는 넣지 않지만, 반열림 확인 요청이 실패하면
        (count 와 관계없이) 쉼을 한 단계 늘려 다시 연다.
        """
        t = self._clock() if now is None else now
        with self._lock:
            self.last_failure_at = t
            if reason:
                self.reason = str(reason)[:160]
            if self.state == "open":
                if count:
                    self.failures += 1
                return False
            if self.state == "half_open":
                # 확인 요청도 실패 → 쉼을 한 단계 늘려 다시 연다
                self.probe_in_flight = False
                self.failures += 1
                self.level = max(1, self.level) + 1
                self.state = "open"
                self.open_until = t + self._cooldown_for_level(self.level)
                self.opened_count += 1
                self.last_opened_at = t
                return True
            # closed
            if count:
                self.failures += 1
            if self.failures >= self.fail_threshold:
                self.level = 1
                self.state = "open"
                self.open_until = t + self._cooldown_for_level(1)
                self.opened_count += 1
                self.last_opened_at = t
                return True
            return False

    def needs_probe(self, now=None):
        """쉼이 끝나 확인 요청을 기다리는 상태인지 (열렸던 적이 있고 쉼 시간이 지남)."""
        t = self._clock() if now is None else now
        with self._lock:
            return self.state == "open" and self.level > 0 and t >= self.open_until

    def retry_after(self, now=None):
        t = self._clock() if now is None else now
        with self._lock:
            if self.state == "open" and self.open_until > t:
                return self.open_until - t
            return 0.0

    def snapshot(self, now=None):
        t = self._clock() if now is None else now
        with self._lock:
            if self.state == "open":
                show = "half_open" if t >= self.open_until else "open"
                retry = max(0.0, self.open_until - t)
            elif self.state == "half_open":
                show = "half_open"
                retry = 0.0
            else:
                show = "closed"
                retry = 0.0
            return {
                "state": show,
                "open": show != "closed",
                "failures": int(self.failures),
                "retry_after_sec": int(math.ceil(retry)),
                "reason": self.reason,
                "threshold": self.fail_threshold,
                "level": int(self.level),
                "opened_count": int(self.opened_count),
            }


_YAHOO_GLOBAL_CB = CircuitBreaker("yahoo-rate-limit", YAHOO_CB_RATE_LIMIT_THRESHOLD)
_yahoo_cb_lock = threading.Lock()
_yahoo_symbol_cbs = {}


def _yahoo_symbol_breaker(symbol):
    key = str(symbol or "").upper()
    with _yahoo_cb_lock:
        cb = _yahoo_symbol_cbs.get(key)
        if cb is None:
            cb = CircuitBreaker(f"yahoo:{key}", YAHOO_CB_SYMBOL_THRESHOLD)
            _yahoo_symbol_cbs[key] = cb
        return cb


def reset_yahoo_circuit_breakers():
    """전역·종목 차단기를 모두 닫힌 상태로 되돌린다 (테스트·수동 복구용)."""
    _YAHOO_GLOBAL_CB.reset()
    with _yahoo_cb_lock:
        for cb in _yahoo_symbol_cbs.values():
            cb.reset()


def yahoo_circuit_status(now=None):
    """rsi_latest·/status 에 넣는 가벼운 차단기 요약.

    공통 키: open · failures · retry_after_sec · reason
    + global(429/403 전역) · symbols(열렸거나 실패가 있는 종목)
    """
    g = _YAHOO_GLOBAL_CB.snapshot(now)
    with _yahoo_cb_lock:
        items = list(_yahoo_symbol_cbs.items())
    syms = {}
    for sym, cb in items:
        st = cb.snapshot(now)
        if st["state"] != "closed" or st["failures"] > 0:
            syms[sym] = st
    all_items = [g] + list(syms.values())
    open_items = [st for st in all_items if st["open"]]
    return {
        "open": bool(open_items),
        "state": "open" if open_items else "closed",
        "failures": max(int(st["failures"]) for st in all_items),
        "retry_after_sec": max(int(st["retry_after_sec"]) for st in all_items),
        "reason": next((st["reason"] for st in open_items if st["reason"]), g.get("reason", "")),
        "global": g,
        "symbols": syms,
    }


# ---------------------------------------------------------------- Yahoo Finance

# v29: 차트 요청 HTTPS 연결 재사용(keep-alive) — 느린 회선에서 요청마다 연결·TLS 를 새로 맺느라
#      생기는 지연을 줄인다. 연결은 스레드마다 하나를 두고, 오류·종료 응답이면 버리고 다시 맺는다.
_YAHOO_HOST = "query1.finance.yahoo.com"
_yahoo_local = threading.local()


def _reset_yahoo_conn():
    """지금 스레드의 야후 HTTPS 연결을 닫고 버린다 (다음 요청은 새로 연결)."""
    conn = getattr(_yahoo_local, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
    _yahoo_local.conn = None


def _yahoo_chart_get(path, timeout=15):
    """query1.finance.yahoo.com 차트 API GET — 스레드별 HTTPS 연결을 재사용한다 (v29 keep-alive).

    v45: 전역 429/403 차단기 — 요청 제한이 연달아 오면 쉼 동안 요청 자체를 보내지 않는다.
    반환: (raw_bytes, Content-Encoding 헤더)
    """
    if not _YAHOO_GLOBAL_CB.allow():
        raise CircuitOpenError(_YAHOO_GLOBAL_CB.retry_after(), _YAHOO_GLOBAL_CB.reason)
    conn = getattr(_yahoo_local, "conn", None)
    if conn is None:
        _bump_metric("connects")
        conn = http.client.HTTPSConnection(_YAHOO_HOST, timeout=timeout)
        _yahoo_local.conn = conn
    try:
        _bump_metric("http_requests")
        conn.request("GET", path, headers={
            "User-Agent": UA,
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "Connection": "keep-alive",
        })
        resp = conn.getresponse()
        enc = resp.getheader("Content-Encoding", "identity") or "identity"
        status = resp.status
        will_close = bool(getattr(resp, "will_close", False))
        raw = resp.read(2_097_153)
        if will_close:
            _reset_yahoo_conn()
        if status in YAHOO_CB_RATE_LIMIT_STATUSES:
            opened = _YAHOO_GLOBAL_CB.record_failure(f"HTTP {status}")
            if opened:
                print(f"[차단기] 야후 요청 제한(HTTP {status}) 연속 {YAHOO_CB_RATE_LIMIT_THRESHOLD}회 — "
                      f"{int(YAHOO_CB_COOLDOWNS[0] // 60)}분간 야후 호출을 멈춥니다", file=sys.stderr)
            raise YahooHTTPError(status)
        # 429/403 이 아닌 응답이면 요청 제한은 풀린 것 — 전역 차단기 연속 실패 초기화
        _YAHOO_GLOBAL_CB.record_success()
        if status != 200:
            raise YahooHTTPError(status)
        return raw, enc
    except (YahooHTTPError, CircuitOpenError):
        _reset_yahoo_conn()
        raise
    except Exception as err:
        _reset_yahoo_conn()
        # 연결 오류 — 반열림 확인 요청이었다면 안전하게 다시 '열림'으로 되돌린다
        _YAHOO_GLOBAL_CB.record_failure(f"network: {err}", count=False)
        raise


# v37: 야후가 돌려주는 meta.dataGranularity 표기 정규화 (60m 요청 → "1h" 응답 등)
_GRANULARITY_ALIASES = {
    "1h": "60m", "60min": "60m", "60minute": "60m", "60minutes": "60m", "1hour": "60m",
    "1day": "1d", "1d": "1d",
    "1w": "1wk", "1wk": "1wk", "1week": "1wk",
    "1month": "1mo", "1mo": "1mo",
}


def _normalize_granularity(value):
    """봉 간격 문자열을 비교 가능한 꼴로 바꾼다 (1h ↔ 60m, 1week ↔ 1wk 등)."""
    s = str(value or "").strip().lower()
    return _GRANULARITY_ALIASES.get(s, s)


def _granularity_matches(meta, interval):
    """meta.dataGranularity 가 요청한 봉 간격과 같은지 본다.

    dataGranularity 가 없는 테스트/목 객체는 허용한다. 값이 있으면 정규화해 비교한다.
    """
    if not isinstance(meta, dict):
        return False
    raw = meta.get("dataGranularity")
    if raw is None or str(raw).strip() == "":
        return True
    return _normalize_granularity(raw) == _normalize_granularity(interval)


def fetch_chart(symbol, interval, rng, retries=2):
    """Yahoo Finance 차트 API에서 봉 데이터와 meta 를 가져온다.

    반환: {"bars": [(timestamp, close), ...], "highs": [high, ...], "high_bars": [(ts, high), ...], "meta": {...}}
    includePrePost=true 를 붙여 60분봉에 프리·애프터마켓 봉까지 받는다
    (240분봉은 이 60분봉을 4개씩 묶어 계산하므로 함께 반영된다. 일·주·월봉은 영향 없음).
    v37: 응답 meta.dataGranularity 가 요청한 interval 과 다르면(예: 1wk 요청에 60m 응답)
         ValueError 로 재시도한다.
    """
    qsym = urllib.parse.quote(symbol, safe="")
    path = (f"/v8/finance/chart/{qsym}"
            f"?interval={interval}&range={rng}&includePrePost=true")
    breaker = _yahoo_symbol_breaker(symbol)
    last_err = None
    for attempt in range(retries + 1):
        if not breaker.allow():
            raise CircuitOpenError(breaker.retry_after(), breaker.reason)
        try:
            raw, enc = _yahoo_chart_get(path)
            if enc != "identity":
                raise ValueError("compressed response")
            if len(raw) > 2_097_152:
                raise ValueError("response too large")
            data = json.loads(raw)
            res = (data.get("chart") or {}).get("result") or []
            if not res:
                raise ValueError(f"empty chart result for {symbol} {interval}")
            r0 = res[0]
            meta = r0.get("meta") or {}
            # v37: 요청한 봉 간격과 응답의 dataGranularity 가 다르면 다른 봉 데이터가 섞일 수 있으니 거부한다.
            if not _granularity_matches(meta, interval):
                raise ValueError(
                    f"granularity mismatch for {symbol}: requested {interval}, "
                    f"got {meta.get('dataGranularity')!r}")
            ts = r0.get("timestamp") or []
            q = ((r0.get("indicators") or {}).get("quote") or [{}])[0]
            cs = q.get("close") or []
            hs = q.get("high") or []
            bars = []
            for t, c in zip(ts, cs):
                if c is not None and math.isfinite(c):
                    bars.append((t, float(c)))
            highs = []
            for h in hs:
                if h is not None and math.isfinite(h):
                    highs.append(float(h))
            # v27: 고가도 timestamp 와 함께 보관한다 (캐시 병합·52주 고점 계산용)
            high_bars = []
            for t, h in zip(ts, hs):
                if h is not None and math.isfinite(h):
                    high_bars.append((t, float(h)))
            if not bars:
                raise ValueError(f"no closes for {symbol} {interval}")
            breaker.record_success()
            return {"bars": bars, "highs": highs, "high_bars": high_bars, "meta": meta}
        except CircuitOpenError:
            _reset_yahoo_conn()
            # 확인 요청이 실제로 나가지 못한 것(전역 차단 등)뿐 — 종목 차단기를 막지 않게 표시만 푼다
            breaker.cancel_probe()
            raise
        except (urllib.error.URLError, TimeoutError, ValueError, KeyError, TypeError,
                json.JSONDecodeError, OSError, http.client.HTTPException) as err:
            _reset_yahoo_conn()
            last_err = err
            opened = breaker.record_failure(str(err))
            if opened:
                # 방금 연 종목 차단기 — 쉼이 끝날 때까지 이 종목은 야후를 부르지 않는다
                raise CircuitOpenError(breaker.retry_after(), breaker.reason)
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
    raise ValueError(f"fetch failed for {symbol} {interval}/{rng}: {last_err}")


def fetch_closes(symbol, interval, rng, retries=2):
    """Yahoo Finance 차트 API에서 (타임스탬프, 종가) 목록만 가져온다."""
    return fetch_chart(symbol, interval, rng, retries=retries)["bars"]


# ---------------------------------------------------------------- v27: 차트 캐시 + 델타 조회

def _safe_sym(symbol):
    """캐시 파일 이름에 쓰는 티커 문자열 (영문·숫자·. _ - ^ = 외에는 _ 로)."""
    s = str(symbol or "").strip().upper()
    return "".join(ch if (ch.isalnum() or ch in "._-^=") else "_" for ch in s) or "_"


def chart_cache_path(symbol, tf_code):
    """차트 캐시 파일 경로: chart_cache/{safe_sym}_{tf_key}.json (tf_key = 240m/1d/1wk/1mo)."""
    return CHART_CACHE_DIR / f"{_safe_sym(symbol)}_{tf_code}.json"


def _merge_ts_values(old_series, new_series):
    """[(timestamp, value)] 두 목록을 timestamp 기준으로 병합한다.

    · 기존에 없는 timestamp → 새로 추가 (신규 봉)
    · 기존에 있는 timestamp → 새 값으로 덮어쓰기 (진행 중인 최신 봉 갱신)
    · timestamp 오름차순 정렬
    반환: [[timestamp, value], ...]
    """
    merged = {}
    for series in (old_series, new_series):
        for item in series or []:
            try:
                t, v = item[0], item[1]
                if isinstance(v, bool) or isinstance(t, bool):
                    continue
                t_int = int(t)
                v_f = float(v)
            except (TypeError, ValueError, IndexError, KeyError):
                continue
            if not math.isfinite(v_f):
                continue
            merged[t_int] = v_f
    return [[t, merged[t]] for t in sorted(merged)]


def _merge_delta_series(old_series, new_series, tf_code, cutoff=None):
    """v37: 델타 봉 시리즈를 캐시에 병합한다.

    · 주봉·월봉(DELTA_TAIL_REPLACE_TFS): 야후가 진행 중인 봉을 '마지막 거래 시각' 타임스탬프로
      내려는데 그 시각이 거래 때마다 바뀌어, timestamp 병합으로는 같은 진행 봉이 델타마다 새 봉처럼
      쌓여 MA 가 왜곡된다. 그래서 델타 응답의 첫 봉 시각(cutoff) 이상인 기존 봉(꼬리)은 버리고
      델타 봉으로 통째로 교체한다 (델타 범위 3mo / 6mo 안의 봉은 델타 응답이 모두 담고 있다).
    · 나머지 봉(240m · 1d)은 기존 timestamp 병합을 그대로 쓴다.
    """
    if tf_code not in DELTA_TAIL_REPLACE_TFS or not new_series:
        return _merge_ts_values(old_series, new_series)
    if cutoff is None:
        try:
            cutoff = min(int(item[0]) for item in new_series)
        except (TypeError, ValueError, IndexError):
            return _merge_ts_values(old_series, new_series)
    head = []
    for item in old_series or []:
        try:
            t = int(item[0])
        except (TypeError, ValueError, IndexError):
            continue
        if t < cutoff:
            head.append(item)
    return _merge_ts_values(head, new_series)


def _valid_ts_series(series, allow_empty=False):
    """[[timestamp, number], ...] 형식이 맞는지 확인한다."""
    if not isinstance(series, list):
        return False
    if not series:
        return allow_empty
    for item in series:
        if not isinstance(item, (list, tuple)) or len(item) < 2:
            return False
        t, v = item[0], item[1]
        if isinstance(t, bool) or isinstance(v, bool):
            return False
        if not isinstance(t, (int, float)) or not isinstance(v, (int, float)):
            return False
        if not math.isfinite(float(v)) or not math.isfinite(float(t)):
            return False
    return True


def _interval_contaminated(bars, tf_code):
    """v37: 주봉/월봉 캐시의 최근 봉들 사이에 다른 봉(60분봉 등)이 섞였는지 본다.

    · 1wk: 인접 봉 간격이 2일 미만인 쌍이 2개 이상이면 오염
    · 1mo: 인접 봉 간격이 10일 미만인 쌍이 2개 이상이면 오염
    (정상 주봉은 ~7일, 월봉은 ~28~31일 간격이라 휴장이 껴도 이 기준에 걸리지 않는다)
    """
    min_days = CACHE_MIN_GAP_DAYS.get(tf_code)
    if not min_days:
        return False
    if not isinstance(bars, list) or len(bars) < 2:
        return False
    window = int(CACHE_GAP_WINDOW.get(tf_code, 30))
    recent = bars[-window:]
    min_sec = float(min_days) * 86400.0
    bad_pairs = 0
    for i in range(1, len(recent)):
        try:
            gap = float(recent[i][0]) - float(recent[i - 1][0])
        except (TypeError, ValueError, IndexError, KeyError):
            continue
        if gap < min_sec:
            bad_pairs += 1
            if bad_pairs >= CACHE_GAP_BAD_PAIRS:
                return True
    return False


def _cache_valid(cache, symbol, tf_code):
    """불러온 캐시 dict 가 그대로 쓸 수 있는지 (스키마·필수 키·형식·종목·봉·봉 간격 확인)."""
    if not isinstance(cache, dict):
        return False
    # v37: 스키마 버전이 다르면(이전에 오염됐을 수 있는 캐시) 무효 → Full
    if cache.get("schema_version") != CACHE_SCHEMA_VERSION:
        return False
    for key in ("symbol", "tf", "full_date_kst", "fetched_ts", "bars", "high_bars", "meta"):
        if key not in cache:
            return False
    if str(cache.get("symbol") or "").upper() != str(symbol or "").upper():
        return False
    if str(cache.get("tf") or "") != str(tf_code):
        return False
    if not isinstance(cache.get("full_date_kst"), str) or not cache["full_date_kst"].strip():
        return False
    if not isinstance(cache.get("meta"), dict):
        return False
    spec = TF_CACHE_SPECS.get(tf_code) or {}
    api_iv = spec.get("api_iv")
    if api_iv:
        # v37: 저장된 api_interval·응답 dataGranularity 가 이 봉의 야후 간격과 다르면 무효
        if "api_interval" in cache and _normalize_granularity(cache.get("api_interval")) \
                != _normalize_granularity(api_iv):
            return False
        if not _granularity_matches(cache.get("meta"), api_iv):
            return False
    try:
        float(cache.get("fetched_ts"))
    except (TypeError, ValueError):
        return False
    if not _valid_ts_series(cache.get("bars")):
        return False
    if not _valid_ts_series(cache.get("high_bars"), allow_empty=True):
        return False
    # v37: 주봉·월봉에 60분봉 등 촘촘한 봉이 섞여 있으면 무효
    if _interval_contaminated(cache.get("bars"), tf_code):
        return False
    return True


def load_chart_cache(symbol, tf_code):
    """차트 캐시를 읽는다. 없거나 JSON 손상/필수 키 누락이면 None (→ Full Fetch)."""
    path = chart_cache_path(symbol, tf_code)
    try:
        if not path.exists():
            return None
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return None
    return raw if _cache_valid(raw, symbol, tf_code) else None


def save_chart_cache(symbol, tf_code, cache):
    """차트 캐시를 원자적으로 저장한다 (.tmp 파일에 쓴 뒤 os.replace).

    v37: 항상 현재 schema_version(CACHE_SCHEMA_VERSION)을 함께 기록한다.
    """
    path = chart_cache_path(symbol, tf_code)
    try:
        if isinstance(cache, dict):
            cache = dict(cache)
            cache["schema_version"] = CACHE_SCHEMA_VERSION
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)
        return True
    except OSError as err:
        print(f"[{symbol} {tf_code}] 차트 캐시 저장 실패: {err}", file=sys.stderr)
        return False


def clear_symbol_cache(symbol):
    """종목 삭제 시 그 종목의 차트 캐시 파일(chart_cache/{safe_sym}_*.json)을 모두 지운다."""
    prefix = f"{_safe_sym(symbol)}_"
    removed = 0
    try:
        if not CHART_CACHE_DIR.is_dir():
            return 0
        for p in list(CHART_CACHE_DIR.iterdir()):
            if p.is_file() and p.name.startswith(prefix) and p.name.endswith(".json"):
                try:
                    p.unlink()
                    removed += 1
                except OSError:
                    pass
    except OSError:
        pass
    return removed


def needs_full_refresh(cache, now_kst):
    """캐시를 통째로 새로 받아야 하는지 (하루 1회 Full 리프레시).

    · 캐시의 full_date_kst 가 오늘 KST 날짜와 다르면 True (날짜가 바뀐 첫 조회)
    · 마지막 Full 갱신(full_ts, 없으면 fetched_ts)으로부터 24시간이 지났으면 True
    · 시각이 거꾸로 간 경우(미래 시각)도 True
    """
    today = now_kst.strftime("%Y-%m-%d")
    if str(cache.get("full_date_kst")) != today:
        return True
    try:
        full_ts = float(cache.get("full_ts", cache.get("fetched_ts", 0)) or 0)
    except (TypeError, ValueError):
        return True
    now_ts = float(now_kst.timestamp())
    if full_ts <= 0 or (now_ts - full_ts) >= FULL_REFRESH_MAX_AGE_SEC or (full_ts - now_ts) > 60:
        return True
    return False


def _raw_high_bars(raw, bars):
    """fetch_chart 응답에서 timestamp 붙은 고가 목록을 꺼낸다.

    v27 fetch_chart 는 high_bars 를 함께 돌려주지만, 예전 형식(highs 만 있는) 응답이면
    bars 의 timestamp 와 highs 를 순서대로 짝지어 만든다.
    """
    hb = raw.get("high_bars")
    if isinstance(hb, list) and hb:
        out = []
        for t, h in hb:
            out.append([int(t), float(h)])
        return out
    highs = raw.get("highs")
    if isinstance(highs, list) and highs:
        out = []
        for (t, _c), h in zip(bars, highs):
            out.append([int(t), float(h)])
        return out
    return []


def _cached_result(bars, high_bars, meta, source):
    """캐시/병합 결과를 fetch_chart 와 같은 모양으로 돌려준다."""
    return {
        "bars": [(int(t), float(c)) for t, c in bars],
        "highs": [float(h) for _t, h in high_bars],
        "high_bars": [(int(t), float(h)) for t, h in high_bars],
        "meta": meta if isinstance(meta, dict) else {},
        "source": source,
    }


def fetch_chart_cached(symbol, tf_code, now_kst=None):
    """v27: 차트 캐시 + 증분(델타) 조회. fetch_chart 와 같은 모양의 dict 를 돌려준다.

    · 캐시 없음/손상/필수 키 누락 → Full Fetch (TFS 의 전체 범위: 60m 1y · 1d 2y · 1wk 5y · 1mo max)
    · 캐시의 full_date_kst 가 오늘(KST)과 다르거나 마지막 Full 후 24시간 경과 → Full Fetch
      (같은 날 이미 Full 을 했으면 이후 사이클은 델타만)
    · 그 외 → Delta Fetch (DELTA_RANGES 의 짧은 범위) → 캐시와 timestamp 기준으로 병합
      (새 timestamp 추가 · 같은 timestamp 는 새 값으로 덮어쓰기 · 오름차순 정렬)
    · 델타 조회가 실패하거나 비어 있으면 Full 로 폴백한다.
    반환 dict 에 "source": "full" | "delta" 가 붙는다.
    """
    spec = TF_CACHE_SPECS.get(tf_code)
    if spec is None:
        raise ValueError(f"지원하지 않는 봉: {tf_code}")
    if now_kst is None:
        now = datetime.now(KST)
    elif now_kst.tzinfo is None:
        now = now_kst.replace(tzinfo=KST)
    else:
        now = now_kst.astimezone(KST)
    today = now.strftime("%Y-%m-%d")
    now_ts = float(now.timestamp())

    cache = load_chart_cache(symbol, tf_code)
    full = cache is None or needs_full_refresh(cache, now)

    if not full:
        # ---- Delta Fetch: 짧은 범위만 받아 캐시와 timestamp 기준으로 병합
        delta = None
        try:
            delta = fetch_chart(symbol, spec["api_iv"], spec["delta_range"])
        except (ValueError, KeyError, TypeError) as err:
            if isinstance(err, CircuitOpenError):
                raise  # 차단 중 — Full 폴백도 시도하지 않고 바로 실패(요청 0건)
            print(f"[{symbol} {tf_code}] 델타 조회 실패 → Full 폴백: {err}", file=sys.stderr)
        if delta and delta.get("bars"):
            new_bars = [[int(t), float(c)] for t, c in delta.get("bars") or [] if c is not None]
            new_highs = _raw_high_bars(delta, new_bars)
            # v37: 주봉·월봉은 델타 꼬리 교체(start 이상인 기존 봉을 버리고 델타로 교체)
            cutoff = None
            if tf_code in DELTA_TAIL_REPLACE_TFS and new_bars:
                try:
                    cutoff = min(int(t) for t, _c in new_bars)
                except (TypeError, ValueError):
                    cutoff = None
            merged_bars = _merge_delta_series(cache.get("bars"), new_bars, tf_code, cutoff)
            # v37: 델타를 합친 결과에 다른 봉 간격이 섞였으면 저장하지 않고 Full 로 다시 받는다.
            if merged_bars and _interval_contaminated(merged_bars, tf_code):
                print(f"[{symbol} {tf_code}] 델타 병합 결과 봉 간격 오염 감지 → Full 재조회", file=sys.stderr)
                merged_bars = []
            if merged_bars:
                merged_highs = _merge_delta_series(cache.get("high_bars"), new_highs, tf_code, cutoff)
                meta = delta.get("meta") if isinstance(delta.get("meta"), dict) and delta.get("meta") else (cache.get("meta") or {})
                new_cache = {
                    "schema_version": CACHE_SCHEMA_VERSION,
                    "symbol": symbol,
                    "tf": tf_code,
                    "api_interval": spec["api_iv"],
                    "full_range": spec["full_range"],
                    "full_date_kst": cache["full_date_kst"],
                    "full_ts": cache.get("full_ts", cache.get("fetched_ts")),
                    "fetched_ts": now_ts,
                    "bars": merged_bars,
                    "high_bars": merged_highs,
                    "meta": meta,
                }
                save_chart_cache(symbol, tf_code, new_cache)
                return _cached_result(merged_bars, merged_highs, meta, "delta")
        # 델타가 비었거나 병합 결과가 비면 아래 Full 로 폴백

    # ---- Full Fetch: 전체 범위를 새로 받아 캐시를 교체
    raw = fetch_chart(symbol, spec["api_iv"], spec["full_range"])
    bars = [[int(t), float(c)] for t, c in (raw.get("bars") or [])]
    if not bars:
        raise ValueError(f"no bars for {symbol} {tf_code}")
    # v37: Full 응답 자체에 다른 봉 간격이 섞여 있으면 잘못된 캐시를 저장하지 않는다.
    if _interval_contaminated(bars, tf_code):
        raise ValueError(f"contaminated bars for {symbol} {tf_code}")
    high_bars = _raw_high_bars(raw, bars)
    meta = raw.get("meta") if isinstance(raw.get("meta"), dict) else {}
    new_cache = {
        "schema_version": CACHE_SCHEMA_VERSION,
        "symbol": symbol,
        "tf": tf_code,
        "api_interval": spec["api_iv"],
        "full_range": spec["full_range"],
        "full_date_kst": today,
        "full_ts": now_ts,
        "fetched_ts": now_ts,
        "bars": bars,
        "high_bars": high_bars,
        "meta": meta,
    }
    save_chart_cache(symbol, tf_code, new_cache)
    print(f"[{symbol} {tf_code}] Full 차트 갱신 ({len(bars)}봉)")
    return _cached_result(bars, high_bars, meta, "full")


def probe_symbol(symbol):
    """티커가 실제로 시세를 조회할 수 있는지 가볍게 확인한다."""
    try:
        data = fetch_chart(symbol, "1d", "5d", retries=0)
        return bool(data["bars"])
    except Exception:
        return False


# ---------------------------------------------------------------- 한글 종목명 → 티커 (삼성전자 → 005930.KS)

def has_hangul(text):
    """한글(가~힣, ㄱ~ㅎ, ㅏ~ㅣ)이 하나라도 있으면 True."""
    for ch in str(text or ""):
        if "\uac00" <= ch <= "\ud7a3" or "\u3131" <= ch <= "\u318e":
            return True
    return False


def _market_suffix(market):
    """시장 이름 → 야후 접미사 (KOSDAQ/KONEX → .KQ, KOSPI → .KS)."""
    m = str(market or "").upper()
    if ("KOSDAQ" in m or "KONEX" in m or "코스닥" in m or "코넥스" in m or m == "KOE"):
        return ".KQ"
    if "KOSPI" in m or "코스피" in m or m == "KSC":
        return ".KS"
    return ""


def _http_json(url, timeout=6.0):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "application/json",
        "Referer": "https://m.stock.naver.com/",
    })
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read(200_000).decode("utf-8", errors="replace"))


def _naver_search(query):
    """네이버 금융 자동완성(모바일 front-api → 실패 시 ac.finance)에서 후보 {code,name,market,is_etf} 수집."""
    out = []
    q = urllib.parse.quote(query)
    try:
        data = _http_json(f"https://m.stock.naver.com/front-api/search?q={q}&target=stock&page=1&size=10")
        items = ((data or {}).get("result") or {}).get("items") or []
        for it in items:
            if not isinstance(it, dict):
                continue
            code = str(it.get("code") or "").strip().upper()
            name = str(it.get("name") or "").strip()
            market = str(it.get("typeCode") or it.get("typeName") or "")
            if not code or not name:
                continue
            end_type = it.get("stockEndType")
            out.append({"code": code, "name": name, "market": market,
                        "is_etf": bool(it.get("isEtf")) or (end_type not in (None, "stock"))})
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        pass
    if out:
        return out
    try:
        data = _http_json(f"https://ac.finance.naver.com/ac?q={q}&target=stock")
        for group in (data or {}).get("items") or []:
            if not isinstance(group, list):
                continue
            for it in group:
                if isinstance(it, list) and len(it) >= 3:
                    code, name, market = str(it[0]).strip().upper(), str(it[1]).strip(), str(it[2])
                    if code and name:
                        out.append({"code": code, "name": name, "market": market, "is_etf": False})
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        pass
    return out


def _yahoo_search(query):
    """Yahoo Finance 검색 API 후보 (한국 종목 exchange: KSC=코스피, KOE=코스닥)."""
    out = []
    q = urllib.parse.quote(query)
    try:
        data = _http_json(
            f"https://query2.finance.yahoo.com/v1/finance/search?q={q}&quotesCount=10&newsCount=0")
        for it in (data or {}).get("quotes") or []:
            sym = str(it.get("symbol") or "").strip().upper()
            name = str(it.get("shortname") or it.get("longname") or it.get("shortName") or "").strip()
            if not sym or not name:
                continue
            out.append({"code": sym.split(".")[0], "name": name,
                        "market": str(it.get("exchange") or ""),
                        "is_etf": str(it.get("quoteType") or "") != "EQUITY", "symbol": sym})
    except (urllib.error.URLError, TimeoutError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        pass
    return out


def lookup_korean_symbol(query):
    """한글 종목명(예: 삼성전자, 에코프로비엠) → (티커, 이름) 예: ('005930.KS', '삼성전자').

    네이버 금융 자동완성 → Yahoo Search 순서로 후보를 모으고, Yahoo chart 조회(probe_symbol)를
    통과한 첫 후보만 돌려준다. 못 찾으면 ('', '').
    """
    q = str(query or "").strip()
    if not q:
        return "", ""
    cands = _naver_search(q) + _yahoo_search(q)
    norm_q = q.replace(" ", "").lower()

    def score(c):
        name = str(c.get("name") or "").replace(" ", "").lower()
        exact = 0 if name == norm_q else (1 if name.startswith(norm_q) else 2)
        return (1 if c.get("is_etf") else 0, exact)

    cands.sort(key=score)
    seen = set()
    for c in cands:
        code = str(c.get("code") or "").upper()
        if not code or not code.isalnum() or len(code) > 10:
            continue
        if c.get("symbol") and c["symbol"].endswith((".KS", ".KQ")):
            sym = c["symbol"]
        else:
            suffix = _market_suffix(c.get("market"))
            if not suffix or len(code) != 6:
                continue
            sym = code + suffix
        if sym in seen:
            continue
        seen.add(sym)
        if probe_symbol(sym):
            return sym, str(c.get("name") or "").strip()
    return "", ""


def resolve_symbol(query):
    """한글이면 종목명으로 티커를 찾고('삼성전자' → '005930.KS'), 아니면 티커 형식만 정리한다."""
    q = str(query or "").strip()
    if not q:
        return ""
    if has_hangul(q):
        return lookup_korean_symbol(q)[0]
    return _clean_symbol(q)


def resample_n(bars, n):
    """60분봉을 n개씩 묶어 240분봉 종가로 만든다."""
    out = []
    for i in range(0, len(bars), n):
        chunk = bars[i:i + n]
        if chunk:
            out.append((chunk[-1][0], chunk[-1][1]))
    return out


def calc_rsi(closes, period=RSI_PERIOD):
    """Wilder RSI(14). 기존 check.sh와 같은 계산."""
    if len(closes) < period + 1:
        return None
    gains, losses = [], []
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    avg_g = sum(gains) / period
    avg_l = sum(losses) / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + max(d, 0.0)) / period
        avg_l = (avg_l * (period - 1) + max(-d, 0.0)) / period
    if avg_l == 0:
        return 100.0
    rs = avg_g / avg_l
    return round(100.0 - (100.0 / (1.0 + rs)), 2)


def _rsi_from_avgs(avg_g, avg_l):
    """평균 상승폭·하락폭 → RSI 값 (하락폭이 0이면 100)."""
    if avg_l == 0:
        return 100.0
    rs = avg_g / avg_l
    return 100.0 - (100.0 / (1.0 + rs))


def calc_rsi_series(closes, period=RSI_PERIOD):
    """Wilder RSI(14) 전체 시계열 (closes[period] 봉부터 한 봉에 하나씩, 반올림 없음).

    calc_rsi() 와 같은 Wilder 평활을 쓰며, 마지막 값이 현재 RSI(14) 다.
    봉이 period+1 개보다 적으면 빈 목록.
    """
    if len(closes) < period + 1:
        return []
    gains, losses = [], []
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    avg_g = sum(gains) / period
    avg_l = sum(losses) / period
    series = [_rsi_from_avgs(avg_g, avg_l)]
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        avg_g = (avg_g * (period - 1) + max(d, 0.0)) / period
        avg_l = (avg_l * (period - 1) + max(-d, 0.0)) / period
        series.append(_rsi_from_avgs(avg_g, avg_l))
    return series


def calc_rsi_ma(closes, period=RSI_PERIOD, ma_period=RSI_MA_PERIOD):
    """RSI(14) 의 14기간 단순이동평균 (트레이딩뷰·토스 RSI (14, 14) 의 파란 선).

    마지막 14개 RSI 값의 평균: sum(rsi_series[-14:]) / len(rsi_series[-14:]).
    RSI 값이 하나도 없으면 None.
    """
    series = calc_rsi_series(closes, period)
    if not series:
        return None
    window = series[-ma_period:]
    return sum(window) / len(window)


def round_half_away(value):
    """0.5는 0에서 먼 쪽으로 반올림한 정수 (표시용 하락률 정수)."""
    return int(math.copysign(math.floor(abs(value) + 0.5), value))


def calc_sma(closes, period):
    """종가 리스트의 마지막 period 개 단순이동평균. 봉이 period 개보다 적으면 None."""
    if period <= 0 or len(closes) < period:
        return None
    window = closes[-period:]
    return sum(window) / float(period)


def calc_ma_supports(closes, price):
    """봉 종가에서 MA60/120/200 지지선을 계산한다 (v25).

    · mas: {"60": ma, "120": ma, "200": ma} — 봉 개수가 부족한 선은 넣지 않는다.
    · support_period / support_pct / support_ma: 현재가(price)보다 아래(ma < price)에 있는
      선들 중 price 에 가장 가까운(ma 가 가장 큰) 선 1개. 없으면 모두 None.
      support_pct = (ma - price) / price * 100 을 소수 1자리로 반올림한 음수(예: -3.2).
    반환: (mas, support_period, support_pct, support_ma)
    """
    mas = {}
    for period in MA_SUPPORT_PERIODS:
        ma = calc_sma(closes, period)
        if ma is not None and math.isfinite(ma) and ma > 0:
            mas[str(period)] = round(ma, 2)
    best_period = None
    best_ma = None
    if isinstance(price, (int, float)) and not isinstance(price, bool) \
            and math.isfinite(float(price)) and float(price) > 0:
        p = float(price)
        for period in MA_SUPPORT_PERIODS:
            ma = mas.get(str(period))
            if ma is None or ma >= p:
                continue
            if best_ma is None or ma > best_ma:
                best_ma = ma
                best_period = period
    if best_period is None:
        return mas, None, None, None
    support_pct = round((best_ma - float(price)) / float(price) * 100.0, 1)
    return mas, best_period, support_pct, best_ma


# ---------------------------------------------------------------- 스냅샷 계산

def _fetch_charts_parallel(symbols, now_kst, workers=None):
    """v28: 종목×봉(4개 봉) 차트를 병렬로 받아 {(sym, tf_code): 결과 또는 예외} 로 돌려준다.

    느린 회선에서 요청 지연(연결·TLS)이 겹치도록 ThreadPoolExecutor 로 동시에 받는다.
    실패는 예외 객체로 담아 두어 collect_snapshot 이 종목·봉 단위로 기존과 똑같이 격리한다.
    집계(full/delta/errors)는 LAST_FETCH_STATS 에 남긴다.
    """
    jobs = [(sym, tf_code) for sym in symbols for tf_code, _l, _i, _r, _g in TFS]
    results = {}
    if not jobs:
        LAST_FETCH_STATS.clear()
        return results
    _reset_metrics()
    t_start = time.monotonic()
    n = FETCH_WORKERS if workers is None else int(workers)
    n = max(1, min(n, len(jobs)))
    if n == 1:
        for sym, tf_code in jobs:
            try:
                results[(sym, tf_code)] = fetch_chart_cached(sym, tf_code, now_kst=now_kst)
            except Exception as err:  # noqa: BLE001 - 종목/봉 단위 격리는 collect_snapshot 이 한다
                results[(sym, tf_code)] = err
    else:
        with ThreadPoolExecutor(max_workers=n) as pool:
            futs = {pool.submit(fetch_chart_cached, sym, tf_code, now_kst=now_kst): (sym, tf_code)
                    for sym, tf_code in jobs}
            for fut in as_completed(futs):
                key = futs[fut]
                try:
                    results[key] = fut.result()
                except Exception as err:  # noqa: BLE001
                    results[key] = err
    stats = {"full": 0, "delta": 0, "errors": 0}
    for res in results.values():
        if isinstance(res, Exception):
            stats["errors"] += 1
        elif isinstance(res, dict) and res.get("source") == "full":
            stats["full"] += 1
        elif isinstance(res, dict) and res.get("source") == "delta":
            stats["delta"] += 1
    with _metrics_lock:
        stats["http_requests"] = int(_FETCH_METRICS.get("http_requests", 0))
        stats["connects"] = int(_FETCH_METRICS.get("connects", 0))
    stats["seconds"] = round(time.monotonic() - t_start, 1)
    LAST_FETCH_STATS.clear()
    LAST_FETCH_STATS.update(stats)
    return results


def collect_snapshot(symbols=None, now_kst=None):
    """종목별 시세 지표(chg_pct · dd_pct · peak)와 4개 봉(240분·일·주·월) RSI 스냅샷을 만든다.

    · v27: 봉 데이터는 fetch_chart_cached() 로 받는다 — 캐시(chart_cache/) + 평소 델타 조회,
      하루 1회(KST 날짜가 바뀐 첫 조회)만 전체(Full) 차트를 새로 받는다.
    · v28: 종목×봉 요청은 _fetch_charts_parallel 로 병렬 조회한다 (결과·격리는 기존과 동일).
    · 한 종목이 실패하면 그 종목만 건너뛰고 나머지는 계속 계산한다.
    · 전부 실패하면 ValueError.
    """
    cfg = load_config()
    if not symbols:
        symbols = cfg["symbols"]
    name_map = cfg.get("names") if isinstance(cfg.get("names"), dict) else {}
    now = now_kst if now_kst is not None else datetime.now(KST)
    charts = _fetch_charts_parallel(symbols, now)
    snapshots = []
    ok_symbols = 0
    for sym in symbols:
        label = name_map.get(sym) or LABELS.get(sym, sym)
        try:
            # v25: 240분봉 지지선(MA200)까지 계산하도록 60m 범위를 넓혔다 (v26: 60m 1y · 1d 2y)
            # v27: 캐시+델타 조회 (하루 1회 Full 범위는 TFS 그대로: 60m 1y · 1d 2y · 1wk 5y · 1mo max)
            chart60 = charts.get((sym, "240m"))
            daily = charts.get((sym, "1d"))
            if isinstance(chart60, Exception):
                raise chart60
            if isinstance(daily, Exception):
                raise daily
            if not isinstance(chart60, dict) or not isinstance(daily, dict):
                raise ValueError("no chart")
            bars_60m = chart60["bars"]
            daily_closes = daily["bars"]
            if not bars_60m or not daily_closes:
                raise ValueError("no bars")

            price = float(bars_60m[-1][1])  # 현재가 (프리·애프터마켓 포함 최신 봉 종가)
            meta = daily.get("meta") or {}
            meta60 = chart60.get("meta") or {}

            # 52주 최고점: 일봉 최근 252봉(약 1년) high 최대값 + chart meta fiftyTwoWeekHigh 중 더 큰 값
            # (v25부터 일봉을 2y 받으므로 최근 252봉만 본다 — 1y high 최대값과 같다)
            peak_candidates = []
            if daily.get("highs"):
                peak_candidates.append(max(daily["highs"][-252:]))
            for m in (meta, meta60):
                v = m.get("fiftyTwoWeekHigh")
                if isinstance(v, (int, float)) and v > 0:
                    peak_candidates.append(float(v))
            peak = max(peak_candidates) if peak_candidates else None
            dd_raw = round((price / peak - 1.0) * 100.0, 2) if peak else None
            dd_pct = round_half_away((price / peak - 1.0) * 100.0) if peak else None

            # 직전 정규장 종가(prev_close):
            #   60분봉 최신 봉 날짜가 일봉 마지막 봉보다 뒤(프리마켓) → 일봉 마지막 종가
            #   같은 날(정규장·애프터마켓·주말) → 일봉 직전 종가
            prev_close = None
            tzoff = int(meta.get("gmtoffset") or meta60.get("gmtoffset") or -18000)
            tz = timezone(timedelta(seconds=tzoff))
            d60 = datetime.fromtimestamp(bars_60m[-1][0], tz).date()
            dlast = datetime.fromtimestamp(daily_closes[-1][0], tz).date()
            if len(daily_closes) >= 2:
                if d60 > dlast:
                    prev_close = float(daily_closes[-1][1])
                else:
                    prev_close = float(daily_closes[-2][1])
            if prev_close is None:
                v = meta60.get("previousClose") or meta.get("previousClose") or meta.get("chartPreviousClose")
                if isinstance(v, (int, float)) and v > 0:
                    prev_close = float(v)
            chg_pct = round((price / prev_close - 1.0) * 100.0, 2) if prev_close else None
        except Exception as err:  # noqa: BLE001 - 한 종목 오류가 전체를 막지 않게
            print(f"[{sym}] 데이터 오류: {err}", file=sys.stderr)
            continue

        ok_symbols += 1
        for tf_code, tf_label, api_iv, rng, group_n in TFS:
            try:
                if group_n:
                    bars = resample_n(bars_60m, group_n)
                elif tf_code == "1d":
                    bars = daily_closes
                else:
                    res = charts.get((sym, tf_code))
                    if isinstance(res, Exception):
                        raise res
                    if not isinstance(res, dict):
                        raise ValueError("no chart")
                    bars = res["bars"]
                closes = [b[1] for b in bars]
                rsi = calc_rsi(closes, RSI_PERIOD)
                if rsi is None:
                    raise ValueError("insufficient bars")
                rsi_ma = calc_rsi_ma(closes, RSI_PERIOD, RSI_MA_PERIOD)
                # 파란 선(RSI 14일선) 대비 비율 차이 % (34 / 37 → -8)
                rsi_diff = (int(round((rsi / rsi_ma - 1.0) * 100.0))
                            if rsi_ma is not None and rsi_ma > 0 else None)
                # v25: MA60/120/200 지지선 — 현재가 아래에서 가장 가까운 선 1개
                mas, sup_period, sup_pct, sup_ma = calc_ma_supports(closes, price)
            except Exception as err:  # noqa: BLE001
                print(f"[{sym} {tf_code}] 계산 오류: {err}", file=sys.stderr)
                continue
            snapshots.append({
                "symbol": sym,
                "label": label,
                "tf_code": tf_code,
                "tf": tf_label,
                "rsi": rsi,
                "rsi_ma": round(rsi_ma, 2) if rsi_ma is not None else None,
                "rsi_diff": rsi_diff,
                "support_period": sup_period,
                "support_pct": sup_pct,
                "support_ma": sup_ma,
                "mas": mas,
                "price": round(price, 2),
                "chg_pct": chg_pct,
                "dd_pct": dd_pct,
                "dd_raw": dd_raw,
                "peak": round(peak, 2) if peak else None,
                "prev_close": round(prev_close, 2) if prev_close else None,
            })
    if ok_symbols == 0:
        raise ValueError("모든 종목 데이터 조회 실패")
    return snapshots


# ---------------------------------------------------------------- v17 백테스팅 (종목 · RSI 숫자 터치 팝업)
#
# 리모컨 표에서 종목(티커) 칸을 누르면 52주 고점 대비 하락률 백테스팅, RSI 숫자 칸을 누르면
# 그 봉의 RSI 이하 진입 백테스팅을 계산한다. 모두 야후 파이낸스 차트의 실제 봉 고가·저가·종가로
# 과거에 같은 조건이던 날에 샀다면 어땠는지를 집계한다.
#   · 진입: 조건을 '처음' 만족한 봉(전 봉은 조건 밖, 이 봉은 조건 안)의 종가 1회 매수
#   · 중복 방지: 한 번 진입한 뒤 cooldown 봉이 지나야 다음 진입을 센다
#   · 청산: 진입 뒤 최대 max_hold 봉 안에 봉 고가가 목표가(진입가×(1+목표%))에 닿으면 목표가 익절,
#           못 닿으면 기간 만료(마지막 봉 종가)
#   · MDD: 진입 다음 봉부터 청산 봉까지 봉 저가 최저값이 진입가 대비 빠진 폭(%)
#   · 보유 한도가 끝까지 남아 있지 않은 최근 진입은 완료 표본 통계에서 빼고 최근 사례에만 남긴다

BACKTEST_TFS = {
    "240m": {"label": "240분봉", "targets": (2.0, 4.0, 6.0), "max_hold": 60, "cooldown": 5,
             "unit": "봉", "range": "60d", "period_label": "최근 약 60일",
             "note": "※ 240분봉은 최근 약 60일 데이터 기준"},
    "1d": {"label": "일봉", "targets": (5.0, 10.0, 15.0), "max_hold": 60, "cooldown": 10,
           "unit": "일", "range": "5y", "period_label": "최근 5년", "note": ""},
    "1wk": {"label": "주봉", "targets": (10.0, 20.0, 30.0), "max_hold": 26, "cooldown": 4,
            "unit": "주", "range": "10y", "period_label": "최근 10년", "note": ""},
    "1mo": {"label": "월봉", "targets": (15.0, 30.0, 50.0), "max_hold": 12, "cooldown": 2,
            "unit": "개월", "range": "10y", "period_label": "최근 10년", "note": ""},
}
BACKTEST_DD = {"targets": (5.0, 10.0, 15.0), "max_hold": 60, "cooldown": 10, "unit": "일",
               "range": "5y", "lookback": 252, "period_label": "최근 5년", "tf_label": "일봉"}
BACKTEST_DD_REF_DROPS = (10.0, 20.0)  # 현재 하락률이 고점 부근(10% 미만)이면 함께 비교할 참고 구간
BACKTEST_DD_WEAK_BELOW = 10.0
BACKTEST_RECENT_CASES = 3


def fetch_ohlc(symbol, interval, rng, retries=2):
    """Yahoo Finance 차트 API에서 봉별 (timestamp, open, high, low, close) 목록과 meta 를 가져온다.

    fetch_chart() 와 같은 주소·헤더를 쓰되, 백테스팅에는 봉별 고가·저가(MDD 계산)가 필요해 따로 읽는다.
    시가·고가·저가가 비어 있는 봉은 종가로 채우고, 종가가 없는 봉은 건너뛴다.
    """
    qsym = urllib.parse.quote(symbol, safe="")
    url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{qsym}"
           f"?interval={interval}&range={rng}&includePrePost=true")
    last_err = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA,
                "Accept": "application/json",
                "Accept-Encoding": "identity",
            })
            with urllib.request.urlopen(req, timeout=15) as resp:
                if resp.headers.get("Content-Encoding", "identity") != "identity":
                    raise ValueError("compressed response")
                raw = resp.read(2_000_001)
            if len(raw) > 2_000_000:
                raise ValueError("response too large")
            data = json.loads(raw)
            res = (data.get("chart") or {}).get("result") or []
            if not res:
                raise ValueError(f"empty chart result for {symbol} {interval}")
            r0 = res[0]
            meta = r0.get("meta") or {}
            ts = r0.get("timestamp") or []
            q = ((r0.get("indicators") or {}).get("quote") or [{}])[0]
            opens = q.get("open") or []
            highs = q.get("high") or []
            lows = q.get("low") or []
            closes = q.get("close") or []
            bars = []
            for i, t in enumerate(ts):
                c = closes[i] if i < len(closes) else None
                if c is None or isinstance(c, bool) or not isinstance(c, (int, float)) or not math.isfinite(c):
                    continue
                c = float(c)
                o = opens[i] if i < len(opens) else None
                h = highs[i] if i < len(highs) else None
                l = lows[i] if i < len(lows) else None
                o = float(o) if isinstance(o, (int, float)) and not isinstance(o, bool) and math.isfinite(o) else c
                h = float(h) if isinstance(h, (int, float)) and not isinstance(h, bool) and math.isfinite(h) else max(o, c)
                l = float(l) if isinstance(l, (int, float)) and not isinstance(l, bool) and math.isfinite(l) else min(o, c)
                bars.append((int(t), o, max(h, o, c), min(l, o, c), c))
            if not bars:
                raise ValueError(f"no bars for {symbol} {interval}")
            return {"bars": bars, "meta": meta}
        except (urllib.error.URLError, TimeoutError, ValueError, KeyError, TypeError, json.JSONDecodeError) as err:
            last_err = err
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
    raise ValueError(f"fetch failed for {symbol} {interval}/{rng}: {last_err}")


def resample_ohlc(bars, n):
    """작은 봉 n개를 묶어 큰 봉으로 합친다 (시가=첫 봉, 고가=최대, 저가=최소, 종가=마지막 봉).

    resample_n() 과 같은 n개 묶음을 쓰면서 고가·저가까지 남긴다 (240분봉 MDD 계산용).
    """
    out = []
    for i in range(0, len(bars), n):
        chunk = bars[i:i + n]
        if not chunk:
            continue
        out.append((chunk[-1][0], chunk[0][1], max(b[2] for b in chunk),
                    min(b[3] for b in chunk), chunk[-1][4]))
    return out


def fetch_backtest_bars(symbol, tf):
    """백테스팅용 과거 봉 OHLC 와 거래소 시차(초)를 야후에서 가져온다 (tf: 240m·1d·1wk·1mo).

    · 240m: 60분봉 60일(야후 최대)을 4개씩 묶어 240분봉으로 만든다 (check.TFS 의 240m 와 같은 방식)
    · 1d:   일봉 5년 · 1wk: 주봉 10년 · 1mo: 월봉 10년
    """
    if tf not in BACKTEST_TFS:
        raise ValueError(f"지원하지 않는 봉: {tf}")
    spec = BACKTEST_TFS[tf]
    if tf == "240m":
        raw = fetch_ohlc(symbol, "60m", spec["range"])
        bars = resample_ohlc(raw["bars"], 4)
    else:
        api_iv = {"1d": "1d", "1wk": "1wk", "1mo": "1mo"}[tf]
        raw = fetch_ohlc(symbol, api_iv, spec["range"])
        bars = raw["bars"]
    tz_off = raw["meta"].get("gmtoffset")
    if not isinstance(tz_off, (int, float)) or isinstance(tz_off, bool):
        tz_off = 32400 if _is_kr_symbol(symbol) else -18000
    return {"bars": bars, "tz_offset": int(tz_off)}


def _bt_date(ts, tz_offset):
    """봉 타임스탬프 → 거래소 현지 날짜 YYYY-MM-DD."""
    return datetime.fromtimestamp(ts, timezone(timedelta(seconds=tz_offset))).strftime("%Y-%m-%d")


def _bt_rsi_series(bars, period=RSI_PERIOD):
    """봉 종가로 만든 Wilder RSI(14) 시계열 (calc_rsi_series 와 같은 계산)."""
    return calc_rsi_series([b[4] for b in bars], period)


def backtest_rsi_entries(bars, level, period=RSI_PERIOD, cooldown=10, series=None):
    """RSI(14) 가 level 이하로 '내려온'(전 봉은 level 위, 이 봉은 level 이하) 봉의 인덱스 목록.

    한 번 진입한 뒤 cooldown 봉이 지나기 전의 재진입은 세지 않는다 (연속 하락을 한 사건으로 묶음).
    """
    if series is None:
        series = _bt_rsi_series(bars, period)
    thr = level + 1e-9  # 반올림 오차로 딱 걸친 값(예: 30.0000000000001)을 놓치지 않게
    entries = []
    last = None
    for k in range(1, len(series)):
        if series[k] <= thr < series[k - 1]:
            i = k + period
            if last is None or i - last >= cooldown:
                entries.append(i)
                last = i
    return entries


def _bt_dd_series(bars, lookback=252):
    """봉별 52주(최근 lookback 봉) 고점 대비 하락률(%) 목록. 고점은 고가 최대값, 현재가는 종가."""
    out = []
    peak = None
    for i, b in enumerate(bars):
        hi = b[2]
        if i >= lookback:
            peak = max(x[2] for x in bars[i - lookback + 1:i + 1])
        else:
            peak = hi if peak is None else max(peak, hi)
        out.append((b[4] / peak - 1.0) * 100.0 if peak and peak > 0 else 0.0)
    return out


def backtest_dd_entries(bars, drop_pct, lookback=252, cooldown=10, dds=None):
    """52주 고점 대비 하락률이 -drop_pct% 이하로 '내려온'(전 봉은 위) 날의 인덱스 목록."""
    if dds is None:
        dds = _bt_dd_series(bars, lookback)
    thr = -drop_pct + 1e-9  # 예: 90/100-1 = -9.999999999999998 도 -10% 로 본다
    entries = []
    last = None
    for i in range(1, len(dds)):
        if dds[i] <= thr < dds[i - 1]:
            if last is None or i - last >= cooldown:
                entries.append(i)
                last = i
    return entries


def backtest_simulate(bars, entries, targets, max_hold, unit, tz_offset):
    """진입 목록으로 목표 수익률별 승률·평균 기간·기대수익·MDD 와 최근 사례를 계산한다.

    · 완료 표본: 보유 한도(max_hold 봉)가 끝까지 데이터에 남아 있는 진입만 통계에 넣는다.
    · 승률 = 목표가 도달 건 / 완료 표본, 평균 기간 = 목표가에 닿은 건의 평균 봉 수
    · 기대수익 = 완료 표본 전체의 평균 실현 수익률(승리=목표%, 만료=마지막 봉 종가 수익률)
    · MDD = 진입 다음 봉부터 청산 봉까지 저가 최저값의 진입가 대비 낙폭(%), 평균·최대
    · 추천 타점 = 승률(0~1) × 기대수익 점수가 가장 높은 목표 (모두 음수면 그나마 덜 나쁜 타점 + 음수 안내)
    """
    n = len(bars)
    events = []
    for i in entries:
        entry = bars[i][4]
        complete = (i + max_hold) < n
        end = min(i + max_hold, n - 1)
        has_forward = end > i
        per = {}
        for t in targets:
            tgt = entry * (1.0 + float(t) / 100.0)
            hit = False
            exit_idx = end
            for k in range(i + 1, end + 1):
                if bars[k][2] >= tgt:
                    hit = True
                    exit_idx = k
                    break
            low_min = min((bars[k][3] for k in range(i + 1, exit_idx + 1)), default=entry)
            if hit:
                ret = float(t)
            elif has_forward:
                ret = (bars[exit_idx][4] / entry - 1.0) * 100.0
            else:
                ret = 0.0
            per[float(t)] = {
                "win": hit,
                "ret": round(ret, 2),
                "bars": exit_idx - i,
                # 낙폭(MDD)은 0 을 넘지 못한다 (진입 다음 봉부터 저가가 진입가보다 한 번도 안 내려오면 0%) 
                "mdd": round(min(0.0, (low_min / entry - 1.0) * 100.0), 2),
            }
        events.append({
            "index": i,
            "date": _bt_date(bars[i][0], tz_offset),
            "entry": entry,
            "complete": complete,
            "targets": per,
        })

    complete_events = [e for e in events if e["complete"]]
    n_complete = len(complete_events)
    stats = []
    for t in targets:
        t = float(t)
        vals = [e["targets"][t] for e in complete_events]
        wins = [v for v in vals if v["win"]]
        cnt = len(vals)
        stats.append({
            "target": t,
            "n": cnt,
            "wins": len(wins),
            "win_rate": round(len(wins) / cnt * 100.0, 1) if cnt else None,
            "avg_bars": round(sum(v["bars"] for v in wins) / len(wins), 1) if wins else None,
            "avg_return": round(sum(v["ret"] for v in vals) / cnt, 2) if cnt else None,
            "avg_mdd": round(sum(v["mdd"] for v in vals) / cnt, 2) if cnt else None,
            "max_mdd": round(min(v["mdd"] for v in vals), 2) if cnt else None,
            "recommended": False,
        })

    recommended = None
    best_score = None
    for s in stats:
        if not s["n"] or s["win_rate"] is None or s["avg_return"] is None:
            continue
        score = (s["win_rate"] / 100.0) * s["avg_return"]
        if best_score is None or score > best_score:
            best_score = score
            recommended = s["target"]
    for s in stats:
        s["recommended"] = (s["target"] == recommended)

    ex_target = recommended if recommended is not None else (float(targets[0]) if targets else None)
    examples = []
    if ex_target is not None:
        for e in sorted(events, key=lambda x: x["index"], reverse=True)[:BACKTEST_RECENT_CASES]:
            v = e["targets"][ex_target]
            if v["win"]:
                status = "win"
            elif not e["complete"]:
                status = "open"
            else:
                status = "loss"
            examples.append({
                "date": e["date"],
                "status": status,
                "ret_pct": v["ret"],
                "bars": v["bars"],
                "unit": unit,
                "target": ex_target,
            })
    return {"n_complete": n_complete, "targets": stats, "recommended": recommended,
            "examples": examples, "unit": unit}


def _bt_negative_message(core):
    """표본이 있는데 추천 타점의 기대수익이 음수면 안내 문구 (아니면 빈 문자열)."""
    if core.get("n_complete", 0) <= 0 or core.get("recommended") is None:
        return ""
    rec = next((t for t in core["targets"] if t["target"] == core["recommended"]), None)
    if rec and rec.get("avg_return") is not None and rec["avg_return"] <= 0:
        return "추천 타점도 기대수익이 음수예요. 과거 이 조건 진입은 손실이 났어요."
    return ""


def _bt_core(bars, entries, spec, tz_offset):
    """진입 목록 → 통계 묶음 (표본 수·목표별 통계·추천 타점·최근 사례)."""
    sim = backtest_simulate(bars, entries, spec["targets"], spec["max_hold"], spec["unit"], tz_offset)
    return {
        "n_events": len(entries),
        "n_complete": sim["n_complete"],
        "targets": sim["targets"],
        "recommended": sim["recommended"],
        "examples": sim["examples"],
        "unit": spec["unit"],
        "max_hold": spec["max_hold"],
        "cooldown": spec["cooldown"],
    }


def backtest_rsi(symbol, name, tf, bars, tz_offset, level):
    """RSI 숫자 칸 터치 → 그 봉에서 RSI(14) ≤ level 로 내려왔을 때 진입 백테스팅."""
    if tf not in BACKTEST_TFS:
        raise ValueError("지원하지 않는 봉이에요.")
    try:
        level = float(level)
    except (TypeError, ValueError):
        raise ValueError("RSI 값이 숫자가 아니에요.")
    if not math.isfinite(level) or level <= 0 or level > 100:
        raise ValueError("RSI 값은 0보다 크고 100 이하여야 해요.")
    spec = BACKTEST_TFS[tf]
    series = _bt_rsi_series(bars, RSI_PERIOD)
    entries = backtest_rsi_entries(bars, level, RSI_PERIOD, spec["cooldown"], series=series)
    core = _bt_core(bars, entries, spec, tz_offset)
    payload = {
        "ok": True,
        "mode": "rsi",
        "symbol": symbol,
        "name": name or symbol,
        "tf": tf,
        "tf_label": spec["label"],
        "period_label": spec["period_label"],
        "value": round(level, 2),
        "data_from": _bt_date(bars[0][0], tz_offset) if bars else "",
        "data_to": _bt_date(bars[-1][0], tz_offset) if bars else "",
        "bar_count": len(bars),
        "entry_note": f"RSI(14) {level:g} 이하 첫 진입",
        "note": spec["note"],
        "message": "",
        "nearest": None,
        "nearest_label": "",
        "compare": [],
        **core,
    }
    if core["n_events"] == 0:
        if level >= 100.0:
            payload["message"] = "RSI 100은 최고값이라 진입 조건을 만들 수 없어요. 더 낮은 RSI 칸을 눌러 주세요."
        else:
            payload["message"] = (f"과거 {spec['period_label']} 데이터에 {spec['label']} RSI가 "
                                  f"{level:g} 이하로 내려온 적이 없습니다.")
            cand = float(math.floor(level) + 1)
            while cand <= 100.0:
                near_entries = backtest_rsi_entries(bars, cand, RSI_PERIOD, spec["cooldown"], series=series)
                if near_entries:
                    payload["nearest_label"] = f"RSI {cand:g} 이하"
                    payload["nearest"] = backtest_rsi(symbol, name, tf, bars, tz_offset, cand)
                    break
                cand += 1.0
    elif core["n_complete"] > 0 and core["recommended"] is None:
        payload["message"] = "과거 표본에서는 모든 목표 타점의 기대수익이 음수였어요."
    else:
        payload["message"] = _bt_negative_message(core)
    return payload


def _bt_dd_summary(bars, dds, drop, tz_offset):
    """참고 구간 비교용 한 줄 요약 (추천 타점 기준)."""
    spec = BACKTEST_DD
    entries = backtest_dd_entries(bars, drop, spec["lookback"], spec["cooldown"], dds=dds)
    core = _bt_core(bars, entries, spec, tz_offset)
    rec = next((t for t in core["targets"] if t["target"] == core["recommended"]), None)
    return {
        "drop": float(drop),
        "n_events": core["n_events"],
        "n_complete": core["n_complete"],
        "recommended": core["recommended"],
        "win_rate": rec["win_rate"] if rec else None,
        "avg_bars": rec["avg_bars"] if rec else None,
        "avg_return": rec["avg_return"] if rec else None,
        "avg_mdd": rec["avg_mdd"] if rec else None,
        "max_mdd": rec["max_mdd"] if rec else None,
    }


def backtest_drawdown(symbol, name, bars, tz_offset, drop_pct):
    """종목(티커) 칸 터치 → 52주 고점 대비 -drop_pct% 이하 진입 백테스팅 (일봉 5년)."""
    try:
        raw_drop = abs(float(drop_pct))
    except (TypeError, ValueError):
        raise ValueError("하락률 값이 숫자가 아니에요.")
    if not math.isfinite(raw_drop) or raw_drop >= 99.0:
        raise ValueError("하락률 기준은 99% 미만이어야 해요.")
    drop = max(1.0, raw_drop)  # 0%대(고점 부근)는 하루 종일 조건이 걸려 1%로 올려 계산
    payload = _bt_drawdown_payload(symbol, name, bars, tz_offset, drop)
    if raw_drop < 1.0:
        payload["clamped_from"] = round(raw_drop, 2)
        msg = (f"현재 고점 부근({raw_drop:g}%)이라 의미가 약해 -{drop:g}% 기준으로 계산했어요.")
        payload["message"] = (msg + " " + payload["message"]).strip()
    if drop < BACKTEST_DD_WEAK_BELOW and payload["n_events"] != 0:
        dds = _bt_dd_series(bars, BACKTEST_DD["lookback"])
        payload["compare"] = [_bt_dd_summary(bars, dds, lvl, tz_offset)
                              for lvl in BACKTEST_DD_REF_DROPS if lvl > drop]
    return payload


def _bt_drawdown_payload(symbol, name, bars, tz_offset, drop):
    spec = BACKTEST_DD
    dds = _bt_dd_series(bars, spec["lookback"])
    entries = backtest_dd_entries(bars, drop, spec["lookback"], spec["cooldown"], dds=dds)
    core = _bt_core(bars, entries, spec, tz_offset)
    payload = {
        "ok": True,
        "mode": "dd",
        "symbol": symbol,
        "name": name or symbol,
        "tf": "1d",
        "tf_label": spec["tf_label"],
        "period_label": spec["period_label"],
        "value": float(drop),
        "data_from": _bt_date(bars[0][0], tz_offset) if bars else "",
        "data_to": _bt_date(bars[-1][0], tz_offset) if bars else "",
        "bar_count": len(bars),
        "entry_note": f"52주 고점 대비 -{drop:g}% 이하 첫 진입",
        "note": "",
        "message": "",
        "nearest": None,
        "nearest_label": "",
        "compare": [],
        **core,
    }
    if core["n_events"] == 0:
        payload["message"] = f"과거 5년간 -{drop:g}% 이하로 빠진 적이 없습니다."
        cand = float(math.floor(drop) - 1)
        while cand >= 1.0:
            if backtest_dd_entries(bars, cand, spec["lookback"], spec["cooldown"], dds=dds):
                payload["nearest_label"] = f"-{cand:g}% 이하"
                payload["nearest"] = _bt_drawdown_payload(symbol, name, bars, tz_offset, cand)
                break
            cand -= 1.0
    elif core["n_complete"] > 0 and core["recommended"] is None:
        payload["message"] = "과거 표본에서는 모든 목표 타점의 기대수익이 음수였어요."
    else:
        payload["message"] = _bt_negative_message(core)
    return payload


# ---------------------------------------------------------------- 디스코드 메시지


def _is_kr_symbol(sym):
    """한국 주식 티커(.KS 코스피 · .KQ 코스닥)면 True."""
    return str(sym or "").strip().upper().endswith((".KS", ".KQ"))


def fmt_price(sym, price):
    """가격 표기: 한국 주식(.KS/.KQ)은 원화 '3,885원', 그 외(미국)는 '$210.50'."""
    if price is None or isinstance(price, bool) or not isinstance(price, (int, float)):
        return ""
    try:
        p = float(price)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(p):
        return ""
    if _is_kr_symbol(sym):
        return f"{int(round(p)):,}원"
    return f"${p:,.2f}"


_KR_NAME_CACHE = {}   # '018880.KS' → '한온시스템' (찾은 한글명만 영구 캐시)
_KR_NAME_MISS_AT = {}  # 한글명을 못 찾은 시각 (10분 뒤에 다시 시도)
KR_NAME_RETRY_SECONDS = 600


def resolve_kr_name(sym):
    """한국 종목(.KS/.KQ) 티커 → 한글 종목명 (예: '018880.KS' → '한온시스템').

    names 맵에 없는 한국 종목을 위해 네이버 금융 자동완성(코드 검색)에서 한글명을 찾고,
    없으면 야후 메타데이터(shortName / longName) 중 한글이 있는 이름을 쓴다.
    못 찾으면 빈 문자열. 한국 종목이 아니어도 빈 문자열.
    """
    s = str(sym or "").strip().upper()
    if not _is_kr_symbol(s):
        return ""
    if s in _KR_NAME_CACHE:
        return _KR_NAME_CACHE[s]
    now = time.time()
    if now - _KR_NAME_MISS_AT.get(s, 0) < KR_NAME_RETRY_SECONDS:
        return ""
    code = s.split(".", 1)[0]
    name = ""
    try:
        cands = _naver_search(code)
        for c in cands:  # 코드가 정확히 같은 후보의 한글명 우선
            if str(c.get("code") or "").upper() != code:
                continue
            c_name = str(c.get("name") or "").strip()
            if c_name and has_hangul(c_name):
                name = c_name
                break
        if not name:  # 차선: 후보 중 한글이 든 이름
            for c in cands:
                c_name = str(c.get("name") or "").strip()
                if c_name and has_hangul(c_name):
                    name = c_name
                    break
    except Exception:  # noqa: BLE001 - 이름 조회 실패가 알림을 막지 않게
        pass
    if not name:
        try:
            meta = fetch_chart(s, "1d", "5d", retries=0).get("meta") or {}
            for key in ("shortName", "longName"):
                v = str(meta.get(key) or "").strip()
                if v and has_hangul(v):
                    name = v
                    break
        except Exception:  # noqa: BLE001
            pass
    name = name[:24]
    if name:
        _KR_NAME_CACHE[s] = name
    else:
        _KR_NAME_MISS_AT[s] = now
    return name


def display_name(row):
    """알림에 찍을 종목명: 한글 종목명(label·name)이 있으면 그대로, 없으면 한글명 조회 → 티커(symbol).

    한국 종목(.KS/.KQ)인데 label·name 이 비어 있거나 티커 그대로면 resolve_kr_name 으로
    한글명(예: 018880.KS → 한온시스템)을 찾아 쓴다. 못 찾으면 기존처럼 티커(symbol).
    """
    if isinstance(row, dict):
        symbol = str(row.get("symbol") or "").strip()
        for key in ("label", "name"):
            v = row.get(key)
            if isinstance(v, str) and v.strip():
                text = v.strip()
                if text.upper() == symbol.upper() or not has_hangul(text):
                    kr = resolve_kr_name(symbol)
                    if kr:
                        return kr
                return text
        kr = resolve_kr_name(symbol)
        if kr:
            return kr
        return symbol
    text = str(row or "").strip()
    kr = resolve_kr_name(text)
    if kr:
        return kr
    return text


def _dd_pct_value(h):
    """고점 대비 하락률 % (정밀값 dd_raw 우선, 없으면 반올림 정수 dd_pct). 없으면 None."""
    for key in ("dd_raw", "dd_pct"):
        v = h.get(key)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)):
            return float(v)
    return None


def _simple_footer():
    """모든 주식 알림 공통 짧은 footer."""
    return {"text": "1분마다 확인"}


def _short_tf(tf_label):
    return (tf_label.replace("분봉", "분")
                    .replace("일봉", "일")
                    .replace("주봉", "주")
                    .replace("월봉", "월"))


def build_alert_payload(hits, today_kst=None, threshold=None):
    """RSI 기준선 이하 감지 알림 메시지 (초심플 · 날짜 없음).

    1종목)  📉 한온시스템 RSI 34 이하
            일봉 RSI 25.50 · 현재 3,885원
    여러 종목)  📉 RSI 34 이하 알림
                • **한온시스템** 일봉 RSI 25.50 · 현재 3,885원
    """
    t = THRESHOLD if threshold is None else float(threshold)

    def _desc(h):
        cur = fmt_price(h.get("symbol"), h.get("price"))
        return f"{h['tf']} RSI {h['rsi']:.2f}" + (f" · 현재 {cur}" if cur else "")

    if len(hits) == 1:
        embed = {
            "title": f"📉 {display_name(hits[0])} RSI {t:g} 이하",
            "description": _desc(hits[0]),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = [f"• **{display_name(h)}** {_desc(h)}" for h in hits]
        embed = {
            "title": f"📉 RSI {t:g} 이하 알림",
            "description": "\n".join(lines),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_dd_alert_payload(hits, today_kst=None, dd_start=10.0, dd_step=5.0):
    """고점(52주 최고) 대비 하락률 계단식 알림 메시지 (초심플 2줄 · 날짜·긴 안내 없음).

    hits 각 항목: symbol, price, peak, dd_raw(음수 %), level(예: 10/15/20)
    1종목)  📉 한온시스템 하락알림
            고점대비 -45.8% · 현재 11,770원 / 최고 21,725원
    여러 종목)  📉 고점대비 하락알림
                • **한온시스템** · -45.8% · 현재 11,770원 / 최고 21,725원
    """
    def _dd_txt(h):
        dd = _dd_pct_value(h)
        return f"{dd:.1f}%" if dd is not None else "-"

    if len(hits) == 1:
        h = hits[0]
        sym = h.get("symbol")
        embed = {
            "title": f"📉 {display_name(h)} 하락알림",
            "description": (
                f"고점대비 {_dd_txt(h)} · 현재 {fmt_price(sym, h.get('price'))} / "
                f"최고 {fmt_price(sym, h.get('peak'))}"
            ),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = []
        for h in hits:
            sym = h.get("symbol")
            lines.append(
                f"• **{display_name(h)}** · {_dd_txt(h)} · 현재 {fmt_price(sym, h.get('price'))} / "
                f"최고 {fmt_price(sym, h.get('peak'))}"
            )
        embed = {
            "title": "📉 고점대비 하락알림",
            "description": "\n".join(lines),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_rsi_touch_payload(hits, today_kst=None, trigger=30.0, recover=35.0):
    """RSI 30 이하 터치 알림 메시지 (초심플 · 날짜 없음).

    hits 각 항목: symbol, tf(라벨 예: 240분봉), tf_code, rsi, price
    1종목)  📉 한온시스템 RSI 30 이하
            240분봉 RSI 29.5 · 현재 3,885원
    여러 종목)  📉 RSI 30 이하 알림
                • **한온시스템** 240분봉 RSI 29.5 · 현재 3,885원
    """
    def _desc(h):
        cur = fmt_price(h.get("symbol"), h.get("price"))
        return f"{h['tf']} RSI {h['rsi']:.1f}" + (f" · 현재 {cur}" if cur else "")

    if len(hits) == 1:
        embed = {
            "title": f"📉 {display_name(hits[0])} RSI {trigger:g} 이하",
            "description": _desc(hits[0]),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = [f"• **{display_name(h)}** {_desc(h)}" for h in hits]
        embed = {
            "title": f"📉 RSI {trigger:g} 이하 알림",
            "description": "\n".join(lines),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_rsi_high_payload(hits, today_kst=None, trigger=RSI_HIGH_TRIGGER, recover=RSI_HIGH_RECOVER):
    """RSI 70 이상 과매수(익절) 알림 메시지 (초심플 · 날짜 없음).

    hits 각 항목: symbol, tf(라벨 예: 240분봉), tf_code, rsi, price
    1종목)  🔥 한온시스템 RSI 70 이상
            240분봉 RSI 72.3 · 현재 3,885원
    여러 종목)  🔥 RSI 70 이상 알림
                • **한온시스템** 240분봉 RSI 72.3 · 현재 3,885원
    """
    def _desc(h):
        cur = fmt_price(h.get("symbol"), h.get("price"))
        return f"{h['tf']} RSI {h['rsi']:.1f}" + (f" · 현재 {cur}" if cur else "")

    if len(hits) == 1:
        embed = {
            "title": f"🔥 {display_name(hits[0])} RSI {trigger:g} 이상",
            "description": _desc(hits[0]),
            "color": 0x2ECC71,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = [f"• **{display_name(h)}** {_desc(h)}" for h in hits]
        embed = {
            "title": f"🔥 RSI {trigger:g} 이상 알림",
            "description": "\n".join(lines),
            "color": 0x2ECC71,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_drop3_payload(hits, today_kst=None, trigger=DROP3_TRIGGER):
    """당일 -3% 이하 하락 알림 메시지 (초심플 · 날짜 없음).

    hits 각 항목: symbol, name, chg_pct(당일 등락률 %, <= -3.0), price, dd_pct(고점대비 %, 없으면 생략)
    1종목)  🔻 한온시스템 -3% 하락알림
            당일 -4.2% · 현재 3,885원 (고점대비 -35%)
    여러 종목)  🔻 당일 -3% 하락알림
                • **한온시스템** -4.2% · 현재 3,885원 (고점대비 -35%)
    """
    pct = abs(float(trigger))

    def _parts(h):
        sym = h["symbol"]
        chg = float(h["chg_pct"])
        cur = fmt_price(sym, h.get("price"))
        dd = h.get("dd_pct")
        dd_txt = ""
        if isinstance(dd, (int, float)) and not isinstance(dd, bool) and math.isfinite(float(dd)):
            dd_txt = f" (고점대비 {dd:.0f}%)"
        return chg, cur, dd_txt

    if len(hits) == 1:
        h = hits[0]
        chg, cur, dd_txt = _parts(h)
        embed = {
            "title": f"🔻 {display_name(h)} -{pct:g}% 하락알림",
            "description": f"당일 {chg:.1f}% · 현재 {cur}{dd_txt}",
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = []
        for h in hits:
            chg, cur, dd_txt = _parts(h)
            lines.append(f"• **{display_name(h)}** {chg:.1f}% · 현재 {cur}{dd_txt}")
        embed = {
            "title": f"🔻 당일 -{pct:g}% 하락알림",
            "description": "\n".join(lines),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_ma_support_payload(hits, today_kst=None):
    """MA60/120/200 지지선 이탈 알림 메시지 (초심플 2줄 · v25).

    hits 각 항목: symbol, name, tf_code, tf(라벨), period(60/120/200), price, ma, diff_pct(음수 %)
    1종목)  📉 한온시스템 일봉 60선 이탈
            현재 3,885원 · 60선 3,962원 (-1.9%)
    여러 종목)  📉 지지선 이탈 알림
                • **한온시스템** 일봉 60선 이탈 · 현재 3,885원 · 60선 3,962원 (-1.9%)
    """
    def _diff_txt(h):
        v = h.get("diff_pct")
        if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)):
            return f"{float(v):+.1f}%"
        return "-"

    if len(hits) == 1:
        h = hits[0]
        sym = h.get("symbol")
        period = h.get("period")
        embed = {
            "title": f"📉 {display_name(h)} {h.get('tf') or ''} {period}선 이탈",
            "description": (
                f"현재 {fmt_price(sym, h.get('price'))} · "
                f"{period}선 {fmt_price(sym, h.get('ma'))} ({_diff_txt(h)})"
            ),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    else:
        lines = []
        for h in hits:
            sym = h.get("symbol")
            period = h.get("period")
            lines.append(
                f"• **{display_name(h)}** {h.get('tf') or ''} {period}선 이탈 · "
                f"현재 {fmt_price(sym, h.get('price'))} · "
                f"{period}선 {fmt_price(sym, h.get('ma'))} ({_diff_txt(h)})"
            )
        embed = {
            "title": "📉 지지선 이탈 알림",
            "description": "\n".join(lines),
            "color": 0xE74C3C,
            "footer": _simple_footer(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def build_test_payload(snapshots, now_kst, threshold=None):
    t = THRESHOLD if threshold is None else float(threshold)
    fields = []
    seen = []
    for s in snapshots:
        if s["symbol"] not in seen:
            seen.append(s["symbol"])
    for sym in seen:
        rows = [s for s in snapshots if s["symbol"] == sym]
        if not rows:
            continue
        parts = []
        for r in rows:
            mark = "**" if r["rsi"] <= t else ""
            parts.append(f"{_short_tf(r['tf'])} {mark}{r['rsi']:.2f}{mark}")
        fields.append({
            "name": f"{display_name(rows[0])} · {fmt_price(rows[0].get('symbol'), rows[0]['price'])}",
            "value": " · ".join(parts),
            "inline": False,
        })
    low = [s for s in snapshots if s["rsi"] <= t]
    embed = {
        "title": "✅ 디스코드 RSI 알림 봇 연결 완료",
        "description": (
            "240분봉 · 일봉 · 주봉 · 월봉 RSI(14)를 "
            f"확인해서 **{t:g} 이하**가 되면 이 채널로 알려드려요.\n"
            "같은 날(한국 날짜) 같은 종목·봉은 1번만 알리고, 날짜가 바뀌면 다시 알려드려요.\n\n"
            f"**{now_kst:%Y-%m-%d %H:%M} KST 현재 RSI**"
        ),
        "fields": fields,
        "color": 0xE74C3C if low else 0x2ECC71,
        "footer": {"text": f"RSI(14) ≤ {t:g} · 디스코드 웹후크 연결 테스트"},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return {
        "allowed_mentions": {"parse": []},
        "embeds": [embed],
    }


def post_discord(webhook_url, payload):
    """디스코드 웹후크로 메시지 1건을 보낸다. 성공하면 HTTP 상태 코드를 돌려준다."""
    parsed = urllib.parse.urlparse(webhook_url)
    if (parsed.scheme != "https" or parsed.hostname not in DISCORD_HOSTS
            or not parsed.path.startswith("/api/webhooks/")):
        raise ValueError("DISCORD_WEBHOOK_URL 형식이 올바르지 않습니다")
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    last_err = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(webhook_url, data=data, method="POST", headers={
                "Content-Type": "application/json",
                "User-Agent": "rsi-discord-alert/1.0",
            })
            with urllib.request.urlopen(req, timeout=20) as resp:
                status = resp.status
                if status not in (200, 204):
                    raise ValueError(f"discord webhook returned HTTP {status}")
                return status
        except urllib.error.HTTPError as err:
            last_err = f"HTTP {err.code}: {err.reason}"
            if err.code in (400, 401, 403, 404):
                break  # 재시도해도 같을 오류
        except (urllib.error.URLError, TimeoutError) as err:
            last_err = err
        if attempt < 2:
            time.sleep(2 * (attempt + 1))
    raise ValueError(f"discord webhook send failed: {last_err}")


# ---------------------------------------------------------------- 상태 저장 / 요약

def load_state(path):
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                return loaded
        except (json.JSONDecodeError, UnicodeDecodeError):
            pass
    return {}


def save_state(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def print_snapshot(snapshots, now_kst, threshold=None):
    t = THRESHOLD if threshold is None else float(threshold)
    print(f"RSI snapshot @ {now_kst:%Y-%m-%d %H:%M} KST (threshold <= {t:g})")
    seen = []
    for s in snapshots:
        if s["symbol"] not in seen:
            seen.append(s["symbol"])
    for sym in seen:
        rows = [s for s in snapshots if s["symbol"] == sym]
        if not rows:
            continue
        vals = "  ".join(f"{_short_tf(r['tf'])}={r['rsi']:.2f}" for r in rows)
        flag = "  <-- LOW" if any(r["rsi"] <= t for r in rows) else ""
        r0 = rows[0]
        chg = f"{r0['chg_pct']:+.2f}%" if r0.get("chg_pct") is not None else "-"
        dd = f"{r0['dd_raw']:.2f}%" if r0.get("dd_raw") is not None else "-"
        print(f"  {sym:<8} {fmt_price(sym, r0['price']):>11}  chg={chg}  dd(vs peak)={dd}  "
              f"dd_int={r0.get('dd_pct')}  {vals}{flag}")


def write_step_summary(snapshots, new_hits, now_kst, threshold=None):
    t = THRESHOLD if threshold is None else float(threshold)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        lines = [
            f"### RSI 스냅샷 · {now_kst:%Y-%m-%d %H:%M} KST",
            "",
            "| 종목 | 현재가 | 240분 | 일 | 주 | 월 |",
            "|---|---:|---:|---:|---:|---:|",
        ]
        seen = []
        for s in snapshots:
            if s["symbol"] not in seen:
                seen.append(s["symbol"])
        for sym in seen:
            rows = {r["tf_code"]: r for r in snapshots if r["symbol"] == sym}
            if not rows:
                continue

            def cell(code):
                r = rows.get(code)
                if not r:
                    return "-"
                v = f"{r['rsi']:.2f}"
                return f"**{v}** 🔴" if r["rsi"] <= t else v
            r0 = rows.get("240m") or next(iter(rows.values()))
            lines.append(
                f"| {display_name(r0)} | {fmt_price(sym, r0['price'])} | {cell('240m')} | "
                f"{cell('1d')} | {cell('1wk')} | {cell('1mo')} |"
            )
        if new_hits:
            lines.append("")
            lines.append("**이번 실행에서 새로 감지된 항목**")
            for h in new_hits:
                lines.append(f"- {display_name(h)} · {h['tf']} — RSI {h['rsi']:.2f} · "
                             f"{fmt_price(h.get('symbol'), h['price'])}")
        else:
            lines.append("")
            lines.append("새로 감지된 항목 없음 — 디스코드 알림 없음")
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    except OSError as err:
        print(f"step summary write skipped: {err}", file=sys.stderr)


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description="RSI 기준선 이하 + 고점 대비 하락 디스코드 알림 봇")
    ap.add_argument("--test", action="store_true",
                    help="현재 종목 RSI 스냅샷으로 연결 테스트 메시지 1건 전송 (상태 변경 없음)")
    ap.add_argument("--dry-run", action="store_true",
                    help="디스코드로 보내거나 상태를 저장하지 않고 현재 스냅샷만 출력")
    ap.add_argument("--state", default=str(DEFAULT_STATE),
                    help="상태 파일 경로 (기본: state/rsi_state.json)")
    args = ap.parse_args()

    state_path = Path(args.state)
    now_kst = datetime.now(KST)
    today_kst = now_kst.strftime("%Y-%m-%d")

    cfg = load_config()
    threshold = float(cfg["threshold"])
    dd_start = float(cfg.get("dd_start") or 0.0)
    dd_step = float(cfg.get("dd_step") or 5.0)
    symbols = list(cfg["symbols"])

    state = load_state(state_path)
    alerted = state.get("alerted_dates") if isinstance(state.get("alerted_dates"), dict) else {}
    # 날짜가 바뀌면 자동 초기화 (한국 날짜 기준)
    alerted = {k: v for k, v in alerted.items() if v == today_kst}
    dd_steps = load_dd_state(state_path)

    snapshots = collect_snapshot(symbols)

    new_hits = []
    for snap in snapshots:
        key = f"{snap['symbol']}:{snap['tf_code']}"
        if snap["rsi"] <= threshold and alerted.get(key) != today_kst:
            alerted[key] = today_kst
            new_hits.append({
                "symbol": snap["symbol"],
                "label": snap["label"],
                "tf": snap["tf"],
                "rsi": snap["rsi"],
                "price": snap["price"],
                "threshold": threshold,
                "date_kst": today_kst,
                "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            })

    # 고점 대비 하락 계단식 (dd_start 부터 dd_step 마다, 종목별 dd_last_step 영구 저장)
    dd_hits = []
    new_dd_steps = dict(dd_steps)
    if dd_start > 0 and dd_step > 0:
        seen_dd = set()
        for snap in snapshots:
            sym = snap["symbol"]
            if sym in seen_dd or snap.get("dd_raw") is None:
                continue
            seen_dd.add(sym)
            drop = -float(snap["dd_raw"])
            if drop < dd_start:
                continue
            level = int(dd_start + int((drop - dd_start) // dd_step) * dd_step)
            if level > int(dd_steps.get(sym, 0)):
                new_dd_steps[sym] = level
                dd_hits.append({
                    "symbol": sym,
                    "price": snap["price"],
                    "peak": snap["peak"],
                    "dd_raw": snap["dd_raw"],
                    "dd_pct": snap["dd_pct"],
                    "level": level,
                    "date_kst": today_kst,
                })

    if args.dry_run:
        print_snapshot(snapshots, now_kst, threshold)
        print(json.dumps({
            "as_of_kst": now_kst.isoformat(timespec="seconds"),
            "threshold": threshold,
            "dd_start": dd_start,
            "dd_step": dd_step,
            "new_hits": new_hits,
            "dd_hits": dd_hits,
            "snapshots": snapshots,
        }, ensure_ascii=False, indent=2))
        return 0

    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if not webhook:
        print("DISCORD_WEBHOOK_URL secret/environment variable is not set.", file=sys.stderr)
        return 2

    if args.test:
        status = post_discord(webhook, build_test_payload(snapshots, now_kst, threshold))
        print_snapshot(snapshots, now_kst, threshold)
        print(f"test message sent to Discord (HTTP {status})")
        write_step_summary(snapshots, [], now_kst, threshold)
        return 0

    if new_hits:
        status = post_discord(webhook, build_alert_payload(new_hits, today_kst, threshold))
        print(f"alert sent: {len(new_hits)} new hit(s) (HTTP {status})")
    if dd_hits:
        status = post_discord(webhook, build_dd_alert_payload(dd_hits, today_kst, dd_start, dd_step))
        print(f"dd alert sent: {len(dd_hits)} hit(s) (HTTP {status})")
    if not new_hits and not dd_hits:
        print(f"no new RSI <= {threshold:g} / drawdown step hits; nothing sent")

    print_snapshot(snapshots, now_kst, threshold)

    new_state = {
        "alerted_dates": {k: v for k, v in alerted.items() if v == today_kst},
        "dd_last_step": {str(k): int(v) for k, v in new_dd_steps.items() if int(v) > 0},
        "last_snapshots": [
            {k: s[k] for k in ("symbol", "label", "tf", "rsi", "price", "chg_pct", "dd_pct")}
            for s in snapshots
        ],
        "last_run_kst": now_kst.isoformat(timespec="seconds"),
        "last_alert_kst": (now_kst.isoformat(timespec="seconds")
                           if (new_hits or dd_hits) else state.get("last_alert_kst")),
    }
    save_state(state_path, new_state)
    write_step_summary(snapshots, new_hits, now_kst, threshold)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError) as err:
        print(f"RSI check failed: {err}", file=sys.stderr)
        sys.exit(2)
