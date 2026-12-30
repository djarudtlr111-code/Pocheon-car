# -*- coding: utf-8 -*-
"""1분 주식 RSI 계산 · 고점 대비 하락 계단식 · RSI 30 이하 터치 · RSI 70 이상 과매수(익절) 디스코드 알림 루프.

· 표에는 RSI 숫자와 색상(기준선 T, T-2, T-4)을 그대로 표시한다.
· 디스코드 알림은 세 종류를 보낸다.
  1) 고점 대비 하락률(-10% 시작, 5% 단위 계단식, dd_last_step 영구 저장)
     - dd_start(기본 10) 미만 하락은 알림 없음.
     - drop = -dd_raw(정밀 %) 로 계산해 level = dd_start + int((drop - dd_start) // dd_step) * dd_step.
     - rsi_state.json 의 종목별 dd_last_step(정수, 영구) 보다 level 이 클 때만 1번 전송 후 저장.
     - 날짜가 바뀌어도 같은 단계는 다시 알리지 않는다.
     - 5% 자동 회복 규칙: 알린 단계(last)보다 drop 이 RECOVER_GAP(5.0%p) 이상 반등하면
       (drop <= last - 5.0) dd_last_step 을 dd_level(drop) 으로 낮춘다. 알림은 보내지 않고
       기록만 낮춰서, 다시 그 단계까지 하락하면 또 알림이 가게 한다.
  2) RSI 30 이하 터치 알림 (RSI_ALERT_TRIGGER=30.0, RSI_ALERT_RECOVER=35.0)
     - 정상 조회된(fresh, stale 아님) 종목의 각 봉(240m·1d·1wk·1mo — v16부터 60m·120m 제외)에 대해
       현재 rsi <= 30.0 이고 rsi_hit_state['SYM:봉'] 이 꺼져(False/없음) 있으면 →
       상태 True 로 기록하고 디스코드 알림 발송(같은 종목·봉은 1회).
     - 29.0 유지처럼 계속 30 이하여도 재알림 없음.
     - rsi >= 35.0 이고 상태가 켜져(True) 있으면 → 상태 False 로 리셋(알림 없음).
       30~35 사이(예: 34.9)에서는 상태를 건드리지 않으므로, 34.9 를 거쳐 다시 29.5 로
       내려와도 재알림하지 않는다. 35 이상 회복 후 다시 30 이하 터치 시 재알림.
     - stale 행은 고점 대비 알림과 동일하게 RSI 알림/리셋 계산에서 제외한다.
     - rsi_hit_state 는 rsi_state.json 에 dd_last_step 과 함께 영구 저장하며,
       종목이 삭제되면 그 종목('SYM:*')의 상태도 정리한다.
  3) RSI 70 이상 과매수(익절) 알림 (RSI_HIGH_TRIGGER=70.0, RSI_HIGH_RECOVER=65.0)
     - 위 2)와 대칭 구조. 정상 조회된(fresh) 종목의 각 봉에서
       현재 rsi >= 70.0 이고 rsi_high_state['SYM:봉'] 이 꺼져 있으면 → True 로 기록하고
       디스코드 알림 발송(같은 종목·봉은 1회).
     - rsi <= 65.0 이고 상태가 켜져 있으면 → False 로 리셋(알림 없음).
       65 < rsi < 70 사이에서는 상태를 건드리지 않는다.
     - stale 행은 제외하며, 종목이 삭제되면 prune_rsi_high_state / clear_symbol_rsi_high_hits 로 정리한다.
     - rsi_high_state 는 rsi_state.json 에 dd_last_step · rsi_hit_state 와 함께 영구 저장한다.
  4) 당일 -3% 이하 하락 알림 (DROP3_TRIGGER=-3.0)
     - 정상 조회된(fresh, stale 아님) 종목 중 chg_pct(당일 등락률) <= -3.0 인 종목을 알림.
     - rsi_state.json 의 drop3_alert_date({'SOXX': 'YYYY-MM-DD'}, KST 오늘 날짜) 에 기록해
       종목당 하루 1회만 발송한다. 날짜가 바뀌면 자동으로 다시 알림, 종목 삭제 시 정리.
     - stale 행과 chg_pct 가 None 인 종목은 제외한다.
  5) MA60/120/200 지지선 이탈 알림 (v25)
     - 각 종목·봉(240m·1d·1wk·1mo)의 MA60·MA120·MA200 중 현재가 아래로 내려간 선(price < ma)을 본다.
     - 상태는 rsi_state.json 의 ma_support_state {"SYM:tf:period": broken True/False} 영구 저장.
     - 키가 없을 때(최초 관측)는 이미 깨진 선이 알림 폭탄을 쏘지 않도록 현재 상태(broken = price < ma)만 저장.
     - broken == False 에서 price < ma 가 되면(이탈) 1회 알림 후 broken = True 저장.
       문구: 📉 {종목이름} {봉라벨} {period}선 이탈 / 현재 {현재가} · {period}선 {MA} ({차이%})
     - broken == True 이면 계속 아래에 있어도 재알림 없음.
     - price >= ma * 1.003 (0.3% 이상 회복)이면 조용히 broken = False 로 리셋 → 다음 이탈 때 재알림.
     - 이탈 알림은 같은 메시지를 2번 연달아(0.4초 간격) 보낸다. 두 번째가 실패해도 예외로 죽지 않고
       broken = True 는 정상 저장한다.
  6) 호출 간격·주말 조회 중지 (v25)
     - 한국시간(Asia/Seoul) 기준 [토요일 10:00, 월요일 08:00) 반열린 구간은 야후 파이낸스 조회를
       아예 실행하지 않고 대기한다(is_weekend_stop).
     - 그 외 시간(월요일 08:00 ~ 토요일 10:00 KST)은 전부 기존대로 1분(60초) 간격으로 조회한다.
     - 기다리는 동안 5초 단위로 깨어 rsi_reload.flag(리모컨 설정 변경)와
       rsi_config.json 변경(mtime·size)을 확인해, 주말 대기 중에도 즉시 1회 갱신 후 다시 월요일 08:00까지 대기한다.
     - 간격 구간 경계(토 10:00 · 월 08:00)를 넘겨 잠들지 않도록 기다림을 경계에서 자른다.
       (월요일 08:00 경계에 맞춰 깨어나 바로 재개)
"""
import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import check

BASE_DIR = Path(__file__).resolve().parent
WEBHOOK_FILE = BASE_DIR / "rsi_webhook.txt"
LATEST_FILE = BASE_DIR / "rsi_latest.json"
STATE_FILE = BASE_DIR / "rsi_state.json"
RELOAD_FILE = BASE_DIR / "rsi_reload.flag"
CIRCUIT_BREAKER_FILE = BASE_DIR / "circuit_breaker.json"   # v45: 차단기 상태 (전부 실패할 때도 갱신)
# v25: 월 08:00 ~ 토 10:00 KST 60초 · 토 10:00 ~ 월 08:00 KST 조회 완전 중지
POLL_ACTIVE_SEC = 60
WEEKEND_STOP_START_SEC = 10 * 3600      # 토요일 10:00 KST 부터 조회 중지
WEEKEND_STOP_END_SEC = 8 * 3600         # 월요일 08:00 KST 까지 조회 중지
CYCLE_SECONDS = POLL_ACTIVE_SEC  # 호환용 (기본 간격)
RELOAD_POLL_SECONDS = 5.0  # 기다리는 중 config 변경·종료 신호를 확인하는 주기(초)
RECOVER_GAP = 5.0  # 알린 단계보다 이만큼(%p) 이상 반등하면 단계를 낮춰 다시 알림받게 한다
RSI_ALERT_TRIGGER = 30.0  # 이 값 이하로 처음 터치하면 RSI 터치 알림 1회
RSI_ALERT_RECOVER = 35.0  # 이 값 이상으로 회복하면 알림 상태를 꺼서 다음 터치에 재알림
RSI_HIGH_TRIGGER = 70.0  # 이 값 이상으로 처음 올라가면 과매수(익절) 알림 1회
RSI_HIGH_RECOVER = 65.0  # 이 값 이하로 회복하면 알림 상태를 꺼서 다음 돌파에 재알림
TF_ORDER = ("240m", "1d", "1wk", "1mo")
TF_LABELS = {
    "240m": "240분봉",
    "1d": "일봉",
    "1wk": "주봉",
    "1mo": "월봉",
}


def _write_latest(payload: dict) -> None:
    tmp = LATEST_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, LATEST_FILE)


def _write_circuit_breaker_file() -> None:
    """v45: 연속 오류 차단기 상태를 작은 파일(circuit_breaker.json)에도 남긴다.

    조회가 전부 실패해 rsi_latest.json 을 못 쓸 때도 /status 에서 열림 상태를 볼 수 있게.
    """
    try:
        fn = getattr(check, "yahoo_circuit_status", None)
        if not callable(fn):
            return
        data = fn()
        data["updated_at"] = datetime.now(check.KST).strftime("%m/%d %H:%M:%S")
        tmp = CIRCUIT_BREAKER_FILE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, CIRCUIT_BREAKER_FILE)
    except Exception:  # noqa: BLE001 — 진단 파일이 루프를 막지 않게
        pass


def dd_level(drop: float, dd_start: float, dd_step: float) -> int:
    """도달한 고점 대비 하락 단계(정수 %). dd_start 미만이면 0."""
    if drop < dd_start or dd_start <= 0 or dd_step <= 0:
        return 0
    return int(dd_start + int((drop - dd_start) // dd_step) * dd_step)


def update_dd_steps(steps: dict, by_sym: dict, dd_start: float, dd_step: float):
    """종목별 dd_last_step 을 갱신하고 새로 알릴 hits 목록과 변경 여부를 돌려준다.

    · level > last  → 새 단계 알림 대상. steps[sym] = level
    · last > 0 이고 drop <= last - RECOVER_GAP(5.0) → 회복. steps[sym] = dd_level(drop)
      (알림은 보내지 않고 기록만 낮춘다. 다시 그 단계까지 하락하면 level > last 가 되어 재알림)
    반환: (hits, changed)
    """
    hits = []
    changed = False
    if dd_start <= 0 or dd_step <= 0:
        return hits, changed
    for row in by_sym.values():
        dd_raw = row.get("dd_raw")
        if dd_raw is None:
            continue
        sym = row["symbol"]
        drop = -float(dd_raw)  # 예: -12.4% → drop = 12.4
        level = dd_level(drop, dd_start, dd_step)
        last = int(steps.get(sym, 0) or 0)
        if level > last:
            hits.append({
                "symbol": sym,
                "name": row.get("name") or sym,
                "price": row["price"],
                "peak": row["peak"],
                "dd_raw": dd_raw,
                "dd_pct": row["dd_pct"],
                "level": level,
            })
            steps[sym] = level
            changed = True
        elif last > 0 and drop <= last - RECOVER_GAP:
            new_level = dd_level(drop, dd_start, dd_step)
            if new_level != last:
                steps[sym] = new_level
                changed = True
    return hits, changed


def _stale_state_key(key, sym_set) -> bool:
    """종목이 설정에 없거나 봉이 TF_ORDER(240m·1d·1wk·1mo)에 없으면 True (정리 대상)."""
    parts = str(key).split(":", 1)
    if len(parts) != 2:
        return True
    sym, tf_code = parts
    return sym not in sym_set or tf_code not in TF_ORDER


def prune_rsi_hit_state(hit_state: dict, symbols) -> bool:
    """설정 종목 목록에 없거나 60m·120m 등 제외된 봉인 rsi_hit_state 기록을 지운다."""
    sym_set = set(symbols)
    removed = False
    for key in list(hit_state.keys()):
        if _stale_state_key(key, sym_set):
            hit_state.pop(key, None)
            removed = True
    return removed


def prune_rsi_high_state(high_state: dict, symbols) -> bool:
    """설정 종목 목록에 없거나 60m·120m 등 제외된 봉인 rsi_high_state 기록을 지운다."""
    sym_set = set(symbols)
    removed = False
    for key in list(high_state.keys()):
        if _stale_state_key(key, sym_set):
            high_state.pop(key, None)
            removed = True
    return removed


def _stale_ma_support_key(key, sym_set) -> bool:
    """키 형식이 '{종목}:{봉}:{기간(60/120/200)}' 이 아니거나 종목·봉이 설정에 없으면 True."""
    parts = str(key).split(":")
    if len(parts) != 3:
        return True
    sym, tf_code, period = parts
    return sym not in sym_set or tf_code not in TF_ORDER or period not in ("60", "120", "200")


def prune_ma_support_state(ma_state: dict, symbols) -> bool:
    """설정 종목 목록에 없거나 봉·기간이 맞지 않는 ma_support_state 기록을 지운다."""
    sym_set = set(symbols)
    removed = False
    for key in list(ma_state.keys()):
        if _stale_ma_support_key(key, sym_set):
            ma_state.pop(key, None)
            removed = True
    return removed


def update_rsi_hits(hit_state: dict, by_sym: dict,
                    trigger: float = RSI_ALERT_TRIGGER,
                    recover: float = RSI_ALERT_RECOVER):
    """fresh 종목들의 봉별 RSI 로 30 이하 첫 터치 알림과 35 이상 회복 리셋을 계산한다.

    · hit_state: {'SYM:tf': True/False} (영구 저장되는 알림 활성 상태)
    · rsi <= trigger 이고 꺼져(False/없음) 있으면 → True 로 켜고 hits 에 추가(알림 대상)
    · rsi >= recover 이고 켜져(True) 있으면 → False 로 리셋(알림 없음)
    · trigger < rsi < recover (예: 34.9) 에서는 상태를 그대로 둔다
    · stale 행은 건너뛴다
    반환: (hits, changed)
    """
    hits = []
    changed = False
    for row in by_sym.values():
        if row.get("stale"):
            continue
        sym = row["symbol"]
        tfs = row.get("tfs") or {}
        diffs = row.get("tfs_diff") if isinstance(row.get("tfs_diff"), dict) else {}
        for tf_code in TF_ORDER:
            if tf_code not in tfs:
                continue
            try:
                rsi = float(tfs[tf_code])
            except (TypeError, ValueError):
                continue
            key = f"{sym}:{tf_code}"
            active = bool(hit_state.get(key, False))
            if rsi <= trigger:
                if not active:
                    hit_state[key] = True
                    changed = True
                    diff = diffs.get(tf_code)
                    hits.append({
                        "symbol": sym,
                        "name": row.get("name") or sym,
                        "tf_code": tf_code,
                        "tf": TF_LABELS.get(tf_code, tf_code),
                        "rsi": round(rsi, 2),
                        "price": row.get("price"),
                        "rsi_diff": diff if isinstance(diff, (int, float)) and not isinstance(diff, bool) else None,
                    })
            elif rsi >= recover:
                if active:
                    hit_state[key] = False
                    changed = True
    return hits, changed


def update_rsi_high_hits(high_state: dict, by_sym: dict,
                         trigger: float = RSI_HIGH_TRIGGER,
                         recover: float = RSI_HIGH_RECOVER):
    """fresh 종목들의 봉별 RSI 로 70 이상 첫 돌파(익절) 알림과 65 이하 회복 리셋을 계산한다.

    · high_state: {'SYM:tf': True/False} (영구 저장되는 알림 활성 상태)
    · rsi >= trigger 이고 꺼져(False/없음) 있으면 → True 로 켜고 hits 에 추가(알림 대상)
    · rsi <= recover 이고 켜져(True) 있으면 → False 로 리셋(알림 없음)
    · recover < rsi < trigger (예: 67.5) 에서는 상태를 그대로 둔다
    · stale 행은 건너뛴다
    반환: (hits, changed)
    """
    hits = []
    changed = False
    for row in by_sym.values():
        if row.get("stale"):
            continue
        sym = row["symbol"]
        tfs = row.get("tfs") or {}
        diffs = row.get("tfs_diff") if isinstance(row.get("tfs_diff"), dict) else {}
        for tf_code in TF_ORDER:
            if tf_code not in tfs:
                continue
            try:
                rsi = float(tfs[tf_code])
            except (TypeError, ValueError):
                continue
            key = f"{sym}:{tf_code}"
            active = bool(high_state.get(key, False))
            if rsi >= trigger:
                if not active:
                    high_state[key] = True
                    changed = True
                    diff = diffs.get(tf_code)
                    hits.append({
                        "symbol": sym,
                        "name": row.get("name") or sym,
                        "tf_code": tf_code,
                        "tf": TF_LABELS.get(tf_code, tf_code),
                        "rsi": round(rsi, 2),
                        "price": row.get("price"),
                        "rsi_diff": diff if isinstance(diff, (int, float)) and not isinstance(diff, bool) else None,
                    })
            elif rsi <= recover:
                if active:
                    high_state[key] = False
                    changed = True
    return hits, changed


def run_once() -> None:
    """매 주기: rsi_config.json(기준선·종목·고점대비)을 읽어 계산하고 알림을 보낸다."""
    t_run0 = time.monotonic()
    now_kst = datetime.now(check.KST)
    cfg = check.load_config()
    threshold = float(cfg["threshold"])
    symbols = list(cfg["symbols"])
    dd_start = float(cfg.get("dd_start") or 0.0)
    dd_step = float(cfg.get("dd_step") or 5.0)
    names = cfg.get("names") if isinstance(cfg.get("names"), dict) else {}

    snaps = check.collect_snapshot(symbols)
    t_collect = time.monotonic() - t_run0

    by_sym: dict[str, dict] = {}
    for s in snaps:
        sym = s["symbol"]
        if sym not in by_sym:
            by_sym[sym] = {
                "symbol": sym,
                "name": names.get(sym) or sym,
                "price": s["price"],
                "chg_pct": s.get("chg_pct"),
                "dd_pct": s.get("dd_pct"),
                "dd_raw": s.get("dd_raw"),
                "peak": s.get("peak"),
                "tfs": {},
                "tfs_diff": {},
                "support_period": {},
                "support_pct": {},
                "support_ma": {},
                "mas": {},
            }
        by_sym[sym]["tfs"][s["tf_code"]] = round(s["rsi"], 2)
        if s.get("rsi_diff") is not None:
            by_sym[sym]["tfs_diff"][s["tf_code"]] = int(s["rsi_diff"])
        # v25: 봉별 가장 가까운 아래 지지선 + MA60/120/200 전체
        by_sym[sym]["support_period"][s["tf_code"]] = s.get("support_period")
        by_sym[sym]["support_pct"][s["tf_code"]] = s.get("support_pct")
        by_sym[sym]["support_ma"][s["tf_code"]] = s.get("support_ma")
        by_sym[sym]["mas"][s["tf_code"]] = s.get("mas") or {}

    # 직전 rsi_latest.json 의 정상 데이터 (야후 일시 조회 실패 종목 유지용)
    prev_rows: dict[str, dict] = {}
    try:
        if LATEST_FILE.exists():
            prev_data = json.loads(LATEST_FILE.read_text(encoding="utf-8"))
            for r in (prev_data.get("rows") or []):
                if isinstance(r, dict) and r.get("symbol") and r.get("tfs"):
                    prev_rows[r["symbol"]] = r
    except (OSError, ValueError, json.JSONDecodeError):
        prev_rows = {}

    # 이번 주기에 실제로 새로 받은 종목 (tfs 가 있는 행)
    fresh: dict[str, dict] = {sym: row for sym, row in by_sym.items() if row.get("tfs")}

    # 조회가 전부 실패해 tfs 가 빈 종목은 직전 정상 데이터(price·chg_pct·dd_pct·dd_raw·peak·tfs·tfs_diff)로
    # 덮어쓰지 않고 유지한다(60m·120m 값은 위에서 걸러낸다). 신규 추가 직후 한 번도 성공 못한 종목만 그대로 '-' 로 둔다.
    for sym in symbols:
        row = by_sym.get(sym)
        if row is not None and row.get("tfs"):
            continue
        old = prev_rows.get(sym)
        if not old:
            continue
        kept = dict(old)
        kept["symbol"] = sym
        kept["name"] = names.get(sym) or kept.get("name") or sym
        # v15 이전 rsi_latest 에 남아 있는 60m·120m 값은 버리고 현재 봉(240m·1d·1wk·1mo)만 유지한다
        old_tfs = kept.get("tfs") if isinstance(kept.get("tfs"), dict) else {}
        kept["tfs"] = {tf: old_tfs[tf] for tf in TF_ORDER if tf in old_tfs}
        # 직전 정상값의 tfs_diff 를 함께 유지한다 (예전 버전 rsi_latest 에 없던 종목은 빈 맵)
        old_diffs = kept.get("tfs_diff") if isinstance(kept.get("tfs_diff"), dict) else {}
        kept["tfs_diff"] = {tf: old_diffs[tf] for tf in TF_ORDER if tf in old_diffs}
        # v25: 지지선 정보도 직전 정상값에서 유지한다
        for skey in ("support_period", "support_pct", "support_ma", "mas"):
            old_map = kept.get(skey) if isinstance(kept.get(skey), dict) else {}
            kept[skey] = {tf: old_map[tf] for tf in TF_ORDER if tf in old_map}
        if not kept["tfs"]:
            # 유지할 4개 봉 값이 하나도 없으면 직전 값 유지 대상에서 뺀다
            continue
        kept["stale"] = True
        by_sym[sym] = kept

    payload = {
        "updated_at": now_kst.strftime("%m/%d %H:%M:%S"),
        "threshold": threshold,
        "dd_start": dd_start,
        "dd_step": dd_step,
        "names": names,
        # v29: 이번 사이클 차트 조회 집계 — v30: full/delta/errors + seconds·http_requests·connects
        "fetch_stats": dict(getattr(check, "LAST_FETCH_STATS", {}) or {}),
        # v45: 연속 오류 차단기 상태 (열림/연속 실패 수/재시도까지 남은 초/사유)
        "circuit_breaker": (check.yahoo_circuit_status()
                            if hasattr(check, "yahoo_circuit_status") else {}),
        # v31: 타이밍 진단 (조회·기록 전 소요, 직전 대기 실제/목표 초, run_once 전체 소요)
        "timing": {
            "collect_sec": round(t_collect, 1),
            "pre_write_sec": round(time.monotonic() - t_run0, 1),
            "wait_prev_sec": _LOOP_TIMING.get("last_wait_sec"),
            "wait_prev_target": _LOOP_TIMING.get("last_wait_target"),
            "wait_prev_woke": _LOOP_TIMING.get("last_wait_woke"),
        },
        "stale_symbols": [sym for sym, row in by_sym.items() if row.get("stale")],
        "rows": list(by_sym.values()),
    }
    _write_latest(payload)
    _write_circuit_breaker_file()
    try:
        _run_once_after_write(payload, now_kst, symbols, threshold, dd_start, dd_step, fresh)
    finally:
        try:
            payload["timing"]["run_sec"] = round(time.monotonic() - t_run0, 1)
            _write_latest(payload)
        except OSError:
            pass


def _run_once_after_write(payload, now_kst, symbols, threshold, dd_start, dd_step, fresh) -> None:
    """run_once 의 나머지(알림 계산·전송·상태 저장). v31에서 타이밍 기록을 위해 분리."""
    # v37: 캐시 오염 시절 잘못 기록된 ma_support_state 를 최초 1회 비우고 현재 정상 MA 기준으로 다시 판정한다.
    if check.ensure_ma_support_schema(STATE_FILE):
        print(f"[{payload['updated_at']}] ma_support_state 1회 초기화 "
              f"(ma_support_schema={check.MA_SUPPORT_SCHEMA_VERSION}) → 현재 MA 기준 재판정")

    webhook_url = ""
    if WEBHOOK_FILE.exists():
        webhook_url = WEBHOOK_FILE.read_text(encoding="utf-8", errors="replace").strip()

    if not webhook_url:
        print(f"[{payload['updated_at']}] 수치 갱신 완료 (웹훅 미설정)")
        return

    # 고점 대비 하락 계단식 알림 + 5% 자동 회복 (종목별 dd_last_step 영구 저장)
    # 조회 실패로 직전 값을 유지한 stale 종목은 알림 계산에서 제외한다 (새로 받은 종목만)
    steps = check.load_dd_state(STATE_FILE)
    dd_hits, steps_changed = update_dd_steps(steps, fresh, dd_start, dd_step)

    # RSI 30 이하 터치 알림 (봉별 첫 터치 1회, 35 이상 회복 시 리셋)
    hit_state = check.load_rsi_hit_state(STATE_FILE)
    pruned = prune_rsi_hit_state(hit_state, symbols)
    rsi_hits, hits_changed = update_rsi_hits(hit_state, fresh, RSI_ALERT_TRIGGER, RSI_ALERT_RECOVER)

    # RSI 70 이상 과매수(익절) 알림 (봉별 첫 돌파 1회, 65 이하 회복 시 리셋)
    high_state = check.load_rsi_high_state(STATE_FILE)
    pruned_high = prune_rsi_high_state(high_state, symbols)
    rsi_high_hits, high_changed = update_rsi_high_hits(high_state, fresh, RSI_HIGH_TRIGGER, RSI_HIGH_RECOVER)

    # v25: MA60/120/200 지지선 이탈 알림 (최초 관측은 조용히 저장, 이탈 1회, 0.3% 회복 시 해제)
    ma_state = check.load_ma_support_state(STATE_FILE)
    pruned_ma = prune_ma_support_state(ma_state, symbols)
    ma_hits, ma_changed = check.update_ma_support_alerts(ma_state, fresh, check.MA_SUPPORT_RECOVER_RATIO)

    # 당일 -3% 이하 하락 알림 (종목별 하루 1회, KST 날짜 기준 · 날짜가 바뀌면 자동 초기화)
    drop3_state = check.load_drop3_alert_date(STATE_FILE)
    pruned_drop3 = check.prune_drop3_alert(drop3_state, symbols)
    drop3_hits, drop3_changed = check.update_drop3_alerts(drop3_state, fresh, now_kst, check.DROP3_TRIGGER)

    now_iso = now_kst.isoformat(timespec="seconds")
    alerts_sent = 0
    if dd_hits:
        dd_hits.sort(key=lambda h: h["level"], reverse=True)
        msg = check.build_dd_alert_payload(dd_hits, now_kst.strftime("%Y-%m-%d"), dd_start, dd_step)
        check.post_discord(webhook_url, msg)
        alerts_sent += 1
        print(f"[{payload['updated_at']}] 고점 대비 하락 알림 {len(dd_hits)}건 전송!")
    if rsi_hits:
        msg = check.build_rsi_touch_payload(
            rsi_hits, now_kst.strftime("%Y-%m-%d"), RSI_ALERT_TRIGGER, RSI_ALERT_RECOVER)
        check.post_discord(webhook_url, msg)
        alerts_sent += 1
        print(f"[{payload['updated_at']}] RSI {RSI_ALERT_TRIGGER:g} 이하 터치 알림 {len(rsi_hits)}건 전송!")
    if rsi_high_hits:
        msg = check.build_rsi_high_payload(
            rsi_high_hits, now_kst.strftime("%Y-%m-%d"), RSI_HIGH_TRIGGER, RSI_HIGH_RECOVER)
        check.post_discord(webhook_url, msg)
        alerts_sent += 1
        print(f"[{payload['updated_at']}] RSI {RSI_HIGH_TRIGGER:g} 이상 과매수(익절) 알림 {len(rsi_high_hits)}건 전송!")
    if drop3_hits:
        msg = check.build_drop3_payload(drop3_hits, now_kst.strftime("%Y-%m-%d"), check.DROP3_TRIGGER)
        check.post_discord(webhook_url, msg)
        alerts_sent += 1
        print(f"[{payload['updated_at']}] 당일 -3% 하락 알림 {len(drop3_hits)}건 전송!")
    if ma_hits:
        # v25 스티어링: 지지선 이탈 알림은 같은 메시지를 2번 연달아(0.4초 간격) 보낸다.
        # 1회차 성공 후 2회차가 실패해도 예외로 죽지 않고 broken = True 는 정상 저장한다.
        msg = check.build_ma_support_payload(ma_hits, now_kst.strftime("%Y-%m-%d"))
        repeat = max(1, int(getattr(check, "MA_SUPPORT_ALERT_REPEAT", 2) or 1))
        gap = float(getattr(check, "MA_SUPPORT_ALERT_GAP_SEC", 0.4) or 0.0)
        ma_sent = 0
        for i in range(repeat):
            if i:
                time.sleep(gap)
            try:
                check.post_discord(webhook_url, msg)
                ma_sent += 1
            except Exception as exc:  # noqa: BLE001 - 2회차 실패가 루프를 죽이지 않게
                print(f"[{payload['updated_at']}] 지지선 이탈 알림 {i + 1}/{repeat}회차 전송 실패: {exc}")
        if ma_sent:
            alerts_sent += 1
        print(f"[{payload['updated_at']}] 지지선 이탈 알림 {len(ma_hits)}건 × {ma_sent}/{repeat}회 전송!")

    state_changed = (steps_changed or hits_changed or pruned
                     or high_changed or pruned_high
                     or drop3_changed or pruned_drop3
                     or ma_changed or pruned_ma)
    if alerts_sent or state_changed:
        extra = {
            "last_run_kst": now_iso,
            "rsi_hit_state": {str(k): bool(v) for k, v in hit_state.items()},
            "rsi_high_state": {str(k): bool(v) for k, v in high_state.items()},
            "drop3_alert_date": {str(k): str(v) for k, v in drop3_state.items()},
            "ma_support_state": {str(k): bool(v) for k, v in ma_state.items()},
        }
        if alerts_sent:
            extra["last_alert_kst"] = now_iso
        check.save_dd_state(steps, STATE_FILE, extra=extra)
        if not alerts_sent:
            print(f"[{payload['updated_at']}] 수치 갱신 완료 (회복·리셋 반영 · 알림 없음)")
    else:
        print(f"[{payload['updated_at']}] 수치 갱신 완료 (새 알림 없음)")


def _as_kst(dt: datetime | None = None) -> datetime:
    """datetime 을 한국시간 aware 로 맞춘다. naive 값은 KST 라고 본다."""
    if dt is None:
        return datetime.now(check.KST)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=check.KST)
    return dt.astimezone(check.KST)


def is_weekend_stop(now_kst: datetime | None = None) -> bool:
    """한국시간 기준 [토요일 10:00, 월요일 08:00) 이면 True — 야후 조회 자체를 하지 않고 대기한다 (v25).

    경계는 [시작, 끝) 반열린 구간: 토요일 10:00:00 부터 중지, 월요일 08:00:00 부터 재개.
    naive 값은 KST, aware 값은 KST 로 바꿔서 본다.
    """
    now = _as_kst(now_kst)
    wd = now.weekday()  # 월=0 ... 일=6
    t = now.hour * 3600 + now.minute * 60 + now.second + now.microsecond / 1_000_000
    if wd == 5 and t >= WEEKEND_STOP_START_SEC:  # 토요일 10:00 이후
        return True
    if wd == 6:  # 일요일 종일
        return True
    if wd == 0 and t < WEEKEND_STOP_END_SEC:  # 월요일 08:00 전
        return True
    return False


def get_poll_interval_sec(now_kst: datetime) -> int | None:
    """한국시간 기준 1분 RSI 조회 간격(초) — v25.

    · 60초 : 월요일 08:00 KST ~ 토요일 10:00 KST (평일·휴일 새벽 포함 전부 1분마다)
    · None : 토요일 10:00 ~ 월요일 08:00 KST — 조회하지 않고 대기(중지)
    """
    return None if is_weekend_stop(now_kst) else POLL_ACTIVE_SEC


def _next_boundary(now: datetime, target_wd: int, target_sec: int) -> datetime:
    """now 이후(now 포함 안 함) 가장 먼저 오는 target_wd 요일 target_sec(자정부터 초) 시각."""
    now = _as_kst(now)
    base = now.replace(hour=target_sec // 3600, minute=(target_sec % 3600) // 60,
                       second=target_sec % 60, microsecond=0)
    days = (target_wd - now.weekday()) % 7
    cand = base + timedelta(days=days)
    if cand <= now:
        cand += timedelta(days=7)
    return cand


def next_weekend_stop_at(now_kst: datetime) -> datetime:
    """다음 주말 중지 시작 경계(토요일 10:00 KST)."""
    return _next_boundary(_as_kst(now_kst), 5, WEEKEND_STOP_START_SEC)


def next_resume_at(now_kst: datetime) -> datetime:
    """다음 재개 경계(월요일 08:00 KST)."""
    return _next_boundary(_as_kst(now_kst), 0, WEEKEND_STOP_END_SEC)


def _loop_wait_seconds(now_kst: datetime | None = None) -> float:
    """이번에 기다릴 시간(초).

    · 주말 중지 구간이면 → 월요일 08:00 경계까지 (경계에서 바로 재개)
    · 조회 구간이면 → 60초, 단 토요일 10:00 중지 경계가 먼저 오면 그 경계까지
    """
    now = _as_kst(now_kst)
    if is_weekend_stop(now):
        return max(0.0, (next_resume_at(now) - now).total_seconds())
    return max(0.0, min(float(POLL_ACTIVE_SEC), (next_weekend_stop_at(now) - now).total_seconds()))


def _config_stamp():
    """rsi_config.json 변경 감지용 (mtime_ns, size). 파일이 없으면 None."""
    try:
        st = check.CONFIG_FILE.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


_UNSET = object()
# v31: 직전 대기/사이클 소요 시간 진단용 — rsi_latest.timing 으로 노출
_LOOP_TIMING = {"last_wait_sec": None, "last_wait_target": None, "last_wait_woke": None}


def _wait_next_cycle(max_seconds: float | None = None, config_stamp=_UNSET,
                     chunk_seconds: float = RELOAD_POLL_SECONDS) -> bool:
    """다음 호출까지 기다린다 (v25: 아무리 길어도 chunk_seconds 단위로 깨운다).

    · rsi_reload.flag 가 생기면(리모컨 종목 추가/삭제·기준 변경) 즉시 깨워 True
    · config_stamp 와 rsi_config.json 이 달라져도 즉시 깨워 True
    · 목표 시각(max_seconds)이 되면 False
    종료 신호(SIGTERM)는 bot_panel 이 프로세스 그룹에 보내면 sleep 중에도 바로 끝난다.
    """
    if max_seconds is None:
        max_seconds = _loop_wait_seconds()
    # v32: 대기 마감을 벽시계(time.time)로 잡는다. 안드로이드가 화면 꺼짐·Doze 로 잠깐 잠드는 동안
    #      시간.monotonic() 은 멈춰 있어서, 60초를 재도 실제 벽시계로는 ~155초가 걸렸다(v31 실측).
    #      벽시계 마감이면 자다 깬 시점에 “이미 60초 지남”을 바로 알아 다음 사이클로 넘어간다.
    deadline = time.time() + max(0.0, float(max_seconds))
    while True:
        if RELOAD_FILE.exists():
            try:
                RELOAD_FILE.unlink()
            except OSError:
                pass
            return True
        if config_stamp is not _UNSET and _config_stamp() != config_stamp:
            return True
        remaining = deadline - time.time()
        if remaining <= 0:
            return False
        time.sleep(min(max(0.01, float(chunk_seconds)), remaining))


def main() -> None:
    """v25 메인 루프.

    · 주말 중지 구간([토 10:00, 월 08:00) KST)이면 run_once() 를 아예 부르지 않고
      월 08:00 경계(또는 설정 변경)까지 대기한다.
    · 대기 중 rsi_reload.flag·rsi_config.json 이 바뀌면 그때만 1회 갱신 후 다시 월 08:00까지 대기.
    · 그 외 구간은 60초 간격으로 조회하고, 토 10:00 경계가 먼저 오면 그 경계에서 멈춘다.
    """
    # v45: PID 락(rsi_loop.lock) — 이미 다른 1분 RSI 가 돌고 있으면 깔끔히 종료(exit 0)
    lock_ok, _lock_fp = check.acquire_pid_lock("rsi_loop", BASE_DIR)
    if not lock_ok:
        print("[RSI 잠금] 1분 RSI 가 이미 다른 곳에서 실행 중 — 중복 실행을 종료합니다 (exit 0)")
        return
    print("[RSI] v25 감시 시작! (월 08:00~토 10:00 KST 60초마다 · 토 10:00~월 08:00 KST 조회 중지)")
    while True:
        cfg_stamp = _config_stamp()
        if not is_weekend_stop():
            try:
                run_once()
            except Exception as exc:
                print(f"[RSI 오류] {exc}")
                _write_circuit_breaker_file()
        try:
            wait_sec = _loop_wait_seconds()
        except Exception as exc:
            print(f"[RSI 간격 계산 오류] {exc}")
            wait_sec = float(CYCLE_SECONDS)
        t_wait0 = time.time()
        woke = _wait_next_cycle(wait_sec, config_stamp=cfg_stamp)
        _LOOP_TIMING["last_wait_sec"] = round(time.time() - t_wait0, 1)
        _LOOP_TIMING["last_wait_target"] = round(float(wait_sec), 1)
        _LOOP_TIMING["last_wait_woke"] = bool(woke)
        if woke:
            if is_weekend_stop():
                # 주말 대기 중 설정 변경 → 딱 1회만 갱신하고 다시 월 08:00까지 대기
                cfg_stamp = _config_stamp()
                print("[RSI] 주말 중지 중 설정 변경 감지 → 1회 갱신 후 다시 대기")
                try:
                    run_once()
                except Exception as exc:
                    print(f"[RSI 오류] {exc}")
                    _write_circuit_breaker_file()
            else:
                print("[RSI] 설정 변경 감지 → 즉시 다시 갱신")


if __name__ == "__main__":
    main()
