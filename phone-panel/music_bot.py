# -*- coding: utf-8 -*-
"""
선심 음악봇 - 디스코드 전용 음악 재생 봇 (노래하는 하리보 스타일)

- 접두사: !!
- 주요 명령어: !!재생, !!스킵, !!정지, !!일시정지, !!다시재생, !!대기열, !!반복, !!볼륨, !!도움말
- 유튜브 검색 / 유튜브 링크 재생 (yt-dlp)
- FFmpeg 는 imageio-ffmpeg 를 우선 사용하고, 없으면 시스템 ffmpeg 를 사용
- token.txt 에 봇 토큰이 없으면 콘솔에서 입력받아 token.txt 에 저장
- 음성 채널에 봇 혼자 남거나 5분 이상 재생이 없으면 자동 퇴장

실행: 선심_음악봇_실행.bat 더블클릭  (또는 python music_bot.py)
점검: python music_bot.py --check
"""

from __future__ import annotations

import asyncio
import html
import importlib
import inspect
import json
import logging
import os
import random
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

# --------------------------------------------------------------------------
# 0. 콘솔 설정 (Windows 한글/UTF-8 깨짐 방지)
# --------------------------------------------------------------------------


def _setup_console() -> None:
    if os.name == "nt":
        for name in ("stdout", "stderr"):
            stream = getattr(sys, name, None)
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
            except Exception:
                pass


_setup_console()

# --------------------------------------------------------------------------
# 1. 라이브러리 로드 (없으면 안내 후 종료)
# --------------------------------------------------------------------------

try:
    import discord
except ImportError:  # pragma: no cover - bat 이 설치를 도와줌
    print("[오류] discord.py 가 설치되어 있지 않아요.")
    print("       '선심_음악봇_실행.bat' 파일을 더블클릭해서 실행해 주세요.")
    sys.exit(1)

try:
    import aiohttp
except ImportError:  # pragma: no cover - discord.py 를 설치하면 함께 들어옴
    print("[오류] aiohttp 가 설치되어 있지 않아요.")
    print("       '선심_음악봇_실행.bat' 파일을 더블클릭해서 실행해 주세요.")
    sys.exit(1)

try:
    import yt_dlp
except ImportError:  # pragma: no cover
    print("[오류] yt-dlp 가 설치되어 있지 않아요.")
    print("       '선심_음악봇_실행.bat' 파일을 더블클릭해서 실행해 주세요.")
    sys.exit(1)


# --------------------------------------------------------------------------
# 1-1. davey 0.2 호환 브릿지 (discord.py 2.7.1 무음 문제 보완)
# --------------------------------------------------------------------------
# discord.py 2.7.1 은 davey 0.1.x 시절에 만든 코드라서, davey 0.2 이상에서는
# MLS 키 전환을 해 주는 prepare_transition / execute_transition 을 불러 주지 않아요.
# 그러면 멤버가 바뀌거나 다시 들어온 뒤 새 키로 바꾸지 못해 소리가 안 들려요.
# 그래서 davey 가 0.2 이상이고 discord.py 가 아직 그 두 함수를 직접 부르지 않을 때만
# discord.py 음성 연결 메서드 3곳을 감싸서 대신 불러 주도록 해요.
# (나중에 discord.py 가 스스로 부르게 바뀌면 아무것도 하지 않아요.)

_DAVE_BRIDGE_APPLIED = False
_DAVE_BRIDGE_MARK = "_seonsim_dave02_bridge"


def _version_major_minor(version: object) -> Tuple[int, int]:
    nums: List[int] = []
    for piece in re.findall(r"\d+", str(version or "")):
        nums.append(int(piece))
        if len(nums) == 2:
            break
    while len(nums) < 2:
        nums.append(0)
    return nums[0], nums[1]


def _discord_needs_dave_bridge(funcs: Tuple[object, ...]) -> bool:
    """discord.py 원본 메서드들이 prepare_transition/execute_transition 을 직접 부르지 않으면 True."""
    try:
        sources = "\n".join(inspect.getsource(fn) for fn in funcs)
    except Exception:  # 소스가 없는 환경(exe)이면 직접 확인을 못 하니 2.7.x 로 보고 보완
        return True
    # 메서드 이름 자체(_execute_transition)는 빼고, 실제로 부르는 곳이 있는지만 본다.
    call_re = r"(?<![A-Za-z0-9_])(prepare_transition|execute_transition)\s*\("
    return re.search(call_re, sources) is None


def install_dave_bridge() -> bool:
    """davey 0.2 이상 + discord.py 2.7.x 조합이면 DAVE 전환 브릿지를 설치한다."""
    global _DAVE_BRIDGE_APPLIED
    if _DAVE_BRIDGE_APPLIED:
        return True
    try:
        import davey as davey_mod  # type: ignore
        from discord import gateway as discord_gateway
        from discord import voice_state as discord_voice_state
    except Exception:
        return False

    try:
        if _version_major_minor(getattr(davey_mod, "__version__", "")) < (0, 2):
            return False
    except Exception:
        return False

    ws_cls = getattr(discord_gateway, "DiscordVoiceWebSocket", None)
    vs_cls = getattr(discord_voice_state, "VoiceConnectionState", None)
    if ws_cls is None or vs_cls is None:
        return False

    orig_ready = getattr(ws_cls, "send_transition_ready", None)
    orig_binary = getattr(ws_cls, "received_binary_message", None)
    orig_execute = getattr(vs_cls, "_execute_transition", None)
    if not (callable(orig_ready) and callable(orig_binary) and callable(orig_execute)):
        return False

    # 이미 이 브릿지가 감싸 놓은 메서드면 두 번 감싸지 않는다.
    if any(getattr(fn, _DAVE_BRIDGE_MARK, False) for fn in (orig_ready, orig_binary, orig_execute)):
        _DAVE_BRIDGE_APPLIED = True
        return True

    # discord.py 가 이미 davey 0.2 전환을 직접 처리하는 버전이면 손대지 않는다.
    if not _discord_needs_dave_bridge((orig_ready, orig_binary, orig_execute)):
        return False

    op_commit = getattr(ws_cls, "MLS_ANNOUNCE_COMMIT_TRANSITION", 29)
    op_welcome = getattr(ws_cls, "MLS_WELCOME", 30)

    async def send_transition_ready(self, transition_id):
        # 응답(op 23)을 보내기 전에 davey 에게 새 키를 준비하라고 알려 준다.
        try:
            state = self._connection
            version = state.dave_pending_transitions.get(transition_id)
            session = getattr(state, "dave_session", None)
            if session is not None and version is not None:
                session.prepare_transition(transition_id, version)
        except Exception as exc:  # noqa: BLE001
            logger.debug("DAVE prepare_transition 보완 실패: %s", exc)
        return await orig_ready(self, transition_id)

    async def _execute_transition(self, transition_id):
        result = await orig_execute(self, transition_id)
        try:
            session = getattr(self, "dave_session", None)
            if session is not None:
                session.execute_transition(transition_id)
        except Exception as exc:  # noqa: BLE001
            logger.debug("DAVE execute_transition 보완 실패: %s", exc)
        return result

    async def received_binary_message(self, msg):
        # transition_id 가 0 인 MLS 커밋/웰컴은 핸드셰이크 없이 바로 적용해야 한다.
        immediate = False
        try:
            if isinstance(msg, (bytes, bytearray)) and len(msg) >= 5:
                if msg[2] in (op_commit, op_welcome):
                    immediate = struct.unpack_from(">H", msg, 3)[0] == 0
        except Exception:
            immediate = False
        state = self._connection
        session_before = getattr(state, "dave_session", None)
        result = await orig_binary(self, msg)
        if immediate:
            try:
                # 처리 도중 세션이 새로 만들어졌다면(잘못된 커밋 복구 등) 건너뛴다.
                if getattr(state, "dave_session", None) is session_before and session_before is not None:
                    session_before.prepare_transition(0, state.dave_protocol_version)
            except Exception as exc:  # noqa: BLE001
                logger.debug("DAVE transition 0 prepare_transition 보완 실패: %s", exc)
        return result

    for wrapper in (send_transition_ready, _execute_transition, received_binary_message):
        setattr(wrapper, _DAVE_BRIDGE_MARK, True)
    ws_cls.send_transition_ready = send_transition_ready
    ws_cls.received_binary_message = received_binary_message
    vs_cls._execute_transition = _execute_transition
    _DAVE_BRIDGE_APPLIED = True
    return True


install_dave_bridge()


# --------------------------------------------------------------------------
# 2. 설정값
# --------------------------------------------------------------------------

BOT_NAME = "선심 음악봇"
COMMAND_PREFIX = "!!"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TOKEN_FILE = os.path.join(BASE_DIR, "token.txt")
COOKIES_FILE = os.path.join(BASE_DIR, "cookies.txt")

# v45: 중복 실행 방지 PID 락 — fcntl.flock(LOCK_EX|LOCK_NB). SIGKILL 로 죽어도 OS 가 즉시 풀어 준다.
_INSTANCE_LOCK_HANDLES: Dict[str, object] = {}


def _acquire_instance_lock(name: str = "music_bot"):
    """음악봇 인스턴스 락을 잡는다. 성공 (True, 핸들) · 이미 다른 음악봇이 돌고 있으면 (False, None)."""
    try:
        import fcntl
    except ImportError:  # 비유닉스 개발 PC — 잠금 생략
        return True, None
    path = os.path.join(BASE_DIR, f"{name}.lock")
    try:
        fp = open(path, "a+", encoding="utf-8")
    except OSError as exc:
        print(f"[잠금] 락 파일을 열 수 없어 잠금을 건너뜁니다: {exc}")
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
    # GC 로 핸들이 닫혀 락이 풀리지 않게 모듈에 보관한다.
    _INSTANCE_LOCK_HANDLES[name] = fp
    return True, fp

# 유튜브 음원을 임시로 내려받아 두는 폴더 (재생이 끝나면 바로 지운다)
MUSIC_CACHE_DIR = os.path.join(tempfile.gettempdir(), "seonsim_music_cache")
MUSIC_CACHE_MAX_AGE_SEC = 24 * 60 * 60   # 24시간이 지난 잔여 파일은 자동 정리
# v23: HLS(m3u8)/조각 스트림보다 안정적인 단일 HTTP 오디오 파일(m4a→webm)을 먼저 고른다
AUDIO_DOWNLOAD_FORMAT = (
    "bestaudio[protocol^=http][ext=m4a]/bestaudio[protocol^=http][ext=webm]/"
    "bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio/best"
)

# v41: 유튜브 403 우회 설정 ---------------------------------------------------
# 플레이어 클라이언트를 '하나씩' 차례로 시도한다(한 묶음으로 넘기면 그중 하나만 403 이어도 묶음 전체가 실패).
# 마지막으로 성공한 클라이언트가 있으면 그 클라이언트를 맨 앞에 둔다.
YOUTUBE_CLIENT_PROFILES = (
    "default",      # yt-dlp 기본 클라이언트
    "android_vr",   # PO 토큰 없이도 자주 통하는 안드로이드 VR
    "tv",           # TV 클라이언트
    "mweb",         # 모바일 웹
    "ios",          # iOS 앱
    "web_safari",   # Safari 웹
    "android",      # 안드로이드 앱
)
# 형식 우회 순서: 기존 HTTP 직접 파일 → 일반 bestaudio → HLS(m3u8) 조각 스트림
AUDIO_FORMAT_CHAIN = (
    AUDIO_DOWNLOAD_FORMAT,
    "bestaudio/best",
    "bestaudio[protocol^=m3u8]/bestaudio/best",
)
DOWNLOAD_HTTP_CHUNK_SIZE = 10 * 1024 * 1024   # 10MB 씩 나눠 받기 (긴 영상 단일 GET 403 방지)
DOWNLOAD_RETRIES = 3
DOWNLOAD_FRAGMENT_RETRIES = 3
DOWNLOAD_FILE_ACCESS_RETRIES = 2
DOWNLOAD_SOCKET_TIMEOUT = 20
BOT_CHECK_MAX_CLIENTS = 3          # 로봇 확인이 떠도 클라이언트 3개까지는 바꿔 본다
LONG_VIDEO_HINT_SEC = 90 * 60      # 90분 이상 긴 영상이 완전히 실패하면 짧은 영상 안내
SEARCH_FALLBACK_CANDIDATES = 3     # 검색어 재생: 1순위가 403 이면 2·3순위까지 시도
YTDLP_UPDATE_COOLDOWN_SEC = 6 * 60 * 60   # yt-dlp 자동 업데이트 최소 간격 6시간
YTDLP_UPDATE_TIMEOUT_SEC = 90
AGENT_NOTICE_COOLDOWN_SEC = 6 * 60 * 60   # #에이전트 알림 최소 간격 6시간

# v41: 마지막으로 성공한 유튜브 클라이언트 (메모리 캐시)
_LAST_GOOD_CLIENT: Optional[str] = None
_LAST_GOOD_CLIENT_LOADED: bool = False

# v44: 유튜브 차단 시 자동 복구 + '마음의 숲' 실제 다운로드 자가 테스트
AUTO_RECOVERY_TEST_QUERY = "마음의 숲"
AUTO_RECOVERY_SUCCESS_TEXT = "✔️유튜브 자동복구 완료"
AUTO_RECOVERY_TEST_MIN_BYTES = 50 * 1024      # 테스트 파일이 이보다 커야 정상 음원으로 본다
AUTO_RECOVERY_BLOCK_COOLDOWN_SEC = 5 * 60     # 연속 차단 시 pip 강제 업데이트 최소 간격 5분
AUTO_RECOVERY_RETRY_DELAYS_SEC = (10.0, 110.0, 180.0)   # 누적 10초 → 2분 → 5분

DEFAULT_VOLUME = 70           # 0 ~ 100
MAX_VOLUME = 100
IDLE_TIMEOUT_SEC = 300        # 재생이 없으면 자동 퇴장까지 기다리는 시간 (5분)
ALONE_TIMEOUT_SEC = 300       # 봇 혼자 남았을 때 자동 퇴장까지 기다리는 시간 (5분)
MONITOR_INTERVAL_SEC = 10     # 자동 퇴장 확인 주기
MAX_PLAYLIST_TRACKS = 30      # 재생목록 링크 1개에서 가져올 최대 곡 수
MAX_QUEUE_DISPLAY = 10        # !!대기열 에 표시할 최대 곡 수
SEARCH_LIMIT = 1              # 유튜브 검색 결과에서 최종으로 고를 곡 수
SEARCH_CANDIDATES = 8         # v23: ytsearch 후보 수 (제목 키워드 일치·한국노래 우선으로 고른 뒤 limit 만큼 돌려준다)

# !!멜론 [개수] 차트
MELON_CHART_URL = "https://www.melon.com/chart/index.htm"
MELON_TIMEOUT_SEC = 10
DEFAULT_MELON_COUNT = 10
MAX_MELON_COUNT = 50
MELON_MAX_ROWS = 100

# SponsorBlock 인트로·광고 자동 스킵
SPONSORBLOCK_API = "https://sponsor.ajay.app/api/skipSegments"
SPONSORBLOCK_CATEGORIES = ["sponsor", "intro", "outro", "music_offtopic"]
SPONSORBLOCK_TIMEOUT_SEC = 1.5     # 요구사항: 짧은 타임아웃
INTRO_START_MAX_SEC = 3.0          # 0~3초 근처에서 시작하는 구간만 인트로로 본다
INTRO_SKIP_MIN_SEC = 1.0           # 너무 짧은 스킵은 하지 않는다
INTRO_SKIP_MAX_SEC = 300.0         # 5분이 넘는 스킵은 자동으로 하지 않는다 (오탐 방지)

# 임시로 내려받은 로컬 음원 파일을 FFmpeg 로 재생한다
# (인트로 스킵 -ss 는 build_ffmpeg_options 에서 앞에 붙인다. -reconnect 는 로컬 파일에 필요 없어 뺐다)
# v23: 노래마다 음량이 달라지는 문제를 잡기 위해 실시간 음량 평준화 필터(dynaudnorm)를 건다.
# - r=0.16: 목표 RMS(-16dBFS) 로 곡 전체 음량을 맞춘다(조용한 곡은 최대 +20dB 올리고, 큰 곡은 줄인다).
# - f=150:g=9: 150ms 프레임 + 가우시안 9프레임 -> 약 0.5초 안에 반응해 곡 중간 음량 변화도 따라간다.
# - p=0.9: 앞뒤로 부풀려도 피크는 0.9(클리핑 방지). m=10: 최대 증폭 10배(+20dB).
#   (FFmpeg 에 dynaudnorm 필터가 없으면 build_ffmpeg_options 가 필터 없이 돌려준다)
FFMPEG_AUDIO_FILTER = "dynaudnorm=f=150:g=9:m=10:p=0.9:r=0.16"
FFMPEG_OPTIONS = {
    "before_options": "-nostdin -threads 1",
    "options": "-vn",
}

REPEAT_OFF = "off"
REPEAT_ONE = "one"
REPEAT_ALL = "all"
REPEAT_LABELS = {
    REPEAT_OFF: "꺼짐",
    REPEAT_ONE: "현재 곡 반복",
    REPEAT_ALL: "전체 반복",
}

logger = logging.getLogger("seonsim_music_bot")


# --------------------------------------------------------------------------
# 3. 명령어 해석
# --------------------------------------------------------------------------

# 별칭 -> 내부 명령 키
COMMAND_ALIASES: Dict[str, str] = {
    # 재생
    "재생": "play",
    "p": "play",
    "play": "play",
    # 스킵
    "스킵": "skip",
    "skip": "skip",
    "넘기기": "skip",
    "다음곡": "skip",
    # 정지
    "정지": "stop",
    "stop": "stop",
    # 일시정지 / 다시재생
    "일시정지": "pause",
    "pause": "pause",
    "다시재생": "resume",
    "resume": "resume",
    # 대기열
    "대기열": "queue",
    "queue": "queue",
    "list": "queue",
    # 반복
    "반복": "repeat",
    "repeat": "repeat",
    # 볼륨
    "볼륨": "volume",
    "vol": "volume",
    # 도움말
    "도움말": "help",
    "명령어": "help",
    "help": "help",
    # 멜론 차트
    "멜론": "melon",
    "멜론차트": "melon",
    "melon": "melon",
    # 인트로·광고 자동 스킵 토글
    "광고스킵": "adskip",
    "스킵모드": "adskip",
    "adskip": "adskip",
    "skipmode": "adskip",
    # 서든어택 최근 전적 조회
    "조회": "lookup",
    "전적": "lookup",
    "전적조회": "lookup",
    "lookup": "lookup",
}


def parse_command(content: str) -> Optional[Tuple[str, str]]:
    """'!!재생 아이유 밤편지' -> ('재생', '아이유 밤편지'). 명령어가 아니면 None."""
    if not content:
        return None
    text = content.replace("！", "!").strip()
    if not text.startswith(COMMAND_PREFIX):
        return None
    body = text[len(COMMAND_PREFIX):].strip()
    if not body:
        return None
    parts = body.split(None, 1)
    word = parts[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""
    return word, arg


def resolve_command(word: str) -> Optional[str]:
    """명령어 단어(한글/영문 별칭)를 내부 명령 키로 바꾼다."""
    return COMMAND_ALIASES.get((word or "").strip().lower())


# --------------------------------------------------------------------------
# 4. 작은 도우미들
# --------------------------------------------------------------------------

_URL_RE = re.compile(r"^https?://\S+$", re.IGNORECASE)
_YT_ID_RE = re.compile(
    r"(?:v=|/shorts/|youtu\.be/|/live/|/embed/)([0-9A-Za-z_-]{11})"
)


def is_url(text: str) -> bool:
    return bool(_URL_RE.match((text or "").strip().strip("<>").strip()))


def extract_youtube_video_id(url: str) -> Optional[str]:
    match = _YT_ID_RE.search(url or "")
    return match.group(1) if match else None


def shorten(text: str, limit: int) -> str:
    text = (text or "").strip().replace("\n", " ")
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)] + "…"


def format_duration(seconds: Optional[int]) -> str:
    if seconds is None:
        return "길이 모름"
    try:
        total = int(seconds)
    except (TypeError, ValueError):
        return "길이 모름"
    if total < 0:
        total = 0
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _md_link(title: str, url: str) -> str:
    """디스코드 임베드용 마크다운 링크 (제목의 대괄호로 링크가 깨지지 않게)."""
    safe = (title or "제목 없음").replace("[", "(").replace("]", ")")
    if not url:
        return safe
    return f"[{safe}]({url})"


# --------------------------------------------------------------------------
# 5. 토큰 / FFmpeg / Deno 찾기
# --------------------------------------------------------------------------

def read_token(token_path: str = TOKEN_FILE) -> Optional[str]:
    """token.txt 에서 첫 번째 비어 있지 않은 줄을 토큰으로 읽는다."""
    try:
        with open(token_path, "r", encoding="utf-8-sig", errors="ignore") as fh:
            for raw in fh:
                line = raw.strip().strip('"').strip("'").strip()
                if line:
                    return line
    except OSError:
        return None
    return None


def save_token(token: str, token_path: str = TOKEN_FILE) -> bool:
    try:
        with open(token_path, "w", encoding="utf-8") as fh:
            fh.write(token.strip() + "\n")
        return True
    except OSError as exc:
        print(f"[안내] token.txt 저장에 실패했어요: {exc}")
        return False


def get_token(token_path: str = TOKEN_FILE, input_func=input) -> Optional[str]:
    """token.txt 에 토큰이 있으면 읽고, 없거나 비어 있으면 콘솔에서 입력받아 저장한다."""
    token = read_token(token_path)
    if token:
        print("[확인] token.txt 에서 봇 토큰을 읽었어요.")
        return token

    print()
    print("=" * 60)
    print("  봇 토큰이 아직 없어요. (token.txt 파일이 없거나 비어 있음)")
    print("  디스코드 개발자 페이지 > 내 앱 > Bot > Reset Token 에서")
    print("  복사한 토큰을 아래에 붙여넣고 Enter 를 눌러 주세요.")
    print("=" * 60)
    while True:
        try:
            typed = input_func("봇 토큰 붙여넣기: ")
        except (EOFError, KeyboardInterrupt):
            print("\n[안내] 토큰 입력이 취소됐어요.")
            return None
        token = (typed or "").strip().strip('"').strip("'").strip()
        if token:
            break
        print("토큰이 비어 있어요. 다시 입력해 주세요.")

    if save_token(token, token_path):
        print("[저장] 토큰을 token.txt 에 저장했어요. 다음부터는 이 파일을 읽어서 바로 실행돼요.")
    return token


def find_ffmpeg() -> Optional[str]:
    """imageio-ffmpeg 를 우선 사용하고, 없으면 시스템 ffmpeg 로 폴백."""
    # 1) imageio-ffmpeg (따로 FFmpeg 를 설치하지 않아도 됨)
    try:
        import imageio_ffmpeg  # type: ignore
        path = imageio_ffmpeg.get_ffmpeg_exe()
        if path and os.path.isfile(path):
            return path
    except Exception:
        pass
    # 2) 시스템 ffmpeg
    path = shutil.which("ffmpeg")
    if path:
        return path
    # 3) 이 폴더 안에 ffmpeg.exe 를 직접 넣어 둔 경우
    candidates = [
        os.path.join(BASE_DIR, "ffmpeg.exe"),
        os.path.join(BASE_DIR, "ffmpeg"),
        os.path.join(BASE_DIR, "ffmpeg", "bin", "ffmpeg.exe"),
        os.path.join(BASE_DIR, "ffmpeg", "bin", "ffmpeg"),
    ]
    for cand in candidates:
        if os.path.isfile(cand):
            return cand
    return None


def find_deno() -> Optional[str]:
    """유튜브 JavaScript 챌린지를 풀기 위한 Deno 실행 파일을 찾는다."""
    # 1) pip 로 설치한 deno 패키지 (yt-dlp[default,deno]) 가 알려주는 경로
    try:
        from deno._find_deno import find_deno_bin  # type: ignore
        path = find_deno_bin()
        if path and os.path.isfile(path):
            return path
    except Exception:
        pass
    # 2) PATH 에 있는 deno
    path = shutil.which("deno")
    if path:
        return path
    # 3) 이 폴더 안에 직접 넣어 둔 경우
    candidates = [
        os.path.join(BASE_DIR, "deno.exe"),
        os.path.join(BASE_DIR, "deno_bin", "deno.exe"),
        os.path.join(BASE_DIR, "deno"),
        os.path.join(BASE_DIR, "deno_bin", "deno"),
    ]
    for cand in candidates:
        if os.path.isfile(cand):
            return cand
    return None


def _has_yt_dlp_ejs() -> bool:
    try:
        import yt_dlp_ejs  # type: ignore  # noqa: F401
        return True
    except Exception:
        return False


# --------------------------------------------------------------------------
# 6. yt-dlp: 검색 / 링크 추출 / 음원 주소 얻기
# --------------------------------------------------------------------------

class TrackError(Exception):
    """사용자에게 보여 줄 한국어 메시지를 담은 오류."""

    def __init__(self, message: str, raw: Optional[str] = None):
        super().__init__(message)
        self.message = message
        self.raw = raw or message


class _YdlLogger:
    """yt-dlp 콘솔 출력을 조용히 하고 오류 문구만 모아 둔다."""

    def __init__(self) -> None:
        self.errors: List[str] = []

    def debug(self, msg: str) -> None:  # noqa: D401
        pass

    def info(self, msg: str) -> None:
        pass

    def warning(self, msg: str) -> None:
        pass

    def error(self, msg: str) -> None:
        text = str(msg).strip()
        if text:
            self.errors.append(text)


def _ydl_base_options() -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "noplaylist": True,
        "nocheckcertificate": True,
        "socket_timeout": 15,
        "retries": 1,
        "extractor_retries": 1,
        "cachedir": False,
    }
    # 유저가 폴더에 cookies.txt 를 넣어 두면 자동으로 사용한다
    if os.path.isfile(COOKIES_FILE):
        opts["cookiefile"] = COOKIES_FILE
    # 유튜브 요청 해석용 JS 런타임 (Deno)
    deno = find_deno()
    if deno:
        opts["js_runtimes"] = {"deno": {"path": deno}}
    # yt-dlp-ejs 가 없으면 GitHub 에서 한 번 받아 쓸 수 있게 허용
    if not _has_yt_dlp_ejs():
        opts["remote_components"] = ["ejs:github"]
    return opts


def _is_bot_check_error(exc: object) -> bool:
    low = str(exc or "").lower()
    return "sign in to confirm" in low or "not a bot" in low or "confirm you’re not a bot" in low


# --------------------------------------------------------------------------
# 6-0. 유튜브 403 자동 우회 · 자동 복구 (v41)
# --------------------------------------------------------------------------
# 유튜브는 같은 곡이라도 어떤 '플레이어 클라이언트'(앱·웹·TV)로 요청하느냐에 따라
# 403 을 주기도 하고 정상 음원 주소를 주기도 한다. 그래서 클라이언트를 한 묶음으로 넘기지 않고
# 하나씩 차례로 시도하며, 성공한 클라이언트를 기억해 다음 곡부터 먼저 쓴다.
# 모든 시도가 실패하면 yt-dlp 자체를 최신 버전으로 자동 업데이트(6시간 쿨다운)하고
# 새 버전으로 한 번 더 시도한다. (사람이 옆에 없어도 스스로 복구)

def _update_state_path() -> str:
    return os.path.join(BASE_DIR, "ytdlp_update_state.json")


def _client_state_path() -> str:
    return os.path.join(BASE_DIR, "ytdlp_last_client.json")


def _agent_webhook_path() -> str:
    return os.path.join(BASE_DIR, "agent_webhook.txt")


def _read_json_file(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_json_file(path: str, data: dict) -> None:
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception as exc:  # noqa: BLE001 - 상태 저장 실패가 재생을 막지 않게
        logger.debug("상태 파일 저장 실패(%s): %s", path, exc)


def _ytdlp_version() -> str:
    try:
        return str(getattr(getattr(yt_dlp, "version", None), "__version__", "") or "")
    except Exception:
        return ""


def _load_last_good_client() -> Optional[str]:
    """마지막으로 다운로드에 성공한 클라이언트 이름 (메모리 → 로컬 json)."""
    global _LAST_GOOD_CLIENT, _LAST_GOOD_CLIENT_LOADED
    if _LAST_GOOD_CLIENT_LOADED:
        return _LAST_GOOD_CLIENT
    _LAST_GOOD_CLIENT_LOADED = True
    data = _read_json_file(_client_state_path())
    client = data.get("client")
    if isinstance(client, str) and client in YOUTUBE_CLIENT_PROFILES:
        _LAST_GOOD_CLIENT = client
    return _LAST_GOOD_CLIENT


def get_last_good_client() -> Optional[str]:
    return _load_last_good_client()


def _remember_good_client(client: str) -> None:
    """성공한 클라이언트를 기억한다 (다음 곡부터 맨 앞에서 시도)."""
    global _LAST_GOOD_CLIENT, _LAST_GOOD_CLIENT_LOADED
    if not isinstance(client, str) or client not in YOUTUBE_CLIENT_PROFILES:
        return
    _LAST_GOOD_CLIENT_LOADED = True
    if client == _LAST_GOOD_CLIENT:
        return
    _LAST_GOOD_CLIENT = client
    _write_json_file(_client_state_path(), {"client": client, "saved_at": int(time.time())})


def _reset_remembered_client() -> None:
    """기억해 둔 마지막 성공 클라이언트를 지운다 (차단 시 첫 클라이언트부터 다시 시도)."""
    global _LAST_GOOD_CLIENT, _LAST_GOOD_CLIENT_LOADED
    _LAST_GOOD_CLIENT = None
    _LAST_GOOD_CLIENT_LOADED = True
    try:
        path = _client_state_path()
        if os.path.isfile(path):
            os.remove(path)
    except OSError:
        pass


def ordered_client_profiles(preferred_client: Optional[str] = None) -> List[str]:
    """마지막으로 성공한 클라이언트를 맨 앞에 둔 클라이언트 시도 순서."""
    if preferred_client is None:
        preferred_client = _load_last_good_client()
    order = list(YOUTUBE_CLIENT_PROFILES)
    if preferred_client and preferred_client in order:
        order.remove(preferred_client)
        order.insert(0, preferred_client)
    return order


def _client_extractor_args(client: str) -> Optional[dict]:
    """클라이언트 1개만 지정하는 extractor_args. 'default' 는 yt-dlp 기본값 그대로."""
    if not client or client == "default":
        return None
    return {"youtube": {"player_client": [client]}}


def build_download_attempts(clients: Optional[List[str]] = None) -> List[Tuple[str, str]]:
    """(클라이언트, 형식) 시도 목록.

    기본 형식으로 모든 클라이언트를 한 바퀴 돈 다음, 형식을 풀어서(bestaudio/m3u8) 한 바퀴 더 돈다.
    """
    if clients is None:
        clients = ordered_client_profiles()
    return [(client, fmt) for fmt in AUDIO_FORMAT_CHAIN for client in clients]


def _build_download_options(client: str, fmt: str, outtmpl: str) -> dict:
    """클라이언트 1개·형식 1개용 다운로드 옵션."""
    opts = _ydl_base_options()
    opts.pop("skip_download", None)
    opts["format"] = fmt
    opts["noplaylist"] = True
    opts["outtmpl"] = outtmpl
    opts["overwrites"] = True
    opts["logger"] = _YdlLogger()
    # v41: 긴 영상이 한 번의 GET 으로 받다가 403·끊김으로 죽지 않게 10MB 씩 나눠 받는다
    opts["http_chunk_size"] = DOWNLOAD_HTTP_CHUNK_SIZE
    opts["retries"] = DOWNLOAD_RETRIES
    opts["fragment_retries"] = DOWNLOAD_FRAGMENT_RETRIES
    opts["file_access_retries"] = DOWNLOAD_FILE_ACCESS_RETRIES
    opts["socket_timeout"] = DOWNLOAD_SOCKET_TIMEOUT
    args = _client_extractor_args(client)
    if args:
        opts["extractor_args"] = args
    return opts


def _is_403_error(exc: object) -> bool:
    low = str(exc or "").lower()
    return "403" in low or "forbidden" in low


_UNRECOVERABLE_ERROR_PATTERNS = (
    "private video",
    "video unavailable",
    "this video is not available",
    "members-only",
    "join this channel",
    "is not a valid url",
    "unsupported url",
)


def _is_unrecoverable_error(exc: object) -> bool:
    """클라이언트를 바꿔도 소용없는 오류(비공개·삭제·멤버십·연령·잘못된 링크)."""
    low = str(exc or "").lower()
    if "age" in low and ("confirm" in low or "restricted" in low or "sign in" in low):
        return True
    return any(p in low for p in _UNRECOVERABLE_ERROR_PATTERNS)


_YTDLP_UPDATE_TRIGGER_PATTERNS = (
    "403",
    "forbidden",
    "nsig",
    "signature",
    "requested format is not available",
    "no video formats found",
    "no playable audio",
    "failed to extract",
    "unable to extract",
    "player response",
    "not a bot",
    "sign in to confirm",
    "unable to download video data",
    "unable to download webpage",
    "unable to download api page",
    "failed to download",
)


def _should_try_ytdlp_update(exc: object) -> bool:
    """yt-dlp 를 최신 버전으로 올려 볼 가치가 있는 실패인지."""
    low = str(exc or "").lower()
    if _is_unrecoverable_error(exc):
        return False
    return any(p in low for p in _YTDLP_UPDATE_TRIGGER_PATTERNS)


def _extract_flat_info_with_clients(target: str, preferred_client: Optional[str] = None) -> dict:
    """검색·링크 메타데이터 추출도 클라이언트를 하나씩 바꿔 가며 시도한다."""
    last_exc: Optional[Exception] = None
    bot_blocked = set()
    for client in ordered_client_profiles(preferred_client):
        opts = _ydl_base_options()
        opts["extract_flat"] = True
        opts["logger"] = _YdlLogger()
        args = _client_extractor_args(client)
        if args:
            opts["extractor_args"] = args
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(target, download=False)
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if _is_unrecoverable_error(exc):
                break
            if _is_bot_check_error(exc):
                bot_blocked.add(client)
                if len(bot_blocked) >= BOT_CHECK_MAX_CLIENTS:
                    break
            continue
        if isinstance(info, dict):
            return info
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("No info extracted")


def _run_subprocess(cmd: List[str], timeout: float) -> Tuple[int, str, str]:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return proc.returncode, (proc.stdout or "")[-2000:], (proc.stderr or "")[-2000:]
    except subprocess.TimeoutExpired:
        return 124, "", "timeout"
    except Exception as exc:  # noqa: BLE001
        return 1, "", str(exc)


def _is_pep668_error(out: str, err: str) -> bool:
    low = f"{out}\n{err}".lower()
    return "externally-managed-environment" in low or "pep 668" in low or "break-system-packages" in low


def _pip_install_ytdlp(runner=None) -> Tuple[bool, str]:
    """pip 로 yt-dlp 를 최신 버전으로 올린다. PEP 668(외부 관리 환경)면 --break-system-packages 로 한 번 더."""
    run = runner or _run_subprocess
    base_cmd = [sys.executable, "-m", "pip", "install", "-U", "--quiet"]
    rc, out, err = run(base_cmd + ["yt-dlp"], YTDLP_UPDATE_TIMEOUT_SEC)
    if rc != 0 and _is_pep668_error(out, err):
        rc, out, err = run(base_cmd + ["--break-system-packages", "yt-dlp"], YTDLP_UPDATE_TIMEOUT_SEC)
    if rc == 0:
        return True, (out or err or "ok")[-300:]
    detail = (err or out or "").strip().splitlines()
    return False, (detail[-1] if detail else f"pip exit {rc}")[:300]


def _reload_ytdlp_modules() -> bool:
    """새로 설치된 yt-dlp 가 바로 쓰이게 yt_dlp 모듈들을 비우고 다시 불러온다."""
    global yt_dlp
    names = [n for n in list(sys.modules) if n == "yt_dlp" or n.startswith("yt_dlp.")]
    saved = {n: sys.modules[n] for n in names}
    try:
        for n in names:
            sys.modules.pop(n, None)
        fresh = importlib.import_module("yt_dlp")
    except Exception as exc:  # noqa: BLE001
        for n, mod in saved.items():
            sys.modules[n] = mod
        logger.warning("[자동복구] yt-dlp 새 버전 불러오기 실패: %s", exc)
        return False
    yt_dlp = fresh
    return True


def _read_update_state() -> dict:
    return _read_json_file(_update_state_path())


def _write_update_state(state: dict) -> None:
    _write_json_file(_update_state_path(), state)


def _maybe_auto_update_ytdlp(
    reason: str,
    *,
    force: bool = False,
    runner=None,
    now: Optional[float] = None,
) -> Tuple[bool, str]:
    """모든 클라이언트·형식 우회가 실패했을 때 yt-dlp 를 자동 업데이트한다 (기본 6시간 쿨다운).

    반환: (실제로 새 버전으로 바뀌었는지, 사용자에게 보여 줄 짧은 설명)
    force=True 면 쿨다운을 무시한다.
    """
    now_ts = time.time() if now is None else float(now)
    state = _read_update_state()
    last_attempt = float(state.get("last_attempt_ts") or 0.0)
    if not force and last_attempt and (now_ts - last_attempt) < YTDLP_UPDATE_COOLDOWN_SEC:
        remain = int(YTDLP_UPDATE_COOLDOWN_SEC - (now_ts - last_attempt))
        return False, f"업데이트 쿨다운 중({remain // 3600}시간 {(remain % 3600) // 60}분 남음)"
    old_ver = _ytdlp_version()
    logger.info("[자동복구] yt-dlp 업데이트 시도... (현재 %s / 이유: %s)", old_ver, shorten(reason, 120))
    ok, detail = _pip_install_ytdlp(runner=runner)
    state["last_attempt_ts"] = now_ts
    state["old_version"] = old_ver
    if not ok:
        state["last_result"] = f"실패: {shorten(detail, 160)}"
        _write_update_state(state)
        logger.warning("[자동복구] yt-dlp 업데이트 실패: %s", shorten(detail, 200))
        return False, "yt-dlp 업데이트 실패"
    reloaded = _reload_ytdlp_modules()
    new_ver = _ytdlp_version()
    state["new_version"] = new_ver
    if new_ver and new_ver != old_ver and reloaded:
        state["last_success_ts"] = now_ts
        state["last_result"] = f"{old_ver} → {new_ver}"
        _write_update_state(state)
        logger.info("[자동복구] yt-dlp 업데이트 완료: %s → %s", old_ver, new_ver)
        _notify_agent_webhook(
            "update",
            f"🛠️ [선심봇 자동복구] 유튜브 다운로드 실패로 yt-dlp 자동 업데이트: {old_ver} → {new_ver} ({shorten(reason, 100)})",
        )
        return True, f"yt-dlp {old_ver} → {new_ver} 자동 업데이트함"
    state["last_result"] = f"변경 없음 ({old_ver})"
    _write_update_state(state)
    logger.info("[자동복구] yt-dlp 업데이트 후 버전 변화 없음 (%s)", old_ver)
    return False, f"이미 최신 yt-dlp ({old_ver})"


def _force_update_ytdlp_for_recovery(
    now: Optional[float] = None, runner=None
) -> Tuple[bool, str]:
    """차단 감지 자동복구용 yt-dlp 강제 업데이트 (연속 차단 시 5분 쿨다운)."""
    now_ts = time.time() if now is None else float(now)
    state = _read_update_state()
    try:
        last = float(state.get("last_recovery_attempt_ts") or 0.0)
    except (TypeError, ValueError):
        last = 0.0
    if last and (now_ts - last) < AUTO_RECOVERY_BLOCK_COOLDOWN_SEC:
        remain = int(AUTO_RECOVERY_BLOCK_COOLDOWN_SEC - (now_ts - last))
        return False, f"자동복구 업데이트 쿨다운 중({remain}초 남음)"
    state["last_recovery_attempt_ts"] = now_ts
    _write_update_state(state)
    return _maybe_auto_update_ytdlp(
        "유튜브 차단 감지 자동복구", force=True, runner=runner, now=now_ts
    )


def _read_agent_webhook() -> str:
    """로컬 agent_webhook.txt 에서 #에이전트 웹훅 주소를 읽는다 (주소는 코드에 절대 박지 않음)."""
    try:
        path = _agent_webhook_path()
        if os.path.isfile(path):
            with open(path, "r", encoding="utf-8", errors="replace") as fp:
                url = fp.read().strip()
            if url.startswith("https://discord.com/api/webhooks/") or url.startswith(
                "https://discordapp.com/api/webhooks/"
            ):
                return url
    except OSError:
        pass
    return ""


def _notify_agent_webhook(kind: str, text: str, cooldown_sec: float = AGENT_NOTICE_COOLDOWN_SEC) -> bool:
    """#에이전트 방으로 복구 상황을 한 줄 알린다 (같은 종류는 쿨다운 안에 한 번만)."""
    now_ts = time.time()
    state = _read_update_state()
    notices = state.get("notices") if isinstance(state.get("notices"), dict) else {}
    try:
        last = float(notices.get(kind) or 0.0)
    except (TypeError, ValueError):
        last = 0.0
    if last and (now_ts - last) < cooldown_sec:
        return False
    url = _read_agent_webhook()
    if not url:
        return False
    payload = {"allowed_mentions": {"parse": []}, "content": text}
    try:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
    except Exception as exc:  # noqa: BLE001 - 알림 실패가 재생을 막지 않게
        logger.debug("에이전트 알림 전송 실패: %s", exc)
        return False
    notices[kind] = now_ts
    state["notices"] = notices
    _write_update_state(state)
    return True


def fetch_oembed_track(video_id: str, requester: str = "") -> Optional[Track]:
    """유튜브 oEmbed 로 제목·채널·썸네일만 가져온다 (yt-dlp 가 막혔을 때 보완용)."""
    watch_url = f"https://www.youtube.com/watch?v={video_id}"
    api = "https://www.youtube.com/oembed?format=json&url=" + urllib.parse.quote(watch_url, safe="")
    try:
        request = urllib.request.Request(
            api, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            data = json.loads(response.read().decode("utf-8", errors="replace"))
    except Exception:
        return None
    title = (data.get("title") or "").strip()
    if not title:
        return None
    return Track(
        title=title,
        url=watch_url,
        duration=None,
        requester=requester,
        thumbnail=data.get("thumbnail_url") or f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg",
        uploader=data.get("author_name") or "",
    )


def _is_youtube_block_error(exc: object) -> bool:
    """유튜브 차단(403·로봇 확인·음원 형식 없음)으로 실패한 오류인지."""
    parts = [str(exc or "")]
    for attr in ("raw", "message"):
        value = getattr(exc, attr, None)
        if value:
            parts.append(str(value))
    text = " | ".join(parts)
    low = text.lower()
    if _is_bot_check_error(text) or _is_403_error(text):
        return True
    if "로봇" in text:
        return True
    return any(
        p in low
        for p in (
            "requested format is not available",
            "no video formats found",
            "no playable audio",
        )
    )


def humanize_ytdlp_error(exc: object) -> str:
    """yt-dlp 오류를 사용자가 읽기 쉬운 한국어로 바꾼다."""
    msg = str(exc or "")
    low = msg.lower()
    if _is_bot_check_error(exc):
        return "유튜브가 '로봇이 아닌지 확인(로그인 확인)'을 요구했어요. 잠시 후 다시 시도해 주세요."
    if _is_403_error(exc):
        return "유튜브가 이 요청을 거부했어요(HTTP 403 Forbidden). 잠시 뒤 다시 시도해 주세요."
    if "age" in low and ("confirm" in low or "restricted" in low or "sign in" in low):
        return "연령 확인이 필요한 영상이라 재생할 수 없어요."
    if "private video" in low or "video unavailable" in low or "this video is not available" in low:
        return "비공개·삭제·지역 제한 등으로 재생할 수 없는 영상이에요."
    if "members-only" in low or "join this channel" in low:
        return "멤버십 전용 영상이라 재생할 수 없어요."
    if "requested format is not available" in low or "no video formats found" in low or "no playable audio stream" in low:
        return "재생할 수 있는 음원을 찾지 못했어요. 잠시 뒤 다시 시도해 주세요."
    if "timed out" in low or "timeout" in low:
        return "유튜브 응답이 너무 늦어요. 인터넷 연결을 확인하고 다시 시도해 주세요."
    if "getaddrinfo" in low or "unable to download webpage" in low or "connection" in low:
        return "인터넷 연결 문제로 유튜브에 접속하지 못했어요. 연결을 확인해 주세요."
    if "is not a valid url" in low or "unsupported url" in low:
        return "이 링크는 지원하지 않아요. 유튜브 영상 링크나 검색어를 넣어 주세요."
    first = msg.strip().splitlines()[0] if msg.strip() else "알 수 없는 오류"
    return "유튜브에서 정보를 가져오지 못했어요. (" + shorten(first.replace("ERROR: ", ""), 120) + ")"


def pick_thumbnail(info: dict) -> Optional[str]:
    thumb = info.get("thumbnail")
    if isinstance(thumb, str) and thumb.startswith("http"):
        return thumb
    for item in reversed(info.get("thumbnails") or []):
        if isinstance(item, dict):
            url = item.get("url")
            if isinstance(url, str) and url.startswith("http"):
                return url
    vid = info.get("id")
    if isinstance(vid, str) and re.fullmatch(r"[0-9A-Za-z_-]{11}", vid):
        return f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
    return None


@dataclass
class Track:
    title: str
    url: str
    duration: Optional[int] = None
    requester: str = ""
    thumbnail: Optional[str] = None
    uploader: str = ""
    skip_seconds: Optional[float] = None   # 인트로 스킵으로 건너뜄 시작 시각(초)
    uid: str = ""
    local_path: Optional[str] = None       # 임시 폴더에 내려받은 음원 파일 경로 (재생 후 삭제)
    # v41: 검색어 재생에서 1순위가 403 등으로 실패하면 자동으로 넘어갈 다음 순위 후보들
    alternates: List["Track"] = field(default_factory=list)
    from_direct_link: bool = False         # 유튜브 링크로 직접 지정한 곡 (자동 대체 안 함)

    def __post_init__(self) -> None:
        if not self.uid:
            self.uid = uuid.uuid4().hex


def track_from_info(info: dict, requester: str = "") -> Track:
    vid = info.get("id")
    url = info.get("webpage_url") or info.get("original_url") or ""
    raw_url = info.get("url") or ""
    if not (isinstance(url, str) and url.startswith("http")):
        url = raw_url if isinstance(raw_url, str) and raw_url.startswith("http") else ""
    if not url and isinstance(vid, str) and vid:
        url = f"https://www.youtube.com/watch?v={vid}"

    title = (info.get("title") or "").strip() or "제목 없음"
    duration = info.get("duration")
    try:
        duration = int(duration) if duration is not None else None
    except (TypeError, ValueError):
        duration = None
    uploader = info.get("uploader") or info.get("channel") or ""
    return Track(
        title=title,
        url=url,
        duration=duration,
        requester=requester,
        thumbnail=pick_thumbnail(info),
        uploader=uploader,
    )


# --------------------------------------------------------------------------
# 5-1. 유튜브 검색 후보 고르기 (v23)
# --------------------------------------------------------------------------
# 엄서훈 요청: "노래 선택할때 유튜브검색시 키워드 가장 상위 (제목중에)",
#             "노래 제목 적으면 한국노래 우선순위"
# ytsearch8 로 후보를 받아온 뒤
#   1) 검색 키워드(전체 구문 > 모든 토큰 > 일부 토큰)가 제목에 들어 있는 후보를 우선
#   2) 한국 노래(제목·채널에 한글, 검색어가 한글)에 가중치
#   3) 유튜브 검색 순위(위에 있을수록 유리) — 4점/순위
#   4) 1시간·반복, 노래방/MR/반주, Shorts, 리액션, 너무 짧은 영상은 감점
# 점수가 높은 순서로 고르고, 동점이면 유튜브 원래 순위를 유지한다.

_KOREAN_RE = re.compile(r"[\uac00-\ud7a3]")
_SEARCH_NOISE_RULES: List[Tuple[str, float, "re.Pattern[str]"]] = [
    ("long_loop", -60.0, re.compile(
        r"(\d+\s*시간|한\s*시간|hours?\s*(loop|long)?|\bloop\b|반복|무한\s*반복|연속\s*재생|모음(집)?|\bplaylist\b|full\s*album)",
        re.I,
    )),
    ("karaoke_inst", -50.0, re.compile(
        r"(\bmr\b|\bmr\.|반주|노래방|karaoke|instrumental|\binst\b|instr\.|커버|\bcover\b|리믹스|\bremix\b|어쿠스틱|acoustic)",
        re.I,
    )),
    ("shorts", -50.0, re.compile(r"(#shorts|\bshorts\b)", re.I)),
    ("reaction", -50.0, re.compile(r"(리액션|reaction|\breact\b)", re.I)),
]
_OFFICIAL_CHANNEL_RE = re.compile(
    r"(topic|official|vevo|1thek|원더케이|mnet|kbs|mbc|sbs|jtbc|stone\s*music|스톤뮤직|"
    r"genie|지니뮤직|bugs|벅스|멜론|melon|\bsm\b|\bjyp\b|\byg\b|hybe)",
    re.I,
)


def _normalize_search_text(text: str) -> str:
    """검색어·제목 비교용: 소문자로 바꾸고 기호는 공백으로, 연속 공백은 하나로."""
    low = (text or "").lower()
    cleaned = re.sub(r"[^0-9a-z\uac00-\ud7a3]+", " ", low)
    return re.sub(r"\s+", " ", cleaned).strip()


def score_search_track(query: str, track: Track, rank: int = 0) -> float:
    """검색 후보 하나의 점수. 클수록 먼저 고른다."""
    q_norm = _normalize_search_text(query)
    q_tokens = [tok for tok in q_norm.split() if tok]
    title_norm = _normalize_search_text(track.title)
    uploader_norm = _normalize_search_text(track.uploader)
    hits = [tok for tok in q_tokens if tok in title_norm]
    ratio = (len(hits) / len(q_tokens)) if q_tokens else 0.0

    # 1) 제목 키워드 일치: 모든 토큰이 제목에 있으면 100점, 일부만 있으면 비율만큼
    #    (전체 구문이 붙어 있는지 여부는 따지지 않는다 — 제목에 키워드가 든 후보 중 유튜브 상위를 고른다)
    if q_tokens and len(hits) == len(q_tokens):
        score = 100.0
    else:
        score = 70.0 * ratio

    # 2) 한국 노래 우선: 제목이나 채널에 한글이 있으면 가중치 (한국노래가 유튜브 순위에서 몇 칸 아래여도 앞설 수 있게)
    query_ko = bool(_KOREAN_RE.search(query or ""))
    title_ko = bool(_KOREAN_RE.search(track.title or ""))
    uploader_ko = bool(_KOREAN_RE.search(track.uploader or ""))
    if title_ko or uploader_ko:
        score += 16.0 + (4.0 if query_ko else 0.0)
    elif query_ko:
        score -= 4.0   # 한글 검색어인데 한글이 하나도 없는 후보는 살짝 뒤로

    # 공식 음원·아티스트·방송사 채널은 아주 약간 가점 (한 순위를 뒤집을 정도는 아님)
    if _OFFICIAL_CHANNEL_RE.search(track.uploader or ""):
        score += 2.0

    # 3) 유튜브 검색 순위 (가장 위가 유리) — 같은 조건이면 유튜브가 위인 후보가 먼저
    score -= 4.0 * max(0, int(rank))

    # 4) 감점 규칙 (검색어에 그 단어가 들어 있으면 사용자가 일부러 찾은 것이니 감점하지 않음)
    title_raw = track.title or ""
    for _label, penalty, pattern in _SEARCH_NOISE_RULES:
        if pattern.search(title_raw) and not pattern.search(query or ""):
            score += penalty
    duration = track.duration
    if isinstance(duration, int):
        if duration >= 3600:
            score -= 60.0
        elif 0 < duration <= 75:
            score -= 40.0   # Shorts·1분 미만 조각
    return score


def rank_search_tracks(query: str, tracks: List[Track]) -> List[Track]:
    """검색 후보를 점수 순으로 정렬한다. 동점이면 유튜브 순위가 위인 후보가 먼저."""
    indexed = list(enumerate(tracks))
    indexed.sort(key=lambda item: (-score_search_track(query, item[1], item[0]), item[0]))
    return [track for _rank, track in indexed]


def search_youtube(query: str, requester: str = "", limit: int = SEARCH_LIMIT) -> List[Track]:
    """유튜브에서 검색해 제목 키워드·한국노래 우선순위로 고른 Track 목록을 돌려준다."""
    wanted = max(1, int(limit))
    fetch_count = max(wanted, SEARCH_CANDIDATES)
    search_query = f"ytsearch{fetch_count}:{query}"
    try:
        # v41: 검색 메타데이터도 플레이어 클라이언트를 하나씩 바꿔 가며 시도한다
        info = _extract_flat_info_with_clients(search_query)
    except Exception as exc:
        raise TrackError(humanize_ytdlp_error(exc), str(exc)) from exc

    if not isinstance(info, dict):
        return []
    entries = info.get("entries")
    if entries is None:
        entries = [info]
    tracks: List[Track] = []
    for entry in entries or []:
        if not entry:
            continue
        tracks.append(track_from_info(entry, requester))
    return rank_search_tracks(query, tracks)[:wanted]


def search_youtube_candidates(
    query: str, requester: str = "", limit: int = SEARCH_FALLBACK_CANDIDATES
) -> List[Track]:
    """검색어 재생용: 점수 순 후보를 limit 개까지 돌려준다 (1순위가 막히면 2·3순위로 넘어가기 위함)."""
    return search_youtube(query, requester, limit=max(1, int(limit)))


def extract_url_tracks(url: str, requester: str = "", max_tracks: int = MAX_PLAYLIST_TRACKS) -> List[Track]:
    """유튜브 링크(영상 또는 재생목록)에서 곡 정보를 가져온다."""
    try:
        # v41: 링크 메타데이터 추출도 플레이어 클라이언트를 하나씩 바꿔 가며 시도한다
        info = _extract_flat_info_with_clients(url)
    except Exception as exc:
        # yt-dlp 가 막혀도(로봇 확인 등) oEmbed 로 제목·썸네일만이라도 가져와 본다
        vid = extract_youtube_video_id(url)
        if vid and ("youtu" in url.lower()):
            fallback = fetch_oembed_track(vid, requester)
            if fallback is not None:
                return [fallback]
        raise TrackError(humanize_ytdlp_error(exc), str(exc)) from exc

    if not isinstance(info, dict):
        raise TrackError("링크에서 노래 정보를 찾지 못했어요.")
    if info.get("_type") in ("playlist", "multi_video") or info.get("entries") is not None:
        entries = [e for e in (info.get("entries") or []) if e][: max(1, int(max_tracks))]
        tracks = [track_from_info(e, requester) for e in entries]
        if not tracks:
            raise TrackError("재생목록이 비어 있거나 읽을 수 없어요.")
        return tracks
    return [track_from_info(info, requester)]


def resolve_tracks(query: str, requester: str = "", max_tracks: int = MAX_PLAYLIST_TRACKS) -> List[Track]:
    """검색어면 유튜브 후보 중 최적의 곡(제목 키워드·한국노래 우선), 링크면 그 링크의 곡을 돌려준다."""
    text = (query or "").strip().strip("<>").strip()
    if not text:
        raise TrackError("검색어나 링크를 입력해 주세요.")
    if is_url(text):
        return extract_url_tracks(text, requester, max_tracks)
    return search_youtube(text, requester, limit=SEARCH_LIMIT)


def resolve_play_tracks(query: str, requester: str = "", max_tracks: int = MAX_PLAYLIST_TRACKS) -> List[Track]:
    """!!재생 입력을 재생 목록으로 바꾼다 (v41).

    - 유튜브 링크: 그 링크의 곡(재생목록 포함) 그대로. 다른 곡으로 자동 대체하지 않는다.
    - 검색어: 점수 1순위 곡을 맨 앞에 두고, 1순위가 403 등으로 막히면 넘어갈 2·3순위 후보를 alternates 에 붙인다.
    """
    text = (query or "").strip().strip("<>").strip()
    if not text:
        raise TrackError("검색어나 링크를 입력해 주세요.")
    if is_url(text):
        tracks = extract_url_tracks(text, requester, max_tracks)
        for tr in tracks:
            tr.from_direct_link = True
            tr.alternates = []
        return tracks
    candidates = search_youtube_candidates(text, requester, SEARCH_FALLBACK_CANDIDATES)
    if not candidates:
        return []
    primary = candidates[0]
    primary.alternates = list(candidates[1:])
    return [primary]


def resolve_stream_url(url: str) -> Tuple[str, dict]:
    """재생 가능한 음원 주소(stream URL)를 얻는다. 실패하면 TrackError."""
    attempts: List[dict] = []

    first = _ydl_base_options()
    first["format"] = "bestaudio/best"
    first["noplaylist"] = True
    first["logger"] = _YdlLogger()
    attempts.append(first)

    # 2차 시도: 다른 유튜브 플레이어 클라이언트로 한 번 더
    second = _ydl_base_options()
    second["format"] = "bestaudio/best"
    second["noplaylist"] = True
    second["logger"] = _YdlLogger()
    second["extractor_args"] = {
        "youtube": {"player_client": ["tv", "android_vr", "ios", "web_safari"]}
    }
    attempts.append(second)

    last_exc: Optional[Exception] = None
    for opts in attempts:
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=False)
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            # 로봇 확인 오류는 클라이언트를 바꿔도 같은 결과라 바로 알려 준다
            if _is_bot_check_error(exc):
                break
            continue

        if not isinstance(info, dict):
            continue
        if info.get("_type") in ("playlist", "multi_video"):
            entries = [e for e in (info.get("entries") or []) if e]
            info = entries[0] if entries else None
            if not info:
                continue

        stream_url = info.get("url")
        if not stream_url:
            formats = [
                f for f in (info.get("formats") or [])
                if f.get("url") and f.get("acodec") not in (None, "none")
            ]
            if formats:
                stream_url = formats[-1]["url"]
        if stream_url:
            return stream_url, info
        last_exc = last_exc or RuntimeError("No playable audio stream")

    if last_exc is None:
        last_exc = RuntimeError("No playable audio stream")
    raise TrackError(humanize_ytdlp_error(last_exc), str(last_exc))


# --------------------------------------------------------------------------
# 6-0. 임시 음원 다운로드 캐시 (유튜브 스트림 주소 대신 파일로 내려받아 재생)
# --------------------------------------------------------------------------
# 유튜브가 FFmpeg 의 직접 HTTP 요청을 403 으로 막아 소리 없이 곧바로 끝나는 현상이 있어
# yt-dlp 로 오디오만 임시 폴더에 내려받은 뒤, 그 로컬 파일을 FFmpeg 로 재생한다.
# 재생이 끝나거나 스킵·정지·오류로 정리될 때 받아 둔 파일을 지운다.


def ensure_music_cache_dir() -> str:
    """임시 음원 캐시 폴더를 만들고 경로를 돌려준다."""
    try:
        os.makedirs(MUSIC_CACHE_DIR, exist_ok=True)
    except OSError:
        pass
    return MUSIC_CACHE_DIR


def remove_cached_file(path: Optional[str]) -> None:
    """임시 음원 파일을 안전하게 지운다 (실패는 무시).
    윈도우에서는 FFmpeg 프로세스가 파일을 놓기까지 잠깐 걸릴 수 있어 몇 번 다시 시도한다."""
    if not path:
        return
    for _attempt in range(4):
        try:
            if not os.path.isfile(path):
                return
            os.remove(path)
            return
        except OSError:
            time.sleep(0.05)


def _cleanup_track_file(track: Optional[Track]) -> None:
    """곡에 연결된 임시 음원 파일을 지우고 경로를 비운다."""
    if track is None:
        return
    path = getattr(track, "local_path", None)
    if path:
        remove_cached_file(path)
    track.local_path = None


def cleanup_music_cache(max_age_seconds: Optional[float] = None) -> int:
    """캐시 폴더에 남은 임시 음원 파일을 정리한다.
    max_age_seconds 를 주면 그보다 오래된 파일만 지운다 (None 이면 전부)."""
    removed = 0
    try:
        names = os.listdir(MUSIC_CACHE_DIR)
    except OSError:
        return 0
    now = time.time()
    for name in names:
        path = os.path.join(MUSIC_CACHE_DIR, name)
        try:
            if not os.path.isfile(path):
                continue
            if max_age_seconds is not None and (now - os.path.getmtime(path)) < max_age_seconds:
                continue
            os.remove(path)
            removed += 1
        except OSError:
            continue
    return removed


def _find_downloaded_audio(info: object, uid: str) -> Optional[str]:
    """yt-dlp 결과에서 실제로 받아진 오디오 파일 경로를 찾는다."""
    if not isinstance(info, dict):
        return None
    requested = info.get("requested_downloads")
    if isinstance(requested, list):
        for item in requested:
            if not isinstance(item, dict):
                continue
            for key in ("filepath", "_filename"):
                fp = item.get(key)
                if isinstance(fp, str) and fp and os.path.isfile(fp):
                    return fp
    fp = info.get("filepath")
    if isinstance(fp, str) and fp and os.path.isfile(fp):
        return fp
    # outtmpl 에 track.uid 를 넣었으므로 파일 이름으로 한 번 더 찾는다
    try:
        for name in os.listdir(MUSIC_CACHE_DIR):
            if f"_{uid}." in name and not name.endswith(".part"):
                cand = os.path.join(MUSIC_CACHE_DIR, name)
                if os.path.isfile(cand) and os.path.getsize(cand) > 0:
                    return cand
    except OSError:
        pass
    return None


def _cleanup_partial_audio(uid: str) -> None:
    """실패한 시도가 남긴 조각 파일(.part 등)을 치운다."""
    try:
        for name in os.listdir(MUSIC_CACHE_DIR):
            if f"_{uid}." in name:
                remove_cached_file(os.path.join(MUSIC_CACHE_DIR, name))
    except OSError:
        pass


def _download_audio_with_clients(
    track: Track, uid: str, outtmpl: str, preferred_client: Optional[str] = None
) -> Tuple[Optional[str], Optional[dict], Optional[Exception], List[str], Optional[str]]:
    """플레이어 클라이언트·형식을 하나씩 바꿔 가며 음원을 내려받는다.

    반환: (로컬 파일 경로|None, 정보|None, 마지막 오류|None, 시도한 클라이언트 목록, 성공한 클라이언트|None)
    - 403 은 다음 클라이언트로 넘기고, 모든 클라이언트가 기본 형식에서 실패하면 형식을 풀어(m3u8 등) 다시 돈다.
    - 로봇 확인(bot check)은 클라이언트를 바꾸면 통하는 경우가 있어 최대 BOT_CHECK_MAX_CLIENTS 개까지는 시도한다.
    - 비공개·삭제·멤버십·잘못된 링크는 클라이언트를 바꿔도 소용없으니 바로 멈춘다.
    """
    clients = ordered_client_profiles(preferred_client)
    attempts = build_download_attempts(clients)
    tried: List[str] = []
    bot_blocked = set()
    last_exc: Optional[Exception] = None

    for client, fmt in attempts:
        if client in bot_blocked:
            continue
        if client not in tried:
            tried.append(client)
        opts = _build_download_options(client, fmt, outtmpl)
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(track.url, download=True)
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            logger.info(
                "[다운로드] 클라이언트=%s 형식=%s 실패: %s",
                client,
                shorten(fmt, 40),
                shorten(str(exc).replace("\n", " "), 160),
            )
            if _is_unrecoverable_error(exc):
                break
            if _is_bot_check_error(exc):
                bot_blocked.add(client)
                if len(bot_blocked) >= BOT_CHECK_MAX_CLIENTS:
                    break
            continue

        if not isinstance(info, dict):
            last_exc = last_exc or RuntimeError("No downloaded audio file")
            continue
        if info.get("_type") in ("playlist", "multi_video"):
            entries = [e for e in (info.get("entries") or []) if e]
            info = entries[0] if entries else None
            if not isinstance(info, dict):
                last_exc = last_exc or RuntimeError("No downloaded audio file")
                continue

        local_path = _find_downloaded_audio(info, uid)
        if local_path:
            _remember_good_client(client)
            logger.info("[다운로드] 성공: 클라이언트=%s 형식=%s → %s", client, shorten(fmt, 40), local_path)
            return local_path, info, None, tried, client
        last_exc = last_exc or RuntimeError("No downloaded audio file")

    return None, None, last_exc, tried, None


def _build_download_error_message(track: Track, exc: object, tried: List[str], ytdlp_note: str) -> str:
    """다운로드가 완전히 실패했을 때 사용자에게 보여 줄 한국어 안내 (자동 복구 시도 내역 포함)."""
    if _is_bot_check_error(exc):
        head = "유튜브가 '로봇이 아닌지 확인'을 요구했어요. 여러 재생 클라이언트로 우회해 봤지만 모두 막혔어요."
    elif _is_403_error(exc):
        head = "유튜브가 음원 다운로드를 거부했어요(HTTP 403). 재생 클라이언트와 형식을 하나씩 바꿔 자동으로 우회해 봤지만 모두 막혔어요."
    else:
        head = humanize_ytdlp_error(exc)
    parts: List[str] = [head]
    if tried:
        shown = ", ".join(tried[:5]) + (" 외" if len(tried) > 5 else "")
        parts.append(f"🔁 자동 우회: 클라이언트 {len(tried)}개({shown}) · 형식 {len(AUDIO_FORMAT_CHAIN)}단계 시도")
    if ytdlp_note:
        parts.append(f"⚙️ 유튜브 복구: {ytdlp_note}")
    if isinstance(track.duration, int) and track.duration >= LONG_VIDEO_HINT_SEC:
        parts.append(
            "⏱️ 90분이 넘는 긴 영상이라 유튜브가 막기 쉬워요. 곡별 영상이나 짧은 영상으로 나눠 틀어 보세요."
        )
    if track.from_direct_link:
        parts.append("🔗 링크로 지정하신 영상이라 다른 곡으로 자동 대체하지 않았어요.")
    if _is_bot_check_error(exc) or _is_403_error(exc):
        parts.append("계속 막히면 잠시 뒤 다시 시도해 주세요.")
    return "\n".join(parts)


def download_audio_track(track: Track) -> Tuple[str, dict]:
    """유튜브 음원을 임시 폴더에 내려받아 (로컬 파일 경로, 정보) 를 돌려준다. 실패하면 TrackError."""
    ensure_music_cache_dir()
    cleanup_music_cache(MUSIC_CACHE_MAX_AGE_SEC)
    uid = re.sub(r"[^0-9A-Za-z_-]", "", track.uid or "") or uuid.uuid4().hex
    outtmpl = os.path.join(MUSIC_CACHE_DIR, "%(id)s_" + uid + ".%(ext)s")

    # 1차: 마지막 성공 클라이언트부터, 클라이언트별로 하나씩 돌면서 형식까지 단계별로 시도
    local_path, info, last_exc, tried, _used = _download_audio_with_clients(track, uid, outtmpl)
    if local_path:
        return local_path, info or {}

    # 2차: 모든 우회가 실패 → yt-dlp 자동 업데이트(6시간 쿨다운) 후 새 버전으로 한 번 더 시도
    ytdlp_note = ""
    if last_exc is not None and _should_try_ytdlp_update(last_exc):
        updated, detail = _maybe_auto_update_ytdlp(
            reason=f"{type(last_exc).__name__}: {shorten(str(last_exc), 120)}"
        )
        ytdlp_note = detail
        if updated:
            local_path, info, last_exc2, tried2, _used = _download_audio_with_clients(track, uid, outtmpl)
            if local_path:
                return local_path, info or {}
            last_exc = last_exc2 or last_exc
            for client in tried2:
                if client not in tried:
                    tried.append(client)
            ytdlp_note = f"{detail} → 새 버전으로도 실패"

    if last_exc is None:
        last_exc = RuntimeError("No downloaded audio file")
    # 실패하면 중간에 남은 조각 파일도 치운다
    _cleanup_partial_audio(uid)
    if _is_bot_check_error(last_exc) or _is_403_error(last_exc):
        _notify_agent_webhook(
            "blocked",
            f"⚠️ [선심봇] 유튜브 다운로드 완전 실패({'봇 확인' if _is_bot_check_error(last_exc) else 'HTTP 403'}) "
            f"— 클라이언트 {len(tried)}개 자동 우회 후 막힘 ({shorten(track.title, 40)})",
        )
    raise TrackError(_build_download_error_message(track, last_exc, tried, ytdlp_note), str(last_exc))


def _run_auto_recovery_self_test(query: str = AUTO_RECOVERY_TEST_QUERY) -> bool:
    """실제 검색·다운로드 경로로 자가 테스트 곡을 내려받아 파일 크기를 확인하고 즉시 지운다.
    음성 채널·대기열은 건드리지 않는다. 1순위가 막히면 검색 대체 후보까지 확인한다."""
    tracks: List[Track] = []
    try:
        tracks = resolve_play_tracks(query, requester="자동복구", max_tracks=1)
        if not tracks:
            logger.warning("[자동복구] '%s' 검색 결과 없음", query)
            return False
        primary = tracks[0]
        candidates = [primary] + list(getattr(primary, "alternates", []) or [])
        for track in candidates:
            local_path: Optional[str] = None
            try:
                local_path, _info = download_audio_track(track)
                track.local_path = local_path
                try:
                    size = (
                        os.path.getsize(local_path)
                        if (local_path and os.path.isfile(local_path))
                        else 0
                    )
                except OSError:
                    size = 0
                if size > AUTO_RECOVERY_TEST_MIN_BYTES:
                    logger.info("[자동복구] '%s' 다운로드 자가 테스트 성공 (%d bytes)", query, size)
                    return True
                logger.warning(
                    "[자동복구] '%s' 테스트 파일이 너무 작음 (%d bytes)", query, size
                )
            except TrackError as exc:
                first = (exc.message or "").splitlines()[0] if exc.message else ""
                logger.warning("[자동복구] '%s' 자가 테스트 실패: %s", query, first or exc)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[자동복구] '%s' 자가 테스트 중 오류: %s", query, exc)
            finally:
                _cleanup_track_file(track)
                if local_path:
                    remove_cached_file(local_path)
        return False
    except TrackError as exc:
        first = (exc.message or "").splitlines()[0] if exc.message else ""
        logger.warning("[자동복구] '%s' 자가 테스트 실패: %s", query, first or exc)
        return False
    except Exception as exc:  # noqa: BLE001
        logger.warning("[자동복구] '%s' 자가 테스트 중 오류: %s", query, exc)
        return False
    finally:
        for tr in tracks:
            _cleanup_track_file(tr)
            for alt in getattr(tr, "alternates", []) or []:
                _cleanup_track_file(alt)


class _FFmpegLogSink:
    """FFmpeg 의 stderr 를 조용히 모아 두는 버퍼.
    discord.py 는 fileno() 가 없는 파일 객체를 stderr 로 넘기면 파이프를 스레드로 읽어 write() 로 전달한다."""

    def __init__(self, limit: int = 4000) -> None:
        self._limit = max(256, int(limit))
        self._chunks: Deque[bytes] = deque()
        self._size = 0
        self._lock = threading.Lock()

    def write(self, data: object) -> int:
        if isinstance(data, str):
            data = data.encode("utf-8", "ignore")
        if not isinstance(data, (bytes, bytearray)) or not data:
            return 0
        chunk = bytes(data)
        with self._lock:
            self._chunks.append(chunk)
            self._size += len(chunk)
            while self._size > self._limit and len(self._chunks) > 1:
                self._size -= len(self._chunks.popleft())
        return len(chunk)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        raise OSError("not a real file")

    def text(self) -> str:
        with self._lock:
            raw = b"".join(self._chunks)
        return raw.decode("utf-8", "ignore").strip()


def _ffmpeg_log_tail(sink: Optional[_FFmpegLogSink], limit: int = 300) -> str:
    """FFmpeg stderr 버퍼에서 로그용 짧은 문구를 꺼낸다."""
    if sink is None:
        return ""
    try:
        text = sink.text()
    except Exception:  # noqa: BLE001
        return ""
    if not text:
        return ""
    return shorten(re.sub(r"\s+", " ", text).strip(), limit)


# --------------------------------------------------------------------------
# 6-1. SponsorBlock: 영상 맨 앞 인트로·광고 자동 스킵
# --------------------------------------------------------------------------

def pick_intro_skip_seconds(segments: object, duration: Optional[int] = None) -> Optional[float]:
    """
    SponsorBlock 구간 목록에서 '영상 맨 앞(0~3초)에서 시작하는 인트로/광고/비음악' 구간을 찾아,
    그 구간이 끝나고 본 곡이 시작되는 시각(초)을 돌려준다. 없으면 None.
    (이 시각을 FFmpeg -ss 에 넣어 앞부분 잡담을 건너뛰고 바로 노래부터 재생한다)
    """
    if not isinstance(segments, list):
        return None
    ends: List[float] = []
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        category = str(segment.get("category") or "").lower()
        if category not in SPONSORBLOCK_CATEGORIES:
            continue
        rng = segment.get("segment")
        if not isinstance(rng, (list, tuple)) or len(rng) != 2:
            continue
        try:
            start = float(rng[0])
            end = float(rng[1])
        except (TypeError, ValueError):
            continue
        if 0.0 <= start <= INTRO_START_MAX_SEC and end > start:
            ends.append(end)
    if not ends:
        return None
    skip_to = max(ends)
    if skip_to < INTRO_SKIP_MIN_SEC or skip_to > INTRO_SKIP_MAX_SEC:
        return None
    if duration and skip_to >= float(duration) - 5.0:
        return None
    return round(skip_to, 2)


def fetch_sponsorblock_intro_skip(
    video_id: str,
    duration: Optional[int] = None,
    timeout: float = SPONSORBLOCK_TIMEOUT_SEC,
    api_url: str = SPONSORBLOCK_API,
) -> Optional[float]:
    """SponsorBlock 공개 API 로 인트로 스킵 시각을 조회한다. 실패/데이터 없음은 조용히 None."""
    if not isinstance(video_id, str) or not re.fullmatch(r"[0-9A-Za-z_-]{11}", video_id):
        return None
    categories = json.dumps(SPONSORBLOCK_CATEGORIES, separators=(",", ":"))
    query = urllib.parse.urlencode({"videoID": video_id, "categories": categories})
    url = f"{api_url}?{query}"
    try:
        request = urllib.request.Request(
            url, headers={"User-Agent": "SeonsimMusicBot/1.0", "Accept": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            if getattr(response, "status", 200) != 200:
                return None
            data = json.loads(response.read().decode("utf-8", errors="replace"))
    except Exception:  # noqa: BLE001 - API 실패/타임아웃/404 는 일반 재생으로 폴백
        return None
    return pick_intro_skip_seconds(data, duration)


def _ffmpeg_has_filter(ffmpeg_path: Optional[str], name: str = "dynaudnorm") -> bool:
    """이 FFmpeg 빌드에 해당 오디오 필터가 들어 있는지 `-filters` 목록으로 한 번만 확인한다."""
    global _FFMPEG_FILTER_CACHE
    path = ffmpeg_path or find_ffmpeg() or "ffmpeg"
    key = (path, name)
    cached = _FFMPEG_FILTER_CACHE.get(key)
    if cached is not None:
        return cached
    supported = False
    try:
        proc = subprocess.run(
            [path, "-hide_banner", "-filters"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=15,
        )
        supported = name.encode("ascii") in (proc.stdout or b"")
    except Exception:  # noqa: BLE001 - 확인 실패 시 필터 없이 재생
        supported = False
    _FFMPEG_FILTER_CACHE[key] = supported
    return supported


_FFMPEG_FILTER_CACHE: Dict[Tuple[str, str], bool] = {}


def build_ffmpeg_options(skip_seconds: Optional[float] = None, ffmpeg_path: Optional[str] = None) -> dict:
    """로컬 음원 파일용 FFMPEG 옵션. 인트로 스킵(-ss)과 음량 평준화 필터(-af)를 붙인다."""
    before = FFMPEG_OPTIONS["before_options"]
    if skip_seconds is not None and skip_seconds > 0:
        before = f"{before} -ss {float(skip_seconds):.2f}".strip()
    options = FFMPEG_OPTIONS["options"]
    if FFMPEG_AUDIO_FILTER and _ffmpeg_has_filter(ffmpeg_path, "dynaudnorm"):
        options = f"{options} -af {FFMPEG_AUDIO_FILTER}".strip()
    return {"before_options": before, "options": options}


# --------------------------------------------------------------------------
# 6-2. 멜론 실시간 차트 (TOP 100)
# --------------------------------------------------------------------------

_MELON_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
}
_MELON_ROW_RE = re.compile(r'<tr[^>]*class="[^"]*lst(?:50|100)[^"]*"[^>]*>(.*?)</tr>', re.S | re.I)
_MELON_ROW_FALLBACK_RE = re.compile(r'<tr[^>]*data-song-no="\d+"[^>]*>(.*?)</tr>', re.S | re.I)
_MELON_RANK_RE = re.compile(r'<span[^>]*class="rank[^"]*"[^>]*>\s*(\d+)\s*</span>', re.I)


def _clean_html_text(fragment: str) -> str:
    text = re.sub(r"<[^>]+>", " ", fragment or "")
    text = html.unescape(text).replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def _melon_div(row: str, class_name: str) -> str:
    match = re.search(
        r'<div[^>]*class="[^"]*\b' + re.escape(class_name) + r'\b[^"]*"[^>]*>(.*?)</div>',
        row,
        re.S | re.I,
    )
    return match.group(1) if match else ""


def parse_melon_chart(page: str) -> List[Tuple[int, str, str]]:
    """멜론 차트 HTML 에서 (순위, 곡명, 가수) 목록을 뽑는다."""
    if not page:
        return []
    rows = _MELON_ROW_RE.findall(page)
    if not rows:
        rows = _MELON_ROW_FALLBACK_RE.findall(page)
    songs: List[Tuple[int, str, str]] = []
    for row in rows:
        title_block = _melon_div(row, "rank01")
        anchors = re.findall(r"<a[^>]*>(.*?)</a>", title_block, re.S | re.I)
        title = _clean_html_text(anchors[0]) if anchors else ""
        if not title:
            continue
        artist_block = _melon_div(row, "rank02")
        # 같은 가수가 숨김 영역(checkEllipsis)에 한 번 더 나오므로 앞부분만 쓴다
        main_part = artist_block.split("checkEllipsis")[0] if artist_block else ""
        artist_names: List[str] = []
        for anchor in re.findall(r"<a[^>]*>(.*?)</a>", main_part, re.S | re.I):
            name = _clean_html_text(anchor)
            if name and name not in artist_names:
                artist_names.append(name)
        artist = ", ".join(artist_names)
        rank_match = _MELON_RANK_RE.search(row)
        try:
            rank = int(rank_match.group(1)) if rank_match else len(songs) + 1
        except (TypeError, ValueError):
            rank = len(songs) + 1
        songs.append((rank, title, artist))

    songs.sort(key=lambda item: item[0])
    unique: List[Tuple[int, str, str]] = []
    seen = set()
    for rank, title, artist in songs:
        if rank in seen:
            continue
        seen.add(rank)
        unique.append((rank, title, artist))
        if len(unique) >= MELON_MAX_ROWS:
            break
    return unique


def fetch_melon_chart(url: str = MELON_CHART_URL, timeout: float = MELON_TIMEOUT_SEC) -> List[Tuple[int, str, str]]:
    """멜론 실시간 차트 페이지를 받아 (순위, 곡명, 가수) 목록을 돌려준다."""
    try:
        request = urllib.request.Request(url, headers=_MELON_HEADERS)
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except Exception as exc:  # noqa: BLE001
        raise TrackError(
            "멜론 차트를 불러오지 못했어요. 인터넷 연결을 확인하고 잠시 후 다시 시도해 주세요.",
            str(exc),
        ) from exc
    page = raw.decode("utf-8", errors="replace")
    songs = parse_melon_chart(page)
    if not songs:
        raise TrackError("멜론 차트 페이지에서 곡 목록을 찾지 못했어요. 잠시 후 다시 시도해 주세요.")
    return songs


def build_melon_query(title: str, artist: str) -> str:
    """유튜브 검색에 쓸 '곡명 가수' 검색어 (가수가 여러 명이면 첫 번째만)."""
    first_artist = (artist or "").split(",")[0].strip()
    return f"{title} {first_artist}".strip()


# --------------------------------------------------------------------------
# 6-3. 서든어택 최근 전적 조회 (NEXON Open API)
# --------------------------------------------------------------------------
# - https://open.api.nexon.com/suddenattack/v1 의 공식 엔드포인트를 쓴다.
#   GET /id?user_name=닉네임            → ouid
#   GET /match?ouid=..&match_mode=폭파미션 → 최근 매치 목록(킬·데스·어시·승패·시각·match_type)
#   GET /match-detail?match_id=..      → 맵(match_map)·참가자별 킬·데스·헤드샷·딜량·어시
#   (헤더 x-nxopen-api-key 에 NEXON Open API 키)
# - v21: nexon_api_key.txt 에 여러 키를 줄바꿈·쉼표로 구분해 저장할 수 있고,
#   키마다 독립 속도제한기(키당 초당 4.5회, 최소 0.22초 간격)를 둔다.
#   요청은 여러 키에 라운드 로빈으로 나눠 보내고,
#   한도 초과(OPENAPI00007 / 429)를 만난 키는 즉시 제외해 다른 남은 키로 폴백한다.
#   모든 키가 한도 초과일 때만 한도 초과 안내를 돌려준다.
# - v22: A보급창고 전용 + 공방 제외 + aiohttp Keep-Alive 고속화
#   * /match 는 match_mode=폭파미션 1회만 호출한다 (A보급창고가 폭파미션 맵, '클랜전'은 400 오류).
#   * 목록 항목의 match_type 이 '일반전'(공방)이면 match-detail 을 부르기 전에 즉시 뺀다.
#     (match_type 이 빈 값이면 일단 통과시켜 상세에서 확인)
#   * match-detail 의 match_map 이 'A보급창고'(방어적으로 'A보급'·'에이보급' 포함)인 판만 집계한다.
#     제3보급창고·프로방스 등 다른 맵은 조회해도 버린다.
#   * 후보를 키 개수 × 4 병렬 배치로 확인하다 A보급창고 20판이 채워지면 즉시 멈춘다.
#     (다른 맵만 있는 유저도 무한 호출되지 않게 상세 확인은 최대 NEXON_MAX_DETAIL_CHECKS 판)
#   * urllib.request 대신 discord.py 에 함께 들어 있는 aiohttp.ClientSession(Keep-Alive 커넥션 풀,
#     타임아웃 10초)을 재사용해 매 요청 TCP+TLS 핸드셰이크 비용을 없앤다.
# - 매치 데이터는 메모리에서만 다루고 디스크 캐시 파일은 만들지 않는다.

NEXON_API_BASE = "https://open.api.nexon.com/suddenattack/v1"
NEXON_API_KEY_FILE = os.path.join(BASE_DIR, "nexon_api_key.txt")
NEXON_MATCH_MODE = "폭파미션"       # /match 1회 호출용 모드 (A보급창고가 폭파미션 맵)
NEXON_MAP_KEYWORDS = ("a보급", "에이보급")   # match_map 에 이 글자가 들어 있으면 A보급창고로 본다
NEXON_EXCLUDED_MATCH_TYPES = ("일반전", "공방")  # 목록 단계에서 즉시 제외할 공방 유형
NEXON_RECENT_MATCHES = 20          # 최종 집계할 A보급창고 판 수
NEXON_MAX_DETAIL_CHECKS = 60       # match-detail 확인 상한 (다른 맵만 있는 유저 보호)
NEXON_TIMEOUT_SEC = 10.0
NEXON_RATE_LIMIT_PER_SEC = 4.5     # 키 하나당 초당 요청 수 (개발 단계 키 한도 초과 방지)
NEXON_MIN_INTERVAL_SEC = 0.22      # 키 하나당 요청 사이 최소 간격
NEXON_CONCURRENCY = 4              # 키 하나당 매치 상세 동시 조회 수 (키가 N개면 N*4)
NEXON_SESSION_POOL_LIMIT = 32      # aiohttp Keep-Alive 커넥션 풀 최대 연결 수
NEXON_MAX_ATTEMPTS = 3
NEXON_OUID_CACHE_TTL = 600.0
NEXON_RATE_LIMIT_CODE = "OPENAPI00007"
NEXON_BAD_KEY_CODE = "OPENAPI00005"
NEXON_KEY_COOLDOWN_SEC = 1.0       # 한도 초과를 본 키를 잠시 뒤로 미루는 시간
NEXON_BAD_KEY_COOLDOWN_SEC = 60.0  # 잘못된 키는 더 오래 뒤로 미룬다
NEXON_RETRYABLE_CODES = {"OPENAPI00001", "OPENAPI00009", "OPENAPI00010", "OPENAPI00011"}
NEXON_ERROR_TEXT = {
    "OPENAPI00001": "넥슨 API 서버에 일시적인 오류가 났어요. 잠시 후 다시 시도해 주세요.",
    "OPENAPI00002": "넥슨 API 접근 권한이 없어요. 서든어택용 API 키인지 확인해 주세요.",
    "OPENAPI00003": "유효하지 않은 요청이에요.",
    "OPENAPI00004": "요청 값이 올바르지 않거나 찾을 수 없는 대상이에요.",
    "OPENAPI00005": "NEXON Open API 키가 올바르지 않아요. 리모컨 하단 설정에서 키를 다시 확인해 주세요.",
    "OPENAPI00006": "이 키로는 이 API를 쓸 수 없어요. 서든어택 게임용 API 키인지 확인해 주세요.",
    "OPENAPI00007": "넥슨 API 호출 한도를 넘었어요. 잠시 후 다시 시도해 주세요.",
    "OPENAPI00009": "넥슨이 데이터를 준비 중이에요. 잠시 후 다시 시도해 주세요.",
    "OPENAPI00010": "서든어택이 점검 중이에요. 점검이 끝난 뒤 다시 시도해 주세요.",
    "OPENAPI00011": "넥슨 API가 점검 중이에요. 잠시 후 다시 시도해 주세요.",
}


class NexonApiError(Exception):
    """!!조회 중 사용자에게 그대로 보여 줄 한국어 메시지를 담은 오류."""

    def __init__(self, message: str, code: str = "", status: int = 0):
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status


# aiohttp Keep-Alive 세션: 이벤트 루프마다 하나를 만들어 모든 NEXON 요청이 재사용한다.
_nexon_session: Optional["aiohttp.ClientSession"] = None
_nexon_session_loop: Optional[asyncio.AbstractEventLoop] = None


def _get_nexon_session() -> "aiohttp.ClientSession":
    """실행 중인 이벤트 루프에 붙은 aiohttp 세션(Keep-Alive 커넥션 풀)을 돌려준다."""
    global _nexon_session, _nexon_session_loop
    loop = asyncio.get_running_loop()
    session = _nexon_session
    if session is not None and not session.closed and _nexon_session_loop is loop:
        return session
    connector = aiohttp.TCPConnector(
        limit=NEXON_SESSION_POOL_LIMIT,
        keepalive_timeout=60.0,
        ttl_dns_cache=300,
    )
    _nexon_session = aiohttp.ClientSession(
        connector=connector,
        timeout=aiohttp.ClientTimeout(total=NEXON_TIMEOUT_SEC),
        headers={
            "Accept": "application/json",
            "User-Agent": "seonsim-music-bot/1.0",
        },
    )
    _nexon_session_loop = loop
    return _nexon_session


async def close_nexon_session() -> None:
    """봇 종료 시 aiohttp 세션(연결 풀)을 닫는다."""
    global _nexon_session, _nexon_session_loop
    session = _nexon_session
    _nexon_session = None
    _nexon_session_loop = None
    if session is not None and not session.closed:
        try:
            await session.close()
        except Exception:  # noqa: BLE001
            pass


def parse_nexon_api_keys(text: str) -> List[str]:
    """줄바꿈(\n)이나 쉼표(,)로 구분된 API 키 문자열을 정리해 목록으로 돌려준다.

    빈 줄·앞뒤 공백·따옴표·중복은 자동으로 정리한다. 키 하나만 있어도 그대로 동작한다.
    """
    keys: List[str] = []
    seen = set()
    for chunk in re.split(r"[\n,]+", text or ""):
        key = chunk.strip().strip('"').strip("'").strip()
        if not key or key in seen:
            continue
        seen.add(key)
        keys.append(key)
    return keys


def read_nexon_api_keys(path: Optional[str] = None) -> List[str]:
    """nexon_api_key.txt(또는 환경변수 NEXON_API_KEY)에서 API 키 여러 개를 읽는다.

    명령어를 칠 때마다 새로 읽으므로 리모컨에서 키를 저장하면 봇을 다시 켜지 않아도 바로 적용된다.
    기존 단일 키 파일(한 줄)과 100% 호환된다.
    """
    env_keys = parse_nexon_api_keys(os.environ.get("NEXON_API_KEY") or "")
    if env_keys:
        return env_keys
    target = path or NEXON_API_KEY_FILE
    try:
        with open(target, "r", encoding="utf-8-sig", errors="ignore") as fh:
            return parse_nexon_api_keys(fh.read())
    except OSError:
        return []


def read_nexon_api_key(path: Optional[str] = None) -> Optional[str]:
    """첫 번째 API 키 하나만 돌려준다 (기존 호출부·단일 키 호환)."""
    keys = read_nexon_api_keys(path)
    return keys[0] if keys else None


class _RateLimiter:
    """키 하나당 하나씩 두는 asyncio 초당 제한기 (요청 사이 간격을 지킨다)."""

    def __init__(self, rate_per_sec: float, min_interval: float = 0.0):
        self._interval = max(1.0 / max(0.1, float(rate_per_sec)), float(min_interval or 0.0))
        self._lock = asyncio.Lock()
        self._next_at = 0.0

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = self._next_at - now
            if wait > 0:
                await asyncio.sleep(wait)
                now = time.monotonic()
            self._next_at = max(now, self._next_at) + self._interval


class _NexonKeyRing:
    """등록된 API 키들을 라운드 로빈으로 돌려주고, 한도 초과를 본 키는 잠시 뒤로 미룬다."""

    def __init__(self, keys: List[str]):
        self.keys = list(keys)
        self._lock = threading.Lock()
        self._idx = 0
        self._cooldown: Dict[str, float] = {}

    def next_key(self, exclude: Optional[set] = None) -> Optional[str]:
        """다음 요청에 쓸 키. exclude(이번 요청에서 이미 한도 초과를 본 키)는 건너뛴다.

        쿨다운 중인 키는 먼저 피하고, 그런 키밖에 없으면 그대로 쓴다.
        쓸 수 있는 키가 하나도 없으면 None.
        """
        now = time.monotonic()
        with self._lock:
            n = len(self.keys)
            if n == 0:
                return None
            for ignore_cooldown in (False, True):
                for i in range(n):
                    key = self.keys[(self._idx + i) % n]
                    if exclude and key in exclude:
                        continue
                    if not ignore_cooldown and self._cooldown.get(key, 0.0) > now:
                        continue
                    self._idx = (self._idx + i + 1) % n
                    return key
        return None

    def mark_rate_limited(self, key: str, cooldown: float = NEXON_KEY_COOLDOWN_SEC) -> None:
        with self._lock:
            until = time.monotonic() + max(0.0, float(cooldown))
            self._cooldown[key] = max(self._cooldown.get(key, 0.0), until)


def _coerce_key_ring(api_key) -> _NexonKeyRing:
    """str(키 1개 또는 줄바꿈/쉼표 목록) · 목록 · _NexonKeyRing 을 모두 _NexonKeyRing 으로 맞춘다."""
    if isinstance(api_key, _NexonKeyRing):
        return api_key
    if isinstance(api_key, str):
        return _NexonKeyRing(parse_nexon_api_keys(api_key))
    if isinstance(api_key, (list, tuple, set)):
        keys: List[str] = []
        seen = set()
        for item in api_key:
            for key in parse_nexon_api_keys(str(item)):
                if key not in seen:
                    seen.add(key)
                    keys.append(key)
        return _NexonKeyRing(keys)
    return _NexonKeyRing([])


_nexon_limiters: Dict[str, Tuple[object, _RateLimiter]] = {}
_nexon_limiters_lock = threading.Lock()
_nexon_ouid_cache: Dict[str, Tuple[str, float]] = {}
_nexon_ouid_lock = threading.Lock()


def _nexon_limiter_for(api_key: str) -> _RateLimiter:
    """키마다 독립된 속도제한기를 하나씩 만들어 돌려준다 (이벤트 루프가 바뀌면 새로 만든다)."""
    loop = asyncio.get_running_loop()
    with _nexon_limiters_lock:
        entry = _nexon_limiters.get(api_key)
        if entry is None or entry[0] is not loop:
            limiter = _RateLimiter(NEXON_RATE_LIMIT_PER_SEC, NEXON_MIN_INTERVAL_SEC)
            _nexon_limiters[api_key] = (loop, limiter)
            return limiter
        return entry[1]


def _nexon_map_matches(match_map: object) -> bool:
    """match_map 이 A보급창고인지 판정한다 (방어적으로 'A보급'·'에이보급' 포함 허용)."""
    text = str(match_map or "").strip().casefold()
    if not text:
        return False
    return any(word in text for word in NEXON_MAP_KEYWORDS)


def _nexon_is_public_match_type(match_type: object) -> bool:
    """목록 단계에서 뺄 공방(일반전·공방) 유형인지. 빈 값은 상세로 넘겨 확인한다."""
    text = str(match_type or "").strip()
    if not text:
        return False
    return any(word in text for word in NEXON_EXCLUDED_MATCH_TYPES)


def _nexon_error_info(raw: bytes) -> Tuple[str, str]:
    """넥슨 오류 응답 {"error": {"name": ..., "message": ...}} 에서 코드·설명을 꺼낸다."""
    try:
        data = json.loads(raw.decode("utf-8", errors="replace"))
    except Exception:  # noqa: BLE001
        return "", ""
    if not isinstance(data, dict):
        return "", ""
    err = data.get("error") if isinstance(data.get("error"), dict) else data
    return str(err.get("name") or ""), str(err.get("message") or "")


async def _nexon_http_json(url: str, api_key: str) -> dict:
    """NEXON Open API GET 한 번 호출 (aiohttp Keep-Alive 세션 재사용). 실패하면 코드·상태가 담긴 NexonApiError."""
    session = _get_nexon_session()
    try:
        async with session.get(url, headers={"x-nxopen-api-key": api_key}) as resp:
            status = int(resp.status)
            raw = await resp.read()
    except NexonApiError:
        raise
    except asyncio.TimeoutError as exc:
        raise NexonApiError(
            "넥슨 API 응답이 시간 초과됐어요. 잠시 후 다시 시도해 주세요."
        ) from exc
    except aiohttp.ClientError as exc:
        raise NexonApiError(
            "넥슨 API에 연결하지 못했어요. 인터넷 연결을 확인하고 잠시 후 다시 시도해 주세요."
        ) from exc
    except Exception as exc:  # noqa: BLE001 - 연결 오류·깨진 응답
        raise NexonApiError(
            "넥슨 API에 연결하지 못했어요. 인터넷 연결을 확인하고 잠시 후 다시 시도해 주세요."
        ) from exc

    if status >= 400:
        code, _detail = _nexon_error_info(raw)
        message = NEXON_ERROR_TEXT.get(code) or (
            f"넥슨 API 오류가 났어요 ({code or status}). 잠시 후 다시 시도해 주세요."
        )
        raise NexonApiError(message, code, status)

    try:
        data = json.loads(raw.decode("utf-8", errors="replace"))
    except Exception as exc:  # noqa: BLE001
        raise NexonApiError(
            "넥슨 API 응답을 읽지 못했어요. 잠시 후 다시 시도해 주세요."
        ) from exc
    if not isinstance(data, dict):
        raise NexonApiError("넥슨 API 응답 형식이 예상과 달라요.")
    return data


async def _nexon_get_json(path: str, params: Dict[str, str], api_key) -> dict:
    """NEXON Open API GET 요청(async). 등록된 여러 키에 분산하고 한도 초과 키는 즉시 폴백한다.

    - api_key 에 키 문자열·목록·_NexonKeyRing 어느 것을 넘겨도 된다.
    - 요청마다 속도제한기가 있는 키를 라운드 로빈으로 골라, 키가 N개면 초당 N*4.5회까지 나온다.
    - 특정 키가 429/OPENAPI00007 이면 즉시 다른 남은 키로 재시도한다.
    - 모든 키가 한도 초과(또는 사용 불가)일 때만 오류를 돌려준다.
    """
    ring = _coerce_key_ring(api_key)
    if not ring.keys:
        raise NexonApiError(
            "NEXON Open API 키가 아직 없어요. 공기계 리모컨 하단 설정 '📱 접속 주소 · 고정 도메인 설정' 안의 "
            "서든어택 API 키 칸에 키를 저장해 주세요."
        )
    base = str(NEXON_API_BASE).rstrip("/")
    query = urllib.parse.urlencode(params)
    url = f"{base}{path}" + (f"?{query}" if query else "")
    exhausted: set = set()  # 이번 요청에서 한도 초과·잘못된 키로 확인된 키
    rate_limit_error: Optional[NexonApiError] = None
    other_error: Optional[NexonApiError] = None
    transient_attempt = 0
    while True:
        key = ring.next_key(exclude=exhausted)
        if key is None:
            # 모든 키가 한도 초과일 때만 한도 초과 안내를 돌려준다.
            if rate_limit_error is not None:
                raise rate_limit_error
            if other_error is not None:
                raise other_error
            raise NexonApiError(
                NEXON_ERROR_TEXT[NEXON_RATE_LIMIT_CODE], NEXON_RATE_LIMIT_CODE, 429
            )
        await _nexon_limiter_for(key).acquire()
        try:
            return await _nexon_http_json(url, key)
        except NexonApiError as exc:
            if exc.status == 429 or exc.code == NEXON_RATE_LIMIT_CODE:
                # 이 키는 한도 초과 → 같은 키로 기다렸다 재시도하지 않고 바로 다른 키로 폴백
                ring.mark_rate_limited(key)
                exhausted.add(key)
                rate_limit_error = exc
                continue
            if exc.code == NEXON_BAD_KEY_CODE:
                # 잘못된 키도 다른 키가 남아 있으면 그 키로 이어 간다
                ring.mark_rate_limited(key, NEXON_BAD_KEY_COOLDOWN_SEC)
                exhausted.add(key)
                other_error = exc
                continue
            if exc.code in NEXON_RETRYABLE_CODES or exc.status == 0:
                transient_attempt += 1
                if transient_attempt < NEXON_MAX_ATTEMPTS:
                    await asyncio.sleep(0.8 * (2 ** (transient_attempt - 1)) + random.random() * 0.3)
                    continue
            raise


async def nexon_get_ouid(nickname: str, api_key: str, *, use_cache: bool = True) -> str:
    """닉네임 → 계정 식별자(ouid). 10분 동안 기억해 같은 닉네임은 다시 묻지 않는다."""
    name = (nickname or "").strip()
    key = name.casefold()
    if use_cache:
        with _nexon_ouid_lock:
            cached = _nexon_ouid_cache.get(key)
        if cached and time.monotonic() - cached[1] < NEXON_OUID_CACHE_TTL:
            return cached[0]
    try:
        data = await _nexon_get_json("/id", {"user_name": name}, api_key)
    except NexonApiError as exc:
        if exc.code in ("OPENAPI00003", "OPENAPI00004"):
            raise NexonApiError(
                f"'{name}' 닉네임을 찾을 수 없어요. 대소문자·띄어쓰기를 확인하고 다시 입력해 주세요.",
                exc.code,
                exc.status,
            ) from exc
        raise
    ouid = str(data.get("ouid") or "").strip()
    if not ouid:
        raise NexonApiError(
            f"'{name}' 닉네임을 찾을 수 없어요. 대소문자·띄어쓰기를 확인하고 다시 입력해 주세요."
        )
    if use_cache:
        with _nexon_ouid_lock:
            _nexon_ouid_cache[key] = (ouid, time.monotonic())
    return ouid


async def nexon_get_recent_summaries(
    ouid: str,
    api_key,
    limit: Optional[int] = None,
) -> List[dict]:
    """폭파미션 매치 목록을 1회만 받아 최신순 후보를 돌려준다.

    공방(일반전·공방)은 여기 목록 단계에서 즉시 뺀다(match-detail 호출 안 함).
    match_type 이 빈 값인 항목은 일단 통과시켜 상세에서 확인한다.
    """
    data = await _nexon_get_json(
        "/match",
        {"ouid": ouid, "match_mode": NEXON_MATCH_MODE},
        api_key,
    )
    items = data.get("match")
    if not isinstance(items, list):
        return []
    seen = set()
    candidates: List[dict] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("match_id") or "").strip()
        if not mid or mid in seen:
            continue
        seen.add(mid)
        match_type = str(item.get("match_type") or "").strip()
        if _nexon_is_public_match_type(match_type):
            continue
        entry = dict(item)
        if not entry.get("match_mode"):
            entry["match_mode"] = NEXON_MATCH_MODE
        candidates.append(entry)
    candidates.sort(
        key=lambda m: (str(m.get("date_match") or ""), str(m.get("match_id") or "")),
        reverse=True,
    )
    if limit is not None:
        return candidates[:max(0, int(limit))]
    return candidates


async def nexon_collect_abogup_details(
    candidates: List[dict],
    api_key,
    limit: int = NEXON_RECENT_MATCHES,
) -> Tuple[List[dict], Dict[str, dict], int]:
    """후보를 키 개수 × 4 병렬 배치로 match-detail 확인해 A보급창고 판만 최대 limit 판 모은다.

    - 후보는 최신순이며 이미 공방(일반전)이 빠진 목록이다.
    - match_map 이 A보급창고가 아닌 판(제3보급창고·프로방스 등)은 버린다.
    - A보급창고가 limit 판 채워지면 남은 후보는 확인하지 않고 즉시 멈춘다.
    - 상세 확인은 전체 최대 NEXON_MAX_DETAIL_CHECKS 판까지만 한다.
    """
    selected: List[dict] = []
    details: Dict[str, dict] = {}
    if not candidates or limit <= 0:
        return selected, details, 0
    ring = _coerce_key_ring(api_key)
    key_count = max(1, len(ring.keys))
    batch_size = max(1, NEXON_CONCURRENCY * key_count)
    capped = candidates[:NEXON_MAX_DETAIL_CHECKS]
    by_id: Dict[str, dict] = {}
    order: List[str] = []
    for item in capped:
        mid = str(item.get("match_id") or "").strip()
        if mid and mid not in by_id:
            by_id[mid] = item
            order.append(mid)
    checked = 0
    ok_details = 0
    rate_limit_errors: List[NexonApiError] = []
    other_errors: List[NexonApiError] = []
    idx = 0
    total = len(order)
    while idx < total and len(selected) < limit:
        batch_ids = order[idx: idx + batch_size]
        idx += len(batch_ids)
        checked += len(batch_ids)
        results = await asyncio.gather(
            *[_nexon_get_json("/match-detail", {"match_id": mid}, ring) for mid in batch_ids],
            return_exceptions=True,
        )
        for mid, res in zip(batch_ids, results):
            if isinstance(res, NexonApiError):
                if res.status == 429 or res.code == NEXON_RATE_LIMIT_CODE:
                    rate_limit_errors.append(res)
                else:
                    other_errors.append(res)
                logger.debug("매치 상세 조회 실패(%s): %s", mid, res)
                continue
            if isinstance(res, BaseException):
                logger.debug("매치 상세 조회 실패(%s): %s", mid, res)
                continue
            if not isinstance(res, dict):
                continue
            ok_details += 1
            if not _nexon_map_matches(res.get("match_map")):
                continue
            details[mid] = res
            selected.append(by_id[mid])
            if len(selected) >= limit:
                break
    if ok_details == 0:
        # 한 판도 상세를 못 받았으면 조용히 '기록 없음'으로 넘기지 않고 실제 오류를 올린다.
        if rate_limit_errors:
            raise rate_limit_errors[0]
        if other_errors:
            raise other_errors[0]
    return selected, details, checked


def _to_int(value: object) -> int:
    try:
        if isinstance(value, bool):
            return int(value)
        if value is None or value == "":
            return 0
        return int(float(str(value).replace(",", "").strip()))
    except (TypeError, ValueError):
        return 0


def _to_float(value: object) -> float:
    try:
        if isinstance(value, bool):
            return float(int(value))
        if value is None or value == "":
            return 0.0
        return float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return 0.0


def _pick_participant(detail: Optional[dict], nickname: str) -> Optional[dict]:
    """매치 상세의 참가자 목록에서 조회한 닉네임의 줄을 찾는다 (정확히 일치 → 대소문자 무시)."""
    if not isinstance(detail, dict):
        return None
    rows = detail.get("match_detail")
    if not isinstance(rows, list):
        return None
    want = (nickname or "").strip()
    want_cf = want.casefold()
    fallback = None
    for row in rows:
        if not isinstance(row, dict):
            continue
        name = str(row.get("user_name") or "").strip()
        if name == want:
            return row
        if fallback is None and name.casefold() == want_cf:
            fallback = row
    return fallback


def aggregate_suddenattack_stats(
    nickname: str,
    ouid: str,
    summaries: List[dict],
    details: Dict[str, dict],
    limit: int = NEXON_RECENT_MATCHES,
) -> dict:
    """매치 목록 요약과 매치 상세 기록을 합쳐 최근 limit 판 통계를 만든다.

    - 킬·데스·어시·승패는 상세의 참가자 줄에서, 상세가 없으면 목록 요약 값으로 채운다.
    - 헤드샷(%) = 헤드샷 / 킬, 킬뎃(%) = 킬 / (킬 + 데스) — 기존 PC 전적표(seonsim_report)와 같은 기준.
    - 방어적으로, 상세에 match_map 이 있는데 A보급창고가 아니면 그 판은 빼고 집계한다.
    """
    stats: dict = {
        "nickname": nickname,
        "ouid": ouid,
        "games": 0,
        "wins": 0,
        "losses": 0,
        "draws": 0,
        "no_result": 0,
        "kills": 0,
        "deaths": 0,
        "assists": 0,
        "headshots": 0,
        "damage_total": 0.0,
        "damage_games": 0,
        "detail_missing": 0,
        "modes": {},
        "matches": [],
    }
    for summary in (summaries or [])[:limit]:
        if not isinstance(summary, dict):
            continue
        mid = str(summary.get("match_id") or "").strip()
        if not mid:
            continue
        detail = details.get(mid) if isinstance(details, dict) else None
        if isinstance(detail, dict):
            detail_map = detail.get("match_map")
            if detail_map and not _nexon_map_matches(detail_map):
                continue
        row = _pick_participant(detail, nickname)
        kill = _to_int((row or {}).get("kill", summary.get("kill")))
        death = _to_int((row or {}).get("death", summary.get("death")))
        assist = _to_int((row or {}).get("assist", summary.get("assist")))
        headshot = _to_int(row.get("headshot")) if row else 0
        damage = _to_float(row.get("damage")) if row else 0.0
        result = str(
            (row.get("match_result") if row else None)
            or summary.get("match_result")
            or ""
        ).strip()
        mode = str(summary.get("match_mode") or (detail or {}).get("match_mode") or "").strip()
        stats["games"] += 1
        if result == "1":
            stats["wins"] += 1
        elif result == "2":
            stats["losses"] += 1
        elif result == "3":
            stats["draws"] += 1
        else:
            stats["no_result"] += 1
        stats["kills"] += kill
        stats["deaths"] += death
        stats["assists"] += assist
        if row:
            stats["headshots"] += headshot
            stats["damage_total"] += damage
            stats["damage_games"] += 1
        else:
            stats["detail_missing"] += 1
        if mode:
            stats["modes"][mode] = stats["modes"].get(mode, 0) + 1
        stats["matches"].append({
            "match_id": mid,
            "date_match": str(summary.get("date_match") or ""),
            "match_mode": mode,
            "match_type": str(summary.get("match_type") or (detail or {}).get("match_type") or ""),
            "match_map": str((detail or {}).get("match_map") or ""),
            "match_result": result,
            "kill": kill,
            "death": death,
            "assist": assist,
            "headshot": headshot if row else None,
            "damage": damage if row else None,
        })
    games = stats["games"]
    kills, deaths = stats["kills"], stats["deaths"]
    stats["kill_death_pct"] = (kills / (kills + deaths) * 100.0) if (kills + deaths) else 0.0
    stats["kd_ratio"] = (kills / deaths) if deaths else float(kills)
    stats["headshot_pct"] = (stats["headshots"] / kills * 100.0) if kills else 0.0
    decided = stats["wins"] + stats["losses"] + stats["draws"]
    stats["decided"] = decided
    stats["win_rate"] = (stats["wins"] / decided * 100.0) if decided else None
    stats["avg_kills"] = (kills / games) if games else 0.0
    stats["avg_deaths"] = (deaths / games) if games else 0.0
    stats["avg_assist"] = (stats["assists"] / games) if games else 0.0
    stats["avg_damage"] = (stats["damage_total"] / stats["damage_games"]) if stats["damage_games"] else None
    return stats


async def fetch_suddenattack_recent(
    nickname: str,
    api_key=None,
    limit: int = NEXON_RECENT_MATCHES,
    *,
    use_cache: bool = True,
) -> dict:
    """닉네임 하나로 ouid → 폭파미션 매치 목록 1회 → A보급창고 상세 확인까지 마쳐 최근 limit 판 통계를 돌려준다.

    v22: api_key 에 단일 키 문자열·여러 키 문자열(줄바꿈/쉼표)·키 목록·None 을 넘길 수 있고,
    None 이면 nexon_api_key.txt 에 저장된 모든 키를 읽는다. 전 과정이 async(aiohttp)로 돌아간다.
    """
    name = (nickname or "").strip()
    if not name:
        raise NexonApiError("사용법: `!!조회 <닉네임>` — 조회할 닉네임을 함께 입력해 주세요.")
    key_source = api_key if api_key is not None else read_nexon_api_keys()
    ring = _coerce_key_ring(key_source)
    if not ring.keys:
        raise NexonApiError(
            "NEXON Open API 키가 아직 없어요. 공기계 리모컨 하단 설정 '📱 접속 주소 · 고정 도메인 설정' 안의 "
            "서든어택 API 키 칸에 키를 저장해 주세요."
        )
    ouid = await nexon_get_ouid(name, ring, use_cache=use_cache)
    candidates = await nexon_get_recent_summaries(ouid, ring, limit=NEXON_MAX_DETAIL_CHECKS)
    if not candidates:
        raise NexonApiError(
            f"'{name}' 님의 최근 서든어택 기록 중 공방을 뺀 경기가 없어요. "
            "최근에 플레이하지 않았거나 기록이 아직 반영되지 않았어요(게임 데이터는 평균 10분 후 반영)."
        )
    selected, details, checked = await nexon_collect_abogup_details(candidates, ring, limit)
    if not selected:
        raise NexonApiError(
            f"'{name}' 님의 최근 경기 {checked}판을 확인했지만 A보급창고 경기가 없어요. "
            "A보급창고에서 클랜전·랭크전을 뛴 뒤 다시 조회해 주세요."
        )
    return aggregate_suddenattack_stats(name, ouid, selected, details, limit)


# --------------------------------------------------------------------------
# 7. 임베드(안내 카드) 만들기
# --------------------------------------------------------------------------

def build_help_embed() -> discord.Embed:
    p = COMMAND_PREFIX
    embed = discord.Embed(
        title=f"🎵 {BOT_NAME} 명령어 도움말",
        description=(
            f"접두사는 `{p}` 예요. 언제든 `{p}명령어` · `{p}도움말` · `{p}help` 로 다시 볼 수 있어요.\n"
            f"예) `{p}재생 아이유 밤편지`"
        ),
        color=0x5865F2,
    )
    embed.add_field(
        name=f"▶️ `{p}재생 <노래제목 또는 유튜브링크>`",
        value=(
            "음성 채널에 들어가서 노래를 틀어요. 이미 재생 중이면 대기열에 추가돼요.\n"
            f"예) `{p}재생 뉴진스 디토` / `{p}재생 https://youtu.be/...`\n"
            f"별칭: `{p}p`, `{p}play`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"🍈 `{p}멜론 [개수]`",
        value=(
            "멜론 실시간 TOP 100 차트를 불러와 유튜브에서 찾아 차례대로 대기열에 넣어요.\n"
            f"예) `{p}멜론` (기본 {DEFAULT_MELON_COUNT}곡) / `{p}멜론 20` (최대 {MAX_MELON_COUNT}곡)\n"
            f"별칭: `{p}멜론차트`, `{p}melon`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"⏭️ `{p}스킵`",
        value=f"현재 곡을 건너뛰고 다음 곡을 틀어요.\n별칭: `{p}skip`, `{p}넘기기`, `{p}다음곡`",
        inline=False,
    )
    embed.add_field(
        name=f"⏹️ `{p}정지`",
        value=f"재생을 멈추고 대기열을 비운 뒤 음성 채널에서 나가요.\n별칭: `{p}stop`",
        inline=False,
    )
    embed.add_field(
        name=f"⏸️ `{p}일시정지` / `{p}다시재생`",
        value=(
            "일시정지하고 이어서 재생해요.\n"
            f"예) `{p}일시정지` → `{p}다시재생` / 별칭: `{p}pause`, `{p}resume`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"🎶 `{p}대기열`",
        value=f"지금 재생 중인 곡과 대기열 목록을 보여줘요.\n별칭: `{p}queue`, `{p}list`",
        inline=False,
    )
    embed.add_field(
        name=f"🔁 `{p}반복`",
        value=(
            f"반복 모드를 바꿔요: 꺼짐 → 현재 곡 반복 → 전체 반복\n"
            f"예) `{p}반복` / `{p}반복 곡` / `{p}반복 전체` / `{p}반복 끄기` · 별칭: `{p}repeat`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"🔊 `{p}볼륨 <0~100>`",
        value=(
            f"볼륨을 조절해요. 기본은 {DEFAULT_VOLUME}% 예요.\n"
            f"예) `{p}볼륨 50` / 별칭: `{p}vol`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"⏩ `{p}광고스킵`",
        value=(
            "인트로·광고 자동 스킵을 켜고 꺼요. (기본 켜짐)\n"
            "켜져 있으면 영상 맨 앞 인트로/광고 구간을 건너뛰고 바로 노래부터 재생해요.\n"
            f"예) `{p}광고스킵` (토글) / `{p}광고스킵 켜기` / `{p}광고스킵 끄기` · 별칭: `{p}스킵모드`"
        ),
        inline=False,
    )
    embed.add_field(
        name=f"🎮 `{p}조회 <닉네임>`",
        value=(
            "서든어택 A보급창고 최근 20판(공방 제외·클랜전/랭크전)을 1줄로 요약해요.\n"
            f"예) `{p}조회 선심` → `20판-선심 228킬 143데스 61.5% 헤드샷 8.8%`\n"
            f"별칭: `{p}전적`, `{p}전적조회`, `{p}lookup` · 여러 명을 연달아 쳐도 한 명씩 차례대로 조회해요."
        ),
        inline=False,
    )
    embed.add_field(
        name=f"❓ `{p}명령어` · `{p}도움말` · `{p}help`",
        value="이 명령어 도움말을 보여줘요.",
        inline=False,
    )
    embed.add_field(
        name="🎛️ 버튼 리모컨",
        value=(
            "노래가 시작되면 나오는 '지금 재생 중' 카드 아래 버튼으로도 조작할 수 있어요.\n"
            "⏯️ 재생/일시정지 · ⏭️ 스킵 · ⏹️ 정지 · 🔁 반복 · ⏩ 인트로스킵"
        ),
        inline=False,
    )
    embed.set_footer(text="노래가 없으면 5분 뒤, 봇 혼자 남아도 5분 뒤 자동으로 나가요.")
    return embed


def build_now_playing_embed(track: Track, player: "GuildPlayer") -> discord.Embed:
    embed = discord.Embed(
        title="🎵 지금 재생 중",
        description=_md_link(track.title, track.url),
        color=0x1DB954,
    )
    embed.add_field(name="길이", value=format_duration(track.duration), inline=True)
    if track.requester:
        embed.add_field(name="신청", value=shorten(track.requester, 40), inline=True)
    embed.add_field(name="대기열", value=f"{len(player.queue)}곡", inline=True)
    embed.add_field(name="볼륨", value=f"{player.volume_percent}%", inline=True)
    embed.add_field(
        name="반복",
        value=REPEAT_LABELS.get(player.repeat, player.repeat),
        inline=True,
    )
    if track.skip_seconds:
        embed.add_field(
            name="인트로 스킵",
            value=f"`{format_duration(int(track.skip_seconds))}` 부터 재생",
            inline=True,
        )
    if track.thumbnail:
        embed.set_thumbnail(url=track.thumbnail)
    return embed


def build_queue_embed(player: "GuildPlayer") -> discord.Embed:
    embed = discord.Embed(title="🎶 대기열", color=0x5865F2)
    if player.current is not None:
        cur = player.current
        embed.add_field(
            name="지금 재생 중",
            value=f"{_md_link(shorten(cur.title, 80), cur.url)}\n`{format_duration(cur.duration)}`",
            inline=False,
        )
    else:
        embed.add_field(name="지금 재생 중", value="없음", inline=False)

    if player.queue:
        items = list(player.queue)
        lines = []
        for idx, tr in enumerate(items[:MAX_QUEUE_DISPLAY], start=1):
            lines.append(
                f"`{idx:02d}` {_md_link(shorten(tr.title, 55), tr.url)} `{format_duration(tr.duration)}`"
            )
        if len(items) > MAX_QUEUE_DISPLAY:
            lines.append(f"… 외 {len(items) - MAX_QUEUE_DISPLAY}곡")
        value = "\n".join(lines)
        if len(value) > 1024:
            value = value[:1020] + "…"
        embed.add_field(name=f"다음 곡 ({len(items)}곡)", value=value, inline=False)
    else:
        embed.add_field(name="다음 곡", value="없음", inline=False)

    known = [t.duration for t in player.queue if t.duration]
    if known:
        embed.add_field(name="대기열 남은 시간", value=format_duration(sum(known)), inline=True)
    embed.add_field(
        name="반복", value=REPEAT_LABELS.get(player.repeat, player.repeat), inline=True
    )
    embed.add_field(name="볼륨", value=f"{player.volume_percent}%", inline=True)
    return embed


def format_lookup_summary(result: dict) -> str:
    """!!조회 결과를 초간단 1줄 요약으로 만든다.

    형식: '{games}판-{nickname} {kills}킬 {deaths}데스 {kd_pct:.1f}% 헤드샷 {hs_pct:.1f}%'
    예: '20판-서운행 228킬 143데스 61.5% 헤드샷 8.8%'
    """
    games = int(result.get("games") or 0)
    nickname = str(result.get("nickname") or "").strip()
    kills = int(result.get("kills") or 0)
    deaths = int(result.get("deaths") or 0)
    kd_pct = float(result.get("kill_death_pct") or 0.0)
    hs_pct = float(result.get("headshot_pct") or 0.0)
    return f"{games}판-{nickname} {kills}킬 {deaths}데스 {kd_pct:.1f}% 헤드샷 {hs_pct:.1f}%"


def build_lookup_embed(result: dict) -> discord.Embed:
    """!!조회 결과를 디스코드 임베드 카드로 만든다."""
    games = int(result.get("games") or 0)
    nickname = result.get("nickname") or "?"
    embed = discord.Embed(
        title=f"🎮 {shorten(nickname, 60)} · 최근 {games}판 서든어택 전적",
        color=0x22C55E,
    )
    embed.add_field(
        name="⚔️ 킬 / 데스 / 어시",
        value=(
            f"**{result.get('kills', 0):,}** / **{result.get('deaths', 0):,}** / "
            f"{result.get('assists', 0):,}"
        ),
        inline=True,
    )
    embed.add_field(
        name="🎯 킬뎃",
        value=f"**{result.get('kill_death_pct', 0.0):.1f}%** (K/D {result.get('kd_ratio', 0.0):.2f})",
        inline=True,
    )
    embed.add_field(
        name="💀 헤드샷",
        value=f"**{result.get('headshot_pct', 0.0):.1f}%** ({result.get('headshots', 0):,}회)",
        inline=True,
    )
    if result.get("win_rate") is None:
        wr_value = f"- (승패 기록 없는 모드만 {games}판)"
    else:
        draw_txt = f" 무 {result.get('draws', 0)}" if result.get("draws") else ""
        wr_value = (
            f"**{result['win_rate']:.1f}%** "
            f"({result.get('wins', 0)}승 {result.get('losses', 0)}패{draw_txt})"
        )
    embed.add_field(name="🏆 승률", value=wr_value, inline=True)
    avg_damage = result.get("avg_damage")
    embed.add_field(
        name="💥 평균 딜량",
        value=(f"**{avg_damage:,.0f}**" if avg_damage is not None else "-"),
        inline=True,
    )
    embed.add_field(
        name="🤝 평균 어시",
        value=f"**{result.get('avg_assist', 0.0):.1f}**",
        inline=True,
    )
    modes = result.get("modes") or {}
    if modes:
        order = sorted(modes.items(), key=lambda kv: (-kv[1], kv[0]))
        embed.add_field(
            name="🗺️ 모드",
            value=shorten(" · ".join(f"{m} {c}판" for m, c in order), 200),
            inline=False,
        )
    footer = "넥슨 Open API 기준 · 게임 데이터는 평균 10분 후 반영"
    if result.get("detail_missing"):
        footer += f" · 상세 누락 {result['detail_missing']}판"
    embed.set_footer(text=footer)
    return embed


# --------------------------------------------------------------------------
# 7-1. 지터 보정 오디오 소스 (v23: 노래 속도가 빨랐다 느렸다 하는 문제)
# --------------------------------------------------------------------------
# discord.py AudioPlayer 는 `_start + 0.02*loops` 절대 시각 기준으로 20ms 프레임을 보내는데,
# 안드로이드 공기계(proot 우분투)에서 CPU·GIL·타이머 지터로 sleep 이 늦게 끝나면
# 밀린 프레임을 delay=0 으로 한꺼번에 몰아 보낸다(따라잡기).
# 디스코드 클라이언트는 이 몰아친 패킷을 버퍼에서 건너뛰며 빨라졌다 느려졌다 해진다.
# 그래서 read() 에서 20ms 간격을 직접 지켜, 늦었을 때는 몰아 보내지 않고
# 그 시점부터 다시 20ms 간격으로 이어 보낸다(평균 재생 속도 1.0배 유지).

class PacedPCMVolumeTransformer(discord.PCMVolumeTransformer):
    FRAME_SECONDS = 0.02          # discord.py AudioPlayer.DELAY (20ms = 3840바이트 s16le 스테레오)
    RESYNC_LAG_SECONDS = 0.010    # 10ms 넘게 늦으면 따라잡기 안 하고 지금부터 다시 20ms 간격

    def __init__(self, original, volume: float = 1.0):
        super().__init__(original, volume=volume)
        self._next_due: Optional[float] = None

    def reset_pacing(self) -> None:
        self._next_due = None

    def _pace(self) -> None:
        now = time.monotonic()
        due = self._next_due
        if due is None:
            self._next_due = now + self.FRAME_SECONDS
            return
        wait = due - now
        if wait > 0.0015:
            time.sleep(wait)
            now = time.monotonic()
        lag = now - due
        if lag > self.RESYNC_LAG_SECONDS:
            self._next_due = now + self.FRAME_SECONDS
        else:
            self._next_due = due + self.FRAME_SECONDS

    def read(self) -> bytes:
        self._pace()
        data = super().read()
        if not data:
            self._next_due = None
            return data
        now = time.monotonic()
        if self._next_due is not None and now - self._next_due > self.RESYNC_LAG_SECONDS:
            # 파이프가 비어 read 가 막혔다가 늦게 돌아온 경우: 이 프레임을 보낸 지금부터 다시 20ms 간격
            self._next_due = now + self.FRAME_SECONDS
        return data


# --------------------------------------------------------------------------
# 8. 길드(서버)별 재생 상태
# --------------------------------------------------------------------------

class GuildPlayer:
    """서버 하나의 대기열·반복·볼륨·음성 상태를 들고 있다."""

    def __init__(self, guild_id: int):
        self.guild_id = guild_id
        self.queue: Deque[Track] = deque()
        self.history: Deque[Track] = deque()
        self.current: Optional[Track] = None
        self.volume: float = DEFAULT_VOLUME / 100.0
        self.repeat: str = REPEAT_OFF
        self.ad_skip: bool = True     # 인트로·광고 자동 스킵 (기본 켜짐)
        self.text_channel = None      # 안내 메시지를 보낼 채팅 채널
        self.voice_channel = None     # 봇이 들어가야 할 음성 채널
        self.source = None            # PCMVolumeTransformer (볼륨 조절용)
        self.generation: int = 0      # 곡이 바뀔 때마다 올려서 예전 after 콜백 무시
        self.lock = asyncio.Lock()
        self.idle_since: Optional[float] = None
        self.alone_since: Optional[float] = None
        self.ffmpeg_log: Optional[_FFmpegLogSink] = None   # 지금 곡 FFmpeg stderr 버퍼
        self.playback_started_at: Optional[float] = None   # 지금 곡을 실제로 재생 시작한 시각

    @property
    def volume_percent(self) -> int:
        return int(round(self.volume * 100))

    def set_volume(self, value: float) -> None:
        self.volume = max(0.0, min(1.0, float(value)))
        if self.source is not None:
            try:
                self.source.volume = self.volume
            except Exception:
                pass

    def next_track(self, *, finished: bool) -> Optional[Track]:
        """
        다음에 재생할 곡을 고른다.
        - finished=True  : 곡이 끝까지 재생됐을 때 (현재 곡 반복이면 같은 곡 다시)
        - finished=False : 스킵·재생 실패 등으로 건너뛸 때 (같은 곡 반복 안 함)
        """
        if self.repeat == REPEAT_ONE and finished and self.current is not None:
            return self.current

        if self.current is not None:
            if self.repeat == REPEAT_ALL:
                self.history.append(self.current)
            self.current = None

        if not self.queue and self.repeat == REPEAT_ALL and self.history:
            self.queue.extend(self.history)
            self.history.clear()

        if self.queue:
            self.current = self.queue.popleft()
            return self.current

        self.history.clear()
        return None

    def set_repeat(self, mode: str) -> None:
        self.repeat = mode if mode in REPEAT_LABELS else REPEAT_OFF
        if self.repeat != REPEAT_ALL:
            self.history.clear()

    def cycle_repeat(self) -> str:
        order = [REPEAT_OFF, REPEAT_ONE, REPEAT_ALL]
        idx = order.index(self.repeat) if self.repeat in order else 0
        self.set_repeat(order[(idx + 1) % len(order)])
        return self.repeat

    def reset_playback(self, reset_repeat: bool = True) -> None:
        # 재생 중이던 곡과 대기열·반복 기록에 붙은 임시 음원 파일을 모두 지운다
        tracks: List[Track] = list(self.queue)
        if self.current is not None:
            tracks.append(self.current)
        tracks.extend(self.history)
        for tr in tracks:
            _cleanup_track_file(tr)
        self.queue.clear()
        self.history.clear()
        self.current = None
        self.source = None
        self.ffmpeg_log = None
        self.playback_started_at = None
        self.idle_since = None
        self.alone_since = None
        if reset_repeat:
            self.repeat = REPEAT_OFF


def parse_repeat_arg(arg: str) -> Optional[str]:
    text = (arg or "").strip().lower().replace(" ", "")
    if not text:
        return None
    if text in ("곡", "한곡", "현재곡", "one", "1", "single"):
        return REPEAT_ONE
    if text in ("전체", "모두", "전곡", "all", "2", "다"):
        return REPEAT_ALL
    if text in ("끄기", "꺼", "없음", "off", "0", "none"):
        return REPEAT_OFF
    return None


# --------------------------------------------------------------------------
# 9. 봇 본체
# --------------------------------------------------------------------------

class VoiceConnectionError(Exception):
    pass


def _log_background_error(future) -> None:
    """백그라운드 코루틴에서 난 오류를 콘솔에 남긴다."""
    try:
        exc = future.exception()
    except Exception:
        return
    if exc is not None:
        logger.warning("곡 종료 처리 중 오류: %s", exc)


class PlayerControlsView(discord.ui.View):
    """'지금 재생 중' 임베드 아래에 붙는 클릭 리모컨 버튼 (채팅 없이 조작)."""

    def __init__(self, bot: "MusicBot", guild_id: int):
        super().__init__(timeout=None)
        self.bot = bot
        self.guild_id = guild_id

    async def _get_guild(self, interaction: discord.Interaction):
        guild = self.bot.get_guild(self.guild_id)
        if guild is None:
            try:
                await interaction.response.send_message("이 서버를 찾을 수 없어요.", ephemeral=True)
            except Exception:
                pass
            return None
        return guild

    @discord.ui.button(label="⏯️ 재생/일시정지", style=discord.ButtonStyle.secondary)
    async def pause_resume(self, interaction: discord.Interaction, button: discord.ui.Button):
        guild = await self._get_guild(interaction)
        if guild is None:
            return
        await interaction.response.defer(ephemeral=True)
        text = await self.bot.action_toggle_pause(guild)
        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="⏭️ 스킵", style=discord.ButtonStyle.secondary)
    async def skip(self, interaction: discord.Interaction, button: discord.ui.Button):
        guild = await self._get_guild(interaction)
        if guild is None:
            return
        await interaction.response.defer(ephemeral=True)
        text = await self.bot.action_skip(guild)
        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="⏹️ 정지", style=discord.ButtonStyle.danger)
    async def stop(self, interaction: discord.Interaction, button: discord.ui.Button):
        guild = await self._get_guild(interaction)
        if guild is None:
            return
        await interaction.response.defer(ephemeral=True)
        text = await self.bot.action_stop(guild)
        try:
            if interaction.message is not None:
                await interaction.message.edit(view=None)  # 정지하면 이 카드의 버튼은 뗀다
        except Exception:
            pass
        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="🔁 반복", style=discord.ButtonStyle.secondary)
    async def repeat(self, interaction: discord.Interaction, button: discord.ui.Button):
        guild = await self._get_guild(interaction)
        if guild is None:
            return
        await interaction.response.defer(ephemeral=True)
        text = await self.bot.action_cycle_repeat(guild)
        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="⏩ 인트로스킵", style=discord.ButtonStyle.secondary)
    async def ad_skip(self, interaction: discord.Interaction, button: discord.ui.Button):
        guild = await self._get_guild(interaction)
        if guild is None:
            return
        await interaction.response.defer(ephemeral=True)
        text = await self.bot.action_toggle_ad_skip(guild)
        await interaction.followup.send(text, ephemeral=True)


class MusicBot(discord.Client):
    """선심 음악봇 본체."""

    def __init__(self) -> None:
        intents = discord.Intents.default()
        intents.message_content = True  # !!재생 명령어를 읽으려면 필요
        super().__init__(intents=intents)
        self.players: Dict[int, GuildPlayer] = {}
        self.ffmpeg_path: Optional[str] = find_ffmpeg()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._monitor_task: Optional[asyncio.Task] = None
        # v44: 차단 시 자동 복구 + '마음의 숲' 자가 테스트 (중복 실행 방지)
        self._auto_recovery_running: bool = False
        self._auto_recovery_task: Optional[asyncio.Task] = None
        self._auto_recovery_channel = None

    # ---------- 수명주기 ----------

    async def setup_hook(self) -> None:
        self._loop = asyncio.get_running_loop()
        # 봇을 다시 켰을 때 지난번에 남은 임시 음원 파일이 있으면 정리한다
        try:
            removed = cleanup_music_cache()
            if removed:
                logger.info("임시 음원 캐시 정리: %d개 삭제", removed)
        except Exception as exc:  # noqa: BLE001
            logger.debug("임시 음원 캐시 정리 실패: %s", exc)
        self._monitor_task = self._loop.create_task(self._idle_monitor())

    async def on_ready(self) -> None:
        print(f"[준비완료] '{self.user}' 봇이 디스코드에 접속했어요.")
        print("이제 디스코드 서버에서  !!재생 노래제목  을 입력해 보세요. (도움말: !!도움말)")
        print("이 창을 닫으면 봇도 꺼져요. 끄려면 이 창에서 Ctrl+C 를 누르거나 창을 닫아 주세요.")
        try:
            await self.change_presence(
                activity=discord.Activity(
                    type=discord.ActivityType.listening, name="!!재생 | !!조회 | !!도움말"
                )
            )
        except Exception:
            pass

    async def close(self) -> None:
        if self._auto_recovery_task is not None:
            self._auto_recovery_task.cancel()
        if self._monitor_task is not None:
            self._monitor_task.cancel()
        for guild in list(self.guilds):
            vc = guild.voice_client
            if vc is not None:
                try:
                    vc.stop()
                except Exception:
                    pass
                try:
                    await vc.disconnect(force=True)
                except Exception:
                    pass
        # 종료할 때도 재생 중·대기열에 붙은 임시 음원 파일을 정리한다
        for player in list(self.players.values()):
            try:
                player.reset_playback()
            except Exception:
                pass
        try:
            cleanup_music_cache()
        except Exception:
            pass
        try:
            await close_nexon_session()
        except Exception:
            pass
        await super().close()

    # ---------- 메시지 받기 ----------

    async def on_message(self, message: discord.Message) -> None:
        if message.author.bot or self.user is None or message.author.id == self.user.id:
            return
        parsed = parse_command(message.content)
        if parsed is None:
            return
        word, arg = parsed
        key = resolve_command(word)
        if key is None:
            try:
                await message.channel.send(
                    f"❓ 모르는 명령어예요. `{COMMAND_PREFIX}도움말` 을 쳐 보세요."
                )
            except Exception:
                pass
            return

        if message.guild is None:
            try:
                await message.channel.send("음악봇은 디스코드 서버 안에서만 쓸 수 있어요.")
            except Exception:
                pass
            return

        handler = getattr(self, f"cmd_{key}")
        try:
            await handler(message, arg)
        except Exception:  # noqa: BLE001
            logger.exception("명령 처리 중 오류 (%s)", key)
            try:
                await message.channel.send("⚠️ 처리하다가 문제가 생겼어요. 다시 한 번 시도해 주세요.")
            except Exception:
                pass

    def get_player(self, guild: discord.Guild) -> GuildPlayer:
        player = self.players.get(guild.id)
        if player is None:
            player = GuildPlayer(guild.id)
            self.players[guild.id] = player
        return player

    async def _send(self, player: GuildPlayer, content: Optional[str] = None, embed=None, view=None) -> None:
        channel = player.text_channel
        if channel is None:
            return
        try:
            kwargs = {"content": content, "embed": embed}
            if view is not None:
                kwargs["view"] = view
            await channel.send(**kwargs)
        except Exception as exc:  # noqa: BLE001
            logger.debug("메시지 전송 실패: %s", exc)

    # ---------- 음성 연결 ----------

    async def _ensure_voice(self, guild: discord.Guild, player: GuildPlayer):
        vc = guild.voice_client
        if vc is not None and vc.is_connected():
            target = player.voice_channel
            if target is not None and vc.channel is not None and vc.channel.id != target.id:
                try:
                    await vc.move_to(target)
                except Exception as exc:  # noqa: BLE001
                    raise VoiceConnectionError(
                        f"음성 채널을 옮기지 못했어요: {shorten(str(exc), 80)}"
                    ) from exc
            return vc

        target = player.voice_channel
        if target is None:
            raise VoiceConnectionError("음성 채널 정보가 없어요. 다시 `!!재생`을 입력해 주세요.")
        try:
            return await target.connect(self_deaf=True, timeout=20)
        except asyncio.TimeoutError as exc:
            raise VoiceConnectionError("음성 채널 연결 시간이 초과됐어요. 다시 시도해 주세요.") from exc
        except discord.Forbidden as exc:
            raise VoiceConnectionError(
                "봇에 '연결(Connect)' 권한이 없어요. 서버 설정에서 봇 권한을 확인해 주세요."
            ) from exc
        except discord.ClientException as exc:
            vc = guild.voice_client
            if vc is not None and vc.is_connected():
                return vc
            raise VoiceConnectionError(shorten(str(exc), 120)) from exc

    # ---------- 실제 재생 ----------

    async def _start_track(self, guild: discord.Guild, player: GuildPlayer, track: Track) -> None:
        """한 곡을 재생 시작한다. 실패하면 TrackError / VoiceConnectionError."""
        vc = await self._ensure_voice(guild, player)

        if not self.ffmpeg_path:
            raise TrackError(
                "FFmpeg 를 찾을 수 없어요. '선심_음악봇_실행.bat'으로 실행해 주세요."
            )

        loop = asyncio.get_running_loop()

        # 유튜브 스트림 주소를 FFmpeg 에 직접 넘기면 유튜브가 403 을 돌려줘 소리 없이 끝나버린다.
        # 그래서 yt-dlp 로 오디오만 임시 폴더에 내려받아 로컬 파일을 재생한다.
        local_path = track.local_path
        if isinstance(local_path, str) and os.path.isfile(local_path) and os.path.getsize(local_path) > 0:
            info: dict = {}   # 현재 곡 반복처럼 이미 받아 둔 파일을 다시 쓸 때
        else:
            local_path, info = await loop.run_in_executor(None, download_audio_track, track)
            track.local_path = local_path

        # 검색 결과에 없던 정보(제목·길이·썸네일)를 보강
        if isinstance(info, dict):
            title = info.get("title")
            if title and (not track.title or track.title == track.url):
                track.title = title
            if not track.duration and info.get("duration"):
                try:
                    track.duration = int(info.get("duration"))
                except (TypeError, ValueError):
                    pass
            if not track.thumbnail:
                track.thumbnail = pick_thumbnail(info)

        # 인트로·광고 자동 스킵: 영상 맨 앞 인트로/광고 구간이 있으면 그 끝(노래 시작)으로 -ss 로 건너뛴다
        skip_seconds: Optional[float] = None
        video_id = extract_youtube_video_id(track.url)
        if not video_id and isinstance(info, dict):
            info_id = info.get("id")
            if isinstance(info_id, str) and re.fullmatch(r"[0-9A-Za-z_-]{11}", info_id):
                video_id = info_id
        if player.ad_skip and video_id:
            try:
                skip_seconds = await loop.run_in_executor(
                    None, fetch_sponsorblock_intro_skip, video_id, track.duration
                )
            except Exception as exc:  # noqa: BLE001 - API 실패는 일반 재생으로 폴백
                logger.debug("SponsorBlock 조회 실패(%s): %s", video_id, exc)
                skip_seconds = None
        if skip_seconds is not None and skip_seconds <= 0:
            skip_seconds = None
        track.skip_seconds = skip_seconds
        ffmpeg_options = build_ffmpeg_options(skip_seconds, self.ffmpeg_path)
        # FFmpeg 가 오류를 내면 stderr 를 모아 두었다가 곡이 비정상으로 끝날 때 로그에 남긴다
        ffmpeg_log = _FFmpegLogSink()

        try:
            source = discord.FFmpegPCMAudio(
                local_path, executable=self.ffmpeg_path, stderr=ffmpeg_log, **ffmpeg_options
            )
        except Exception as exc:  # noqa: BLE001
            _cleanup_track_file(track)
            raise TrackError(f"FFmpeg 실행에 실패했어요: {shorten(str(exc), 120)}", str(exc)) from exc

        transformer = PacedPCMVolumeTransformer(source, volume=player.volume)
        player.generation += 1
        generation = player.generation
        guild_id = guild.id

        def _after(error, _generation=generation, _guild_id=guild_id):
            loop_ = self._loop
            if loop_ is None or loop_.is_closed():
                return
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._on_track_end(_guild_id, _generation, error), loop_
                )
                future.add_done_callback(_log_background_error)
            except RuntimeError:
                pass

        player.source = transformer
        player.ffmpeg_log = ffmpeg_log
        try:
            vc.play(transformer, after=_after)
        except Exception as exc:  # noqa: BLE001
            try:
                transformer.cleanup()
            except Exception:
                pass
            player.source = None
            player.ffmpeg_log = None
            _cleanup_track_file(track)
            raise TrackError(f"재생을 시작하지 못했어요: {shorten(str(exc), 120)}", str(exc)) from exc

        player.idle_since = None
        player.alone_since = None
        player.playback_started_at = time.monotonic()
        if skip_seconds:
            logger.info("[재생] %s (%s) - 인트로 %.1f초 스킵", track.title, format_duration(track.duration), skip_seconds)
        else:
            logger.info("[재생] %s (%s)", track.title, format_duration(track.duration))
        # '지금 재생 중' 카드 아래에 클릭 리모컨 버튼을 붙여 보낸다
        await self._send(
            player, embed=build_now_playing_embed(track, player), view=PlayerControlsView(self, guild.id)
        )

    async def _advance_locked(
        self, guild: discord.Guild, player: GuildPlayer, *, finished: bool
    ) -> str:
        """
        다음 곡으로 넘어간다. (player.lock 을 잡은 상태에서만 호출)
        반환값: 'played' | 'empty' | 'all_failed'
        """
        track = player.next_track(finished=finished)
        tried = set()
        while track is not None:
            if track.uid in tried:
                break
            tried.add(track.uid)
            try:
                await self._start_track(guild, player, track)
                return "played"
            except TrackError as exc:
                logger.warning("재생 실패: %s / %s (%s)", track.title, track.url, exc.raw)
                _cleanup_track_file(track)
                # v41: 검색어 재생에서 1순위가 403 등으로 막히면 2·3순위 후보로 자동 교체
                # (유튜브 링크로 직접 지정한 곡은 다른 곡으로 바꾸지 않는다)
                alternate = track.alternates[0] if (track.alternates and not track.from_direct_link) else None
                if alternate is not None:
                    track.alternates = track.alternates[1:]
                    alternate.alternates = list(track.alternates)
                    alternate.from_direct_link = False
                    await self._send(
                        player,
                        f"🔄 **{shorten(track.title, 40)}** 재생이 막혀 다음 검색 후보 "
                        f"**{shorten(alternate.title, 40)}** 로 자동 전환할게요.",
                    )
                    player.current = alternate
                    track = alternate
                    continue
                for rest in track.alternates:
                    _cleanup_track_file(rest)
                await self._send(
                    player,
                    f"⚠️ **{shorten(track.title, 50)}** 곡을 재생하지 못했어요.\n{exc.message}",
                )
                # v44: 유튜브 차단(403·로봇 확인)이면 수동 명령 없이 자동복구 백그라운드 시작
                if _is_youtube_block_error(exc):
                    self._start_auto_recovery(player.text_channel)
                track = player.next_track(finished=False)
            except VoiceConnectionError as exc:
                logger.warning("음성 연결 실패: %s", exc)
                await self._send(player, f"⚠️ 음성 채널에 연결하지 못했어요. {exc}")
                _cleanup_track_file(track)
                player.reset_playback()
                return "all_failed"

        player.current = None
        player.idle_since = time.monotonic()
        if tried:
            for tr in list(player.queue) + list(player.history):
                _cleanup_track_file(tr)
            player.queue.clear()
            player.history.clear()
            return "all_failed"
        return "empty"

    async def _on_track_end(self, guild_id: int, generation: int, error: Optional[Exception]) -> None:
        """곡이 끝났을 때(after 콜백) 다음 곡을 이어서 재생한다."""
        player = self.players.get(guild_id)
        if player is None:
            return
        async with player.lock:
            if generation != player.generation:
                return  # 스킵/정지로 이미 무시된 예전 곡의 콜백
            guild = self.get_guild(guild_id)
            if guild is None:
                player.reset_playback()
                return
            vc = guild.voice_client
            if vc is None or not vc.is_connected():
                player.reset_playback()
                return

            ended = player.current
            ffmpeg_log = player.ffmpeg_log
            started_at = player.playback_started_at
            player.ffmpeg_log = None
            player.playback_started_at = None
            stderr_tail = _ffmpeg_log_tail(ffmpeg_log)

            if error is not None:
                logger.warning(
                    "재생 중 오류: %s%s", error, f" / ffmpeg: {stderr_tail}" if stderr_tail else ""
                )
                await self._send(player, "⚠️ 재생 중에 오류가 났어요. 다음 곡으로 넘어갈게요.")
            elif ended is not None and started_at is not None:
                elapsed = time.monotonic() - started_at
                if (ended.duration or 0) >= 10 and elapsed < 2.0:
                    # 10초가 넘는 곡이 2초 안에 error=None 으로 끝나면 소리 없이 넘어간 것이니 원인 로그를 남긴다
                    logger.warning(
                        "재생이 %.2f초 만에 끝났어요 (길이 %s초, error=None): %s%s",
                        elapsed,
                        ended.duration,
                        ended.title,
                        f" / ffmpeg: {stderr_tail}" if stderr_tail else "",
                    )

            # 현재 곡 반복이면 받아 둔 파일을 그대로 다시 쓴다. 그 밖에는 임시 파일을 지운다.
            if error is not None or player.repeat != REPEAT_ONE:
                _cleanup_track_file(ended)

            status = await self._advance_locked(guild, player, finished=True)
            if status == "empty":
                await self._send(
                    player, "🎵 대기열에 남은 곡이 없어요. 5분 뒤 자동으로 음성 채널에서 나갈게요."
                )
            elif status == "all_failed":
                await self._send(player, "⚠️ 재생할 수 있는 곡이 없어서 멈췄어요.")

    # ---------- 자동 퇴장 ----------

    async def _idle_monitor(self) -> None:
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                await self._check_idle()
            except Exception:  # noqa: BLE001
                logger.exception("자동 퇴장 확인 중 오류")
            await asyncio.sleep(MONITOR_INTERVAL_SEC)

    async def _check_idle(self) -> None:
        now = time.monotonic()
        for guild_id, player in list(self.players.items()):
            guild = self.get_guild(guild_id)
            if guild is None:
                continue
            vc = guild.voice_client
            if vc is None or not vc.is_connected():
                player.alone_since = None
                player.idle_since = None
                continue

            channel = vc.channel
            members = getattr(channel, "members", None) or []
            humans = [m for m in members if not m.bot]
            if humans:
                player.alone_since = None
            elif player.alone_since is None:
                player.alone_since = now

            active = player.current is not None and (vc.is_playing() or vc.is_paused())
            if active:
                player.idle_since = None
            elif player.idle_since is None:
                player.idle_since = now

            reason = None
            if player.alone_since is not None and now - player.alone_since >= ALONE_TIMEOUT_SEC:
                reason = "아무도 없어서"
            elif player.idle_since is not None and now - player.idle_since >= IDLE_TIMEOUT_SEC:
                reason = "오래 재생할 노래가 없어서"
            if reason:
                await self._auto_leave(guild, player, reason)

    async def _auto_leave(self, guild: discord.Guild, player: GuildPlayer, reason: str) -> None:
        async with player.lock:
            vc = guild.voice_client
            if vc is None or not vc.is_connected():
                player.idle_since = None
                player.alone_since = None
                return
            player.generation += 1
            player.reset_playback()
            try:
                vc.stop()
            except Exception:
                pass
            try:
                await vc.disconnect(force=True)
            except Exception as exc:  # noqa: BLE001
                logger.debug("음성 채널 나가기 오류: %s", exc)
            logger.info("[자동 퇴장] %s (%s)", guild.name, reason)
            await self._send(
                player, f"👋 {reason} 음성 채널에서 나왔어요. 또 `{COMMAND_PREFIX}재생`으로 불러 주세요!"
            )

    # ---------- 명령어: 재생 ----------

    # ---------- 공통 동작 (명령어와 리모컨 버튼이 같이 사용) ----------

    async def _enqueue_and_maybe_play(
        self, guild: discord.Guild, player: GuildPlayer, target_channel, tracks: List[Track]
    ) -> bool:
        """대기열에 tracks 를 넣고, 재생 중이 아니면 첫 곡을 시작한다. (원래 재생 중이었으면 True)"""
        async with player.lock:
            was_playing = player.current is not None
            for tr in tracks:
                player.queue.append(tr)
            if not was_playing:
                await self._advance_locked(guild, player, finished=False)
            else:
                # 사용자가 다른 음성 채널에 있으면 봇도 그 채널로 옮겨 준다
                vc = guild.voice_client
                if (
                    vc is not None
                    and vc.is_connected()
                    and vc.channel is not None
                    and vc.channel.id != target_channel.id
                ):
                    try:
                        await vc.move_to(target_channel)
                    except Exception:
                        pass
            return was_playing

    async def action_toggle_pause(self, guild: discord.Guild) -> str:
        """⏯️ 버튼: 일시정지 ↔ 다시 재생."""
        vc = guild.voice_client
        if vc is None or (not vc.is_playing() and not vc.is_paused()):
            return "지금 재생 중인 노래가 없어요."
        if vc.is_paused():
            vc.resume()
            return "▶️ 이어서 다시 재생할게요."
        vc.pause()
        return "⏸️ 일시정지했어요. 다시 누르면 이어서 들을 수 있어요."

    async def action_skip(self, guild: discord.Guild) -> str:
        """⏭️ 버튼/명령어: 현재 곡을 건너뛰고 다음 곡을 재생한다."""
        player = self.players.get(guild.id)
        if player is None or player.current is None:
            return "지금 재생 중인 노래가 없어요."
        async with player.lock:
            if player.current is None:
                return "지금 재생 중인 노래가 없어요."
            skipped = player.current
            vc = guild.voice_client
            player.generation += 1  # 예전 곡의 after 콜백 무시
            if vc is not None and (vc.is_playing() or vc.is_paused()):
                try:
                    vc.stop()
                except Exception:
                    pass
            player.ffmpeg_log = None
            player.playback_started_at = None
            _cleanup_track_file(skipped)   # 건너뛴 곡의 임시 음원 파일 삭제
            status = await self._advance_locked(guild, player, finished=False)
            base = f"⏭️ **{shorten(skipped.title, 60)}** 건너뛰었어요."
            if status == "empty":
                return base + " 대기열에 남은 곡이 없어요. 5분 뒤 자동으로 음성 채널에서 나갈게요."
            if status == "all_failed":
                return base + " 다음 곡은 재생하지 못했어요."
            return base

    async def action_stop(self, guild: discord.Guild) -> str:
        """⏹️ 버튼/명령어: 재생 중지 + 대기열 비우기 + 음성 채널 나가기."""
        player = self.players.get(guild.id)
        vc = guild.voice_client
        nothing_playing = player is None or (player.current is None and not player.queue)
        if nothing_playing and vc is None:
            return "지금 재생 중인 노래가 없어요."
        if player is None:
            player = self.get_player(guild)
        async with player.lock:
            vc = guild.voice_client
            player.generation += 1
            player.reset_playback()
            if vc is not None:
                try:
                    vc.stop()
                except Exception:
                    pass
                try:
                    await vc.disconnect(force=True)
                except Exception as exc:  # noqa: BLE001
                    logger.debug("음성 채널 나가기 오류: %s", exc)
            return "⏹️ 재생을 멈추고 음성 채널에서 나왔어요. 대기열도 비웠어요."

    async def action_cycle_repeat(self, guild: discord.Guild) -> str:
        """🔁 버튼/명령어: 반복 모드 순서대로 전환 (꺼짐 → 현재 곡 → 전체)."""
        player = self.get_player(guild)
        player.cycle_repeat()
        return f"🔁 반복 모드: **{REPEAT_LABELS.get(player.repeat, player.repeat)}**"

    async def action_toggle_ad_skip(self, guild: discord.Guild, value: Optional[bool] = None) -> str:
        """⏩ 버튼/명령어: 인트로·광고 자동 스킵 켜고 끄기."""
        player = self.get_player(guild)
        player.ad_skip = (not player.ad_skip) if value is None else bool(value)
        if player.ad_skip:
            return (
                "⏩ 인트로·광고 자동 스킵: **켜짐** — 다음 곡부터 영상 맨 앞 인트로/광고 구간을 "
                "건너뛰고 바로 노래부터 재생해요."
            )
        return "⏩ 인트로·광고 자동 스킵: **꺼짐** — 영상 처음부터 재생해요."

    # ---------- 명령어: 재생 ----------

    async def cmd_play(self, message: discord.Message, arg: str) -> None:
        p = COMMAND_PREFIX
        if not arg:
            await message.channel.send(
                f"사용법: `{p}재생 노래제목` 또는 `{p}재생 유튜브링크`\n"
                f"예) `{p}재생 아이유 밤편지`"
            )
            return

        voice_state = getattr(message.author, "voice", None)
        target_channel = voice_state.channel if voice_state is not None else None
        if target_channel is None:
            await message.channel.send(f"먼저 음성 채널에 들어간 뒤 `{p}재생`을 입력해 주세요!")
            return

        guild = message.guild
        player = self.get_player(guild)
        player.text_channel = message.channel
        player.voice_channel = target_channel
        requester = getattr(message.author, "display_name", "") or message.author.name

        loop = asyncio.get_running_loop()
        try:
            # v41: 검색어면 1순위 + 자동 대체 후보(2·3순위)를 함께, 링크면 그 곡만
            tracks = await loop.run_in_executor(
                None, resolve_play_tracks, arg, requester, MAX_PLAYLIST_TRACKS
            )
        except TrackError as exc:
            await message.channel.send(f"⚠️ {exc.message}")
            if _is_youtube_block_error(exc):
                self._start_auto_recovery(message.channel)
            return
        except Exception as exc:  # noqa: BLE001
            logger.exception("검색/추출 실패")
            await message.channel.send(f"⚠️ {humanize_ytdlp_error(exc)}")
            if _is_youtube_block_error(exc):
                self._start_auto_recovery(message.channel)
            return

        if not tracks:
            await message.channel.send(
                f"🔍 `{shorten(arg, 60)}` 검색 결과가 없어요. 다른 검색어로 해 보세요."
            )
            return

        was_playing = await self._enqueue_and_maybe_play(guild, player, target_channel, tracks)
        if was_playing:
            if len(tracks) == 1:
                tr = tracks[0]
                await message.channel.send(
                    f"➕ 대기열에 추가했어요 ({len(player.queue)}번째): "
                    f"**{shorten(tr.title, 70)}** `{format_duration(tr.duration)}`"
                )
            else:
                await message.channel.send(
                    f"➕ 재생목록 {len(tracks)}곡을 대기열에 추가했어요. "
                    f"(대기열 총 {len(player.queue)}곡)"
                )

    # ---------- 자동 복구 + '마음의 숲' 자가 테스트 (v44) ----------

    def _start_auto_recovery(self, channel) -> Optional[asyncio.Task]:
        """차단 실패 시 자동 복구 백그라운드 작업을 1개만 띄운다 (중복 실행 방지)."""
        if channel is None:
            return None
        existing = self._auto_recovery_task
        if self._auto_recovery_running or (existing is not None and not existing.done()):
            # 이미 복구 중이면 새로 띄우지 않고, 완료 알림은 가장 최근 차단 채널로 보낸다
            self._auto_recovery_channel = channel
            return existing
        self._auto_recovery_running = True
        self._auto_recovery_channel = channel
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._auto_recovery_running = False
            return None
        task = loop.create_task(self._auto_recover_and_test(channel))
        self._auto_recovery_task = task
        task.add_done_callback(_log_background_error)
        return task

    async def _auto_recover_and_test(self, channel) -> bool:
        """차단 감지 → 클라이언트 기억 초기화·yt-dlp 강제 업데이트 → ~10초/2분/5분에
        '마음의 숲' 실제 다운로드 자가 테스트. 성공했을 때만 '✔️유튜브 자동복구 완료'를 보낸다."""
        loop = asyncio.get_running_loop()
        try:
            try:
                _reset_remembered_client()
            except Exception as exc:  # noqa: BLE001
                logger.debug("[자동복구] 클라이언트 기억 초기화 실패: %s", exc)
            try:
                _updated, detail = await loop.run_in_executor(
                    None, _force_update_ytdlp_for_recovery
                )
                logger.info("[자동복구] yt-dlp 업데이트 결과: %s", detail)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[자동복구] yt-dlp 업데이트 오류: %s", exc)

            attempts = len(AUTO_RECOVERY_RETRY_DELAYS_SEC)
            for attempt, delay in enumerate(AUTO_RECOVERY_RETRY_DELAYS_SEC, start=1):
                await asyncio.sleep(delay)
                try:
                    ok = await loop.run_in_executor(None, _run_auto_recovery_self_test)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "[자동복구] '%s' 테스트 오류 (시도 %d/%d): %s",
                        AUTO_RECOVERY_TEST_QUERY, attempt, attempts, exc,
                    )
                    ok = False
                if ok:
                    logger.info(
                        "[자동복구] '%s' 다운로드 테스트 성공 (시도 %d/%d) → 완료 알림",
                        AUTO_RECOVERY_TEST_QUERY, attempt, attempts,
                    )
                    target = self._auto_recovery_channel or channel
                    try:
                        await target.send(AUTO_RECOVERY_SUCCESS_TEXT)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("[자동복구] 완료 알림 전송 실패: %s", exc)
                    return True
                logger.warning(
                    "[자동복구] '%s' 테스트 실패 (시도 %d/%d)",
                    AUTO_RECOVERY_TEST_QUERY, attempt, attempts,
                )

            logger.warning(
                "[자동복구] 5분 내 '%s' 테스트 %d회 모두 실패 — 완료 알림 없음",
                AUTO_RECOVERY_TEST_QUERY, attempts,
            )
            try:
                await loop.run_in_executor(
                    None,
                    _notify_agent_webhook,
                    "recover_failed",
                    f"⚠️ [선심봇] 유튜브 자동복구 실패 — '{AUTO_RECOVERY_TEST_QUERY}' 테스트 {attempts}회 모두 막힘",
                )
            except Exception as exc:  # noqa: BLE001
                logger.debug("[자동복구] 실패 알림 오류: %s", exc)
            return False
        finally:
            self._auto_recovery_running = False
            self._auto_recovery_task = None

    # ---------- 명령어: 멜론 차트 ----------

    async def cmd_melon(self, message: discord.Message, arg: str) -> None:
        p = COMMAND_PREFIX
        text = (arg or "").strip()
        count = DEFAULT_MELON_COUNT
        if text:
            match = re.fullmatch(r"(\d{1,3})\s*곡?", text)
            if not match:
                await message.channel.send(
                    f"사용법: `{p}멜론` (기본 {DEFAULT_MELON_COUNT}곡) 또는 "
                    f"`{p}멜론 20` (최대 {MAX_MELON_COUNT}곡)"
                )
                return
            count = int(match.group(1))
        if count < 1:
            count = 1
        if count > MAX_MELON_COUNT:
            count = MAX_MELON_COUNT

        voice_state = getattr(message.author, "voice", None)
        target_channel = voice_state.channel if voice_state is not None else None
        if target_channel is None:
            await message.channel.send(f"먼저 음성 채널에 들어간 뒤 `{p}멜론`을 입력해 주세요!")
            return

        guild = message.guild
        player = self.get_player(guild)
        player.text_channel = message.channel
        player.voice_channel = target_channel
        requester = getattr(message.author, "display_name", "") or message.author.name

        status_message = await message.channel.send("🍈 멜론 실시간 차트를 불러오고 있어요...")
        loop = asyncio.get_running_loop()
        try:
            songs = await loop.run_in_executor(None, fetch_melon_chart)
        except TrackError as exc:
            edited = False
            try:
                await status_message.edit(content=f"⚠️ {exc.message}")
                edited = True
            except Exception:
                edited = False
            if not edited:
                await message.channel.send(f"⚠️ {exc.message}")
            return
        except Exception:  # noqa: BLE001
            logger.exception("멜론 차트 불러오기 실패")
            try:
                await status_message.edit(content="⚠️ 멜론 차트를 불러오지 못했어요. 잠시 후 다시 시도해 주세요.")
            except Exception:
                pass
            return

        selected = songs[:count]
        tracks: List[Track] = []
        total = len(selected)
        for index, (rank, title, artist) in enumerate(selected, start=1):
            query = build_melon_query(title, artist)
            try:
                found = await loop.run_in_executor(None, search_youtube, query, requester, 1)
            except Exception as exc:  # noqa: BLE001
                logger.warning("멜론 %d위 '%s' 유튜브 검색 실패: %s", rank, query, exc)
                found = []
            if found:
                tracks.append(found[0])
            if index % 2 == 0 or index == total:
                try:
                    await status_message.edit(
                        content=f"🍈 멜론 차트 {total}곡 중 {index}곡 찾는 중... (찾은 곡 {len(tracks)}곡)"
                    )
                except Exception:
                    pass

        if not tracks:
            try:
                await status_message.edit(
                    content="⚠️ 멜론 차트 곡을 유튜브에서 찾지 못했어요. 잠시 후 다시 시도해 주세요."
                )
            except Exception:
                pass
            return

        was_playing = await self._enqueue_and_maybe_play(guild, player, target_channel, tracks)
        if was_playing:
            final_text = (
                f"🍈 멜론 차트 {len(tracks)}곡을 대기열에 추가했어요! "
                f"(대기열 총 {len(player.queue)}곡) — 지금 곡이 끝나면 차례로 나와요."
            )
        else:
            final_text = f"🍈 멜론 차트 {len(tracks)}곡을 대기열에 넣었어요! 지금부터 차례대로 재생할게요."
        try:
            await status_message.edit(content=final_text)
        except Exception:
            pass

    # ---------- 명령어: 스킵 ----------

    async def cmd_skip(self, message: discord.Message, arg: str) -> None:
        player = self.players.get(message.guild.id)
        if player is None or player.current is None:
            await message.channel.send("지금 재생 중인 노래가 없어요.")
            return
        player.text_channel = message.channel
        await message.channel.send(await self.action_skip(message.guild))

    # ---------- 명령어: 정지 ----------

    async def cmd_stop(self, message: discord.Message, arg: str) -> None:
        player = self.players.get(message.guild.id)
        if player is not None:
            player.text_channel = message.channel
        await message.channel.send(await self.action_stop(message.guild))

    # ---------- 명령어: 일시정지 / 다시재생 ----------

    async def cmd_pause(self, message: discord.Message, arg: str) -> None:
        vc = message.guild.voice_client
        if vc is None:
            await message.channel.send("지금 재생 중인 노래가 없어요.")
            return
        if vc.is_paused():
            await message.channel.send("이미 일시정지 상태예요.")
            return
        if not vc.is_playing():
            await message.channel.send("지금 재생 중인 노래가 없어요.")
            return
        vc.pause()
        await message.channel.send("⏸️ 일시정지했어요. `!!다시재생`으로 이어서 들을 수 있어요.")

    async def cmd_resume(self, message: discord.Message, arg: str) -> None:
        vc = message.guild.voice_client
        if vc is None:
            await message.channel.send("일시정지된 노래가 없어요.")
            return
        if vc.is_paused():
            vc.resume()
            await message.channel.send("▶️ 이어서 다시 재생할게요.")
        elif vc.is_playing():
            await message.channel.send("이미 재생 중이에요.")
        else:
            await message.channel.send("일시정지된 노래가 없어요.")

    # ---------- 명령어: 대기열 ----------

    async def cmd_queue(self, message: discord.Message, arg: str) -> None:
        player = self.players.get(message.guild.id)
        if player is None or (player.current is None and not player.queue):
            await message.channel.send(
                "대기열이 비어 있어요. `!!재생 노래제목` 으로 노래를 틀어 보세요."
            )
            return
        player.text_channel = message.channel
        await message.channel.send(embed=build_queue_embed(player))

    # ---------- 명령어: 반복 ----------

    async def cmd_repeat(self, message: discord.Message, arg: str) -> None:
        player = self.get_player(message.guild)
        player.text_channel = message.channel
        if not arg.strip():
            await message.channel.send(await self.action_cycle_repeat(message.guild))
            return
        mode = parse_repeat_arg(arg)
        if mode is None:
            await message.channel.send(
                "사용법: `!!반복` (꺼짐 → 현재 곡 반복 → 전체 반복 순서로 바뀜)\n"
                "또는 `!!반복 곡` / `!!반복 전체` / `!!반복 끄기`"
            )
            return
        player.set_repeat(mode)
        await message.channel.send(
            f"🔁 반복 모드: **{REPEAT_LABELS.get(player.repeat, player.repeat)}**"
        )

    # ---------- 명령어: 인트로·광고 자동 스킵 토글 ----------

    async def cmd_adskip(self, message: discord.Message, arg: str) -> None:
        player = self.get_player(message.guild)
        player.text_channel = message.channel
        text = (arg or "").strip().lower()
        value: Optional[bool] = None
        if text:
            if text in ("켜", "켜기", "켬", "온", "on", "1", "true"):
                value = True
            elif text in ("꺼", "끄기", "끔", "오프", "off", "0", "false"):
                value = False
            else:
                await message.channel.send(
                    "사용법: `!!광고스킵` (켜짐↔꺼짐) 또는 `!!광고스킵 켜기` / `!!광고스킵 끄기`"
                )
                return
        await message.channel.send(await self.action_toggle_ad_skip(message.guild, value))

    # ---------- 명령어: 볼륨 ----------

    async def cmd_volume(self, message: discord.Message, arg: str) -> None:
        player = self.get_player(message.guild)
        player.text_channel = message.channel
        text = (arg or "").strip().rstrip("%").strip()
        if not text:
            await message.channel.send(
                f"🔊 현재 볼륨은 **{player.volume_percent}%** 예요. "
                f"`!!볼륨 0~{MAX_VOLUME}` 으로 바꿀 수 있어요."
            )
            return
        if not re.fullmatch(r"\d{1,3}", text):
            await message.channel.send(f"사용법: `!!볼륨 0~{MAX_VOLUME}` (예: `!!볼륨 50`)")
            return
        value = int(text)
        if value < 0 or value > MAX_VOLUME:
            await message.channel.send(f"볼륨은 0~{MAX_VOLUME} 사이로 넣어 주세요.")
            return
        player.set_volume(value / 100.0)
        await message.channel.send(f"🔊 볼륨을 **{value}%** 로 맞췄어요.")

    # ---------- 명령어: 도움말 ----------

    async def cmd_help(self, message: discord.Message, arg: str) -> None:
        await message.channel.send(embed=build_help_embed())

    # ---------- 명령어: 서든어택 최근 전적 조회 ----------

    async def _edit_status(self, status_message, channel, content: Optional[str] = None, embed=None) -> None:
        """'조회 중...' 안내 메시지를 결과로 바꾼다. 못 바꾸면 새 메시지로 보낸다."""
        if status_message is not None:
            try:
                await status_message.edit(content=content, embed=embed)
                return
            except Exception:  # noqa: BLE001
                pass
        try:
            await channel.send(content=content, embed=embed)
        except Exception:  # noqa: BLE001
            pass

    async def cmd_lookup(self, message: discord.Message, arg: str) -> None:
        p = COMMAND_PREFIX
        nickname = (arg or "").strip()
        if not nickname:
            await message.channel.send(
                f"사용법: `{p}조회 <닉네임>`\n예) `{p}조회 선심`"
            )
            return
        api_keys = read_nexon_api_keys()
        if not api_keys:
            await message.channel.send(
                "⚠️ 서든어택 조회용 NEXON Open API 키가 아직 없어요.\n"
                "공기계 리모컨 하단의 '📱 접속 주소 · 고정 도메인 설정'을 펼쳐 "
                "서든어택 API 키 칸에 키를 넣어 주세요."
            )
            return

        # 전역 asyncio.Lock: !!조회 가 동시에 여러 번 들어와도 한 명씩 차례대로 처리한다.
        # (v22: 공방 제외 · A보급창고 전용, aiohttp Keep-Alive 세션 재사용.
        #  등록된 키마다 독립 속도제한기(초당 4.5회·최소 0.22초)를 두고,
        #  매치 상세를 여러 키에 라운드 로빈으로 나눠 병렬 호출하며,
        #  429/OPENAPI00007 을 만난 키는 다른 남은 키로 즉시 폴백한다)
        lock = getattr(self, "_lookup_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._lookup_lock = lock
        pending = getattr(self, "_lookup_pending", 0) + 1
        self._lookup_pending = pending

        status_message = None
        try:
            if pending > 1:
                status_text = (
                    f"⏳ **{shorten(nickname, 40)}** 앞 조회가 끝나는 대로 차례대로 불러올게요..."
                )
            else:
                status_text = (
                    f"🎮 **{shorten(nickname, 40)}** A보급창고 최근 {NEXON_RECENT_MATCHES}판 전적을 불러오는 중..."
                )
            status_message = await message.channel.send(status_text)
        except Exception:  # noqa: BLE001
            status_message = None

        try:
            async with lock:
                result = await fetch_suddenattack_recent(
                    nickname, api_keys, NEXON_RECENT_MATCHES
                )
        except NexonApiError as exc:
            logger.info("[조회] 실패 (%s): %s", nickname, exc.message)
            await self._edit_status(status_message, message.channel, content=f"⚠️ {exc.message}")
            return
        except Exception:  # noqa: BLE001
            logger.exception("서든어택 전적 조회 중 오류")
            await self._edit_status(
                status_message,
                message.channel,
                content="⚠️ 전적을 불러오다가 문제가 생겼어요. 잠시 후 다시 시도해 주세요.",
            )
            return
        finally:
            self._lookup_pending = max(0, getattr(self, "_lookup_pending", 1) - 1)
        await self._edit_status(
            status_message, message.channel, content=format_lookup_summary(result)
        )


# --------------------------------------------------------------------------
# 10. 시작 / 자가 점검
# --------------------------------------------------------------------------

def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    # discord.py 내부 로그는 조용하게
    for name in (
        "discord",
        "discord.client",
        "discord.gateway",
        "discord.voice_state",
        "discord.voice_client",
        "discord.player",
        "discord.http",
    ):
        logging.getLogger(name).setLevel(logging.WARNING)


def print_startup_info() -> None:
    ffmpeg = find_ffmpeg()
    deno = find_deno()
    print("=" * 60)
    print(f"  {BOT_NAME} 시작 준비")
    print("=" * 60)
    if ffmpeg:
        where = "imageio-ffmpeg" if ("imageio" in ffmpeg.lower() or "site-packages" in ffmpeg.lower()) else "시스템 ffmpeg"
        print(f"[확인] FFmpeg: {where} 사용 -> {ffmpeg}")
    else:
        print("[경고] FFmpeg 를 찾지 못했어요. '선심_음악봇_실행.bat'으로 실행해 주세요.")
    if deno:
        print(f"[확인] Deno(유튜브 해석용): {deno}")
    else:
        print("[안내] Deno 를 찾지 못했어요. 노래가 안 나오면 '선심_음악봇_실행.bat'을 다시 실행해 주세요.")
    if os.path.isfile(COOKIES_FILE):
        print(f"[확인] cookies.txt 사용: {COOKIES_FILE}")
    try:
        import nacl  # type: ignore  # noqa: F401
    except Exception:
        print("[경고] PyNaCl 이 없어요. 음성 채널에 연결할 수 없어요. 실행.bat 을 다시 실행해 주세요.")
    try:
        import davey as _davey_info  # type: ignore  # noqa: F401
        _davey_ver = getattr(_davey_info, "__version__", "?")
        _davey_note = " (0.2 호환 브릿지 켜짐)" if _DAVE_BRIDGE_APPLIED else ""
        print(f"[확인] davey: {_davey_ver}{_davey_note}")
    except Exception:
        print("[안내] davey 를 찾지 못했어요. '선심_음악봇_실행.bat'으로 실행해 주세요.")
    print()


def run_self_check() -> int:
    """python music_bot.py --check : 필요한 것들이 제대로 준비됐는지 확인."""
    print("=" * 60)
    print(f"  {BOT_NAME} 자가 점검")
    print("=" * 60)
    ok = True
    print(f"[1] discord.py : {discord.__version__}")
    print(f"[2] yt-dlp     : {yt_dlp.version.__version__}")
    try:
        import nacl  # type: ignore
        print(f"[3] PyNaCl     : {nacl.__version__}")
    except Exception as exc:  # noqa: BLE001
        print(f"[3] PyNaCl     : 없음 ({exc})")
        ok = False
    ffmpeg = find_ffmpeg()
    print(f"[4] FFmpeg     : {ffmpeg or '없음'}")
    if not ffmpeg:
        ok = False
    deno = find_deno()
    print(f"[5] Deno       : {deno or '없음 (유튜브 재생이 제한될 수 있음)'}")
    print(f"[6] yt-dlp-ejs : {'있음' if _has_yt_dlp_ejs() else '없음'}")
    try:
        tracks = search_youtube("아이유 밤편지", requester="점검")
        if tracks:
            t = tracks[0]
            print(f"[7] 유튜브 검색: OK -> {t.title} ({format_duration(t.duration)})")
        else:
            print("[7] 유튜브 검색: 결과 없음")
            ok = False
    except Exception as exc:  # noqa: BLE001
        print(f"[7] 유튜브 검색: 실패 -> {humanize_ytdlp_error(exc)}")
        ok = False
    try:
        import davey as _davey_check  # type: ignore
        _davey_ver = getattr(_davey_check, "__version__", "?")
        _davey_note = "0.2 호환 브릿지 켜짐" if _DAVE_BRIDGE_APPLIED else "그대로 사용"
        print(f"[8] davey      : {_davey_ver} ({_davey_note})")
    except Exception as exc:  # noqa: BLE001
        print(f"[8] davey      : 없음 ({exc})")
    filter_ok = bool(ffmpeg) and _ffmpeg_has_filter(ffmpeg, "dynaudnorm")
    print(f"[9] 음량평준화  : {'dynaudnorm 사용' if filter_ok else '필터 없음 (일반 재생으로 폴백)'}")
    print()
    print("[결과] " + ("모두 정상이에요!" if ok else "확인이 필요한 항목이 있어요."))
    return 0 if ok else 1


def main() -> int:
    _setup_logging()
    # v23: 오디오 재생 스레드(AudioPlayer)가 다른 스레드(GIL)에 밀리지 않게 전환 간격을 짧게
    try:
        sys.setswitchinterval(0.001)
    except Exception:  # noqa: BLE001
        pass

    if "--check" in sys.argv:
        return run_self_check()

    # v45: 이미 다른 음악봇이 돌고 있으면 새로 뜨지 않고 깔끔히 종료(exit 0 — 크래시 아님)
    lock_ok, _lock_fp = _acquire_instance_lock("music_bot")
    if not lock_ok:
        print("[잠금] 음악봇이 이미 다른 곳에서 실행 중이에요 — 중복 실행을 종료합니다 (exit 0)")
        return 0

    print_startup_info()

    token = get_token(TOKEN_FILE)
    if not token:
        print("[오류] 봇 토큰이 없어서 종료할게요.")
        return 1

    bot = MusicBot()
    try:
        bot.run(token, log_handler=None)
    except discord.LoginFailure:
        print()
        print("[오류] 봇 토큰이 올바르지 않아요.")
        print("       디스코드 개발자 페이지 > Bot > Reset Token 으로 새 토큰을 받아서")
        print(f"       '{os.path.basename(TOKEN_FILE)}' 파일을 지우고 다시 실행해 주세요.")
        return 1
    except discord.PrivilegedIntentsRequired:
        print()
        print("[오류] 디스코드 개발자 페이지에서 'Message Content Intent' 가 꺼져 있어요.")
        print("       개발자 페이지 > 내 앱 > Bot > 아래쪽 'Message Content Intent' 스위치를 켜고")
        print("       'Save Changes' 를 누른 뒤 다시 실행해 주세요.")
        return 1
    except KeyboardInterrupt:
        print("\n[종료] 음악봇을 종료했어요.")
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.exception("실행 중 오류")
        print(f"[오류] 음악봇이 문제로 멈췄어요: {exc}")
        print("       인터넷 연결을 확인하고 다시 실행해 주세요.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
