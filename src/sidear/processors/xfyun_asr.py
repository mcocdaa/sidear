"""iFlytek Real-Time ASR LLM (RTASR LLM) streaming Processor with speaker diarization."""

from __future__ import annotations

import array
import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import logging
import math
import os
import random
import socket
import sys
import time
import urllib.parse
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, cast

import websockets

from sidear.core.audio_buffer import SAMPLE_RATE, SAMPLE_WIDTH
from sidear.core.base import Processor
from sidear.core.models import AudioRef, Event, EventType, GatePolicy, TrackRole
from sidear.core.session import SessionContext
from sidear.processors.deepseek_asr import pcm16_rms

logger = logging.getLogger(__name__)

DEFAULT_XFYUN_ASR_URL = "wss://office-api-ast-dx.iflyaisol.com/ast/communicate/v1"
DEFAULT_XFYUN_LANG = "autodialect"
DEFAULT_XFYUN_ROLE_TYPE = "2"
DEFAULT_XFYUN_IDLE_TIMEOUT_SEC = 300.0
DEFAULT_XFYUN_VAD_RMS = 220.0
XFYUN_FRAME_MS = 40
XFYUN_FRAME_BYTES = (SAMPLE_RATE * SAMPLE_WIDTH * XFYUN_FRAME_MS) // 1000  # 1280 bytes
_SILENCE_FRAME = b"\x00" * XFYUN_FRAME_BYTES
_BJ_TZ = timezone(timedelta(hours=8))
_STOP_SENTINEL: Any = object()


class _XfyunSendTimeoutError(TimeoutError):
    """Raised when sending a frame to iFlytek exceeds ``send_timeout_sec``."""


class _XfyunLivenessTimeoutError(TimeoutError):
    """Raised when active speech receives no server message for ``liveness_timeout_sec``."""


def _nonzero_error_code(raw: Any) -> str | None:
    if raw is None:
        return None
    val = str(raw).strip()
    return val if val not in ("", "0") else None


def _extract_xfyun_error(msg: dict[str, Any]) -> str | None:
    """Return an error summary if ``msg`` represents a top-level, nested, or code error."""
    msg_type = str(msg.get("msg_type") or "").strip().lower()
    action = str(msg.get("action") or "").strip().lower()
    data = msg.get("data")
    if isinstance(data, str):
        with contextlib.suppress(ValueError):
            parsed = json.loads(data)
            if isinstance(parsed, dict):
                data = parsed
    nested_action = str(data.get("action") or "").strip().lower() if isinstance(data, dict) else ""
    code_str = _nonzero_error_code(msg.get("code"))
    if code_str is None and isinstance(data, dict):
        code_str = _nonzero_error_code(data.get("code"))

    if msg_type == "error" or action == "error" or nested_action == "error" or code_str is not None:
        desc = (
            msg.get("desc")
            or msg.get("message")
            or msg.get("msg")
            or (
                data.get("desc") or data.get("message") or data.get("msg")
                if isinstance(data, dict)
                else None
            )
        )
        parts: list[str] = []
        if code_str is not None:
            parts.append(f"code={code_str}")
        if desc:
            parts.append(str(desc).strip())
        if not parts:
            parts.append(json.dumps(msg, ensure_ascii=False)[:200])
        return " ".join(parts)
    return None


WsConnector = Callable[..., Any]


def resample_pcm16_mono(pcm: bytes, src_rate: int, dst_rate: int = SAMPLE_RATE) -> bytes:
    """Resample mono PCM16LE from ``src_rate`` to ``dst_rate`` via linear interpolation."""
    if not pcm or src_rate == dst_rate:
        return pcm
    if src_rate <= 0 or dst_rate <= 0:
        raise ValueError(f"Sample rates must be positive, got {src_rate} -> {dst_rate}")
    aligned = len(pcm) & ~1
    if aligned < 2:
        return b""
    src = array.array("h")
    src.frombytes(pcm[:aligned])
    if sys.byteorder != "little":
        src.byteswap()
    n_in = len(src)
    n_out = max(1, int(round(n_in * dst_rate / src_rate)))
    ratio = src_rate / dst_rate
    out = array.array("h", [0] * n_out)
    last_idx = n_in - 1
    for i in range(n_out):
        pos = i * ratio
        idx = int(pos)
        if idx >= last_idx:
            out[i] = src[last_idx]
        else:
            frac = pos - idx
            val = int(round(src[idx] * (1.0 - frac) + src[idx + 1] * frac))
            out[i] = max(-32768, min(32767, val))
    if sys.byteorder != "little":
        out.byteswap()
    return out.tobytes()


def build_xfyun_ws_url(
    app_id: str,
    api_key: str,
    api_secret: str,
    *,
    base_url: str = DEFAULT_XFYUN_ASR_URL,
    lang: str = DEFAULT_XFYUN_LANG,
    role_type: str = DEFAULT_XFYUN_ROLE_TYPE,
    feature_ids: str | None = None,
    sample_rate: int = SAMPLE_RATE,
    utc: str | None = None,
    req_uuid: str | None = None,
) -> str:
    """Build HMAC-SHA1 signed WebSocket URL for iFlytek RTASR LLM."""
    utc_str = utc or datetime.now(_BJ_TZ).strftime("%Y-%m-%dT%H:%M:%S+0800")
    params: dict[str, str] = {
        "appId": app_id.strip(),
        "accessKeyId": api_key.strip(),
        "utc": utc_str,
        "uuid": (req_uuid or uuid.uuid4().hex).strip(),
        "audio_encode": "pcm_s16le",
        "samplerate": str(sample_rate),
        "lang": lang.strip() or DEFAULT_XFYUN_LANG,
    }
    cleaned_role = str(role_type).strip()
    if cleaned_role and cleaned_role != "0":
        params["role_type"] = cleaned_role
    cleaned_features = (feature_ids or "").strip()
    if cleaned_features:
        params["feature_ids"] = cleaned_features

    sorted_items = sorted((k, v) for k, v in params.items() if v != "")
    base_str = "&".join(
        f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
        for k, v in sorted_items
    )
    digest = hmac.new(
        api_secret.strip().encode("utf-8"),
        base_str.encode("utf-8"),
        hashlib.sha1,
    ).digest()
    signature = base64.b64encode(digest).decode("utf-8")

    query = "&".join(
        f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
        for k, v in [*sorted_items, ("signature", signature)]
    )
    sep = "&" if "?" in base_url else "?"
    return f"{base_url}{sep}{query}"


def _has_speech_chars(text: str) -> bool:
    """Return True if ``text`` contains at least one alphanumeric or CJK/word character."""
    return any(ch.isalnum() for ch in text)


def _normalize_rl(raw: Any) -> str:
    if raw is None:
        return "0"
    val = str(raw).strip()
    return val if val else "0"


@dataclass(slots=True)
class XfyunTextRun:
    """Single contiguous same-speaker text span extracted from one RTASR LLM result."""

    rl: str
    text: str
    bg_ms: int
    ed_ms: int


@dataclass(slots=True)
class XfyunParsedResult:
    """Normalized representation of an iFlytek RTASR LLM ``msg_type=result`` message."""

    is_final: bool
    is_last: bool
    bg_ms: int
    ed_ms: int
    runs: list[XfyunTextRun]
    next_rl: str


def parse_xfyun_result(
    message: dict[str, Any], *, current_rl: str = "1"
) -> XfyunParsedResult | None:
    """Parse an iFlytek RTASR LLM ``result`` packet, splitting in-sentence ``rl`` changes."""
    msg_type = str(message.get("msg_type") or message.get("action") or "").strip().lower()
    if msg_type != "result":
        return None
    res_type = message.get("res_type")
    if res_type is not None and str(res_type).strip().lower() != "asr":
        return None

    data = message.get("data")
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            return None
    if not isinstance(data, dict):
        return None

    cn = data.get("cn")
    if not isinstance(cn, dict):
        return None
    st = cn.get("st")
    if not isinstance(st, dict):
        return None

    st_type = str(st.get("type", "1")).strip()
    is_final = st_type == "0"
    is_last = bool(data.get("ls", False))
    try:
        bg_ms = int(st.get("bg", 0) or 0)
    except (TypeError, ValueError):
        bg_ms = 0
    try:
        ed_ms = int(st.get("ed", bg_ms) or bg_ms)
    except (TypeError, ValueError):
        ed_ms = bg_ms

    active_rl = current_rl if current_rl and current_rl != "0" else "1"
    runs: list[XfyunTextRun] = []
    buf: list[str] = []
    run_bg_ms = bg_ms
    run_ed_ms = bg_ms

    for rt_item in st.get("rt") or ():
        if not isinstance(rt_item, dict):
            continue
        for ws_item in rt_item.get("ws") or ():
            if not isinstance(ws_item, dict):
                continue
            for cw_item in ws_item.get("cw") or ():
                if not isinstance(cw_item, dict):
                    continue
                word = str(cw_item.get("w") or "")
                if not word:
                    continue
                rl = _normalize_rl(cw_item.get("rl"))
                wp = str(cw_item.get("wp") or "").strip().lower()
                # wb / we are 10ms frame offsets relative to bg_ms (when non-zero).
                try:
                    wb_ms = bg_ms + int(cw_item.get("wb", 0) or 0) * 10
                    we_ms = bg_ms + int(cw_item.get("we", 0) or 0) * 10
                except (TypeError, ValueError):
                    wb_ms, we_ms = bg_ms, ed_ms

                if rl != "0" and rl != active_rl:
                    prev_text = "".join(buf).strip().lstrip("，。？！、；：,.?!;: ")
                    if prev_text and _has_speech_chars(prev_text):
                        runs.append(
                            XfyunTextRun(
                                rl=active_rl,
                                text=prev_text,
                                bg_ms=run_bg_ms,
                                ed_ms=max(run_bg_ms, min(ed_ms, run_ed_ms)),
                            )
                        )
                        buf = []
                        run_bg_ms = max(bg_ms, min(ed_ms, wb_ms)) if wb_ms > bg_ms else bg_ms
                        run_ed_ms = run_bg_ms
                    else:
                        # Drop leading orphan punctuation (e.g. "。" / "，") before speaker switch.
                        buf = []
                        run_bg_ms = max(bg_ms, min(ed_ms, wb_ms)) if wb_ms > bg_ms else bg_ms
                        run_ed_ms = run_bg_ms
                    active_rl = rl
                elif rl != "0":
                    active_rl = rl

                if not buf and wp == "p" and not runs:
                    # Keep leading punctuation attached only if no speaker switch occurs.
                    buf.append(word)
                else:
                    buf.append(word)
                if we_ms > run_bg_ms:
                    run_ed_ms = max(run_ed_ms, min(ed_ms, we_ms))

    tail_text = "".join(buf).strip().lstrip("，。？！、；：,.?!;: ")
    if tail_text and _has_speech_chars(tail_text):
        runs.append(
            XfyunTextRun(
                rl=active_rl,
                text=tail_text,
                bg_ms=run_bg_ms,
                ed_ms=max(run_bg_ms, ed_ms),
            )
        )

    return XfyunParsedResult(
        is_final=is_final,
        is_last=is_last,
        bg_ms=bg_ms,
        ed_ms=ed_ms,
        runs=runs,
        next_rl=active_rl,
    )


@dataclass
class _TrackStream:
    """Per-track streaming WebSocket lifecycle, frame queue, and utterance cursor."""

    track: str
    role: TrackRole = TrackRole.AMBIENT
    stream_idx: int = 0
    utt_idx: int = 1
    current_rl: str = "1"
    pcm_queue: asyncio.Queue[bytes | None] = field(
        default_factory=lambda: asyncio.Queue(maxsize=4096)
    )
    worker_task: asyncio.Task[None] | None = None
    retry_task: asyncio.Task[None] | None = None
    active: bool = False
    draining: bool = False
    last_speech_mono: float = 0.0
    stream_start_t_session: float = 0.0
    stream_start_track_t: float = 0.0
    last_t_end: float = 0.0
    last_t_session_end: float = 0.0
    query_start_byte: int | None = None
    query_end_byte: int | None = None
    query_texts: list[str] = field(default_factory=list)
    pre_roll: bytearray = field(default_factory=bytearray)
    consecutive_errors: int = 0
    retry_after_mono: float = 0.0
    pending_speech: bool = False
    pending_eos: bool = False
    pending_t_start: float | None = None
    pending_t_session: float | None = None
    pending_query_start_byte: int | None = None
    pending_query_end_byte: int | None = None
    alert_active: bool = False

    def reset_query_state(self) -> None:
        self.query_start_byte = None
        self.query_end_byte = None
        self.query_texts.clear()


@dataclass
class _StreamRunState:
    """Per-connection mutable coordination between sender and receiver loops."""

    session_id: str | None = None
    last_seen: asyncio.Event = field(default_factory=asyncio.Event)
    recv_done: asyncio.Event = field(default_factory=asyncio.Event)
    eos_sent: bool = False
    got_result: bool = False
    server_error: str | None = None
    last_server_msg_mono: float = 0.0
    active_speech_since_mono: float | None = None
    silence_since_mono: float | None = None


class XfyunASRProcessor(Processor):
    """Streaming real-time ASR + speaker diarization processor for iFlytek RTASR LLM.

    - Lazily opens one persistent WebSocket per active ``ambient`` track upon first speech
      (idle standby = zero billing).
    - Paces 40ms / 1280B PCM16LE frames and pads silence keepalive during active sessions
      so iFlytek's 15s gap timeout never interrupts continuous diarization IDs (``rl``).
    - Auto-closes cleanly after ``idle_timeout_sec`` of continuous silence (default 300s)
      to prevent forgotten streams from burning quota.
    - Isolates ``TrackRole.QUERY`` (PTT) tracks into ``user.input(modality="voice")``.
    """

    asr_mode = "xfyun"
    handles_health_alerts: bool = True
    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    gate = GatePolicy()

    open_timeout_sec: float = 25.0
    send_timeout_sec: float = 10.0
    close_timeout_sec: float = 8.0
    eos_drain_timeout_sec: float = 8.0
    liveness_timeout_sec: float = 30.0
    backoff_base_sec: float = 0.5
    backoff_max_sec: float = 15.0
    frame_interval_sec: float = XFYUN_FRAME_MS / 1000.0
    pre_roll_bytes: int = SAMPLE_RATE * SAMPLE_WIDTH // 2  # 500ms pre-roll before VAD trigger
    max_recovery_buffer_bytes: int = SAMPLE_RATE * SAMPLE_WIDTH * 20  # 20s cap during backoff/drain

    def __init__(
        self,
        *,
        app_id: str | None = None,
        api_key: str | None = None,
        api_secret: str | None = None,
        base_url: str | None = None,
        lang: str | None = None,
        role_type: str | None = None,
        feature_ids: str | None = None,
        vad_rms_threshold: float | None = None,
        idle_timeout_sec: float | None = None,
        emit_deltas: bool = True,
        ws_connect: WsConnector | None = None,
        processor_id: str = "xfyun-asr",
    ) -> None:
        self.id = processor_id
        self._app_id = app_id
        self._api_key = api_key
        self._api_secret = api_secret
        self.base_url = (
            base_url or os.environ.get("XFYUN_ASR_URL", "").strip() or DEFAULT_XFYUN_ASR_URL
        )
        self.lang = lang or os.environ.get("XFYUN_LANG", "").strip() or DEFAULT_XFYUN_LANG
        self.role_type = (
            str(role_type).strip()
            if role_type is not None
            else (os.environ.get("XFYUN_ROLE_TYPE", "").strip() or DEFAULT_XFYUN_ROLE_TYPE)
        )
        self.feature_ids = (
            feature_ids
            if feature_ids is not None
            else (os.environ.get("XFYUN_FEATURE_IDS", "").strip() or None)
        )
        if vad_rms_threshold is not None:
            resolved_vad = float(vad_rms_threshold)
        else:
            raw_vad = os.environ.get("XFYUN_VAD_RMS", "").strip()
            if raw_vad:
                try:
                    resolved_vad = float(raw_vad)
                except ValueError as exc:
                    raise ValueError(f"Invalid XFYUN_VAD_RMS: {raw_vad!r}") from exc
            else:
                resolved_vad = DEFAULT_XFYUN_VAD_RMS
        if not math.isfinite(resolved_vad) or resolved_vad < 0.0:
            raise ValueError(
                f"vad_rms_threshold must be a non-negative finite float, got {resolved_vad}"
            )
        self.vad_rms_threshold = resolved_vad
        if idle_timeout_sec is not None:
            resolved_idle = float(idle_timeout_sec)
        else:
            raw_idle = os.environ.get("XFYUN_IDLE_TIMEOUT_SEC", "").strip()
            resolved_idle = float(raw_idle) if raw_idle else DEFAULT_XFYUN_IDLE_TIMEOUT_SEC
        if resolved_idle <= 0:
            raise ValueError(f"idle_timeout_sec must be positive, got {resolved_idle}")
        self.idle_timeout_sec = resolved_idle
        self.emit_deltas = emit_deltas
        self._ws_connect: WsConnector = ws_connect or self._default_ws_connect
        self._tracks: dict[str, _TrackStream] = {}
        self._stopping = False
        self.connect_count = 0
        self.error_count = 0

    def __repr__(self) -> str:
        return (
            f"XfyunASRProcessor(id={self.id!r}, lang={self.lang!r}, "
            f"role_type={self.role_type!r}, emit_deltas={self.emit_deltas!r})"
        )

    def _credentials(self) -> tuple[str, str, str]:
        app_id = (
            self._app_id if self._app_id is not None else os.environ.get("XFYUN_APP_ID", "")
        ).strip()
        api_key = (
            self._api_key if self._api_key is not None else os.environ.get("XFYUN_API_KEY", "")
        ).strip()
        api_secret = (
            self._api_secret
            if self._api_secret is not None
            else os.environ.get("XFYUN_API_SECRET", "")
        ).strip()
        if not (app_id and api_key and api_secret):
            raise RuntimeError(
                "XFYUN_APP_ID, XFYUN_API_KEY, and XFYUN_API_SECRET are required for --asr xfyun"
            )
        return app_id, api_key, api_secret

    def _default_ws_connect(self, url: str) -> Any:
        # Force IPv4 and bypass ambient proxy env to avoid WSL2/TUN IPv6 AAAA hangs.
        return websockets.connect(
            url,
            open_timeout=self.open_timeout_sec,
            close_timeout=self.close_timeout_sec,
            family=socket.AF_INET,
            proxy=None,
            ping_interval=20.0,
            ping_timeout=20.0,
        )

    def _compute_backoff_sec(self, consecutive_errors: int) -> float:
        base = max(0.0, float(self.backoff_base_sec))
        cap = max(base, float(self.backoff_max_sec))
        if base == 0.0:
            return 0.0
        exp_delay = min(cap, base * (2 ** max(0, consecutive_errors - 1)))
        jitter = random.uniform(0.0, min(0.25, exp_delay * 0.2))
        return exp_delay + jitter

    @staticmethod
    def _resolve_role(ctx: SessionContext, track: str, event: Event) -> TrackRole:
        raw = event.payload.get("role")
        if raw is not None:
            with contextlib.suppress(ValueError):
                return TrackRole(raw)
        return ctx.audio.track_role(track)

    @staticmethod
    def _enqueue_pcm(state: _TrackStream, pcm: bytes) -> None:
        if not pcm:
            return
        if state.pcm_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                state.pcm_queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            state.pcm_queue.put_nowait(pcm)

    @staticmethod
    def _enqueue_eos(state: _TrackStream) -> None:
        if state.pcm_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                state.pcm_queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            state.pcm_queue.put_nowait(None)

    @staticmethod
    def _append_bounded(buf: bytearray, pcm: bytes, limit_bytes: int) -> int:
        if not pcm or limit_bytes <= 0:
            return 0
        buf.extend(pcm)
        overflow = len(buf) - limit_bytes
        if overflow > 0:
            overflow += overflow % SAMPLE_WIDTH
            del buf[:overflow]
            return overflow
        return 0

    def _buffer_recovery_pcm(
        self,
        state: _TrackStream,
        pcm: bytes,
        *,
        is_speech: bool,
        is_query: bool,
        t_start: float,
        t_session: float,
        parsed_ref: AudioRef | None,
    ) -> None:
        if is_speech or state.pending_speech:
            if not state.pending_speech:
                pre_roll_sec = len(state.pre_roll) / (SAMPLE_RATE * SAMPLE_WIDTH)
                state.pending_speech = True
                state.pending_t_start = max(0.0, t_start - pre_roll_sec)
                state.pending_t_session = max(0.0, t_session - pre_roll_sec)
            trimmed = self._append_bounded(state.pre_roll, pcm, self.max_recovery_buffer_bytes)
            if trimmed > 0:
                trimmed_sec = trimmed / (SAMPLE_RATE * SAMPLE_WIDTH)
                if state.pending_t_start is not None:
                    state.pending_t_start += trimmed_sec
                if state.pending_t_session is not None:
                    state.pending_t_session += trimmed_sec
            if is_query and parsed_ref is not None:
                if state.pending_query_start_byte is None:
                    state.pending_query_start_byte = parsed_ref.start_byte
                state.pending_query_end_byte = parsed_ref.end_byte
        elif not is_query and self.pre_roll_bytes > 0:
            self._append_bounded(state.pre_roll, pcm, self.pre_roll_bytes)

    def _launch_pending_stream(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        *,
        fallback_t_start: float = 0.0,
        fallback_t_session: float | None = None,
        extra_pcm: bytes = b"",
        parsed_ref: AudioRef | None = None,
        enqueue_eos: bool = False,
    ) -> None:
        if state.pending_speech and state.pending_t_start is not None:
            start_t = state.pending_t_start
            start_t_session = (
                state.pending_t_session
                if state.pending_t_session is not None
                else (
                    fallback_t_session
                    if fallback_t_session is not None
                    else max(0.0, time.time() - ctx._created_at)
                )
            )
        else:
            pre_roll_sec = len(state.pre_roll) / (SAMPLE_RATE * SAMPLE_WIDTH)
            start_t = max(0.0, fallback_t_start - pre_roll_sec)
            base_t_session = (
                fallback_t_session
                if fallback_t_session is not None
                else max(0.0, time.time() - ctx._created_at)
            )
            start_t_session = max(0.0, base_t_session - pre_roll_sec)

        pending_eos = state.pending_eos or enqueue_eos
        state.pending_speech = False
        state.pending_eos = False
        state.pending_t_start = None
        state.pending_t_session = None

        if state.role == TrackRole.QUERY:
            if state.pending_query_start_byte is not None:
                state.query_start_byte = state.pending_query_start_byte
                state.pending_query_start_byte = None
            if state.pending_query_end_byte is not None:
                state.query_end_byte = state.pending_query_end_byte
                state.pending_query_end_byte = None
            if parsed_ref is not None:
                if state.query_start_byte is None:
                    state.query_start_byte = parsed_ref.start_byte
                state.query_end_byte = parsed_ref.end_byte

        self._start_track_stream(ctx, state, t_start=start_t, t_session=start_t_session)
        if extra_pcm:
            self._enqueue_pcm(state, extra_pcm)
        if pending_eos:
            state.draining = True
            self._enqueue_eos(state)

    @staticmethod
    def _cancel_retry_task(state: _TrackStream) -> None:
        task = state.retry_task
        state.retry_task = None
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()

    def _clear_pending_state(self, state: _TrackStream) -> None:
        self._cancel_retry_task(state)
        state.pre_roll.clear()
        state.pending_speech = False
        state.pending_eos = False
        state.pending_t_start = None
        state.pending_t_session = None
        state.pending_query_start_byte = None
        state.pending_query_end_byte = None

    def _schedule_backoff_retry(self, ctx: SessionContext, state: _TrackStream) -> None:
        if self._stopping:
            return
        if state.retry_task is not None and not state.retry_task.done():
            return

        async def _delayed_retry() -> None:
            try:
                while not self._stopping:
                    delay = state.retry_after_mono - time.monotonic()
                    if delay <= 0.0:
                        break
                    await asyncio.sleep(delay)
                if self._stopping:
                    return
                is_running = (
                    state.active and state.worker_task is not None and not state.worker_task.done()
                )
                if not is_running and state.pending_speech and state.pre_roll:
                    self._launch_pending_stream(ctx, state)
            except asyncio.CancelledError:
                return
            finally:
                if state.retry_task is asyncio.current_task():
                    state.retry_task = None

        state.retry_task = asyncio.create_task(
            _delayed_retry(),
            name=f"sidear-xfyun-retry-{state.track}",
        )

    def _start_track_stream(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        *,
        t_start: float,
        t_session: float,
    ) -> None:
        self._cancel_retry_task(state)
        state.stream_idx += 1
        state.active = True
        state.draining = False
        state.current_rl = "1"
        state.last_speech_mono = time.monotonic()
        state.stream_start_track_t = t_start
        state.stream_start_t_session = max(0.0, t_session)
        state.pcm_queue = asyncio.Queue(maxsize=4096)
        if state.pre_roll:
            self._enqueue_pcm(state, bytes(state.pre_roll))
            state.pre_roll.clear()
        stream_id = state.stream_idx
        task = asyncio.create_task(
            self._run_stream(ctx, state, stream_id),
            name=f"sidear-xfyun-{state.track}-{stream_id}",
        )
        state.worker_task = task

    async def on_event(self, ctx: SessionContext, event: Event) -> None:
        if self._stopping:
            return
        track = str(event.payload.get("track", ""))
        if not track:
            return
        role = self._resolve_role(ctx, track, event)
        state = self._tracks.get(track)

        if event.type == EventType.AUDIO_EOS:
            if state is not None:
                state.role = role
                is_running = (
                    state.active and state.worker_task is not None and not state.worker_task.done()
                )
                if is_running:
                    if state.draining:
                        if state.pending_speech:
                            state.pending_eos = True
                    else:
                        state.draining = True
                        self._enqueue_eos(state)
                elif state.pending_speech and state.pre_roll:
                    if time.monotonic() >= state.retry_after_mono:
                        self._launch_pending_stream(ctx, state, enqueue_eos=True)
                    else:
                        state.pending_eos = True
                        self._schedule_backoff_retry(ctx, state)
            return

        audio_ref = event.payload.get("audio_ref")
        if not audio_ref:
            return
        try:
            raw_pcm = ctx.audio.read_pcm(audio_ref)
        except (IndexError, KeyError) as exc:
            logger.warning("Skipping unavailable audio_ref=%s (%s): %s", audio_ref, track, exc)
            return
        if not raw_pcm:
            return

        src_rate = ctx.audio.track_sample_rate(track)
        pcm = resample_pcm16_mono(raw_pcm, src_rate, SAMPLE_RATE)
        if not pcm:
            return

        if state is None:
            state = self._tracks[track] = _TrackStream(track=track, role=role)
        else:
            state.role = role

        is_query = role == TrackRole.QUERY
        parsed_ref: AudioRef | None = None
        with contextlib.suppress(ValueError):
            parsed_ref = AudioRef.parse(audio_ref)

        rms = pcm16_rms(pcm)
        is_speech = is_query or self.vad_rms_threshold <= 0.0 or rms >= self.vad_rms_threshold
        now_mono = time.monotonic()
        chunk_dur = len(pcm) / (SAMPLE_RATE * SAMPLE_WIDTH)
        t_start = float(event.payload.get("t_start", 0.0))
        raw_t_end = event.payload.get("t_end")
        t_end = float(raw_t_end) if raw_t_end is not None else (t_start + chunk_dur)
        chunk_t_session = event.payload.get("t_session")
        resolved_t_session = (
            float(chunk_t_session)
            if chunk_t_session is not None
            else max(0.0, event.ts - ctx._created_at)
        )

        is_running = state.active and state.worker_task is not None and not state.worker_task.done()
        if is_running and not state.draining:
            if is_query and parsed_ref is not None:
                if state.query_start_byte is None:
                    state.query_start_byte = parsed_ref.start_byte
                state.query_end_byte = parsed_ref.end_byte
            if is_speech:
                state.last_speech_mono = now_mono
            elif now_mono - state.last_speech_mono >= self.idle_timeout_sec:
                # Let the sender drain queued audio and close even if the device keeps
                # delivering silent packets faster than the socket consumes them.
                return
            state.last_t_end = max(state.last_t_end, t_end)
            state.last_t_session_end = max(state.last_t_session_end, resolved_t_session + chunk_dur)
            self._enqueue_pcm(state, pcm)
            return

        state.last_t_end = max(state.last_t_end, t_end)
        state.last_t_session_end = max(state.last_t_session_end, resolved_t_session + chunk_dur)

        if is_running and state.draining:
            if state.pending_eos:
                self._clear_pending_state(state)
            self._buffer_recovery_pcm(
                state,
                pcm,
                is_speech=is_speech,
                is_query=is_query,
                t_start=t_start,
                t_session=resolved_t_session,
                parsed_ref=parsed_ref,
            )
            return

        if now_mono < state.retry_after_mono:
            if state.pending_eos:
                self._clear_pending_state(state)
            self._buffer_recovery_pcm(
                state,
                pcm,
                is_speech=is_speech,
                is_query=is_query,
                t_start=t_start,
                t_session=resolved_t_session,
                parsed_ref=parsed_ref,
            )
            return

        if state.pending_eos:
            # A brand-new chunk arrived after a prior buffered utterance already ended with EOS;
            # start fresh instead of mixing utterances or truncating the new stream.
            self._clear_pending_state(state)

        if not is_speech and not state.pending_speech:
            if not is_query and self.pre_roll_bytes > 0:
                self._append_bounded(state.pre_roll, pcm, self.pre_roll_bytes)
            return

        self._launch_pending_stream(
            ctx,
            state,
            fallback_t_start=t_start,
            fallback_t_session=resolved_t_session,
            extra_pcm=pcm,
            parsed_ref=parsed_ref,
        )

    @staticmethod
    async def _queue_get_or_stop(
        queue: asyncio.Queue[bytes | None],
        stop_event: asyncio.Event,
        *,
        deadline: float | None = None,
    ) -> bytes | None | object:
        if stop_event.is_set():
            return _STOP_SENTINEL
        timeout: float | None = None
        if deadline is not None:
            timeout = deadline - asyncio.get_running_loop().time()
            if timeout <= 0.0:
                raise TimeoutError
        get_task = asyncio.create_task(queue.get())
        stop_task = asyncio.create_task(stop_event.wait())
        try:
            done, pending = await asyncio.wait(
                {get_task, stop_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if stop_task in done and not stop_task.cancelled():
                return _STOP_SENTINEL
            if get_task in done and not get_task.cancelled():
                return get_task.result()
            raise TimeoutError
        except BaseException:
            for task in (get_task, stop_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(get_task, stop_task, return_exceptions=True)
            raise

    async def _iter_frames(
        self,
        state: _TrackStream,
        *,
        stop_event: asyncio.Event | None = None,
    ) -> AsyncIterator[bytes]:
        """Send one frame per monotonic deadline, including ambient silence during gaps."""
        buf = bytearray()
        is_query = state.role == TrackRole.QUERY
        loop = asyncio.get_running_loop()
        interval = self.frame_interval_sec
        deadline = loop.time() + interval
        eos = False
        while not eos and not self._stopping:
            if stop_event is not None and stop_event.is_set():
                return
            while len(buf) < XFYUN_FRAME_BYTES:
                if stop_event is not None and stop_event.is_set():
                    return
                try:
                    item = state.pcm_queue.get_nowait()
                except asyncio.QueueEmpty:
                    if is_query:
                        if stop_event is None:
                            item = await state.pcm_queue.get()
                        else:
                            got = await self._queue_get_or_stop(state.pcm_queue, stop_event)
                            if got is _STOP_SENTINEL:
                                return
                            item = cast(bytes | None, got)
                    elif time.monotonic() - state.last_speech_mono >= self.idle_timeout_sec:
                        eos = True
                        break
                    else:
                        try:
                            if stop_event is None:
                                async with asyncio.timeout_at(deadline):
                                    item = await state.pcm_queue.get()
                            else:
                                got = await self._queue_get_or_stop(
                                    state.pcm_queue, stop_event, deadline=deadline
                                )
                                if got is _STOP_SENTINEL:
                                    return
                                item = cast(bytes | None, got)
                        except TimeoutError:
                            break
                if item is None:
                    eos = True
                    break
                buf.extend(item)

            if eos and not buf:
                return
            if stop_event is not None and stop_event.is_set():
                return
            if (delay := deadline - loop.time()) > 0:
                if stop_event is None:
                    await asyncio.sleep(delay)
                else:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_event.wait(), timeout=delay)
                    if stop_event.is_set():
                        return
            # Absorb normal write/scheduler overhead without replaying missed ticks
            # in a burst after a long stall or a paused private query.
            now = loop.time()
            if now - deadline >= interval:
                deadline = now
            deadline += interval
            if buf:
                frame = bytes(buf[:XFYUN_FRAME_BYTES]).ljust(XFYUN_FRAME_BYTES, b"\x00")
                del buf[:XFYUN_FRAME_BYTES]
                yield frame
            else:
                yield _SILENCE_FRAME

    async def _emit_error_alert(
        self, ctx: SessionContext, state: _TrackStream, detail: str
    ) -> None:
        state.alert_active = True
        with contextlib.suppress(RuntimeError):
            await ctx.emit_card(
                card_id=f"alert-xfyun-{state.track}",
                plugin=self.id,
                kind="error",
                title=f"Xfyun ASR error ({state.track})",
                body=detail,
                source=self.id,
            )

    async def _clear_error_alert(self, ctx: SessionContext, state: _TrackStream) -> None:
        if not state.alert_active:
            return
        state.alert_active = False
        with contextlib.suppress(RuntimeError):
            await ctx.emit_card(
                card_id=f"alert-xfyun-{state.track}",
                plugin=self.id,
                kind="error",
                title=f"Xfyun ASR recovered ({state.track})",
                body="",
                ttl_sec=0,
                source=self.id,
            )

    async def _emit_diarization_reset_warning(
        self, ctx: SessionContext, state: _TrackStream, stream_id: int
    ) -> None:
        with contextlib.suppress(RuntimeError):
            await ctx.emit_card(
                card_id=f"alert-xfyun-reset-{state.track}",
                plugin=self.id,
                kind="warning",
                title=f"Xfyun speaker IDs restarted ({state.track})",
                body=(
                    f"iFlytek stream #{stream_id} reconnected on track {state.track}; "
                    "cloud speaker IDs (spk_1, spk_2, ...) restarted from 1."
                ),
                ttl_sec=15.0,
                source=self.id,
            )

    async def _record_stream_failure(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        detail: str,
        *,
        immediate_alert: bool = False,
        is_warning: bool = False,
    ) -> None:
        self.error_count += 1
        state.consecutive_errors += 1
        delay = self._compute_backoff_sec(state.consecutive_errors)
        state.retry_after_mono = time.monotonic() + delay
        if is_warning:
            logger.warning(
                "XfyunASRProcessor(%s) stream warning (consecutive=%d, retry_in=%.2fs): %s",
                state.track,
                state.consecutive_errors,
                delay,
                detail,
            )
        else:
            logger.error(
                "XfyunASRProcessor(%s) stream error (consecutive=%d, retry_in=%.2fs): %s",
                state.track,
                state.consecutive_errors,
                delay,
                detail,
            )
        if immediate_alert or state.consecutive_errors >= 2:
            await self._emit_error_alert(ctx, state, detail)

    def _salvage_unsent_pcm(self, state: _TrackStream) -> None:
        unsent = bytearray()
        while True:
            try:
                item = state.pcm_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if isinstance(item, bytes) and item:
                unsent.extend(item)
        if not unsent:
            return
        has_speech = (
            self.vad_rms_threshold <= 0.0 or pcm16_rms(bytes(unsent)) >= self.vad_rms_threshold
        )
        had_pending_speech = state.pending_speech
        unsent_len = len(unsent)
        if state.pre_roll:
            unsent.extend(state.pre_roll)
            state.pre_roll.clear()
        limit = (
            self.max_recovery_buffer_bytes
            if (has_speech or had_pending_speech)
            else self.pre_roll_bytes
        )
        trimmed = self._append_bounded(state.pre_roll, bytes(unsent), limit)
        bps = SAMPLE_RATE * SAMPLE_WIDTH
        if has_speech and not had_pending_speech:
            salvaged_dur = len(state.pre_roll) / bps
            state.pending_speech = True
            state.pending_t_start = max(0.0, state.last_t_end - salvaged_dur)
            state.pending_t_session = max(0.0, state.last_t_session_end - salvaged_dur)
        elif had_pending_speech:
            # Older unsent PCM was prepended ahead of existing recovery audio; shift anchor
            # only by the net bytes kept/trimmed rather than resetting to stream_start_*.
            kept_unsent = max(0, unsent_len - trimmed)
            dropped_pending = max(0, trimmed - unsent_len)
            delta_sec = (dropped_pending - kept_unsent) / bps
            if state.pending_t_start is not None:
                state.pending_t_start = max(0.0, state.pending_t_start + delta_sec)
            else:
                state.pending_t_start = max(0.0, state.last_t_end - len(state.pre_roll) / bps)
            if state.pending_t_session is not None:
                state.pending_t_session = max(0.0, state.pending_t_session + delta_sec)
            else:
                state.pending_t_session = max(
                    0.0, state.last_t_session_end - len(state.pre_roll) / bps
                )

    async def _run_stream(self, ctx: SessionContext, state: _TrackStream, stream_id: int) -> None:
        try:
            app_id, api_key, api_secret = self._credentials()
        except RuntimeError as exc:
            await self._record_stream_failure(ctx, state, str(exc), immediate_alert=True)
            state.draining = False
            state.active = False
            return

        run = _StreamRunState(last_server_msg_mono=time.monotonic())
        stream_failed = False

        try:
            async with contextlib.AsyncExitStack() as stack:
                ws: Any = None
                for attempt in range(2):
                    url = build_xfyun_ws_url(
                        app_id,
                        api_key,
                        api_secret,
                        base_url=self.base_url,
                        lang=self.lang,
                        role_type=self.role_type if state.role != TrackRole.QUERY else "0",
                        feature_ids=self.feature_ids if state.role != TrackRole.QUERY else None,
                    )
                    self.connect_count += 1
                    try:
                        ws = await stack.enter_async_context(self._ws_connect(url))
                        break
                    except (TimeoutError, OSError):
                        if attempt:
                            raise
                        # No bytes have been sent. Keep speech queued during this handshake.
                        self.error_count += 1
                        logger.warning(
                            "Retrying XfyunASRProcessor(%s) opening handshake", state.track
                        )

                if (
                    stream_id > 1
                    and state.role == TrackRole.AMBIENT
                    and self.role_type
                    and self.role_type != "0"
                ):
                    await self._emit_diarization_reset_warning(ctx, state, stream_id)

                run.last_server_msg_mono = time.monotonic()
                recv_task = asyncio.create_task(
                    self._recv_loop(ctx, state, stream_id, ws, run),
                    name=f"sidear-xfyun-recv-{state.track}-{stream_id}",
                )
                try:
                    silence_reset_sec = (
                        min(3.0, self.liveness_timeout_sec / 2.0)
                        if self.liveness_timeout_sec > 0.0
                        else 0.0
                    )
                    async for frame in self._iter_frames(state, stop_event=run.recv_done):
                        if recv_task.done():
                            break
                        is_speech_frame = frame is not _SILENCE_FRAME and (
                            state.role == TrackRole.QUERY
                            or (
                                pcm16_rms(frame) >= self.vad_rms_threshold
                                if self.vad_rms_threshold > 0.0
                                else pcm16_rms(frame) > 0.0
                            )
                        )
                        now_mono = time.monotonic()
                        if is_speech_frame:
                            run.silence_since_mono = None
                            if run.active_speech_since_mono is None:
                                run.active_speech_since_mono = now_mono
                            elif (
                                self.liveness_timeout_sec > 0.0
                                and (now_mono - run.active_speech_since_mono)
                                >= self.liveness_timeout_sec
                                and (now_mono - run.last_server_msg_mono)
                                >= self.liveness_timeout_sec
                            ):
                                elapsed = now_mono - run.active_speech_since_mono
                                raise _XfyunLivenessTimeoutError(
                                    f"No server ASR response for {elapsed:.1f}s "
                                    f"while streaming speech on track {state.track}"
                                )
                        elif run.active_speech_since_mono is not None:
                            if run.silence_since_mono is None:
                                run.silence_since_mono = now_mono
                            elif (now_mono - run.silence_since_mono) >= silence_reset_sec:
                                run.active_speech_since_mono = None
                                run.silence_since_mono = None
                        try:
                            await asyncio.wait_for(ws.send(frame), timeout=self.send_timeout_sec)
                        except TimeoutError as exc:
                            raise _XfyunSendTimeoutError(
                                f"Timed out sending audio frame after {self.send_timeout_sec:.1f}s"
                            ) from exc

                    state.draining = True
                    if not recv_task.done() and not run.recv_done.is_set():
                        end_frame: dict[str, Any] = {"end": True}
                        if run.session_id:
                            end_frame["sessionId"] = run.session_id
                        run.eos_sent = True
                        try:
                            await asyncio.wait_for(
                                ws.send(json.dumps(end_frame)),
                                timeout=self.send_timeout_sec,
                            )
                        except TimeoutError as exc:
                            raise _XfyunSendTimeoutError(
                                f"Timed out sending end frame after {self.send_timeout_sec:.1f}s"
                            ) from exc
                        except Exception:
                            pass
                        with contextlib.suppress(TimeoutError):
                            await asyncio.wait_for(
                                asyncio.shield(recv_task), timeout=self.eos_drain_timeout_sec
                            )
                    elif run.recv_done.is_set() and not recv_task.done():
                        with contextlib.suppress(TimeoutError, Exception):
                            await asyncio.wait_for(asyncio.shield(recv_task), timeout=1.0)

                    if run.server_error is not None:
                        stream_failed = True
                        await self._record_stream_failure(
                            ctx,
                            state,
                            f"Server error: {run.server_error}",
                            immediate_alert=True,
                        )
                    elif recv_task.done() and not recv_task.cancelled():
                        recv_exc = recv_task.exception()
                        if recv_exc is not None:
                            stream_failed = True
                            detail = (
                                self._describe_connect_error(recv_exc)
                                if isinstance(recv_exc, Exception)
                                else str(recv_exc)
                            )
                            await self._record_stream_failure(ctx, state, detail)
                        elif not run.eos_sent and not run.last_seen.is_set() and not self._stopping:
                            stream_failed = True
                            await self._record_stream_failure(
                                ctx,
                                state,
                                "WebSocket closed unexpectedly before EOS",
                            )
                    if not stream_failed:
                        state.consecutive_errors = 0
                        state.retry_after_mono = 0.0
                finally:
                    if not recv_task.done():
                        recv_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await recv_task
        except asyncio.CancelledError:
            raise
        except _XfyunLivenessTimeoutError as exc:
            stream_failed = True
            await self._record_stream_failure(
                ctx,
                state,
                str(exc),
                immediate_alert=True,
                is_warning=True,
            )
        except _XfyunSendTimeoutError as exc:
            stream_failed = True
            await self._record_stream_failure(ctx, state, str(exc), immediate_alert=True)
        except Exception as exc:
            stream_failed = True
            detail = self._describe_connect_error(exc)
            immediate = not isinstance(exc, (TimeoutError, OSError))
            await self._record_stream_failure(ctx, state, detail, immediate_alert=immediate)
        finally:
            if state.role == TrackRole.QUERY:
                await self._flush_query_input(ctx, state)
            elif stream_failed and not self._stopping:
                self._salvage_unsent_pcm(state)
            state.draining = False
            state.active = False
            if (
                not self._stopping
                and not stream_failed
                and state.pending_speech
                and state.pre_roll
                and time.monotonic() >= state.retry_after_mono
            ):
                self._launch_pending_stream(ctx, state)
            elif (
                not self._stopping and state.pending_speech and state.pre_roll and state.pending_eos
            ):
                self._schedule_backoff_retry(ctx, state)

    async def _recv_loop(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        stream_id: int,
        ws: Any,
        run: _StreamRunState,
    ) -> None:
        try:
            async for raw in ws:
                run.last_server_msg_mono = time.monotonic()
                if isinstance(raw, bytes):
                    continue
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(msg, dict):
                    continue

                data = msg.get("data")
                if isinstance(data, dict):
                    sid = data.get("sessionId") or msg.get("sessionId")
                    if sid and not run.session_id:
                        run.session_id = str(sid)

                err_detail = _extract_xfyun_error(msg)
                if err_detail is not None:
                    run.server_error = err_detail
                    break

                parsed = parse_xfyun_result(msg, current_rl=state.current_rl)
                if parsed is None:
                    continue

                run.got_result = True
                run.active_speech_since_mono = None
                run.silence_since_mono = None
                state.consecutive_errors = 0
                state.retry_after_mono = 0.0
                if parsed.runs and state.alert_active:
                    await self._clear_error_alert(ctx, state)

                if parsed.is_final:
                    state.current_rl = parsed.next_rl
                if state.role == TrackRole.QUERY:
                    if parsed.is_final:
                        for text_run in parsed.runs:
                            state.query_texts.append(text_run.text)
                    if parsed.is_last:
                        run.last_seen.set()
                        break
                    continue

                if not parsed.is_final:
                    if self.emit_deltas and parsed.runs:
                        first = parsed.runs[0]
                        combined = "".join(r.text for r in parsed.runs)
                        seg_id = f"{state.track}_xf_{stream_id}_{state.utt_idx}"
                        await ctx.emit_transcript(
                            seg_id=seg_id,
                            track=state.track,
                            speaker_id=f"spk_{first.rl}",
                            text=combined,
                            t_start=state.stream_start_track_t + parsed.bg_ms / 1000.0,
                            t_end=state.stream_start_track_t + parsed.ed_ms / 1000.0,
                            t_session=state.stream_start_t_session + parsed.bg_ms / 1000.0,
                            final=False,
                            source=self.id,
                        )
                else:
                    for text_run in parsed.runs:
                        seg_id = f"{state.track}_xf_{stream_id}_{state.utt_idx}"
                        state.utt_idx += 1
                        await ctx.emit_transcript(
                            seg_id=seg_id,
                            track=state.track,
                            speaker_id=f"spk_{text_run.rl}",
                            text=text_run.text,
                            t_start=state.stream_start_track_t + text_run.bg_ms / 1000.0,
                            t_end=state.stream_start_track_t + text_run.ed_ms / 1000.0,
                            t_session=state.stream_start_t_session + text_run.bg_ms / 1000.0,
                            final=True,
                            source=self.id,
                        )

                if parsed.is_last:
                    run.last_seen.set()
                    break
        finally:
            run.recv_done.set()

    async def _flush_query_input(self, ctx: SessionContext, state: _TrackStream) -> None:
        text = "".join(state.query_texts).strip()
        audio_ref = (
            AudioRef(
                track=state.track,
                start_byte=state.query_start_byte,
                end_byte=state.query_end_byte,
            ).format()
            if state.query_start_byte is not None and state.query_end_byte is not None
            else None
        )
        state.reset_query_state()
        if text:
            await ctx.emit_user_input(
                text=text,
                modality="voice",
                audio_ref=audio_ref,
                source=self.id,
            )

    @staticmethod
    def _describe_connect_error(exc: Exception) -> str:
        cause = exc.__cause__
        if cause is not None and "invalid status code" in str(cause):
            return (
                f"{exc} ({cause}; iFlytek gateway returns custom 5-digit status codes like "
                "35010 when accessKeyId/service entitlement is not active)"
            )
        return f"{type(exc).__name__}: {exc}"

    async def wait_idle(self) -> None:
        """Await all active per-track streaming tasks (including chained restarts)."""
        while True:
            tasks = [
                st.worker_task
                for st in self._tracks.values()
                if st.worker_task is not None and not st.worker_task.done()
            ]
            if not tasks:
                return
            await asyncio.gather(*tasks, return_exceptions=True)

    async def flush(self, ctx: SessionContext) -> None:
        """Signal EOS on all active tracks and wait for final transcription results."""
        for state in list(self._tracks.values()):
            if state.pending_speech:
                state.pending_eos = True
            if state.active and not state.draining:
                state.draining = True
                self._enqueue_eos(state)
        await self.wait_idle()

    async def stop(self, ctx: SessionContext) -> None:
        self._stopping = True
        tasks: list[asyncio.Task[None]] = []
        for st in self._tracks.values():
            if st.retry_task is not None and not st.retry_task.done():
                tasks.append(st.retry_task)
            if st.worker_task is not None and not st.worker_task.done():
                tasks.append(st.worker_task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tracks.clear()
