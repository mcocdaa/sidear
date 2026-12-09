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
from typing import Any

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
XFYUN_FRAME_MS = 40
XFYUN_FRAME_BYTES = (SAMPLE_RATE * SAMPLE_WIDTH * XFYUN_FRAME_MS) // 1000  # 1280 bytes
_SILENCE_FRAME = b"\x00" * XFYUN_FRAME_BYTES
_BJ_TZ = timezone(timedelta(hours=8))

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
    run_ed_ms = ed_ms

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
                    else:
                        # Drop leading orphan punctuation (e.g. "。" / "，") before speaker switch.
                        buf = []
                        run_bg_ms = max(bg_ms, min(ed_ms, wb_ms)) if wb_ms > bg_ms else bg_ms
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
    active: bool = False
    last_speech_mono: float = 0.0
    stream_start_t_session: float = 0.0
    stream_start_track_t: float = 0.0
    query_start_byte: int | None = None
    query_end_byte: int | None = None
    query_texts: list[str] = field(default_factory=list)
    pre_roll: bytearray = field(default_factory=bytearray)

    def reset_query_state(self) -> None:
        self.query_start_byte = None
        self.query_end_byte = None
        self.query_texts.clear()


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
    subscribes = (EventType.AUDIO_CHUNK, EventType.AUDIO_EOS)
    gate = GatePolicy()

    open_timeout_sec: float = 25.0
    close_timeout_sec: float = 8.0
    eos_drain_timeout_sec: float = 8.0
    frame_interval_sec: float = XFYUN_FRAME_MS / 1000.0
    pre_roll_bytes: int = SAMPLE_RATE * SAMPLE_WIDTH // 2  # 500ms pre-roll before VAD trigger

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
        vad_rms_threshold: float = 220.0,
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
        self.vad_rms_threshold = max(0.0, float(vad_rms_threshold))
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

    def _start_track_stream(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        *,
        t_start: float,
        t_session: float,
    ) -> None:
        state.stream_idx += 1
        state.active = True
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
            if state is not None and state.active:
                state.role = role
                self._enqueue_eos(state)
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
        if is_query and parsed_ref is not None:
            if state.query_start_byte is None:
                state.query_start_byte = parsed_ref.start_byte
            state.query_end_byte = parsed_ref.end_byte

        rms = pcm16_rms(pcm)
        is_speech = is_query or self.vad_rms_threshold <= 0.0 or rms >= self.vad_rms_threshold
        now_mono = time.monotonic()
        t_start = float(event.payload.get("t_start", 0.0))
        chunk_t_session = event.payload.get("t_session")
        resolved_t_session = (
            float(chunk_t_session)
            if chunk_t_session is not None
            else max(0.0, event.ts - ctx._created_at)
        )

        if not state.active or state.worker_task is None or state.worker_task.done():
            if not is_speech:
                if not is_query and self.pre_roll_bytes > 0:
                    state.pre_roll.extend(pcm)
                    overflow = len(state.pre_roll) - self.pre_roll_bytes
                    if overflow > 0:
                        overflow += overflow % SAMPLE_WIDTH
                        del state.pre_roll[:overflow]
                return
            pre_roll_sec = len(state.pre_roll) / (SAMPLE_RATE * SAMPLE_WIDTH)
            self._start_track_stream(
                ctx,
                state,
                t_start=max(0.0, t_start - pre_roll_sec),
                t_session=max(0.0, resolved_t_session - pre_roll_sec),
            )
            self._enqueue_pcm(state, pcm)
            return

        if is_speech:
            state.last_speech_mono = now_mono
        elif now_mono - state.last_speech_mono >= self.idle_timeout_sec:
            # Let the sender drain queued audio and close even if the device keeps
            # delivering silent packets faster than the socket consumes them.
            return
        self._enqueue_pcm(state, pcm)

    async def _iter_frames(self, state: _TrackStream) -> AsyncIterator[bytes]:
        """Send one frame per monotonic deadline, including ambient silence during gaps."""
        buf = bytearray()
        is_query = state.role == TrackRole.QUERY
        loop = asyncio.get_running_loop()
        interval = self.frame_interval_sec
        deadline = loop.time() + interval
        eos = False
        while not eos and not self._stopping:
            while len(buf) < XFYUN_FRAME_BYTES:
                try:
                    item = state.pcm_queue.get_nowait()
                except asyncio.QueueEmpty:
                    if is_query:
                        item = await state.pcm_queue.get()
                    elif time.monotonic() - state.last_speech_mono >= self.idle_timeout_sec:
                        eos = True
                        break
                    else:
                        try:
                            async with asyncio.timeout_at(deadline):
                                item = await state.pcm_queue.get()
                        except TimeoutError:
                            break
                if item is None:
                    eos = True
                    break
                buf.extend(item)

            if eos and not buf:
                return
            if (delay := deadline - loop.time()) > 0:
                await asyncio.sleep(delay)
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

    async def _run_stream(self, ctx: SessionContext, state: _TrackStream, stream_id: int) -> None:
        try:
            app_id, api_key, api_secret = self._credentials()
        except RuntimeError:
            self.error_count += 1
            logger.exception("XfyunASRProcessor missing credentials")
            state.active = False
            return

        session_id_box: list[str] = []
        last_seen = asyncio.Event()

        try:
            async with contextlib.AsyncExitStack() as stack:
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
                recv_task = asyncio.create_task(
                    self._recv_loop(ctx, state, stream_id, ws, session_id_box, last_seen),
                    name=f"sidear-xfyun-recv-{state.track}-{stream_id}",
                )
                try:
                    async for frame in self._iter_frames(state):
                        if recv_task.done():
                            break
                        await ws.send(frame)
                    if not recv_task.done():
                        end_frame: dict[str, Any] = {"end": True}
                        if session_id_box:
                            end_frame["sessionId"] = session_id_box[0]
                        with contextlib.suppress(Exception):
                            await ws.send(json.dumps(end_frame))
                        with contextlib.suppress(TimeoutError):
                            await asyncio.wait_for(
                                asyncio.shield(recv_task), timeout=self.eos_drain_timeout_sec
                            )
                finally:
                    if not recv_task.done():
                        recv_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await recv_task
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.error_count += 1
            detail = self._describe_connect_error(exc)
            logger.error("XfyunASRProcessor(%s) stream error: %s", state.track, detail)
            await asyncio.sleep(0.2 + random.uniform(0.0, 0.1))
        finally:
            if state.role == TrackRole.QUERY:
                await self._flush_query_input(ctx, state)
            state.active = False

    async def _recv_loop(
        self,
        ctx: SessionContext,
        state: _TrackStream,
        stream_id: int,
        ws: Any,
        session_id_box: list[str],
        last_seen: asyncio.Event,
    ) -> None:
        async for raw in ws:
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
                if sid and not session_id_box:
                    session_id_box.append(str(sid))

            msg_type = str(msg.get("msg_type") or msg.get("action") or "").strip().lower()
            if msg_type == "error":
                self.error_count += 1
                logger.error("XfyunASRProcessor(%s) server error: %s", state.track, msg)
                break

            parsed = parse_xfyun_result(msg, current_rl=state.current_rl)
            if parsed is None:
                continue

            if parsed.is_final:
                state.current_rl = parsed.next_rl
            if state.role == TrackRole.QUERY:
                if parsed.is_final:
                    for run in parsed.runs:
                        state.query_texts.append(run.text)
                if parsed.is_last:
                    last_seen.set()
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
                for run in parsed.runs:
                    seg_id = f"{state.track}_xf_{stream_id}_{state.utt_idx}"
                    state.utt_idx += 1
                    await ctx.emit_transcript(
                        seg_id=seg_id,
                        track=state.track,
                        speaker_id=f"spk_{run.rl}",
                        text=run.text,
                        t_start=state.stream_start_track_t + run.bg_ms / 1000.0,
                        t_end=state.stream_start_track_t + run.ed_ms / 1000.0,
                        t_session=state.stream_start_t_session + run.bg_ms / 1000.0,
                        final=True,
                        source=self.id,
                    )

            if parsed.is_last:
                last_seen.set()
                break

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
        """Await all active per-track streaming tasks."""
        tasks = [
            st.worker_task
            for st in self._tracks.values()
            if st.worker_task is not None and not st.worker_task.done()
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def flush(self, ctx: SessionContext) -> None:
        """Signal EOS on all active tracks and wait for final transcription results."""
        for state in list(self._tracks.values()):
            if state.active:
                self._enqueue_eos(state)
        await self.wait_idle()

    async def stop(self, ctx: SessionContext) -> None:
        self._stopping = True
        tasks = [
            st.worker_task
            for st in self._tracks.values()
            if st.worker_task is not None and not st.worker_task.done()
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tracks.clear()
