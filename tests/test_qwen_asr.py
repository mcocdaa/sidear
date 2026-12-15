"""Offline contracts for Qwen streaming, local attribution and the shared app factory."""

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
from fastapi.testclient import TestClient

from sidear import cli
from sidear.composition import ServeConfig, build_serve_app
from sidear.core import SessionContext, SidearRuntime
from sidear.processors import qwen_stream
from sidear.processors.qwen_asr import QwenASRProcessor
from sidear.processors.qwen_stream import QwenStream
from sidear.providers import select_asr
from sidear.quality import SessionQuality

FRAME = b"\x00\x10" * 1600


def sentence(text, start=0, end=100, **kw):
    return dict(text=text, begin_time=start, end_time=end, sentence_end=end is not None, **kw)


def one_voice(pcm, track, rate):
    return [(0, len(pcm) // 2, "spk_1")]


class Socket:
    def __init__(self, results):
        self.results = results
        self.sent = []
        self.replies = asyncio.Queue()
        self.closed = False

    def reply(self, event, payload=None):
        self.replies.put_nowait(
            json.dumps(
                {"header": {"event": event, "task_id": self.task_id}, "payload": payload or {}}
            )
        )

    async def send(self, data):
        if isinstance(data, bytes):
            self.sent.append(data)
            return
        cmd = json.loads(data)
        header = cmd["header"]
        assert header["streaming"] == "duplex"
        if header["action"] == "run-task":
            self.task_id = header["task_id"]
            self.config = cmd["payload"]
            self.reply("task-started")
            return
        assert header["action"] == "finish-task"
        assert header["task_id"] == self.task_id
        for s in self.results:
            self.reply("result-generated", {"output": {"sentence": s}})
        self.reply("task-finished")

    async def recv(self):
        return await self.replies.get()


@pytest.fixture
def install(monkeypatch):
    def use(factory):
        opened = []

        @asynccontextmanager
        async def connection(uri, **kwargs):
            assert uri == "wss://maas.qianwenaiapi.com/api-ws/v1/inference"
            assert kwargs["additional_headers"]["Authorization"] == "Bearer test"
            ws = factory()
            opened.append(ws)
            try:
                yield ws
            finally:
                ws.closed = True

        monkeypatch.setattr(qwen_stream, "connect", connection)
        return opened

    return use


def test_cli_and_missing_key(monkeypatch):
    for args in [["serve"], ["replay", "x.wav"], ["mcp", "--replay", "x.wav"]]:
        assert cli.build_parser().parse_args([*args, "--asr", "qwen"]).asr == "qwen"
    monkeypatch.delenv("DASHSCOPE_API_KEY", raising=False)
    with pytest.raises(ValueError, match="DASHSCOPE_API_KEY"):
        build_serve_app(ServeConfig(asr_factory=select_asr("qwen"), enable_mcp=False))


def test_app_factory_dual_track_and_finish(monkeypatch, install, tmp_path):
    monkeypatch.setenv("DASHSCOPE_API_KEY", "test")
    monkeypatch.setenv("QWEN_ASR_HOTWORDS", " loss, ,鞍点,loss ")
    profiles = []

    class Voices:
        def __init__(self):
            profiles.append(self)

        def split(self, pcm, track, rate):
            assert rate == 16000 and pcm == FRAME
            return one_voice(pcm, track, rate)

    monkeypatch.setattr("sidear.providers._speakers", Voices)
    words = tmp_path / "local.json"
    words.write_text('[{"term":"private","aliases":["local"]}]')
    opened = install(lambda: Socket([sentence("预", end=None), sentence("预训练的loss")]))
    app, _ = build_serve_app(
        ServeConfig(asr_factory=select_asr("qwen"), enable_mcp=False, glossary=words)
    )
    with TestClient(app) as c:
        assert c.post("/api/sessions", json={"session_id": "child"}).status_code == 201
        assert len(profiles) == 2 and not opened
        for track in ("mic", "sys"):
            with c.websocket_connect(f"/ws/sessions/child/audio/{track}?sample_rate=16000") as ws:
                ws.send_bytes(FRAME)
                ws.send_json({"type": "eos"})
        snap = c.post("/api/sessions/child/finish").json()
        assert snap["status"] == "finished" and snap["asr_mode"] == "qwen"
        assert {x["speaker_id"] for x in snap["segments"]} == {"mic:spk_1", "sys:spk_1"}
        assert len(snap["segments"]) == 2 and all(x["is_final"] for x in snap["segments"])
        assert not c.get("/api/sessions/default/snapshot").json()["segments"]
    assert len({s.task_id for s in opened}) == 2
    for s in opened:
        assert s.closed and s.sent == [FRAME]
        assert s.config["model"] == "qwen-audio-3.1-asr-flash-streaming"
        assert s.config["parameters"] == {
            "format": "pcm",
            "sample_rate": 16000,
            "max_sentence_silence": 400,
            "heartbeat": True,
            "vocabulary": {"loss": 5, "鞍点": 5},
        }
        assert "private" not in json.dumps(s.config)


async def test_private_eos_and_resampling(install):
    opened = install(
        lambda: Socket([sentence("我", end=None), sentence("问"), sentence("题", 100, 200)])
    )
    ctx = SessionContext("query")
    proc = QwenASRProcessor(QwenStream("test"), lambda *_: pytest.fail("private split"))
    rt = SidearRuntime(ctx).add_processor(proc)
    await rt.start()
    try:
        for _ in range(2):
            await ctx.push_audio("ptt", FRAME, role="query", sample_rate=8000)
            await ctx.end_track("ptt")
        await rt.wait_sources_and_flush()
        assert [q.text for q in ctx.inputs] == ["问题", "问题"]
        assert [q.audio_ref for q in ctx.inputs] == ["ptt:0:3200", "ptt:3200:6400"]
        assert not ctx.segments and not ctx.snapshot()["speakers"]
        assert [s.sent for s in opened] == [[FRAME, FRAME], [FRAME, FRAME]]
    finally:
        await rt.stop()


async def test_two_people_in_one_sentence(install):
    words = [
        {"begin_time": k * 100, "end_time": k * 100 + 100, "text": text}
        for k, text in enumerate(("你好", "OK", "对"))
    ]
    final = sentence("你好！OK，对。", end=300, words=words)
    opened = install(lambda: Socket([sentence("你", end=None), final, final]))

    def split(pcm, track, rate):
        return [(0, 1600, "spk_1"), (1600, 3200, "spk_2"), (3200, 4800, "spk_1")]

    ctx = SessionContext("multiple")
    rt = SidearRuntime(ctx).add_processor(QwenASRProcessor(QwenStream("test"), split))
    await rt.start()
    try:
        await ctx.push_audio("sys", FRAME * 3)
        await rt.wait_sources_and_flush()
        assert opened[0].sent == [FRAME] * 3
        segs = ctx.get_segments()
        assert [s.text for s in segs] == ["你好！", "OK，", "对。"]
        assert [s.speaker_id for s in segs] == ["sys:spk_1", "sys:spk_2", "sys:spk_1"]
        assert [s.t_start for s in segs] == [0, 0.1, 0.2]
        assert all(s.is_final for s in segs)
    finally:
        await rt.stop()


class Interrupted(Socket):
    def reply(self, event, payload=None):
        if event == "task-finished":
            super().reply("task-failed", {"message": "sensitive-provider-detail"})
        else:
            super().reply(event, payload)


async def test_retry_only_uncommitted_audio(install, caplog):
    first = Interrupted([{"heartbeat": True}, sentence("甲")])
    second = Socket([sentence("乙", end=None), sentence("乙")])
    attempts = iter([first, second])
    opened = install(lambda: next(attempts))
    ctx = SessionContext()
    proc = QwenASRProcessor(QwenStream("test"), one_voice, emit_deltas=False)
    proc.retry_base_sec = 0
    rt = SidearRuntime(ctx).add_processor(proc)
    SessionQuality.attach(rt)
    await rt.start()
    try:
        quiet = bytes(len(FRAME))
        await ctx.push_audio("mic", FRAME + quiet)
        await rt.wait_sources_and_flush()
        assert opened == [first, second] and all(s.closed for s in opened)
        assert first.sent == [FRAME, quiet] and second.sent == [quiet]
        assert [s.text for s in ctx.get_segments()] == ["甲", "乙"]
        assert [s.t_start for s in ctx.get_segments()] == [0, 0.1]
        assert proc.error_count == 1
        assert SessionQuality.find(rt).snapshot()["tracks"]["mic"]["failures"] == 0
        assert "sensitive-provider-detail" not in caplog.text + str(ctx.snapshot())
        assert not ctx.snapshot()["cards"]
    finally:
        await rt.stop()


async def test_private_query_with_lost_audio_is_never_executed(install):
    opened = install(lambda: Interrupted([sentence("一半")]) if not opened else Interrupted([]))
    ctx = SessionContext()
    proc = QwenASRProcessor(QwenStream("test"), one_voice)
    proc.retry_base_sec = 0
    rt = SidearRuntime(ctx).add_processor(proc)
    await rt.start()
    try:
        await ctx.push_audio("ptt", FRAME * 2, role="query")
        await ctx.end_track("ptt")
        await rt.wait_sources_and_flush()
        assert len(opened) == 2 and proc.error_count == 2
        assert not ctx.inputs and not ctx.segments
    finally:
        await rt.stop()


@pytest.mark.parametrize("failure", ["rejected", "hung", "write"])
async def test_failed_connection_is_bounded_and_visible(install, caplog, failure):
    class Broken(Socket):
        async def send(self, data):
            if failure == "hung" or failure == "write" and isinstance(data, bytes):
                await asyncio.Event().wait()
            await super().send(data)

        def reply(self, event, payload=None):
            if failure == "rejected":
                super().reply("task-failed", {"message": "sensitive-provider-detail"})
            else:
                super().reply(event, payload)

    opened = install(lambda: Broken([]))
    ctx = SessionContext()
    stream = QwenStream("test")
    stream.io_timeout = 0.01
    proc = QwenASRProcessor(stream, one_voice)
    proc.retry_base_sec = 0
    rt = SidearRuntime(ctx).add_processor(proc)
    SessionQuality.attach(rt)
    await rt.start()
    try:
        await ctx.push_audio("sys", FRAME)
        await ctx.end_track("sys")
        await asyncio.wait_for(rt.wait_sources_and_flush(), timeout=1)
        assert len(opened) == 2 and all(s.closed for s in opened)
        assert proc.error_count == 2 and not ctx.segments
        assert SessionQuality.find(rt).snapshot()["tracks"]["sys"]["failures"] == 1
        assert "alert-asr-qwen-sys" in str(ctx.snapshot()["cards"])
        assert "sensitive-provider-detail" not in caplog.text + str(ctx.snapshot())
    finally:
        await rt.stop()


async def test_flush_deadline_and_bounded_queue(install):
    class Blocked(Socket):
        async def recv(self):
            await asyncio.Event().wait()

    opened = install(lambda: Blocked([]))
    ctx = SessionContext()
    proc = QwenASRProcessor(QwenStream("test"), one_voice)
    proc.flush_timeout = 0.02
    proc.max_waiting = 1
    rt = SidearRuntime(ctx).add_processor(proc)
    SessionQuality.attach(rt)
    await rt.start()
    try:
        for _ in range(3):
            await ctx.push_audio("mic", FRAME)
            await ctx.end_track("mic")
        await ctx.bus.drain()
        quality = SessionQuality.find(rt)
        assert quality.snapshot()["tracks"]["mic"]["failures"] == 1
        await asyncio.wait_for(rt.wait_sources_and_flush(), timeout=1)
        await rt.flush_all()
        assert len(opened) == 1 and opened[0].closed
        assert quality.snapshot()["tracks"]["mic"]["failures"] == 3
    finally:
        await rt.stop()


async def test_missing_speaker_evidence_preserves_original(install):
    opened = install(lambda: Socket([sentence("原文，OK！"), sentence("二。", 100, 200)]))

    def split(pcm, track, rate):
        if not ctx.get_segments(final_only=True):
            raise RuntimeError("local model error")
        return [(0, 800, "spk_1"), (800, 1600, "spk_2")]

    ctx = SessionContext()
    rt = SidearRuntime(ctx).add_processor(QwenASRProcessor(QwenStream("test"), split))
    await rt.start()
    try:
        await ctx.push_audio("sys", FRAME * 2)
        await rt.wait_sources_and_flush()
        assert len(opened) == 1
        assert [s.text for s in ctx.get_segments()] == ["原文，OK！", "二。"]
        assert all(s.speaker_id == "sys:spk_unknown" for s in ctx.get_segments())
        assert "alert-asr-qwen-speakers" in str(ctx.snapshot()["cards"])
    finally:
        await rt.stop()


async def test_ninety_minute_dual_track_timeline_with_rolling_buffer():
    """Accelerated sample clock. No wall-clock or provider accuracy claims."""
    tracks = ("mic", "sys")
    sent = 0
    caught_up = asyncio.Event()

    class Timeline:
        async def run(self, frames, on_sentence):
            nonlocal sent
            count = 0
            async for frame in frames:
                assert frame == FRAME
                count += 1
                if count % 100 == 0:
                    end = count * 100
                    await on_sentence(sentence(str(count), end - 10000, end))
                    sent += 1
                    if sent % 2 == 0:
                        caught_up.set()
            assert count == 54000

    ctx = SessionContext(audio_max_seconds=21)
    proc = QwenASRProcessor(Timeline(), one_voice)
    rt = SidearRuntime(ctx).add_processor(proc)
    await rt.start()
    try:
        chunk = FRAME * 100
        async with asyncio.timeout(20):
            for _ in range(540):
                caught_up.clear()
                for track in tracks:
                    await ctx.push_audio(track, chunk)
                await caught_up.wait()
            for track in tracks:
                await ctx.end_track(track)
            await rt.wait_sources_and_flush()
        for track in tracks:
            segs = [s for s in ctx.get_segments() if s.track == track]
            assert [s.t_end for s in segs] == list(range(10, 5401, 10))
            assert {s.speaker_id for s in segs} == {f"{track}:spk_1"}
        assert proc.error_count == 0
    finally:
        await rt.stop()


async def test_reconnect_bounds_replay_and_keeps_absolute_timestamps(install):
    first = Interrupted([sentence("原有")])
    second = Socket([sentence("恢复", end=20000)])
    sockets = iter([first, second])
    install(lambda: next(sockets))
    ctx = SessionContext()
    proc = QwenASRProcessor(QwenStream("test"), one_voice)
    proc.retry_base_sec = 0
    rt = SidearRuntime(ctx).add_processor(proc)
    SessionQuality.attach(rt)
    await rt.start()
    try:
        quiet = bytes(len(FRAME))
        await ctx.push_audio("sys", FRAME * 50 + quiet * 200)
        await rt.wait_sources_and_flush()
        assert first.sent == [FRAME] * 50 + [quiet] * 200
        assert second.sent == [quiet] * 200
        assert [(s.text, s.t_start, s.t_end) for s in ctx.get_segments()] == [
            ("原有", 0, 0.1),
            ("恢复", 5, 25),
        ]
        assert SessionQuality.find(rt).snapshot()["tracks"]["sys"]["failures"] == 1
    finally:
        await rt.stop()


async def test_slow_labels_do_not_stop_live_drafts_interruptions_or_last_sentence():
    import threading

    unblock = threading.Event()
    started = asyncio.Event()
    loop = asyncio.get_running_loop()
    previews_sent = asyncio.Event()
    calls = []

    def slow(pcm, track, rate):
        calls.append(track)
        loop.call_soon_threadsafe(started.set)
        unblock.wait(timeout=2)
        return one_voice(pcm, track, rate)

    class Stream:
        async def run(self, frames, on_sentence):
            audio = b"".join([frame async for frame in frames])
            if audio == FRAME:
                await started.wait()
                await on_sentence(sentence("插话"))
                return
            await on_sentence(sentence("第一句"))
            await started.wait()
            await on_sentence(sentence("还在", 100, None))
            await on_sentence(sentence("还在更新", 100, None))
            previews_sent.set()
            await finish.wait()
            await on_sentence(sentence("还在更新，最后一句。", 100, 300))

    finish = asyncio.Event()
    ctx = SessionContext()
    proc = QwenASRProcessor(Stream(), slow)
    proc.split_timeout = 0.3
    rt = SidearRuntime(ctx).add_processor(proc)
    SessionQuality.attach(rt)
    await rt.start()
    try:
        async with asyncio.timeout(1.5):
            await ctx.push_audio("sys", FRAME * 3)
            await ctx.end_track("sys")
            await ctx.push_audio("mic", FRAME)
            await ctx.end_track("mic")
            await previews_sent.wait()
            while not proc.asr_backlog("mic")[1]:
                await asyncio.sleep(0)
            assert {s.text for s in ctx.segments if not s.is_final} == {
                "第一句",
                "插话",
                "还在更新",
            }
            await ctx.bus.drain()
            monitor = SessionQuality.find(rt)
            stats = monitor.snapshot()["tracks"]
            assert stats["mic"]["pending_finals"] == stats["sys"]["pending_finals"] == 1
            assert stats["sys"]["last_delta_age_sec"] is not None
            finish.set()
            await rt.wait_sources_and_flush()
            assert [s.text for s in ctx.get_segments() if s.track == "sys"] == [
                "第一句",
                "还在更新，最后一句。",
            ]
            assert len(ctx.segments) == 3
            assert all(s.is_final and s.speaker_id.endswith(":spk_unknown") for s in ctx.segments)
            assert calls == ["sys"]
            assert all(
                m["pending_finals"] == m["failures"] == 0
                for m in monitor.snapshot()["tracks"].values()
            )
    finally:
        finish.set()
        unblock.set()
        await rt.stop()


async def test_cloud_heartbeat_and_repeated_preview_are_not_caption_progress(install):
    replies = [
        sentence("草稿", end=None),
        {"heartbeat": True},
        sentence("草稿", end=None),
        sentence("更新", end=None),
        sentence("更新"),
    ]
    install(lambda: Socket(replies))
    received = []

    async def audio():
        yield FRAME

    async def result(s):
        received.append((s["text"], s["sentence_end"]))

    await QwenStream("test").run(audio(), result)
    assert received == [("草稿", False), ("更新", False), ("更新", True)]


async def test_watchdog_ignores_silence_but_interrupts_continuous_speech(install):
    opened = install(lambda: Socket([]))
    stream = QwenStream("test")
    stream.speech_timeout = 0.02

    async def frames():
        yield bytes(len(FRAME))
        await asyncio.sleep(0.04)
        yield FRAME
        await asyncio.sleep(0.04)
        yield FRAME

    async def unexpected(_sentence):
        pytest.fail("no transcript expected")

    with pytest.raises(TimeoutError, match="No ASR progress"):
        await stream.run(frames(), unexpected)
    assert opened[0].sent == [bytes(len(FRAME)), FRAME]
    assert opened[0].closed
