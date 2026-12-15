"""One authenticated DashScope streaming recognition task. No session state here."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import uuid4

from websockets.asyncio.client import ClientConnection, connect

from sidear.core.audio_buffer import SAMPLE_RATE, pcm16_rms

logger = logging.getLogger(__name__)
# Protocol debug logs contain authorization headers, audio and transcript fragments.
_transport_log = logger.getChild("transport")
_transport_log.setLevel(logging.WARNING)
_ENDPOINT = "wss://maas.qianwenaiapi.com/api-ws/v1/inference"
_MODEL = "qwen-audio-3.1-asr-flash-streaming"
SentenceHandler = Callable[[dict[str, Any]], Awaitable[None]]


class QwenStream:
    """One socket per invocation. Credentials never enter the URL, events or logs."""

    io_timeout = 8.0
    drain_timeout = 12.0
    speech_timeout = 12.0

    def __init__(self, key: str, hotwords: tuple[str, ...] = ()) -> None:
        if not key.strip():
            raise ValueError("DASHSCOPE_API_KEY is required for --asr qwen")
        self._key = key.strip()
        self._parameters: dict[str, Any] = {
            "format": "pcm",
            "sample_rate": SAMPLE_RATE,
            "max_sentence_silence": 400,
            "heartbeat": True,
        }
        if hotwords:
            self._parameters["vocabulary"] = dict.fromkeys(hotwords, 5)

    async def run(self, frames: AsyncIterator[bytes], on_sentence: SentenceHandler) -> None:
        task_id = uuid4().hex

        def command(action: str, **fields: Any) -> str:
            return json.dumps(
                {
                    "header": {"action": action, "task_id": task_id, "streaming": "duplex"},
                    "payload": {"input": {}, **fields},
                }
            )

        async def read(ws: ClientConnection) -> tuple[str, dict[str, Any]]:
            packet = json.loads(await ws.recv())
            header = packet["header"]
            if header["task_id"] != task_id:
                raise ValueError("Unexpected ASR task ID")
            if header["event"] == "task-failed":
                # Do not reflect vendor error messages, which may include request data.
                raise ConnectionError("Qwen ASR task failed")
            return header["event"], packet.get("payload", {})

        async with connect(
            _ENDPOINT,
            additional_headers={"Authorization": f"Bearer {self._key}"},
            logger=_transport_log,
            open_timeout=self.io_timeout,
            close_timeout=2,
            ping_interval=10,
            ping_timeout=10,
        ) as ws:
            async with asyncio.timeout(self.io_timeout):
                await ws.send(
                    command(
                        "run-task",
                        task_group="audio",
                        task="asr",
                        function="recognition",
                        model=_MODEL,
                        parameters=self._parameters,
                    )
                )
                event, _ = await read(ws)
                if event != "task-started":
                    raise ConnectionError("Missing task-started")

            loop = asyncio.get_running_loop()
            last_progress = loop.time()
            last_voice = 0.0
            finishing = False

            async def send() -> None:
                nonlocal last_voice, last_progress, finishing
                async for frame in frames:
                    now = loop.time()
                    # Observe voiced frames for liveness only. Never gate quiet input.
                    if pcm16_rms(frame) >= 350:
                        if now - last_voice > 2:
                            last_progress = now
                        last_voice = now
                        if now - last_progress > self.speech_timeout:
                            raise TimeoutError("No ASR progress during speech")
                    async with asyncio.timeout(self.io_timeout):
                        await ws.send(frame)
                finishing = True
                async with asyncio.timeout(self.io_timeout):
                    await ws.send(command("finish-task"))

            async def receive() -> None:
                nonlocal last_progress
                preview = None
                while True:
                    event, payload = await read(ws)
                    if event == "task-finished":
                        if not finishing:
                            raise ConnectionError("Premature task-finished")
                        usage = payload.get("usage") or {}
                        logger.info(
                            "Qwen ASR usage input_tokens=%s output_tokens=%s",
                            usage.get("input_tokens"),
                            usage.get("output_tokens"),
                        )
                        return
                    if event != "result-generated":
                        continue
                    s = payload["output"]["sentence"]
                    if s.get("heartbeat") or not s.get("text"):
                        continue
                    if s.get("sentence_end"):
                        preview = None
                    else:
                        key = (s["begin_time"], s["text"])
                        if key == preview:
                            continue
                        preview = key
                    last_progress = loop.time()
                    await on_sentence(s)

            sender = asyncio.create_task(send())
            receiver = asyncio.create_task(receive())
            try:
                done, _ = await asyncio.wait(
                    (sender, receiver), return_when=asyncio.FIRST_COMPLETED
                )
                if receiver in done:
                    await receiver
                await sender
                async with asyncio.timeout(self.drain_timeout):
                    await receiver
            finally:
                sender.cancel()
                receiver.cancel()
                await asyncio.gather(sender, receiver, return_exceptions=True)
