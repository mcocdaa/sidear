"""Memory-only bounded MediaStore supporting one-shot puts and progressive streaming."""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from types import TracebackType

logger = logging.getLogger(__name__)

DEFAULT_MAX_BYTES_PER_ITEM = 16 * 1024 * 1024
DEFAULT_STREAM_IDLE_TIMEOUT_SEC = 60.0


@dataclass(frozen=True, slots=True)
class MediaMeta:
    """Immutable metadata snapshot for an item in MediaStore."""

    media_id: str
    mime: str
    sample_rate: int | None = None
    channel: str = "default"
    complete: bool = False
    cancelled: bool = False


@dataclass(slots=True)
class _MediaEntry:
    media_id: str
    mime: str
    sample_rate: int | None
    channel: str
    max_bytes: int = DEFAULT_MAX_BYTES_PER_ITEM
    chunks: list[bytes] = field(default_factory=list)
    total_bytes: int = 0
    done: bool = False
    cancelled: bool = False
    _notify: asyncio.Event = field(default_factory=asyncio.Event)

    def wake(self) -> None:
        prev = self._notify
        self._notify = asyncio.Event()
        prev.set()

    def to_meta(self) -> MediaMeta:
        return MediaMeta(
            media_id=self.media_id,
            mime=self.mime,
            sample_rate=self.sample_rate,
            channel=self.channel,
            complete=self.done and not self.cancelled,
            cancelled=self.cancelled,
        )


class MediaStreamWriter:
    """Progressive producer handle for an active stream in ``MediaStore``."""

    def __init__(self, store: MediaStore, entry: _MediaEntry) -> None:
        self._store = store
        self._entry = entry

    @property
    def media_id(self) -> str:
        return self._entry.media_id

    @property
    def channel(self) -> str:
        return self._entry.channel

    @property
    def cancelled(self) -> bool:
        return self._entry.cancelled

    @property
    def closed(self) -> bool:
        return self._entry.done

    def write(self, chunk: bytes) -> None:
        if self._entry.cancelled:
            raise RuntimeError(f"Media stream {self._entry.media_id!r} was cancelled")
        if self._entry.done:
            raise RuntimeError(f"Media stream {self._entry.media_id!r} is already finished")
        if chunk:
            data = bytes(chunk)
            if self._entry.total_bytes + len(data) > self._entry.max_bytes:
                raise ValueError(
                    f"Media stream {self._entry.media_id!r} exceeded max_bytes_per_item "
                    f"({self._entry.max_bytes} bytes)"
                )
            self._entry.chunks.append(data)
            self._entry.total_bytes += len(data)
            self._entry.wake()

    def finish(self) -> None:
        if self._entry.done:
            return
        self._entry.done = True
        self._entry.wake()

    def cancel(self) -> None:
        self._store._cancel_if_current(self._entry)

    def __enter__(self) -> MediaStreamWriter:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self.cancel()
        else:
            self.finish()


class MediaStore:
    """Bounded in-memory store for heterogeneous ``media.out`` payloads and streams.

    Privacy-first default: keeps media strictly in memory, evicts LRU beyond
    ``max_items``, and cancels/clears all entries on ``close()``.
    """

    def __init__(
        self,
        *,
        max_items: int = 64,
        max_bytes_per_item: int = DEFAULT_MAX_BYTES_PER_ITEM,
    ) -> None:
        if max_items < 1:
            raise ValueError(f"max_items must be >= 1, got {max_items}")
        if max_bytes_per_item < 1:
            raise ValueError(f"max_bytes_per_item must be >= 1, got {max_bytes_per_item}")
        self._max_items = max_items
        self._max_bytes_per_item = max_bytes_per_item
        self._entries: OrderedDict[str, _MediaEntry] = OrderedDict()
        self._closed = False

    def _create_entry(
        self,
        media_id: str,
        *,
        mime: str,
        sample_rate: int | None,
        channel: str,
    ) -> _MediaEntry:
        if self._closed:
            raise RuntimeError("MediaStore is closed")
        mid = media_id.strip()
        if not mid:
            raise ValueError("media_id must be non-empty")
        cleaned_mime = mime.strip()
        if not cleaned_mime:
            raise ValueError("mime must be non-empty")
        if sample_rate is not None and sample_rate <= 0:
            raise ValueError("sample_rate must be positive")
        cleaned_channel = channel.strip() or "default"

        previous = self._entries.pop(mid, None)
        if previous is not None:
            self._cancel_entry(previous)

        entry = _MediaEntry(
            media_id=mid,
            mime=cleaned_mime,
            sample_rate=sample_rate,
            channel=cleaned_channel,
            max_bytes=self._max_bytes_per_item,
        )
        self._entries[mid] = entry
        while len(self._entries) > self._max_items:
            _, evicted = self._entries.popitem(last=False)
            if not evicted.done:
                self._cancel_entry(evicted)
        return entry

    @staticmethod
    def _cancel_entry(entry: _MediaEntry) -> None:
        if entry.cancelled:
            return
        entry.cancelled = True
        entry.done = True
        entry.chunks.clear()
        entry.total_bytes = 0
        entry.wake()

    def _cancel_if_current(self, entry: _MediaEntry) -> None:
        if self._entries.get(entry.media_id) is entry:
            self._entries.pop(entry.media_id, None)
        self._cancel_entry(entry)

    def put(
        self,
        media_id: str,
        data: bytes,
        *,
        mime: str,
        sample_rate: int | None = None,
        channel: str = "default",
    ) -> MediaMeta:
        """Store a complete one-shot media payload."""
        with self.open_stream(
            media_id, mime=mime, sample_rate=sample_rate, channel=channel
        ) as writer:
            if data:
                writer.write(data)
        return writer._entry.to_meta()

    def open_stream(
        self,
        media_id: str,
        *,
        mime: str,
        sample_rate: int | None = None,
        channel: str = "default",
    ) -> MediaStreamWriter:
        """Open a progressive media stream readable concurrently from chunk 1."""
        entry = self._create_entry(media_id, mime=mime, sample_rate=sample_rate, channel=channel)
        return MediaStreamWriter(self, entry)

    async def stream(
        self,
        media_id: str,
        *,
        idle_timeout_sec: float | None = DEFAULT_STREAM_IDLE_TIMEOUT_SEC,
    ) -> AsyncGenerator[bytes, None]:
        """Yield chunks progressively from chunk 1 until finished, cancelled, or idle timeout."""
        if idle_timeout_sec is not None and idle_timeout_sec <= 0:
            raise ValueError("idle_timeout_sec must be positive")
        entry = self._entries.get(media_id)
        if entry is None:
            raise KeyError(f"Unknown media_id: {media_id!r}")
        self._entries.move_to_end(media_id)

        idx = 0
        while True:
            if entry.cancelled:
                return
            while idx < len(entry.chunks):
                chunk = entry.chunks[idx]
                idx += 1
                yield chunk
                if entry.cancelled:
                    return
            if entry.done:
                return
            notify = entry._notify
            if idle_timeout_sec is None:
                await notify.wait()
            else:
                try:
                    await asyncio.wait_for(notify.wait(), timeout=idle_timeout_sec)
                except TimeoutError:
                    logger.warning(
                        "MediaStore stream %r timed out after %.1fs with no producer activity",
                        media_id,
                        idle_timeout_sec,
                    )
                    return

    def get_meta(self, media_id: str) -> MediaMeta | None:
        entry = self._entries.get(media_id)
        if entry is None:
            return None
        self._entries.move_to_end(media_id)
        return entry.to_meta()

    def has(self, media_id: str) -> bool:
        return media_id in self._entries

    def cancel(self, media_id: str) -> bool:
        """Cancel and discard ``media_id`` (wakes active readers & marks writer cancelled)."""
        entry = self._entries.pop(media_id, None)
        if entry is None:
            return False
        self._cancel_entry(entry)
        return True

    def cancel_channel(self, channel: str | None) -> int:
        """Cancel all items on ``channel`` (or all channels when ``None``/``""``/``"*"``)."""
        cancel_all = channel is None or channel.strip() in ("", "*")
        target = "" if cancel_all else channel.strip()
        ids = [mid for mid, entry in self._entries.items() if cancel_all or entry.channel == target]
        for mid in ids:
            self.cancel(mid)
        return len(ids)

    def close(self) -> None:
        """Cancel all active streams and clear all in-memory media buffers."""
        if self._closed:
            return
        self._closed = True
        for entry in self._entries.values():
            self._cancel_entry(entry)
        self._entries.clear()
