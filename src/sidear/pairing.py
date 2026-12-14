"""One-use pairing and revocable device grants. No transport dependencies."""

from __future__ import annotations

import asyncio
import hashlib
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True)
class Device:
    """A live authorization. The event stays local even with durable credentials."""

    device_id: str
    session_id: str | None
    revoked: asyncio.Event = field(default_factory=asyncio.Event, compare=False)

    def public(self) -> dict[str, str | None]:
        return {
            "device_id": self.device_id,
            "session_id": self.session_id,
            "role": "viewer" if self.session_id is not None else "desktop",
        }


class PairingStore(Protocol):
    async def issue(self, session_id: str | None, ttl: int) -> str: ...

    async def redeem(self, code: str) -> tuple[Device, str] | None:
        """Atomically consume one unexpired code and issue exactly one grant."""
        ...

    async def lookup(self, token: str) -> Device | None: ...
    async def devices(self) -> list[Device]: ...

    async def revoke(self, device_id: str) -> bool:
        """Invalidate the token and notify all live grants before returning."""
        ...

    async def forget_session(self, session_id: str) -> None:
        """Invalidate pending invitations and revoke all grants for this session."""
        ...


def _digest(secret: str) -> bytes:
    return hashlib.sha256(secret.encode()).digest()


class MemoryPairingStore:
    """Single event loop. No await inside the atomic invite exchange."""

    def __init__(self) -> None:
        self._invites: dict[bytes, tuple[float, str | None]] = {}
        self._devices: dict[bytes, Device] = {}

    async def issue(self, session_id: str | None, ttl: int) -> str:
        now = time.monotonic()
        self._invites = {k: v for k, v in self._invites.items() if v[0] > now}
        code = secrets.token_urlsafe(24)
        self._invites[_digest(code)] = now + ttl, session_id
        return code

    async def redeem(self, code: str) -> tuple[Device, str] | None:
        invite = self._invites.pop(_digest(code), None)
        if not invite or invite[0] <= time.monotonic():
            return None
        token = secrets.token_urlsafe(32)
        device = Device(secrets.token_hex(12), invite[1])
        self._devices[_digest(token)] = device
        return device, token

    async def lookup(self, token: str) -> Device | None:
        return self._devices.get(_digest(token))

    async def devices(self) -> list[Device]:
        return list(self._devices.values())

    async def revoke(self, device_id: str) -> bool:
        for digest, device in self._devices.items():
            if device.device_id == device_id:
                self._devices.pop(digest)
                device.revoked.set()
                return True
        return False

    async def forget_session(self, session_id: str) -> None:
        self._invites = {k: v for k, v in self._invites.items() if v[1] != session_id}
        for digest, device in list(self._devices.items()):
            if device.session_id == session_id:
                self._devices.pop(digest)
                device.revoked.set()


@dataclass(frozen=True, slots=True)
class Pairing:
    """One owner credential and its device store, enabled together."""

    owner: str = field(repr=False)
    store: PairingStore = field(default_factory=MemoryPairingStore)

    def __post_init__(self) -> None:
        if len(self.owner) < 32 or not self.owner.isascii() or any(c.isspace() for c in self.owner):
            raise ValueError("Use a random ASCII token of at least 32 characters without spaces")

    @classmethod
    def from_file(cls, path: Path) -> Pairing:
        return cls(path.expanduser().read_text(encoding="utf-8").strip())
