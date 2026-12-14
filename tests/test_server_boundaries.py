"""Exercise replacement providers and stores through the unmodified application API."""

import asyncio
import time
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient

from sidear.access import SessionAccess
from sidear.composition import ServeConfig, build_serve_app
from sidear.core import EventType, Processor, SessionManager
from sidear.incident_store import IncidentStore
from sidear.pairing import Device, MemoryPairingStore, PairingStore
from sidear.server import create_app
from sidear.streams import wait_for_stream


class Recognizer(Processor):
    id = "independent-asr"
    asr_mode = "independent"
    subscribes = (EventType.AUDIO_EOS,)

    async def on_event(self, ctx, event):
        await ctx.emit_transcript(track=event.payload["track"], text="last sentence")


async def test_custom_factory_applies_to_every_call_without_inheriting_private_inputs(tmp_path):
    doc = tmp_path / "private.txt"
    doc.write_text("primary only")
    app, primary = build_serve_app(
        ServeConfig(
            asr_factory=Recognizer,
            enable_mcp=False,
            context_docs=[f"notes={doc}"],
            record_dir=tmp_path / "primary",
        )
    )
    manager = app.state.sessions
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        assert primary.ctx.context_docs["notes"] == "primary only"
        assert isinstance(primary.processors[0], Recognizer)
        for sid in ("a", "b"):
            resp = await c.post("/api/sessions", json={"session_id": sid})
            assert resp.status_code == 201
            rt = manager.get_runtime(sid)
            assert rt.processors[0] is not primary.processors[0]
            assert rt.ctx.context_docs == {} and rt.ctx.audio.record_dir is None
            await rt.ctx.push_audio("sys", bytes(3200))
            await rt.ctx.end_track("sys")
            snap = (await c.post(f"/api/sessions/{sid}/finish")).json()
            assert snap["asr_mode"] == "independent"
            assert [s["text"] for s in snap["segments"]] == ["last sentence"]


@pytest.mark.parametrize("fail", [True, False])
async def test_replacement_store_gets_authorized_audio_and_drains_on_finish(fail):
    store = AsyncMock(spec_set=IncidentStore)
    entered, release = asyncio.Event(), asyncio.Event()

    async def save(marker_id, audio, meta):
        entered.set()
        await release.wait()
        if fail:
            raise OSError("temporary storage failure")

    store.save.side_effect = save
    app, _ = build_serve_app(ServeConfig(incident_store=store, asr_mode="mock", enable_mcp=False))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        assert (await c.get("/api/capabilities")).json()["diagnostics"]
        for consent in (False, True):
            sid = (await c.post("/api/sessions", json={"diagnostics": consent})).json()[
                "session_id"
            ]
            path = f"/api/sessions/{sid}"
            ctx = app.state.sessions.get(sid)
            await ctx.push_audio("mic", bytes(3200))
            await ctx.push_audio("ptt", b"\x12\x34" * 1600, role="query")
            await ctx.bus.drain()
            mark = await c.post(path + "/markers", json={})
            if not consent:
                assert mark.status_code == 409
                await c.post(path + "/finish")
                store.save.assert_not_awaited()
                continue
            assert mark.status_code == 202
            finish = asyncio.create_task(c.post(path + "/finish"))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                assert not finish.done()
                quality = (await c.get(path + "/quality")).json()
                assert quality["markers"][0]["status"] == "pending"
            finally:
                release.set()
            snap = (await finish).json()
            assert snap["status"] == "finished" and len(snap["segments"]) == 1
            marker = (await c.get(path + "/quality")).json()["markers"][0]
            assert marker["status"] == ("failed" if fail else "saved")
    store.expire.assert_awaited_once()
    assert store.expire.await_args.args[0] < time.time()
    store.save.assert_awaited_once()
    marker_id, audio, meta = store.save.await_args.args
    assert marker_id == mark.json()["marker_id"]
    assert set(audio) == set(meta["tracks"]) == {"mic"}
    assert audio["mic"].startswith(b"RIFF")
    assert "inputs" not in meta and all(s["track"] == "mic" for s in meta["segments"])


async def test_store_contract_exchange_is_atomic_and_scope_ends_with_session():
    store: PairingStore = MemoryPairingStore()
    expired = await store.issue(None, ttl=0)
    assert await store.redeem(expired) is None
    code = await store.issue("abc", ttl=120)
    attempts = await asyncio.gather(*(store.redeem(code) for _ in range(8)))
    (grant,) = [result for result in attempts if result is not None]
    viewer, token = grant
    pending = await store.issue("abc", ttl=120)
    desktop, other = await store.redeem(await store.issue(None, ttl=120))
    await store.forget_session("abc")
    assert viewer.revoked.is_set() and await store.lookup(token) is None
    assert await store.redeem(pending) is None
    assert await store.lookup(other) == desktop
    assert await store.revoke(desktop.device_id)
    assert desktop.revoked.is_set() and not await store.devices()


def test_pairing_adapter_uses_only_the_storage_contract(tmp_path):
    file = tmp_path / "owner"
    file.write_text("a" * 48)
    admin = {"Authorization": "Bearer " + "a" * 48}
    device = Device("test-device", "default")
    store = AsyncMock(spec_set=PairingStore)
    store.issue.return_value = "test-code"
    store.redeem.return_value = (device, "viewer-token")
    store.lookup.return_value = device
    store.devices.return_value = [device]
    app = create_app(access_token_file=file, pairing_store=store)
    with TestClient(app) as c:
        root = "/api/sessions/default"
        invite = c.post(root + "/invites", headers=admin).json()
        assert invite == {"code": "test-code", "expires_in": 120}
        store.issue.assert_awaited_once_with("default", 120)
        assert c.post("/api/pair", json={"code": invite["code"]}).json()["role"] == "viewer"
        assert c.get(root + "/snapshot").json()["viewer_role"] == "viewer"
        store.lookup.assert_awaited_once_with("viewer-token")
        assert c.get("/api/devices", headers=admin).json()["devices"] == [device.public()]
        assert c.delete(root, headers=admin).status_code == 200
        store.forget_session.assert_awaited_once_with("default")


def test_new_internal_snapshot_fields_are_not_implicitly_shared():
    visible = SessionAccess("s").project(
        {"session_id": "s", "future_private_field": "hidden", "status": "running"},
        diagnostics=True,
    )
    assert "future_private_field" not in visible
    assert not any(visible["permissions"].values())


async def test_shared_store_does_not_reauthorize_a_reused_session_id(tmp_path):
    file = tmp_path / "owner"
    file.write_text("a" * 48)
    store = MemoryPairingStore()
    config = ServeConfig(
        pairing_store=store, access_token_file=file, asr_mode="none", enable_mcp=False
    )
    app, _ = build_serve_app(config)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": "Bearer " + "a" * 48},
        ) as c:
            assert (await c.post("/api/sessions", json={"session_id": "repeat"})).status_code == 201
        _, token = await store.redeem(await store.issue("default", ttl=120))
        pending = await store.issue("repeat", ttl=120)
    again, _ = build_serve_app(config)
    async with again.router.lifespan_context(again):
        assert await store.lookup(token) is None
        assert await store.redeem(pending) is None


def test_incompatible_storage_settings_fail_before_serving(tmp_path):
    with pytest.raises(ValueError, match="access_token_file"):
        create_app(pairing_store=MemoryPairingStore())
    with pytest.raises(ValueError, match="diagnostics_dir"):
        create_app(incident_store=AsyncMock(spec_set=IncidentStore), diagnostics_dir=tmp_path)


def test_embedded_app_only_releases_its_own_sessions():
    manager = SessionManager()
    original = manager.create("original")
    app = create_app(manager)
    with TestClient(app) as c:
        assert c.post("/api/sessions", json={"session_id": "child"}).status_code == 201
        assert manager.get_runtime("child") is not None
    assert manager.get("original") is original and manager.get("child") is None


async def test_stream_failure_drains_the_remaining_participants_before_propagating():
    stopped = asyncio.Event()

    async def reader():
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            stopped.set()

    async def failure():
        raise RuntimeError("stream stopped")

    with pytest.raises(RuntimeError, match="stream stopped"):
        await wait_for_stream(asyncio.create_task(failure()), asyncio.create_task(reader()))
    assert stopped.is_set()


def test_paired_audio_connections_can_disconnect_and_rejoin_repeatedly(tmp_path):
    path = tmp_path / "owner"
    path.write_text("a" * 48)
    app, _ = build_serve_app(asr_mode="none", access_token_file=path, enable_mcp=False)
    with TestClient(app) as c:
        owner = {"Authorization": "Bearer " + "a" * 48}
        invite = c.post("/api/invites", headers=owner).json()
        device = c.post("/api/pair", json={"code": invite["code"]}).json()
        auth = {"Authorization": "Bearer " + device["token"]}
        for _ in range(25):
            with c.websocket_connect("/ws/sessions/default/audio/sys", headers=auth) as ws:
                ws.send_bytes(bytes(320))
                ws.send_json({"type": "eos"})
        snap = c.post("/api/sessions/default/finish", headers=auth).json()
        assert snap["status"] == "finished"
