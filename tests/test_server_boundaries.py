"""Exercise replacement providers and stores through the unmodified application API."""

import asyncio
import time
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient

from sidear import cli
from sidear.access import SessionAccess
from sidear.composition import ServeConfig, build_runtime, build_serve_app
from sidear.core import EventType, Processor, SessionContext, SessionManager
from sidear.incident_store import IncidentStore
from sidear.mcp_bridge import McpBridge
from sidear.pairing import Device, MemoryPairingStore, Pairing, PairingStore
from sidear.providers import select_asr
from sidear.server import SidearUvicornServer, create_app
from sidear.streams import wait_for_stream


@pytest.mark.parametrize(
    "command", [["serve"], ["replay", "clip.wav"], ["mcp", "--replay", "clip.wav"]]
)
def test_audio_commands_have_one_default_and_reject_auto(command, monkeypatch):
    keys = ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET", "DEEPSEEK_API_KEY")
    for key in keys:
        monkeypatch.delenv(key, raising=False)
    assert cli.build_parser().parse_args(command).asr == "deepseek-diarized"
    for key in keys:
        monkeypatch.setenv(key, "test")
    parser = cli.build_parser()
    assert parser.parse_args(command).asr == "deepseek-diarized"
    with pytest.raises(SystemExit) as error:
        parser.parse_args([*command, "--asr", "auto"])
    assert error.value.code == 2


def test_default_never_switches_provider_on_missing_configuration(monkeypatch, tmp_path, capsys):
    async def fail_if_started(self):
        pytest.fail("Missing credentials should stop startup")

    monkeypatch.setattr(SidearUvicornServer, "serve", fail_if_started)
    for key in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET"):
        monkeypatch.setenv(key, "test")
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.setenv("SIDEAR_SPEAKER_MODELS", str(tmp_path))
    assert cli.main(["serve"], load_env=False) == 1
    assert "DEEPSEEK_API_KEY" in capsys.readouterr().err
    monkeypatch.setenv("DEEPSEEK_API_KEY", "test")
    with pytest.raises(ValueError, match="Speaker model file"):
        build_serve_app(ServeConfig(enable_mcp=False))


@pytest.mark.parametrize("mode", ["none", "mock", "xfyun", "deepseek"])
def test_explicit_choice_is_fixed_for_initial_and_new_sessions(mode, monkeypatch):
    for key in ("XFYUN_APP_ID", "XFYUN_API_KEY", "XFYUN_API_SECRET", "DEEPSEEK_API_KEY"):
        monkeypatch.setenv(key, "test")
    app, _ = build_serve_app(ServeConfig(asr_factory=select_asr(mode), enable_mcp=False))
    with TestClient(app) as client:
        assert client.post("/api/sessions", json={"session_id": "second"}).status_code == 201
        for sid in ("default", "second"):
            snapshot = client.get(f"/api/sessions/{sid}/snapshot").json()
            assert snapshot["asr_mode"] == mode


def test_only_config_can_supply_runtime_settings():
    with pytest.raises(ValueError, match="Unsupported ASR"):
        select_asr("auto")
    config = ServeConfig(asr_factory=None)
    for builder in (build_runtime, build_serve_app):
        with pytest.raises(TypeError):
            builder(config, asr_mode="mock")
        with pytest.raises(TypeError):
            builder(session_id="old-call")
    assert not hasattr(cli, "build_serve_app")
    assert not hasattr(cli, "ServeConfig")


def test_transports_share_one_explicit_manager():
    manager = SessionManager()
    app = create_app(manager)
    bridge = McpBridge(manager)
    assert bridge.sessions is app.state.sessions is manager
    assert manager.list_ids() == []
    for transport in (create_app, McpBridge):
        with pytest.raises(TypeError):
            transport()
        for legacy in (None, SessionContext("legacy")):
            with pytest.raises(TypeError, match="SessionManager"):
                transport(legacy)
    manager.create("shared")
    with TestClient(app) as client:
        assert client.get("/api/sessions/shared/snapshot").status_code == 200
        assert client.get("/api/sessions/default/snapshot").status_code == 404
        assert bridge.sessions.list_ids() == ["shared"]


class Recognizer(Processor):
    id = "independent-asr"
    asr_mode = "independent"
    subscribes = (EventType.AUDIO_EOS,)

    async def on_event(self, ctx, event):
        await ctx.emit_transcript(track=event.payload["track"], text="last sentence")


async def test_custom_factory_applies_to_every_call_without_inheriting_private_inputs(tmp_path):
    options = []

    def make_recognizer(*, emit_deltas):
        options.append(emit_deltas)
        return Recognizer()

    doc = tmp_path / "private.txt"
    doc.write_text("primary only")
    app, primary = build_serve_app(
        ServeConfig(
            asr_factory=make_recognizer,
            emit_deltas=False,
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
        assert options == [False, False, False]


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
    app, _ = build_serve_app(
        ServeConfig(incident_store=store, asr_factory=select_asr("mock"), enable_mcp=False)
    )
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c,
    ):
        assert (await c.get("/api/capabilities")).json()["diagnostics"]
        for consent in (False, True):
            sid = "allowed" if consent else "denied"
            created = await c.post(
                "/api/sessions", json={"session_id": sid, "diagnostics": consent}
            )
            assert created.status_code == 201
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


def test_pairing_adapter_uses_only_the_storage_contract():
    admin = {"Authorization": "Bearer " + "a" * 48}
    device = Device("test-device", "default")
    store = AsyncMock(spec_set=PairingStore)
    store.issue.return_value = "test-code"
    store.redeem.return_value = (device, "viewer-token")
    store.lookup.return_value = device
    store.devices.return_value = [device]
    manager = SessionManager()
    manager.create("default")
    app = create_app(manager, pairing=Pairing(owner="a" * 48, store=store))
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


async def test_shared_store_does_not_reauthorize_a_reused_session_id():
    store = MemoryPairingStore()
    config = ServeConfig(
        pairing=Pairing(owner="a" * 48, store=store), asr_factory=None, enable_mcp=False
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


def test_pairing_requires_valid_owner_and_keeps_secret_out_of_repr(tmp_path):
    file = tmp_path / "owner"
    with pytest.raises(FileNotFoundError):
        Pairing.from_file(file)
    for token in ("", "x" * 31, "a " * 35, "あ" * 48):
        file.write_text(token)
        with pytest.raises(ValueError, match="ASCII token"):
            Pairing.from_file(file)
    secret = "a" * 48
    assert secret not in repr(ServeConfig(pairing=Pairing(secret)))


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
    app, _ = build_serve_app(
        ServeConfig(asr_factory=None, pairing=Pairing.from_file(path), enable_mcp=False)
    )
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
