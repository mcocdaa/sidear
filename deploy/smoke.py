"""Run inside the server image with networking disabled. Only uses loopback and mock ASR."""

import asyncio
import json
import secrets
import subprocess
import tempfile
from pathlib import Path
from uuid import uuid4

import httpx
import websockets


async def pair(c: httpx.AsyncClient, code: str) -> dict:
    body = {"code": code}
    result = (await c.post("/api/pair", json=body)).raise_for_status().json()
    assert (await c.post("/api/pair", json=body)).status_code == 401
    return result


async def stream_checks(c: httpx.AsyncClient, owner_file: Path) -> None:
    """Exercise phone catch-up, capture handover and the last caption over real sockets."""
    code = subprocess.check_output(
        ["sidear", "pair", "desktop", "--token-file", str(owner_file)], text=True, timeout=8
    )
    desktop = await pair(c, code.strip())
    assert desktop["role"] == "desktop"
    auth = {"Authorization": f"Bearer {desktop['token']}"}
    sid = str(uuid4())
    created = await c.post("/api/sessions", headers=auth, json={"session_id": sid})
    assert created.raise_for_status().json() == {"session_id": sid}
    base = f"/api/sessions/{sid}"
    ws = f"ws://127.0.0.1:8765/ws/sessions/{sid}"
    audio = ws + "/audio/sys?sample_rate=16000"
    invitation = (await c.post(base + "/invites", headers=auth)).raise_for_status().json()
    viewer = await pair(c, invitation["code"])
    assert viewer["role"] == "viewer" and viewer["session_id"] == sid
    cookie = {"Cookie": f"sidear_view={c.cookies['sidear_view']}"}
    assert (await c.post(base + "/finish")).status_code == 403
    assert (await c.get("/api/sessions/default/snapshot")).status_code == 403
    async with (
        websockets.connect(audio, additional_headers=auth) as first,
        websockets.connect(ws + "/events", additional_headers=cookie) as phone,
    ):
        await first.send(bytes(3200))
        preview = json.loads(await phone.recv())
        assert preview["type"] == "transcript.delta"
        async with websockets.connect(audio, additional_headers=auth) as replacement:
            await first.send(bytes(3200))
            await first.wait_closed()
            assert first.close_code == 4409
            await replacement.send(bytes(3200))
            final = json.loads(await phone.recv())
            assert final["type"] == "transcript.final"
            assert final["payload"]["seg_id"] == preview["payload"]["seg_id"]
            assert final["payload"]["t_end"] == 0.2
            await replacement.send('{"type":"eos"}')
    snap = (await c.get(base + "/snapshot")).raise_for_status().json()
    assert snap["viewer_role"] == "viewer" and not any(snap["permissions"].values())
    # A private input and the last utterance arrive between snapshot and resubscription.
    (await c.post(base + "/inputs", headers=auth, json={"text": "private"})).raise_for_status()
    async with websockets.connect(audio, additional_headers=auth) as last:
        await last.send(bytes(3200))
        await last.send('{"type":"eos"}')
    cursor = snap["last_seq"]
    url = ws + f"/events?since_seq={cursor}"
    async with (
        websockets.connect(url, additional_headers=cookie) as phone,
        websockets.connect(url, additional_headers=auth) as host,
    ):
        (await c.post(base + "/finish", headers=auth)).raise_for_status()
        for client in (phone, host):
            await client.wait_closed()
            assert client.close_code == 1000, f"unexpected stream close {client.close_code}"
        shared = [json.loads(row) async for row in phone]
        private = [json.loads(row) async for row in host]
        assert any(row["type"] == "user.input" for row in private)
        assert all(row["type"].startswith("transcript.") for row in shared)
        finals = [row for row in shared if row["type"] == "transcript.final"]
        assert len(finals) == 1 and finals[0]["seq"] > cursor
    end = (await c.get(base + "/snapshot")).raise_for_status().json()
    assert end["status"] == "finished" and end["inputs"] == []
    assert len(end["segments"]) == 2 and end["segments"][-1]["t_end"] == 0.3
    (await c.delete(base, headers=auth)).raise_for_status()
    assert (await c.get(base + "/snapshot")).status_code == 401


async def check(root: Path, token: str) -> None:
    url = "http://127.0.0.1:8765"
    auth = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(base_url=url, trust_env=False) as c:
        for _ in range(100):
            try:
                if (await c.get("/api/health")).is_success:
                    break
            except httpx.ConnectError:
                pass
            await asyncio.sleep(0.1)
        assert "text/html" in (await c.get("/")).headers["content-type"]
        assert (await c.get("/api/sessions")).status_code == 401
        async with asyncio.timeout(20):
            await stream_checks(c, root / "token")
        c.headers.update(auth)
        for capture in (True, False):
            sid = str(uuid4())
            resp = await c.post("/api/sessions", json={"session_id": sid, "diagnostics": capture})
            assert resp.raise_for_status().json() == {"session_id": sid}
            base = f"/api/sessions/{sid}"
            assert (await c.get(base + "/snapshot")).json()["asr_mode"] == "mock"
            for track in ("mic", "sys"):
                ws_url = f"ws://127.0.0.1:8765/ws/sessions/{sid}/audio/{track}"
                async with websockets.connect(ws_url, additional_headers=auth) as ws:
                    await ws.send(bytes(3200))
                    await ws.send('{"type":"eos"}')
            for _ in range(100):
                state = (await c.get(base + "/quality")).json()
                if len(state["tracks"]) == 2:
                    break
                await asyncio.sleep(0.02)
            marker = await c.post(base + "/markers", json={})
            assert marker.status_code == (202 if capture else 409)
            snap = (await c.post(base + "/finish")).raise_for_status().json()
            assert snap["status"] == "finished"
            assert {s["track"] for s in snap["segments"] if s["is_final"]} == {"mic", "sys"}
            (await c.delete(base)).raise_for_status()
        assert len(list(root.glob("sidear-clip-*/incident.json"))) == 1


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        token = secrets.token_urlsafe(32)
        (root / "token").write_text(token)
        server = subprocess.Popen(
            [
                "sidear",
                "serve",
                "--asr",
                "mock",
                "--no-mcp",
                "--no-cli-sink",
                "--access-token-file",
                str(root / "token"),
                "--diagnostics-dir",
                str(root),
            ]
        )
        try:
            asyncio.run(check(root, token))
        finally:
            server.terminate()
            server.wait(timeout=15)
