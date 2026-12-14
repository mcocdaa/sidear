"""Run inside the server image with networking disabled. Only uses loopback and mock ASR."""

import asyncio
import secrets
import subprocess
import tempfile
from pathlib import Path

import httpx
import websockets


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
        c.headers.update(auth)
        for capture in (True, False):
            resp = await c.post("/api/sessions", json={"diagnostics": capture})
            sid = resp.raise_for_status().json()["session_id"]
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
