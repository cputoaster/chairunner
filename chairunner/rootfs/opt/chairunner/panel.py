#!/opt/chairunner/venv/bin/python3
"""ChaiRunner sidebar panel (Home Assistant Ingress): Activity and Chat views + the ttyd terminal behind one port.

  /                 panel page (Activity, Chat and Terminal tabs)
  /api/activity     activity entries, newest first (?limit=, ?before=epoch)
  /api/chat         the signed-in user's Fort Knox chat log (?limit=, ?before=epoch)
  /api/run/<file>   one saved run record (prompt, transcript, result) from /data/runner/runs
  /terminal/...     reverse proxy to ttyd (HTTP + WebSocket) on 127.0.0.1:TTYD_PORT

Only reachable through Ingress (Home Assistant admins); it binds to all interfaces inside the add-on
container because Ingress connects from the Supervisor network, but no host port is published.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from pathlib import Path

import aiohttp
from aiohttp import web

import activity
import chatlog

PANEL_PORT = int(os.environ.get("CHAIRUNNER_PANEL_PORT", "7681"))
TTYD_PORT = int(os.environ.get("CHAIRUNNER_TTYD_PORT", "7682"))
RUNS_DIR = Path(os.environ.get("CHAIRUNNER_RUNNER_DIR", "/data/runner")) / "runs"
STATIC_DIR = Path(__file__).resolve().parent / "panel"
RUN_FILE_RE = re.compile(r"^[0-9]{8}-[0-9]{6}_[A-Za-z0-9_-]+\.json$")
SESSION_KEY: web.AppKey[aiohttp.ClientSession] = web.AppKey("session", aiohttp.ClientSession)
HOP_HEADERS = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers",
    "transfer-encoding", "upgrade", "content-length", "host",
}  # content-encoding is kept: bodies are passed through still compressed (auto_decompress=False)


async def index(request: web.Request) -> web.StreamResponse:
    return web.FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})


async def api_activity(request: web.Request) -> web.Response:
    try:
        limit = max(1, min(1000, int(request.query.get("limit", "300"))))
        before = float(request.query["before"]) if request.query.get("before") else None
    except ValueError:
        return web.json_response({"error": "bad_query"}, status=400)
    return web.json_response(activity.read(limit=limit, before=before), dumps=lambda o: json.dumps(o, default=str))


async def api_chat(request: web.Request) -> web.Response:
    try:
        limit = max(1, min(500, int(request.query.get("limit", "100"))))
        before = float(request.query["before"]) if request.query.get("before") else None
    except ValueError:
        return web.json_response({"error": "bad_query"}, status=400)
    # Set by the Supervisor for Ingress requests (a client can't override it there)
    user_id = request.headers.get("X-Remote-User-Id")
    page = await asyncio.to_thread(chatlog.page_before, user_id, before, limit)
    return web.json_response(page)


async def api_run(request: web.Request) -> web.Response:
    name = request.match_info["name"]
    if not RUN_FILE_RE.match(name):
        return web.json_response({"error": "bad_name"}, status=400)
    path = RUNS_DIR / name
    if not path.is_file():
        return web.json_response({"error": "not_found"}, status=404)
    return web.Response(body=path.read_bytes(), content_type="application/json")


def _upstream_url(request: web.Request, scheme: str = "http") -> str:
    url = f"{scheme}://127.0.0.1:{TTYD_PORT}/terminal/{request.match_info.get('tail', '')}"
    if request.query_string:
        url += f"?{request.query_string}"
    return url


async def terminal_proxy(request: web.Request) -> web.StreamResponse:
    session = request.app[SESSION_KEY]
    if request.headers.get("Upgrade", "").lower() == "websocket":
        protocols = [p.strip() for p in request.headers.get("Sec-WebSocket-Protocol", "").split(",") if p.strip()]
        ws_server = web.WebSocketResponse(protocols=protocols, max_msg_size=0, autoping=True)
        await ws_server.prepare(request)
        try:
            async with session.ws_connect(
                _upstream_url(request, "ws"), protocols=protocols, max_msg_size=0, autoping=True
            ) as ws_client:

                async def pump(src, dst) -> None:
                    async for msg in src:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await dst.send_str(msg.data)
                        elif msg.type == aiohttp.WSMsgType.BINARY:
                            await dst.send_bytes(msg.data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                            break

                tasks = [asyncio.ensure_future(pump(ws_server, ws_client)), asyncio.ensure_future(pump(ws_client, ws_server))]
                _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
        except aiohttp.ClientError:
            pass
        await ws_server.close()
        return ws_server

    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_HEADERS}
    body = await request.read()
    try:
        async with session.request(request.method, _upstream_url(request), headers=headers, data=body or None) as resp:
            payload = await resp.read()
            out_headers = {k: v for k, v in resp.headers.items() if k.lower() not in HOP_HEADERS}
            return web.Response(status=resp.status, body=payload, headers=out_headers)
    except aiohttp.ClientError as exc:
        return web.Response(status=502, text=f"terminal not reachable: {exc}")


async def terminal_redirect(request: web.Request) -> web.StreamResponse:
    raise web.HTTPFound("terminal/")


async def on_startup(app: web.Application) -> None:
    app[SESSION_KEY] = aiohttp.ClientSession(auto_decompress=False)


async def on_cleanup(app: web.Application) -> None:
    await app[SESSION_KEY].close()


def build_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/api/activity", api_activity)
    app.router.add_get("/api/chat", api_chat)
    app.router.add_get("/api/run/{name}", api_run)
    app.router.add_get("/terminal", terminal_redirect)
    app.router.add_route("*", "/terminal/{tail:.*}", terminal_proxy)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == "__main__":
    web.run_app(build_app(), host="0.0.0.0", port=PANEL_PORT, access_log=None, print=None)
