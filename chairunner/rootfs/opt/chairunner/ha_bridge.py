#!/opt/chairunner/venv/bin/python3
"""ChaiRunner HA Bridge: WebSocket event listener + write-guarding HTTP proxy (restricted write mode)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("chairunner.bridge")

MAX_QUEUE_BYTES = 5 * 1024 * 1024
TRANSIENT_STATES = frozenset({"unavailable", "unknown"})
SAFE_ATTR_KEYS = (
    "friendly_name",
    "unit_of_measurement",
    "device_class",
    "tomorrow_available",
    "current_temperature",
    "temperature",
)


def load_options(options_path: str | Path) -> dict[str, Any]:
    """Load ChaiRunner add-on options JSON with safe defaults."""
    defaults: dict[str, Any] = {
        "mode": "restricted_write",
        "allowed_service_domains": ["persistent_notification"],
        "allowed_events": [],
        "event_coalesce_seconds": 30,
        "event_cooldown_minutes": 15,
        "watch_entities": [],
    }
    path = Path(options_path)
    if not path.exists():
        return defaults
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            merged = dict(defaults)
            merged.update(data)
            return merged
    except Exception as exc:
        logger.warning("Failed to read options from %s: %s", path, exc)
    return defaults


class OptionsStore:
    """Caches options.json and reloads automatically when mtime changes."""

    def __init__(self, options_path: str | Path) -> None:
        self.path = Path(options_path)
        self._mtime: float | None = None
        self._cached: dict[str, Any] = load_options(self.path)

    def get(self) -> dict[str, Any]:
        try:
            mtime = self.path.stat().st_mtime
        except FileNotFoundError:
            return self._cached
        if self._mtime != mtime:
            self._cached = load_options(self.path)
            self._mtime = mtime
        return self._cached


RESTRICTED = "restricted_write"
LEGACY_MODES = {"shadow": RESTRICTED}  # old name (before 0.6.5), still accepted


def normalize_mode(raw: Any) -> str:
    """'active' forwards every write; anything else (incl. the old name 'shadow') is restricted write."""
    mode = str(raw or RESTRICTED).strip().lower()
    mode = LEGACY_MODES.get(mode, mode)
    return "active" if mode == "active" else RESTRICTED


def is_service_allowed(
    domain: str, options: dict[str, Any]
) -> tuple[bool, list[str]]:
    """Restricted write: only allowlisted service domains pass."""
    mode = normalize_mode(options.get("mode"))
    allowed_raw = options.get("allowed_service_domains") or []
    allowed = [str(d).strip() for d in allowed_raw if str(d).strip()]
    if mode == "active":
        return True, allowed
    return domain in allowed, allowed


TARGET_SELECTOR_KEYS = ("area_id", "device_id", "label_id", "floor_id")


def _service_entity_ids(body: Any) -> list[str] | None:
    """Entity IDs a service call targets, or None if it targets anything else (areas, devices, all, none)."""
    if not isinstance(body, dict):
        return None
    target = body.get("target") if isinstance(body.get("target"), dict) else {}
    if any(k in body or k in target for k in TARGET_SELECTOR_KEYS):
        return None
    ids: list[str] = []
    for raw in (body.get("entity_id"), target.get("entity_id")):
        if raw is None:
            continue
        if isinstance(raw, str):
            raw = [part.strip() for part in raw.split(",")]
        if not isinstance(raw, list):
            return None
        ids.extend(str(e).strip() for e in raw)
    if not ids or any(not e or e == "all" for e in ids):
        return None
    return ids


def is_entity_call_allowed(domain: str, body: Any, options: dict[str, Any]) -> bool:
    """Restricted-write exception: a call is allowed when every entity it targets is listed in allowed_entities
    and belongs to the service's domain (e.g. cover.open_cover on cover.roof_window)."""
    allowed = {str(e).strip() for e in (options.get("allowed_entities") or []) if str(e).strip()}
    ids = _service_entity_ids(body)
    if not allowed or not ids:
        return False
    return all(e in allowed and e.split(".", 1)[0] == domain for e in ids)


INTERNAL_BRIDGE_EVENTS = frozenset({"chairunner_chat_response", "chairunner_notify"})


def is_event_allowed(
    event_type: str, options: dict[str, Any]
) -> tuple[bool, list[str]]:
    """Restricted write: only allowlisted events (or internal Fort Knox reply/notify events) pass."""
    if event_type in INTERNAL_BRIDGE_EVENTS:
        return True, []
    mode = normalize_mode(options.get("mode"))
    allowed_raw = options.get("allowed_events") or []
    allowed = [str(e).strip() for e in allowed_raw if str(e).strip()]
    if mode == "active":
        return True, allowed
    return event_type in allowed, allowed


class EventProcessor:
    """Filters HA WebSocket events, applies per-entity cooldowns, and appends JSONL."""

    def __init__(
        self,
        queue_path: str | Path,
        options_store: OptionsStore,
        *,
        push_devices_path: str | Path | None = None,
    ) -> None:
        self.queue_path = Path(queue_path)
        self.options_store = options_store
        self.push_devices_path = Path(
            push_devices_path
            or os.environ.get("CHAIRUNNER_PUSH_DEVICES_PATH", "/data/workspace/push_devices.json")
        )
        self.last_emitted: dict[str, float] = {}

    def _upsert_push_device(self, data: dict[str, Any], ts: str) -> None:
        device_id = str(data.get("device_id") or "").strip()
        fcm_token = str(data.get("fcm_token") or "").strip()
        if not device_id or not fcm_token:
            return
        devices: list[dict[str, Any]] = []
        if self.push_devices_path.exists():
            try:
                raw = json.loads(self.push_devices_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and isinstance(raw.get("devices"), list):
                    devices = [d for d in raw["devices"] if isinstance(d, dict) and d.get("device_id") != device_id]
            except Exception:
                devices = []
        devices.append(
            {
                "device_id": device_id,
                "fcm_token": fcm_token,
                "name": str(data.get("name") or "Fort Knox Android").strip(),
                "platform": str(data.get("platform") or "android").strip(),
                "updated_at": ts,
            }
        )
        self.push_devices_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.push_devices_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"devices": devices}, indent=2), encoding="utf-8")
        tmp.replace(self.push_devices_path)
        logger.info("Registered Fort Knox push device %s", device_id)

    def process_event(
        self, event: dict[str, Any], now_mono: float | None = None
    ) -> dict[str, Any] | None:
        """Return queued payload dict if the event should wake the agent, else None."""
        now_m = time.monotonic() if now_mono is None else now_mono
        event_type = event.get("event_type")
        data = event.get("data") or {}
        ts = datetime.now(timezone.utc).isoformat()

        if event_type == "chairunner_device_register":
            self._upsert_push_device(data, ts)
            return None

        if event_type in ("chairunner_trigger", "chairunner_chat_request"):
            payload: dict[str, Any] = {
                "ts": ts,
                "type": event_type,
                "immediate": True,
                "data": data,
            }
            self._append(payload)
            return payload

        if event_type != "state_changed":
            return None

        entity_id = data.get("entity_id")
        if not entity_id:
            return None

        opts = self.options_store.get()
        watch = {str(e).strip() for e in (opts.get("watch_entities") or []) if str(e).strip()}
        if entity_id not in watch:
            return None

        old_state = data.get("old_state")
        new_state = data.get("new_state")
        if not isinstance(old_state, dict) or not isinstance(new_state, dict):
            return None

        old_val = old_state.get("state")
        new_val = new_state.get("state")
        if old_val == new_val:
            return None
        if old_val in TRANSIENT_STATES or new_val in TRANSIENT_STATES:
            return None

        cooldown_min = float(opts.get("event_cooldown_minutes", 15))
        cooldown_sec = max(0.0, cooldown_min * 60.0)
        prev_m = self.last_emitted.get(entity_id)
        if prev_m is not None and (now_m - prev_m) < cooldown_sec:
            return None

        self.last_emitted[entity_id] = now_m
        attrs = new_state.get("attributes") or {}
        compact_attrs = {k: attrs[k] for k in SAFE_ATTR_KEYS if k in attrs}

        payload = {
            "ts": ts,
            "type": "state_changed",
            "immediate": False,
            "entity_id": entity_id,
            "old": old_val,
            "new": new_val,
            "attributes": compact_attrs,
        }
        self._append(payload)
        return payload

    def _append(self, payload: dict[str, Any]) -> None:
        self.queue_path.parent.mkdir(parents=True, exist_ok=True)
        if self.queue_path.exists() and self.queue_path.stat().st_size > MAX_QUEUE_BYTES:
            rotated = self.queue_path.with_suffix(self.queue_path.suffix + ".1")
            self.queue_path.replace(rotated)
        line = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n"
        with self.queue_path.open("a", encoding="utf-8") as fh:
            fh.write(line)


class HABridgeApp:
    """Combined aiohttp proxy and Home Assistant WebSocket subscriber."""

    def __init__(
        self,
        *,
        supervisor_token: str,
        ha_api_url: str,
        ha_ws_url: str,
        options_path: str | Path,
        queue_path: str | Path,
    ) -> None:
        self.supervisor_token = supervisor_token
        self.ha_api_url = ha_api_url.rstrip("/")
        self.ha_ws_url = ha_ws_url
        self.options_store = OptionsStore(options_path)
        self.event_processor = EventProcessor(queue_path, self.options_store)
        self.ws_connected = False
        self._session: aiohttp.ClientSession | None = None
        self._ws_task: asyncio.Task[None] | None = None
        self._stopping = False

    def _auth_headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.supervisor_token}",
            "Content-Type": "application/json",
        }

    def build_web_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/health", self.handle_health)
        app.router.add_get("/ha/ping", self.handle_ping)
        app.router.add_get("/ha/states", self.handle_states)
        app.router.add_get("/ha/states/{entity_id}", self.handle_state_entity)
        app.router.add_get("/ha/history/{entity_id}", self.handle_history)
        app.router.add_post("/ha/template", self.handle_template)
        app.router.add_post("/ha/stats", self.handle_stats)
        app.router.add_post("/ha/services/{domain}/{service}", self.handle_service)
        app.router.add_get("/ha/forecast/{entity_id}", self.handle_forecast)
        app.router.add_post("/ha/events/{event_type}", self.handle_event)
        app.on_startup.append(self.on_startup)
        app.on_cleanup.append(self.on_cleanup)
        return app

    async def on_startup(self, app: web.Application) -> None:
        timeout = aiohttp.ClientTimeout(total=60)
        self._session = aiohttp.ClientSession(timeout=timeout)
        if self.ha_ws_url:
            self._ws_task = asyncio.create_task(self.ws_listener_loop())

    async def on_cleanup(self, app: web.Application) -> None:
        self._stopping = True
        if self._ws_task is not None:
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
        if self._session is not None:
            await self._session.close()

    async def _proxy_rest(
        self, method: str, path: str, json_body: Any = None, params: dict[str, str] | None = None
    ) -> web.Response:
        assert self._session is not None
        url = f"{self.ha_api_url}{path}"
        try:
            async with self._session.request(
                method,
                url,
                headers=self._auth_headers(),
                json=json_body,
                params=params,
            ) as resp:
                raw = await resp.read()
                content_type = resp.headers.get("Content-Type", "application/json")
                if ";" in content_type:
                    content_type = content_type.split(";", 1)[0].strip()
                return web.Response(status=resp.status, body=raw, content_type=content_type)
        except aiohttp.ClientError as exc:
            return web.json_response(
                {"error": "upstream_error", "detail": str(exc)}, status=502
            )

    async def handle_health(self, request: web.Request) -> web.Response:
        opts = self.options_store.get()
        return web.json_response(
            {
                "ok": True,
                "ws_connected": self.ws_connected,
                "mode": normalize_mode(opts.get("mode")),
                "allowed_service_domains": opts.get("allowed_service_domains", []),
                "allowed_entities": opts.get("allowed_entities", []),
                "allowed_events": opts.get("allowed_events", []),
                "watch_entities": opts.get("watch_entities", []),
            }
        )

    async def handle_ping(self, request: web.Request) -> web.Response:
        return await self._proxy_rest("GET", "/")

    async def handle_states(self, request: web.Request) -> web.Response:
        return await self._proxy_rest("GET", "/states")

    async def handle_state_entity(self, request: web.Request) -> web.Response:
        entity_id = request.match_info["entity_id"]
        return await self._proxy_rest("GET", f"/states/{entity_id}")

    async def handle_history(self, request: web.Request) -> web.Response:
        entity_id = request.match_info["entity_id"]
        try:
            hours = float(request.query.get("hours", "24"))
        except ValueError:
            return web.json_response({"error": "invalid_hours"}, status=400)
        hours = max(0.1, min(hours, 720.0))
        now = datetime.now(timezone.utc)
        start = (now - timedelta(hours=hours)).isoformat()
        # end_time is required: without it Home Assistant returns only the 24 h after the start
        return await self._proxy_rest(
            "GET",
            f"/history/period/{start}",
            params={"filter_entity_id": entity_id, "minimal_response": "", "end_time": now.isoformat()},
        )

    async def handle_template(self, request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "invalid_json"}, status=400)
        if not isinstance(body, dict) or "template" not in body:
            return web.json_response({"error": "missing_template"}, status=400)
        return await self._proxy_rest("POST", "/template", json_body=body)

    async def handle_stats(self, request: web.Request) -> web.Response:
        assert self._session is not None
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "invalid_json"}, status=400)
        stat_ids = body.get("statistic_ids") if isinstance(body, dict) else None
        if not isinstance(stat_ids, list) or not stat_ids:
            return web.json_response({"error": "missing_statistic_ids"}, status=400)
        hours = float(body.get("hours", 24))
        hours = max(0.1, min(hours, 24 * 365))
        period = str(body.get("period", "hour"))
        now = datetime.now(timezone.utc)
        start = (now - timedelta(hours=hours)).isoformat()

        try:
            async with self._session.ws_connect(self.ha_ws_url) as ws:
                auth_req = await ws.receive_json()
                if auth_req.get("type") != "auth_required":
                    return web.json_response({"error": "ws_unexpected_greeting"}, status=502)
                await ws.send_json({"type": "auth", "access_token": self.supervisor_token})
                auth_res = await ws.receive_json()
                if auth_res.get("type") != "auth_ok":
                    return web.json_response({"error": "ws_auth_failed"}, status=502)

                await ws.send_json(
                    {
                        "id": 1,
                        "type": "recorder/statistics_during_period",
                        "start_time": start,
                        "end_time": now.isoformat(),
                        "statistic_ids": [str(s) for s in stat_ids],
                        "period": period,
                        "types": ["mean", "min", "max", "state", "sum", "change"],
                    }
                )
                while True:
                    msg = await ws.receive_json()
                    if msg.get("id") == 1:
                        if not msg.get("success", False):
                            return web.json_response(
                                {"error": "ws_stats_failed", "detail": msg.get("error")},
                                status=502,
                            )
                        return web.json_response(msg.get("result") or {})
        except Exception as exc:
            return web.json_response(
                {"error": "ws_error", "detail": str(exc)}, status=502
            )

    async def handle_forecast(self, request: web.Request) -> web.Response:
        """Read-only weather.get_forecasts (returns data, changes nothing, so restricted write allows it)."""
        entity_id = request.match_info["entity_id"]
        fc_type = request.query.get("type", "hourly")
        if not entity_id.startswith("weather.") or fc_type not in ("hourly", "daily", "twice_daily"):
            return web.json_response({"error": "invalid_request"}, status=400)
        return await self._proxy_rest(
            "POST",
            "/services/weather/get_forecasts",
            json_body={"entity_id": entity_id, "type": fc_type},
            params={"return_response": "true"},
        )

    async def handle_service(self, request: web.Request) -> web.Response:
        domain = request.match_info["domain"]
        service = request.match_info["service"]
        opts = self.options_store.get()
        raw = await request.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            return web.json_response({"error": "invalid_json"}, status=400)
        allowed, allowlist = is_service_allowed(domain, opts)
        if not allowed and is_entity_call_allowed(domain, body, opts):
            allowed = True
            logger.info("Allowed %s.%s on allowed_entities %s", domain, service, _service_entity_ids(body))
        if not allowed:
            logger.warning(
                "Blocked service call %s.%s in restricted write mode (allowed=%s)",
                domain,
                service,
                allowlist,
            )
            return web.json_response(
                {
                    "error": "blocked_by_restricted_write",
                    "message": (
                        f"Service '{domain}.{service}' is not allowed in restricted write mode "
                        "(not in the allowlists)."
                    ),
                    "domain": domain,
                    "service": service,
                    "allowed_service_domains": allowlist,
                    "allowed_entities": opts.get("allowed_entities", []),
                },
                status=403,
            )

        return await self._proxy_rest("POST", f"/services/{domain}/{service}", json_body=body)

    async def handle_event(self, request: web.Request) -> web.Response:
        event_type = request.match_info["event_type"]
        opts = self.options_store.get()
        allowed, allowlist = is_event_allowed(event_type, opts)
        if not allowed:
            logger.warning(
                "Blocked event %s in restricted write mode (allowed_events=%s)",
                event_type,
                allowlist,
            )
            return web.json_response(
                {
                    "error": "blocked_by_restricted_write",
                    "message": (
                        f"Event '{event_type}' is not allowed in restricted write mode "
                        "(not in the allowlists)."
                    ),
                    "event_type": event_type,
                    "allowed_events": allowlist,
                },
                status=403,
            )

        raw = await request.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            return web.json_response({"error": "invalid_json"}, status=400)
        return await self._proxy_rest("POST", f"/events/{event_type}", json_body=body)

    async def ws_listener_loop(self) -> None:
        assert self._session is not None
        backoff = 2
        while not self._stopping:
            try:
                async with self._session.ws_connect(
                    self.ha_ws_url, heartbeat=30
                ) as ws:
                    greeting = await ws.receive_json()
                    if greeting.get("type") != "auth_required":
                        raise RuntimeError(f"Unexpected WS greeting: {greeting}")
                    await ws.send_json(
                        {"type": "auth", "access_token": self.supervisor_token}
                    )
                    auth_ok = await ws.receive_json()
                    if auth_ok.get("type") != "auth_ok":
                        raise RuntimeError(f"WS auth failed: {auth_ok}")

                    await ws.send_json(
                        {
                            "id": 1,
                            "type": "subscribe_events",
                            "event_type": "state_changed",
                        }
                    )
                    await ws.send_json(
                        {
                            "id": 2,
                            "type": "subscribe_events",
                            "event_type": "chairunner_trigger",
                        }
                    )
                    await ws.send_json(
                        {
                            "id": 3,
                            "type": "subscribe_events",
                            "event_type": "chairunner_chat_request",
                        }
                    )
                    await ws.send_json(
                        {
                            "id": 4,
                            "type": "subscribe_events",
                            "event_type": "chairunner_device_register",
                        }
                    )
                    self.ws_connected = True
                    backoff = 2
                    logger.info("Connected to Home Assistant WebSocket event stream.")

                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            if payload.get("type") == "event":
                                ev = payload.get("event") or {}
                                emitted = self.event_processor.process_event(ev)
                                if emitted is not None:
                                    logger.info(
                                        "Queued event: type=%s entity=%s",
                                        emitted.get("type"),
                                        emitted.get("entity_id", "-"),
                                    )
                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("WS listener disconnected (%s); retrying in %ss", exc, backoff)
            finally:
                self.ws_connected = False

            if not self._stopping:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)


async def run_server() -> None:
    token = os.environ.get("SUPERVISOR_TOKEN", "").strip()
    if not token:
        raise RuntimeError("SUPERVISOR_TOKEN is required by ha_bridge.py")

    bridge = HABridgeApp(
        supervisor_token=token,
        ha_api_url=os.environ.get("HA_CORE_API_URL", "http://supervisor/core/api"),
        ha_ws_url=os.environ.get("HA_CORE_WS_URL", "ws://supervisor/core/websocket"),
        options_path=os.environ.get("CHAIRUNNER_OPTIONS_PATH", "/data/options.json"),
        queue_path=os.environ.get("EVENT_QUEUE_PATH", "/data/events/queue.jsonl"),
    )
    app = bridge.build_web_app()
    runner = web.AppRunner(app)
    await runner.setup()
    host = os.environ.get("BRIDGE_HOST", "127.0.0.1")
    port = int(os.environ.get("BRIDGE_PORT", "8765"))
    site = web.TCPSite(runner, host, port)
    await site.start()
    logger.info("ChaiRunner HA bridge listening on http://%s:%d", host, port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await stop_event.wait()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(run_server())
