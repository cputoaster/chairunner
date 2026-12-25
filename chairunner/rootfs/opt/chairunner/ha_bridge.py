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

import activity
import chatlog
import leases
import notify
import resolve

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("chairunner.bridge")

MAX_QUEUE_BYTES = 5 * 1024 * 1024
LEASE_TICK_SECONDS = 20
NOTIFICATION_TICK_SECONDS = 60
GUEST_REPLY_DELAY = 0.4
USERS_REFRESH_SECONDS = 600
WS_USERS_ID_BASE = 1000
LEASE_PUBLISH_SECONDS = 300
LEASE_SENSOR = "sensor.chairunner_leases"
LEASE_NOTIFY_AFTER_FAILURES = 3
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


INTERNAL_BRIDGE_EVENTS = frozenset(
    {"chairunner_chat_response", "chairunner_notify", "chairunner_notify_clear"}
)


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
        self.users: dict[str, dict[str, Any]] = {}

    def set_users(self, listing: Any) -> None:
        """Remember who is an administrator (result of config/auth/list)."""
        if not isinstance(listing, list):
            return
        self.users = {
            str(u.get("id")): {
                "name": str(u.get("name") or ""),
                "admin": bool(u.get("is_active")) and (bool(u.get("is_owner")) or "system-admin" in (u.get("group_ids") or [])),
            }
            for u in listing
            if isinstance(u, dict) and u.get("id")
        }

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
                "supports_clear": data.get("supports_clear") is True,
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
            user_id = (event.get("context") or {}).get("user_id")
            if user_id:
                payload["user_id"] = user_id
            if event_type == "chairunner_chat_request":
                # Only users Home Assistant lists as administrators get the AI that can act (unknown = guest)
                user = self.users.get(str(user_id or "")) or {}
                payload["guest"] = not user.get("admin")
                payload["user_name"] = str(user.get("name") or "")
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
        leases_path: str | Path | None = None,
    ) -> None:
        self.supervisor_token = supervisor_token
        self.ha_api_url = ha_api_url.rstrip("/")
        self.ha_ws_url = ha_ws_url
        self.options_store = OptionsStore(options_path)
        self.event_processor = EventProcessor(queue_path, self.options_store)
        self.ws_connected = False
        self._session: aiohttp.ClientSession | None = None
        self._ws_task: asyncio.Task[None] | None = None
        self._lease_task: asyncio.Task[None] | None = None
        self._notification_task: asyncio.Task[None] | None = None
        self._settled_since: dict[str, float] = {}
        self._stopping = False
        self.leases = leases.LeaseStore(leases_path or Path(options_path).parent / "leases.json")
        self._lease_lock = asyncio.Lock()
        self.own_user_id: str | None = None
        self._chat_tasks: set[asyncio.Task[None]] = set()
        self._lease_published: tuple[float, str] = (0.0, "")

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
        app.router.add_get("/ha/leases", self.handle_leases)
        app.router.add_post("/ha/leases/release", self.handle_lease_release)
        app.on_startup.append(self.on_startup)
        app.on_cleanup.append(self.on_cleanup)
        return app

    async def on_startup(self, app: web.Application) -> None:
        timeout = aiohttp.ClientTimeout(total=60)
        self._session = aiohttp.ClientSession(timeout=timeout)
        if self.ha_ws_url:
            self._ws_task = asyncio.create_task(self.ws_listener_loop())
        self._lease_task = asyncio.create_task(self.lease_loop())
        self._notification_task = asyncio.create_task(self.notification_loop())

    async def on_cleanup(self, app: web.Application) -> None:
        self._stopping = True
        for task in (self._ws_task, self._lease_task, self._notification_task):
            if task is not None:
                task.cancel()
                try:
                    await task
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
                "leased_entities": opts.get("leased_entities", []),
                "active_leases": len(self.leases.leases),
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
        if not isinstance(body, dict):
            return web.json_response({"error": "invalid_json", "message": "Service data must be an object."}, status=400)
        raw_minutes = request.query.get("lease_minutes", body.pop("lease_minutes", None))
        ids = _service_entity_ids(body) or []
        if any(leases.is_leased(e, opts) for e in ids) or (
            _service_entity_ids(body) is None and opts.get("leased_entities")
            and domain in {p.split(".", 1)[0] for p in opts.get("leased_entities") or []}
        ):
            return await self._leased_service_call(domain, service, body, raw_minutes, opts)
        if raw_minutes is not None:
            return web.json_response(
                {
                    "error": "not_leased",
                    "message": "lease_minutes was given, but none of the targets is in leased_entities.",
                    "leased_entities": opts.get("leased_entities", []),
                },
                status=400,
            )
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

    async def _get_state(self, entity_id: str) -> dict[str, Any] | None:
        assert self._session is not None
        try:
            async with self._session.get(f"{self.ha_api_url}/states/{entity_id}", headers=self._auth_headers()) as resp:
                if resp.status != 200:
                    return None
                return await resp.json()
        except (aiohttp.ClientError, ValueError):
            return None

    async def _call(self, domain: str, service: str, data: dict[str, Any]) -> tuple[bool, str]:
        assert self._session is not None
        try:
            async with self._session.post(
                f"{self.ha_api_url}/services/{domain}/{service}", headers=self._auth_headers(), json=data
            ) as resp:
                text = await resp.text()
                return 200 <= resp.status < 300, f"HTTP {resp.status} {text[:200]}"
        except aiohttp.ClientError as exc:
            return False, str(exc)

    async def _leased_service_call(
        self, domain: str, service: str, body: dict[str, Any], raw_minutes: Any, opts: dict[str, Any]
    ) -> web.Response:
        """A write to leased entities: needs lease_minutes; the bridge records how to undo it and does so later."""
        ids = _service_entity_ids(body)
        if not ids:
            return web.json_response(
                {"error": "lease_needs_entity_ids", "message": "Leased entities must be named with entity_id (no areas, devices or all)."},
                status=400,
            )
        not_leased = [e for e in ids if not leases.is_leased(e, opts)]
        wrong_domain = [e for e in ids if e.split(".", 1)[0] != domain]
        if not_leased or wrong_domain:
            return web.json_response(
                {
                    "error": "lease_mixed_targets",
                    "message": "A leased call may only target leased entities of the service's own domain; split the call.",
                    "not_leased": not_leased,
                    "wrong_domain": wrong_domain,
                },
                status=400,
            )
        minutes = leases.parse_minutes(raw_minutes, opts)
        if minutes is None:
            return web.json_response(
                {
                    "error": "lease_required",
                    "message": (
                        f"{', '.join(ids)} may only be changed with a lease: add --lease-minutes N "
                        f"(1..{leases.max_minutes(opts)}). The bridge restores the entity when the lease ends."
                    ),
                },
                status=400,
            )
        async with self._lease_lock:
            new_restores: dict[str, tuple[dict[str, Any], str]] = {}
            for entity_id in ids:
                if self.leases.get(entity_id) is not None:
                    continue
                value = leases.fixed_restore_value(entity_id, opts)
                if value is None:
                    value = leases.snapshot_value(await self._get_state(entity_id))
                call = leases.restore_call(entity_id, value)
                if call is None:
                    return web.json_response(
                        {
                            "error": "lease_no_restore",
                            "message": (
                                f"Cannot lease {entity_id}: its current state ({value!r}) cannot be restored. "
                                "Set a fixed value in lease_restore or wait until the entity is available."
                            ),
                        },
                        status=409,
                    )
                new_restores[entity_id] = (call, value or "")
            resp = await self._proxy_rest("POST", f"/services/{domain}/{service}", json_body=body)
            if not (200 <= resp.status < 300):
                return resp
            for entity_id in ids:
                restore, value = new_restores.get(entity_id, (None, None))
                lease = self.leases.put(
                    entity_id, restore=restore or self.leases.get(entity_id)["restore"], minutes=minutes, restore_value=value
                )
                logger.info("Lease %s for %d min (%s.%s); restore %s", entity_id, minutes, domain, service, lease["restore"])
            self.leases.save()
        activity.record(
            "bridge", "lease", f"{domain}.{service} on {', '.join(ids)} for {minutes} min",
            body=body, restore={e: self.leases.get(e)["restore"] for e in ids},
        )
        await self._publish_leases(force=True)
        return resp

    async def _end_lease(self, entity_id: str, reason: str) -> bool:
        """Restore one leased entity now. Returns True when the lease is gone."""
        lease = self.leases.get(entity_id)
        if lease is None:
            return True
        r = lease["restore"]
        ok, detail = await self._call(r["domain"], r["service"], r["data"])
        if ok:
            self.leases.drop(entity_id)
            logger.info("Lease %s ended (%s): restored with %s.%s", entity_id, reason, r["domain"], r["service"])
            activity.record("bridge", "lease_end", f"{entity_id} restored ({reason})", restore=r)
            return True
        lease["failures"] = int(lease.get("failures", 0)) + 1
        lease["last_error"] = detail
        logger.warning("Lease %s restore failed (%s, attempt %d): %s", entity_id, reason, lease["failures"], detail)
        if lease["failures"] == LEASE_NOTIFY_AFTER_FAILURES:
            activity.record("bridge", "lease_error", f"{entity_id} could not be restored", error=detail, restore=r)
            await self._call(
                "persistent_notification", "create",
                {
                    "title": "ChaiRunner could not restore an entity",
                    "message": f"{entity_id}: restoring with {r['domain']}.{r['service']} failed {lease['failures']}x ({detail}). Retrying.",
                    "notification_id": f"chairunner_lease_{entity_id}",
                },
            )
        return False

    async def lease_tick(self, now: float | None = None) -> None:
        async with self._lease_lock:
            due = self.leases.due(now)
            for entity_id in due:
                await self._end_lease(entity_id, "expired")
            if due:
                self.leases.save()
        await self._publish_leases(force=bool(due))

    async def lease_loop(self) -> None:
        while not self._stopping:
            try:
                await self.lease_tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # never let the loop die
                logger.warning("Lease loop error: %s", exc)
            await asyncio.sleep(LEASE_TICK_SECONDS)

    async def _publish_leases(self, force: bool = False) -> None:
        """Mirror the leases into HA (sensor.chairunner_leases) so an HA automation can restore if the bridge dies."""
        if self._session is None:
            return
        items = self.leases.summary()
        sig = json.dumps([(i["entity_id"], i["expires"]) for i in items])
        last_ts, last_sig = self._lease_published
        if not force and sig == last_sig and time.time() - last_ts < LEASE_PUBLISH_SECONDS:
            return
        body = {
            "state": len(items),
            "attributes": {
                "friendly_name": "ChaiRunner leases",
                "icon": "mdi:timer-lock-outline",
                "heartbeat": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "leases": [{k: i[k] for k in ("entity_id", "expires", "restore")} for i in items],
            },
        }
        try:
            async with self._session.post(
                f"{self.ha_api_url}/states/{LEASE_SENSOR}", headers=self._auth_headers(), json=body
            ) as resp:
                if 200 <= resp.status < 300:
                    self._lease_published = (time.time(), sig)
        except aiohttp.ClientError:
            pass

    async def notification_tick(self, now: float | None = None) -> list[str]:
        """Close open notifications whose `resolve_when` conditions have held long enough. Returns their ids."""
        now = time.monotonic() if now is None else now
        tracked = [n for n in await asyncio.to_thread(chatlog.open_notifications) if n.get("resolve_when")]
        entities = {c["entity"] for n in tracked for c in n["resolve_when"]}
        states = {e: await self._get_state(e) for e in sorted(entities)}
        settled = {}
        for n in tracked:
            if all(resolve.holds(c, states[c["entity"]]) for c in n["resolve_when"]):
                settled[n["id"]] = self._settled_since.get(n["id"], now)
        self._settled_since = settled
        closed = []
        for n in tracked:
            since = settled.get(n["id"])
            if since is None or now - since < float(n.get("resolve_minutes") or 0) * 60:
                continue
            note = resolve.note(n["resolve_when"], states)
            await asyncio.to_thread(notify.close_notifications, [n["id"]], "resolved", note)
            self._settled_since.pop(n["id"], None)
            closed.append(n["id"])
            logger.info("Notification resolved: %s (%s)", n.get("title"), note)
            activity.record("bridge", "notification", f"Notification resolved: {n.get('title')} ({note})")
        return closed

    async def notification_loop(self) -> None:
        while not self._stopping:
            await asyncio.sleep(NOTIFICATION_TICK_SECONDS)
            try:
                await self.notification_tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # never let the loop die
                logger.warning("Notification check error: %s", exc)

    async def mark_notification_done(self, event: dict[str, Any]) -> None:
        """Somebody pressed "Done" in the app."""
        wanted = str((event.get("data") or {}).get("notification_id") or "")
        user_id = str((event.get("context") or {}).get("user_id") or "")
        user = self.event_processor.users.get(user_id) or {}
        if not wanted or not user.get("admin"):
            return
        try:
            if any(n["id"] == wanted for n in await asyncio.to_thread(chatlog.open_notifications)):
                await asyncio.to_thread(notify.close_notifications, [wanted], "done", str(user.get("name") or ""))
        except Exception as exc:
            logger.warning("Could not mark notification done: %s", exc)

    async def handle_leases(self, request: web.Request) -> web.Response:
        return web.json_response({"leases": self.leases.summary()})

    async def handle_lease_release(self, request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:
            body = {}
        target = str((body or {}).get("entity_id") or "").strip()
        if not target:
            return web.json_response({"error": "entity_id_required", "message": "Give an entity_id or 'all'."}, status=400)
        async with self._lease_lock:
            ids = self.leases.all_ids() if target == "all" else [target]
            unknown = [e for e in ids if self.leases.get(e) is None]
            results = {e: await self._end_lease(e, "released") for e in ids if e not in unknown}
            self.leases.save()
        await self._publish_leases(force=True)
        return web.json_response({"restored": [e for e, ok in results.items() if ok],
                                  "failed": [e for e, ok in results.items() if not ok], "not_leased": unknown})

    def note_state_change(self, data: dict[str, Any]) -> None:
        """A person changing a leased entity takes it over: the lease ends without a restore."""
        entity_id = data.get("entity_id")
        if not entity_id or self.leases.get(entity_id) is None or not self.own_user_id:
            return
        old_state, new_state = data.get("old_state") or {}, data.get("new_state") or {}
        if old_state.get("state") == new_state.get("state"):
            return
        user_id = (new_state.get("context") or {}).get("user_id")
        if user_id and user_id != self.own_user_id:
            self.leases.drop(entity_id)
            self.leases.save()
            logger.info("Lease %s ended: changed by hand (user %s), no restore.", entity_id, user_id)
            activity.record("bridge", "lease_end", f"{entity_id} changed by hand, lease ended without restore")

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

    async def send_chat_history(self, event: dict[str, Any]) -> None:
        """Answer an app's sync request with that Home Assistant user's log (no AI involved)."""
        data = event.get("data") or {}
        user_id = (event.get("context") or {}).get("user_id")
        request_id = str(data.get("request_id") or "")
        if not user_id or not request_id:
            return
        try:
            after = float(data.get("after") or 0.0)
        except (TypeError, ValueError):
            after = 0.0
        guest = not (self.event_processor.users.get(str(user_id)) or {}).get("admin")
        if guest:
            await asyncio.sleep(GUEST_REPLY_DELAY)  # the guest's script starts waiting right after its request
        try:
            page = await asyncio.to_thread(chatlog.page_after, user_id, after, guest=guest)
            resp = await self._proxy_rest(
                "POST", "/events/chairunner_chat_history", json_body={"request_id": request_id, **page}
            )
            if resp.status >= 300:
                logger.warning("Chat history reply failed: HTTP %s", resp.status)
        except Exception as exc:
            logger.warning("Chat history request failed: %s", exc)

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
                    await ws.send_json({"id": 5, "type": "auth/current_user"})
                    await ws.send_json(
                        {
                            "id": 6,
                            "type": "subscribe_events",
                            "event_type": "chairunner_chat_history_request",
                        }
                    )
                    await ws.send_json(
                        {
                            "id": 7,
                            "type": "subscribe_events",
                            "event_type": "chairunner_notification_done",
                        }
                    )
                    users_msg_id = WS_USERS_ID_BASE
                    await ws.send_json({"id": users_msg_id, "type": "config/auth/list"})
                    users_asked = time.monotonic()
                    self.ws_connected = True
                    backoff = 2
                    logger.info("Connected to Home Assistant WebSocket event stream.")

                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            if time.monotonic() - users_asked > USERS_REFRESH_SECONDS:
                                users_msg_id += 1
                                users_asked = time.monotonic()
                                await ws.send_json({"id": users_msg_id, "type": "config/auth/list"})
                            if payload.get("type") == "result" and payload.get("id") == users_msg_id:
                                if payload.get("success"):
                                    self.event_processor.set_users(payload.get("result"))
                                else:
                                    logger.warning("User list not available: %s", payload.get("error"))
                                continue
                            if payload.get("type") == "result" and payload.get("id") == 5:
                                self.own_user_id = ((payload.get("result") or {}).get("id")) or None
                                continue
                            if payload.get("type") == "event":
                                ev = payload.get("event") or {}
                                if ev.get("event_type") == "state_changed":
                                    self.note_state_change(ev.get("data") or {})
                                answer = {
                                    "chairunner_chat_history_request": self.send_chat_history,
                                    "chairunner_notification_done": self.mark_notification_done,
                                }.get(str(ev.get("event_type")))
                                if answer is not None:
                                    task = asyncio.create_task(answer(ev))
                                    self._chat_tasks.add(task)
                                    task.add_done_callback(self._chat_tasks.discard)
                                    continue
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
