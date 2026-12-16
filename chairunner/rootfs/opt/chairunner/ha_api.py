#!/usr/bin/env python3
"""ChaiRunner HA API client CLI (talks strictly to the local write-guarding bridge)."""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

BRIDGE_URL = os.environ.get("CHAIRUNNER_BRIDGE_URL", "http://127.0.0.1:8765").rstrip("/")


def _request(
    method: str, path: str, body: dict[str, Any] | None = None, timeout: int = 30
) -> tuple[int, str]:
    url = f"{BRIDGE_URL}{path}"
    data = None
    headers: dict[str, str] = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except urllib.error.URLError as exc:
        print(json.dumps({"error": "bridge_unreachable", "detail": str(exc)}), file=sys.stderr)
        sys.exit(1)


def _print_result(status: int, raw: str) -> int:
    if 200 <= status < 300:
        print(raw)
        return 0
    print(raw, file=sys.stderr)
    return 2 if status == 403 else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ha-api",
        description="Read Home Assistant state/history/stats or run guarded service calls.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health", help="Show ChaiRunner bridge health, mode and allowlists")
    sub.add_parser("ping", help="Verify Home Assistant Core API connectivity")

    p_get = sub.add_parser("get", help="Get a single entity state")
    p_get.add_argument("entity_id")
    p_get.add_argument("--attrs", action="store_true", help="Include full attributes")

    p_states = sub.add_parser("states", help="List entities with compact state summary")
    p_states.add_argument("--domain", help="Filter by entity domain (e.g. sensor)")
    p_states.add_argument("--match", help="Filter entity_id by glob pattern")

    p_hist = sub.add_parser("history", help="Fetch recorder history for an entity")
    p_hist.add_argument("entity_id")
    p_hist.add_argument("--hours", type=float, default=24.0)

    p_stats = sub.add_parser("stats", help="Fetch long-term statistics via WebSocket")
    p_stats.add_argument("entity_ids", help="Comma-separated statistic/entity IDs")
    p_stats.add_argument("--hours", type=float, default=24.0)
    p_stats.add_argument("--period", default="hour", choices=["5minute", "hour", "day", "week", "month"])

    p_tpl = sub.add_parser("template", help="Render a Home Assistant Jinja2 template")
    p_tpl.add_argument("template")

    p_notify = sub.add_parser("notify", help="Send a Home Assistant persistent notification")
    p_notify.add_argument("--title", required=True)
    p_notify.add_argument("--message", required=True)
    p_notify.add_argument("--id", dest="notification_id")

    p_fc = sub.add_parser("forecast", help="Weather forecast (read-only weather.get_forecasts)")
    p_fc.add_argument("entity_id")
    p_fc.add_argument("--type", dest="fc_type", default="hourly", choices=["hourly", "daily", "twice_daily"])

    p_svc = sub.add_parser("call-service", help="Call a Home Assistant service (subject to restricted write)")
    p_svc.add_argument("domain")
    p_svc.add_argument("service")
    p_svc.add_argument("--json", dest="payload", default="{}", help="JSON service data object")
    p_svc.add_argument(
        "--lease-minutes", type=float, dest="lease_minutes",
        help="Required for entities in leased_entities: the bridge restores them after this many minutes",
    )

    sub.add_parser("leases", help="List active leases (what the bridge will restore, and when)")
    p_rel = sub.add_parser("release", help="End a lease now and restore the entity (or 'all')")
    p_rel.add_argument("entity_id")

    p_evt = sub.add_parser("fire-event", help="Fire a Home Assistant event (subject to restricted write)")
    p_evt.add_argument("event_type")
    p_evt.add_argument("--json", dest="payload", default="{}", help="JSON event data object")

    args = parser.parse_args(argv)

    if args.cmd == "health":
        return _print_result(*_request("GET", "/health"))

    if args.cmd == "ping":
        return _print_result(*_request("GET", "/ha/ping"))

    if args.cmd == "forecast":
        path = f"/ha/forecast/{urllib.parse.quote(args.entity_id)}?type={args.fc_type}"
        return _print_result(*_request("GET", path))

    if args.cmd == "get":
        status, raw = _request("GET", f"/ha/states/{urllib.parse.quote(args.entity_id)}")
        if not (200 <= status < 300):
            return _print_result(status, raw)
        if args.attrs:
            print(raw)
            return 0
        data = json.loads(raw)
        compact = {
            "entity_id": data.get("entity_id"),
            "state": data.get("state"),
            "last_changed": data.get("last_changed"),
            "last_updated": data.get("last_updated"),
            "unit_of_measurement": (data.get("attributes") or {}).get("unit_of_measurement"),
            "friendly_name": (data.get("attributes") or {}).get("friendly_name"),
        }
        print(json.dumps(compact, ensure_ascii=False))
        return 0

    if args.cmd == "states":
        status, raw = _request("GET", "/ha/states")
        if not (200 <= status < 300):
            return _print_result(status, raw)
        items = json.loads(raw)
        out = []
        for item in items:
            eid = item.get("entity_id", "")
            if args.domain and not eid.startswith(f"{args.domain}."):
                continue
            if args.match and not fnmatch.fnmatch(eid, args.match):
                continue
            out.append(
                {
                    "entity_id": eid,
                    "state": item.get("state"),
                    "last_changed": item.get("last_changed"),
                }
            )
        print(json.dumps(out, ensure_ascii=False))
        return 0

    if args.cmd == "history":
        eid = urllib.parse.quote(args.entity_id)
        return _print_result(*_request("GET", f"/ha/history/{eid}?hours={args.hours}"))

    if args.cmd == "stats":
        ids = [s.strip() for s in args.entity_ids.split(",") if s.strip()]
        return _print_result(
            *_request(
                "POST",
                "/ha/stats",
                {"statistic_ids": ids, "hours": args.hours, "period": args.period},
            )
        )

    if args.cmd == "template":
        return _print_result(*_request("POST", "/ha/template", {"template": args.template}))

    if args.cmd == "notify":
        payload: dict[str, Any] = {"title": args.title, "message": args.message}
        if args.notification_id:
            payload["notification_id"] = args.notification_id
        return _print_result(
            *_request("POST", "/ha/services/persistent_notification/create", payload)
        )

    if args.cmd == "call-service":
        try:
            payload = json.loads(args.payload)
            if not isinstance(payload, dict):
                raise ValueError("JSON payload must be an object")
        except Exception as exc:
            print(f"Invalid --json payload: {exc}", file=sys.stderr)
            return 1
        path = f"/ha/services/{args.domain}/{args.service}"
        if args.lease_minutes is not None:
            path += f"?lease_minutes={args.lease_minutes:g}"
        return _print_result(*_request("POST", path, payload))

    if args.cmd == "leases":
        return _print_result(*_request("GET", "/ha/leases"))

    if args.cmd == "release":
        return _print_result(*_request("POST", "/ha/leases/release", {"entity_id": args.entity_id}))

    if args.cmd == "fire-event":
        try:
            payload = json.loads(args.payload)
            if not isinstance(payload, dict):
                raise ValueError("JSON payload must be an object")
        except Exception as exc:
            print(f"Invalid --json payload: {exc}", file=sys.stderr)
            return 1
        return _print_result(
            *_request("POST", f"/ha/events/{urllib.parse.quote(args.event_type)}", payload)
        )

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
