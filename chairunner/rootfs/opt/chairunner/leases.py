"""Timed leases for agent writes.

Entities listed in `leased_entities` (glob patterns allowed) may only be changed by the agent with a lease: every
service call on them carries `lease_minutes`. Before the first leased write the bridge remembers how to put the
entity back (its state before, or a fixed value from `lease_restore`), and when the lease ends it restores it,
whether or not the agent is still running. A person changing the entity by hand ends the lease without a restore.

Pure helpers + a small JSON-file store; the bridge does the HTTP side.
"""

from __future__ import annotations

import fnmatch
import json
import time
from pathlib import Path
from typing import Any

UNSET_STATES = {"unavailable", "unknown", "none", ""}
ON_OFF_DOMAINS = {"switch", "input_boolean", "light", "fan"}
VALUE_DOMAINS = {"number", "input_number"}
OPTION_DOMAINS = {"select", "input_select"}
SUPPORTED_DOMAINS = ON_OFF_DOMAINS | VALUE_DOMAINS | OPTION_DOMAINS | {"climate", "cover"}
DEFAULT_MAX_MINUTES = 240


def _patterns(options: dict[str, Any], key: str) -> list[str]:
    return [str(p).strip() for p in (options.get(key) or []) if str(p).strip()]


def is_leased(entity_id: str, options: dict[str, Any]) -> bool:
    return any(fnmatch.fnmatchcase(entity_id, p) for p in _patterns(options, "leased_entities"))


def max_minutes(options: dict[str, Any]) -> int:
    try:
        return max(1, int(options.get("lease_max_minutes") or DEFAULT_MAX_MINUTES))
    except (TypeError, ValueError):
        return DEFAULT_MAX_MINUTES


def parse_minutes(raw: Any, options: dict[str, Any]) -> int | None:
    """Lease length in whole minutes, clamped to 1..lease_max_minutes; None if missing or not a number."""
    if raw is None or raw == "":
        return None
    try:
        value = int(float(raw))
    except (TypeError, ValueError):
        return None
    return min(max(value, 1), max_minutes(options))


def fixed_restore_value(entity_id: str, options: dict[str, Any]) -> str | None:
    """First `pattern=value` entry of lease_restore matching the entity."""
    for item in _patterns(options, "lease_restore"):
        pattern, sep, value = item.partition("=")
        if sep and fnmatch.fnmatchcase(entity_id, pattern.strip()):
            return value.strip()
    return None


def snapshot_value(state: dict[str, Any] | None) -> str | None:
    """The value to restore, taken from the entity's current state object."""
    if not isinstance(state, dict):
        return None
    entity_id = str(state.get("entity_id") or "")
    if entity_id.split(".", 1)[0] == "cover":
        pos = (state.get("attributes") or {}).get("current_position")
        if pos is not None:
            return str(pos)
    value = str(state.get("state") if state.get("state") is not None else "")
    return None if value.strip().lower() in UNSET_STATES else value


def restore_call(entity_id: str, value: str | None) -> dict[str, Any] | None:
    """Service call that puts the entity back to `value`, or None if that is not possible."""
    if value is None or value.strip().lower() in UNSET_STATES:
        return None
    domain = entity_id.split(".", 1)[0]
    value = value.strip()
    data: dict[str, Any] = {"entity_id": entity_id}
    if domain == "climate":
        return {"domain": "climate", "service": "set_hvac_mode", "data": {**data, "hvac_mode": value}}
    if domain in ON_OFF_DOMAINS:
        if value.lower() not in ("on", "off"):
            return None
        return {"domain": domain, "service": f"turn_{value.lower()}", "data": data}
    if domain in VALUE_DOMAINS:
        try:
            number = float(value)
        except ValueError:
            return None
        return {"domain": domain, "service": "set_value", "data": {**data, "value": number}}
    if domain in OPTION_DOMAINS:
        return {"domain": domain, "service": "select_option", "data": {**data, "option": value}}
    if domain == "cover":
        if value.lower() in ("open", "closed"):
            return {"domain": "cover", "service": "open_cover" if value.lower() == "open" else "close_cover", "data": data}
        try:
            return {"domain": "cover", "service": "set_cover_position", "data": {**data, "position": int(float(value))}}
        except ValueError:
            return None
    return None


def restore_order(entity_id: str) -> int:
    """Restore climate entities last, so a thermostat takes its valve over again after the valve is put back."""
    return 1 if entity_id.startswith("climate.") else 0


class LeaseStore:
    """Active leases, persisted as JSON so they survive add-on restarts."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.leases: dict[str, dict[str, Any]] = {}
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self.leases = {k: v for k, v in raw.items() if isinstance(v, dict) and isinstance(v.get("restore"), dict)}
        except (OSError, ValueError):
            self.leases = {}

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.leases, indent=1, sort_keys=True), encoding="utf-8")
        tmp.replace(self.path)

    def get(self, entity_id: str) -> dict[str, Any] | None:
        return self.leases.get(entity_id)

    def put(self, entity_id: str, *, restore: dict[str, Any], minutes: int, now: float | None = None,
            restore_value: str | None = None) -> dict[str, Any]:
        """Start a lease, or extend/shorten an existing one (its original restore is kept)."""
        now = time.time() if now is None else now
        lease = self.leases.get(entity_id)
        if lease is None:
            lease = {"restore": restore, "restore_value": restore_value, "created": now, "failures": 0}
        lease["expires"] = now + minutes * 60
        lease["minutes"] = minutes
        self.leases[entity_id] = lease
        return lease

    def drop(self, entity_id: str) -> dict[str, Any] | None:
        return self.leases.pop(entity_id, None)

    def due(self, now: float | None = None) -> list[str]:
        now = time.time() if now is None else now
        ids = [e for e, lease in self.leases.items() if float(lease.get("expires", 0)) <= now]
        return sorted(ids, key=lambda e: (restore_order(e), e))

    def all_ids(self) -> list[str]:
        return sorted(self.leases, key=lambda e: (restore_order(e), e))

    def summary(self, now: float | None = None) -> list[dict[str, Any]]:
        now = time.time() if now is None else now
        out = []
        for entity_id in self.all_ids():
            lease = self.leases[entity_id]
            out.append(
                {
                    "entity_id": entity_id,
                    "expires": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(float(lease["expires"]))),
                    "minutes_left": max(0, round((float(lease["expires"]) - now) / 60, 1)),
                    "restore": lease["restore"],
                    "failures": lease.get("failures", 0),
                }
            )
        return out
