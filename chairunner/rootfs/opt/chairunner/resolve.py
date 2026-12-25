"""When is a phone notification settled? Simple state conditions, checked by the bridge without any AI.

A condition is `<entity_id> <op> <value>` or `<entity_id>[<attribute>] <op> <value>`, op one of < <= > >= == !=,
e.g. `sensor.bedroom_co2 < 1200` or `lock.front_door == locked`. All conditions of a notification must hold for its
hold time. An unavailable entity never counts as settled.
"""

from __future__ import annotations

import re
from typing import Any, Callable

UNSET = {"", "unavailable", "unknown", "none"}
DEFAULT_HOLD_MINUTES = 5.0
MAX_HOLD_MINUTES = 1440.0
_CONDITION = re.compile(r"^([a-z_]+\.[a-z0-9_]+)(?:\[(\w+)\])?\s*(<=|>=|==|!=|<|>|=)\s*(.+)$")
_COMPARE: dict[str, Callable[[Any, Any], bool]] = {
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
}


def _number(raw: Any) -> float | None:
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def parse(text: str) -> list[dict[str, Any]]:
    """Conditions from one argument (several may be joined with "and"). Raises ValueError with a usable message."""
    out = []
    for part in re.split(r"\s+and\s+", text.strip()):
        match = _CONDITION.match(part.strip())
        if not match:
            raise ValueError(f"not a condition: {part!r} (expected e.g. 'sensor.x < 1200' or 'lock.y == locked')")
        entity_id, attribute, op, value = match.groups()
        value = value.strip().strip("'\"")
        op = "==" if op == "=" else op
        if op not in ("==", "!=") and _number(value) is None:
            raise ValueError(f"{part!r}: {op} needs a number")
        cond: dict[str, Any] = {"entity": entity_id, "op": op, "value": value}
        if attribute:
            cond["attribute"] = attribute
        out.append(cond)
    return out


def text(cond: dict[str, Any]) -> str:
    attribute = f"[{cond['attribute']}]" if cond.get("attribute") else ""
    return f"{cond['entity']}{attribute} {cond['op']} {cond['value']}"


def holds(cond: dict[str, Any], state: dict[str, Any] | None) -> bool:
    raw = _value(cond, state)
    if raw is None:
        return False
    wanted: Any = cond["value"]
    left, right = _number(raw), _number(wanted)
    if left is not None and right is not None:
        return _COMPARE[cond["op"]](left, right)
    if cond["op"] in ("==", "!="):
        return _COMPARE[cond["op"]](str(raw).lower(), str(wanted).lower())
    return False


def _value(cond: dict[str, Any], state: dict[str, Any] | None) -> Any:
    if not isinstance(state, dict) or str(state.get("state") or "").lower() in UNSET:
        return None
    raw = (state.get("attributes") or {}).get(cond["attribute"]) if cond.get("attribute") else state.get("state")
    return None if raw is None or str(raw).lower() in UNSET else raw


def note(conditions: list[dict[str, Any]], states: dict[str, dict[str, Any] | None]) -> str:
    """The values that settled it, e.g. "850 ppm, 910 ppm"."""
    parts = []
    for cond in conditions[:4]:
        state = states.get(cond["entity"])
        raw = _value(cond, state)
        if raw is None:
            continue
        unit = "" if cond.get("attribute") else str((state.get("attributes") or {}).get("unit_of_measurement") or "")
        number = _number(raw)
        shown = f"{number:.1f}".rstrip("0").rstrip(".") if number is not None else str(raw)
        parts.append(f"{shown} {unit}".strip())
    return ", ".join(parts)


def parse_hold(raw: str) -> float:
    """"90s", "5m", "2h" or plain minutes, as minutes."""
    match = re.match(r"^\s*(\d+(?:\.\d+)?)\s*([smh]?)\s*$", str(raw))
    if not match:
        raise ValueError(f"not a duration: {raw!r} (use e.g. 5m)")
    return min(float(match.group(1)) * {"s": 1 / 60, "m": 1, "": 1, "h": 60}[match.group(2)], MAX_HOLD_MINUTES)
