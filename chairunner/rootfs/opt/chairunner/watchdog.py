#!/opt/chairunner/venv/bin/python3
"""Stateless periodic anomaly watchdog for ChaiRunner.

Polls Home Assistant states via the local ChaiRunner bridge, computes
short-window deltas from an in-memory ring buffer, runs a zero-token local
pre-gate using live-reloaded rules from /data/workspace/watchdog.json, asks a
stateless AI CLI invocation only when needed, cleans up the ephemeral
conversation, and pushes escalations into the ha-wait-event queue.
"""

from __future__ import annotations

import argparse
from collections import deque
import copy

import activity
import opencode_config
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any

BRIDGE_URL = os.environ.get("CHAIRUNNER_BRIDGE_URL", "http://127.0.0.1:8765").rstrip("/")
OPTIONS_FILE = Path(os.environ.get("CHAIRUNNER_OPTIONS_PATH", "/data/options.json"))
EVENT_QUEUE_PATH = Path(os.environ.get("CHAIRUNNER_EVENT_QUEUE", "/data/events/queue.jsonl"))
WATCHDOG_RULES_PATH = Path(os.environ.get("CHAIRUNNER_WATCHDOG_MD", "/data/workspace/WATCHDOG.md"))
WATCHDOG_CONFIG_PATH = Path(os.environ.get("CHAIRUNNER_WATCHDOG_CONFIG", "/data/workspace/watchdog.json"))
WORKSPACE_DIR = Path(os.environ.get("CHAIRUNNER_WORKSPACE", "/data/workspace"))
WATCHDOG_CWD = Path(os.environ.get("CHAIRUNNER_WATCHDOG_CWD", "/data/watchdog"))
WATCHDOG_STATE_PATH = Path(os.environ.get("CHAIRUNNER_WATCHDOG_STATE", "/data/watchdog/state.json"))
MAX_STATE_AGE_SECONDS = 70 * 60

MAX_QUEUE_BYTES = 5 * 1024 * 1024
DEFAULT_COOLDOWN_SECONDS = 3600
DEFAULT_FULL_CHECK_MINUTES = 120
MAX_RING_ENTRIES = 8
MAX_SNAPSHOT_BYTES = 85000

ENTITY_REF_RE = re.compile(
    r"\b(?:climate|cover|lock|alarm_control_panel|water_heater|switch|binary_sensor|sensor)\.[a-z0-9_]+\b"
)

WATCHDOG_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "anomaly": {"type": "boolean"},
        "severity": {"type": "string", "enum": ["none", "info", "warning", "critical"]},
        "dedup_key": {"type": "string"},
        "title": {"type": "string"},
        "summary": {"type": "string"},
        "entities": {
            "type": "array",
            "items": {"type": "string"},
        },
        "suggested_action": {"type": "string"},
        # The AI decides when it wants to look again and what to look at (a stateless check's only memory)
        "recheck_minutes": {"type": "integer", "minimum": 0, "maximum": 180},
        "watch_note": {"type": "string"},
    },
    "required": [
        "anomaly",
        "severity",
        "dedup_key",
        "title",
        "summary",
        "entities",
        "suggested_action",
        "recheck_minutes",
        "watch_note",
    ],
    "additionalProperties": False,
}

DEFAULT_WATCHDOG_CONFIG: dict[str, Any] = {
    "snapshot": {
        "domains": [
            "climate",
            "cover",
            "lock",
            "alarm_control_panel",
            "water_heater",
        ],
        "switch_keywords": [
            "valve",
            "water",
            "leak",
            "pump",
            "boiler",
            "heater",
            "garage",
        ],
        "binary_sensor_device_classes": [
            "moisture",
            "leak",
            "smoke",
            "gas",
            "safety",
            "problem",
            "door",
            "window",
            "garage_door",
            "opening",
            "heat",
        ],
        "binary_sensor_keywords": [
            "leak",
            "moisture",
            "door",
            "window",
            "smoke",
            "problem",
        ],
        "binary_sensor_only_when_on_keywords": [
            "_overheating",
        ],
        "sensor_device_classes": [
            "temperature",
            "humidity",
            "carbon_dioxide",
            "moisture",
            "gas",
            "carbon_monoxide",
        ],
        "sensor_keywords": [
            "temp",
            "leak",
            "moisture",
            "dewpoint",
            "carbon_dioxide",
            "co2",
            "humidity",
        ],
        "exclude_substrings": [
            "_battery_quantity",
            "_battery_type",
            "_battery_voltage",
            "_configuration_status",
            "_overcurrent",
            "_overpowering",
            "_overvoltage",
            "_identify",
            "_rssi",
            "_lqi",
            "_linkquality",
            "_repeater",
            "last_attempted_",
            "_occupancy",
            "_motion",
        ],
        "exclude_suffixes": [
            "_battery",
            "_power",
            "_energy",
        ],
        "include_entities": [],
        "exclude_entities": [],
    },
    "pre_gate": {
        "enabled": True,
        "full_check_minutes": None,
        "temp_drop_domains": ["climate"],
        # Room temperature changes, both directions. Against the room's mode (falling while heating or idle,
        # rising while cooling) the low thresholds apply; in the direction the room is being driven (rising
        # while heating, falling while cooling, or rising while idle) only changes beyond the tolerance count.
        "temp_drop_10m": -0.4,
        "temp_drop_30m": -0.8,
        "temp_with_mode_10m": 0.6,
        "temp_with_mode_30m": 1.2,
        # Entities whose state "on" means the house is cooling (floor cooling uses the heating valves)
        "cooling_mode_entities": [],
        "climate_overshoot_c": 1.0,
        # "Worth a look" (the AI judges): a room driven toward its target for look_min_driven_minutes, at least
        # look_gap_c away from it, and moving toward it slower than look_rate_fraction of its own learned normal
        # rate for that mode (or not at all / the wrong way while nothing is learned yet)
        "look_gap_c": 0.5,
        "look_rate_fraction": 0.3,
        "look_min_driven_minutes": 30,
        "rate_learn_alpha": 0.2,
        "state_change_domains": ["cover", "lock", "switch"],
        # Valve switching is normal heating/cooling; it is not a trigger on its own
        "state_change_ignore_substrings": ["heating_valve"],
        "open_cover_exclude_substrings": ["awning", "blind", "shade", "shutter", "curtain"],
        "open_cover_cold_c": 12.0,
        "open_cover_night_start_hour": 22,
        "open_cover_night_end_hour": 7,
        "water_valve_on_minutes": 20,
        "safety_on_keywords": ["leak", "moisture", "smoke", "gas", "problem", "overheating"],
        "co2_thresholds": [1500.0, 2000.0],
        # A threshold fires once; it re-arms only after the value falls this far below it
        "co2_hysteresis": 150.0,
        "co2_spike_min": 1200.0,
        "co2_spike_10m": 250.0,
        "co2_spike_30m": 400.0,
        "humidity_high_thresholds": [65.0, 75.0],
        "humidity_low_threshold": 30.0,
        "humidity_spike_10m": 8.0,
        "humidity_spike_30m": 12.0,
        "humidity_hysteresis": 3.0,
        "humidity_exclude_substrings": [
            "outdoor",
            "outside",
            "weather",
            "garage",
            "garden",
            "terrace",
            "balcony",
            "relative_humidity_at_",
        ],
        "ignore_entities": [],
    },
    # Same dedup_key is not escalated again within the cooldown unless its severity rises
    "cooldown_seconds": DEFAULT_COOLDOWN_SECONDS,
    "cooldown_info_seconds": 3 * DEFAULT_COOLDOWN_SECONDS,
}

SEVERITY_RANK = {"none": 0, "info": 1, "warning": 2, "critical": 3}

RELEVANT_ATTR_KEYS = (
    "unit_of_measurement",
    "current_temperature",
    "temperature",
    "target_temp_high",
    "target_temp_low",
    "hvac_action",
    "current_position",
    "current_tilt_position",
)


def _utc_iso(now: float | None = None) -> str:
    dt = datetime.fromtimestamp(time.time() if now is None else now, tz=timezone.utc)
    return dt.isoformat(timespec="seconds").replace("+00:00", "Z")


def _try_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_iso_ts(raw_ts: Any) -> float | None:
    if not raw_ts or not isinstance(raw_ts, str):
        return None
    try:
        return datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = copy.deepcopy(v)
    return merged


def load_watchdog_config(config_path: Path = WATCHDOG_CONFIG_PATH) -> dict[str, Any]:
    """Load local /data/workspace/watchdog.json deep-merged on generic defaults."""
    if not config_path.exists():
        return copy.deepcopy(DEFAULT_WATCHDOG_CONFIG)
    try:
        parsed = json.loads(config_path.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict):
            print(f"watchdog: {config_path} must be a JSON object; using defaults.", file=sys.stderr)
            return copy.deepcopy(DEFAULT_WATCHDOG_CONFIG)
        return _deep_merge(DEFAULT_WATCHDOG_CONFIG, parsed)
    except Exception as exc:
        print(f"watchdog: failed reading {config_path} ({exc}); using defaults.", file=sys.stderr)
        return copy.deepcopy(DEFAULT_WATCHDOG_CONFIG)


def load_options(options_path: Path = OPTIONS_FILE) -> dict[str, Any]:
    if not options_path.exists():
        return {}
    try:
        return json.loads(options_path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def fetch_states(bridge_url: str = BRIDGE_URL, timeout: float = 15.0) -> list[dict[str, Any]]:
    req = urllib.request.Request(f"{bridge_url}/ha/states", method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    if not isinstance(payload, list):
        raise ValueError("Unexpected /ha/states response type")
    return payload


def _resolve_agy_bin() -> str:
    return shutil.which("agy") or "/data/.local/bin/agy"


def _resolve_claude_bin() -> str:
    return shutil.which("claude") or "/data/.local/bin/claude"


def _resolve_opencode_bin() -> str:
    return shutil.which("opencode") or "/data/.opencode/bin/opencode"


DEFAULT_MODELS = {"antigravity": "gemini-4-hydrogen-low", "claude_code": "haiku", "opencode": ""}
CLAUDE_ALIASES = frozenset({"sonnet", "haiku", "opus", "default", "best"})


def resolve_watchdog_model(profile: str, configured: str | None, opts: dict[str, Any] | None = None) -> str:
    """Pick the watchdog model; foreign model names from another CLI fall back to the profile default."""
    default = DEFAULT_MODELS.get(profile, DEFAULT_MODELS["antigravity"])
    model = (configured or "").strip()
    low = model.lower()
    if profile == "claude_code":
        if not model or low.startswith("gemini-") or "/" in model:
            return default
        return model
    if profile == "antigravity":
        if not model or low in CLAUDE_ALIASES or "/" in model:
            return default
        return model
    if profile == "opencode":
        if "/" in model:
            return model
        local_url = str((opts or {}).get("local_llm_base_url") or "").strip()
        local_model = str((opts or {}).get("local_llm_model") or "").strip()
        if local_url and local_model:
            return f"local_llm/{local_model}"
        return default
    return model or default


def build_cli_command(profile: str, prompt: str, model: str, schema_str: str) -> list[str]:
    """One-shot, tool-less CLI call that returns a JSON envelope with structured_output."""
    if profile == "claude_code":
        return [
            _resolve_claude_bin(),
            "-p",
            prompt,
            "--model",
            model,
            "--output-format",
            "json",
            "--json-schema",
            schema_str,
            "--tools",
            "",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--strict-mcp-config",
            # no tools anyway; keep the interactive session's settings (hooks, ask rules) out of it
            "--setting-sources",
            "project,local",
        ]
    if profile == "opencode":
        full_prompt = (
            f"{prompt}\n\n"
            "Return ONLY a single raw JSON object matching this schema (no markdown fences, no commentary):\n"
            f"{schema_str}"
        )
        cmd = [
            _resolve_opencode_bin(),
            "run",
            "--format",
            "json",
            "--archived",
            "--standalone",
        ]
        if model:
            cmd += ["--model", model]
        cmd.append(full_prompt)
        return cmd
    return [
        _resolve_agy_bin(),
        "-p",
        prompt,
        "--model",
        model,
        "--output-format",
        "json",
        "--json-schema",
        schema_str,
        "--disable-slash-commands",
        "--print-timeout",
        "90s",
    ]


def extract_rule_entity_ids(rules_text: str) -> set[str]:
    """Extract explicit HA entity IDs referenced in WATCHDOG.md so they are always kept."""
    if not rules_text:
        return set()
    return set(ENTITY_REF_RE.findall(rules_text.lower()))


def _is_relevant_state(
    entry: dict[str, Any],
    pinned_entities: set[str] | None = None,
    snap_cfg: dict[str, Any] | None = None,
) -> bool:
    entity_id = str(entry.get("entity_id", ""))
    if "." not in entity_id:
        return False
    lower = entity_id.lower()
    cfg = snap_cfg or DEFAULT_WATCHDOG_CONFIG["snapshot"]

    exclude_entities = {str(e).lower() for e in (cfg.get("exclude_entities") or [])}
    if lower in exclude_entities:
        return False

    include_entities = {str(e).lower() for e in (cfg.get("include_entities") or [])}
    if lower in include_entities or (pinned_entities and lower in pinned_entities):
        return True

    exclude_substrings = tuple(str(s).lower() for s in (cfg.get("exclude_substrings") or []))
    if any(tok in lower for tok in exclude_substrings):
        return False

    exclude_suffixes = tuple(str(s).lower() for s in (cfg.get("exclude_suffixes") or []))
    if any(lower.endswith(suf) for suf in exclude_suffixes):
        return False

    domain = lower.split(".", 1)[0]
    watched_domains = {str(d).lower() for d in (cfg.get("domains") or [])}
    if domain in watched_domains:
        return True

    attrs = entry.get("attributes") or {}
    if domain == "switch":
        kw = tuple(str(s).lower() for s in (cfg.get("switch_keywords") or []))
        return any(tok in lower for tok in kw)

    if domain == "binary_sensor":
        dev_class = str(attrs.get("device_class") or "").lower()
        only_on_kw = tuple(str(s).lower() for s in (cfg.get("binary_sensor_only_when_on_keywords") or []))
        if any(tok in lower for tok in only_on_kw) or dev_class == "heat":
            return str(entry.get("state", "")).lower() == "on"
        dev_classes = {str(d).lower() for d in (cfg.get("binary_sensor_device_classes") or [])}
        if dev_class in dev_classes:
            return True
        kw = tuple(str(s).lower() for s in (cfg.get("binary_sensor_keywords") or []))
        return any(tok in lower for tok in kw)

    if domain == "sensor":
        dev_class = str(attrs.get("device_class") or "").lower()
        dev_classes = {str(d).lower() for d in (cfg.get("sensor_device_classes") or [])}
        if dev_class in dev_classes:
            return True
        kw = tuple(str(s).lower() for s in (cfg.get("sensor_keywords") or []))
        return any(tok in lower for tok in kw)

    return False


def _numeric_readings(states: list[dict[str, Any]]) -> dict[str, float]:
    readings: dict[str, float] = {}
    for entry in states:
        entity_id = str(entry.get("entity_id", ""))
        if not entity_id:
            continue
        val = _try_float(entry.get("state"))
        if val is not None:
            readings[entity_id] = val
            continue
        attrs = entry.get("attributes") or {}
        cur_temp = _try_float(attrs.get("current_temperature"))
        if cur_temp is not None:
            readings[entity_id] = cur_temp
    return readings


def _nearest_sample(history: list[tuple[float, dict[str, float]]], target_ts: float) -> dict[str, float] | None:
    if not history:
        return None
    best_ts, best_vals = min(history, key=lambda item: abs(item[0] - target_ts))
    if abs(best_ts - target_ts) > 25 * 60:
        return None
    return best_vals


def build_snapshot(
    states: list[dict[str, Any]],
    history: list[tuple[float, dict[str, float]]] | None = None,
    now: float | None = None,
    pinned_entities: set[str] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a compact JSON-serializable state snapshot with 10m and 30m deltas."""
    ts = time.time() if now is None else float(now)
    hist_list = list(history or [])
    sample_10m = _nearest_sample(hist_list, ts - 10 * 60)
    sample_30m = _nearest_sample(hist_list, ts - 30 * 60)
    sample_60m = _nearest_sample(hist_list, ts - 60 * 60)
    snap_cfg = (config or DEFAULT_WATCHDOG_CONFIG).get("snapshot") or DEFAULT_WATCHDOG_CONFIG["snapshot"]
    watched_domains = {str(d).lower() for d in (snap_cfg.get("domains") or [])}

    entities: list[dict[str, Any]] = []
    for entry in states:
        if not _is_relevant_state(entry, pinned_entities=pinned_entities, snap_cfg=snap_cfg):
            continue
        entity_id = str(entry.get("entity_id", ""))
        attrs = entry.get("attributes") or {}
        compact_attrs = {k: attrs[k] for k in RELEVANT_ATTR_KEYS if k in attrs and attrs[k] is not None}

        item: dict[str, Any] = {
            "entity_id": entity_id,
            "state": entry.get("state"),
        }
        if entry.get("last_changed"):
            item["last_changed"] = entry["last_changed"]
        if compact_attrs:
            item["attributes"] = compact_attrs

        cur_val = _try_float(entry.get("state"))
        if cur_val is None:
            cur_val = _try_float(attrs.get("current_temperature"))

        if cur_val is not None:
            if sample_10m and entity_id in sample_10m:
                item["delta_10m"] = round(cur_val - sample_10m[entity_id], 3)
            if sample_30m and entity_id in sample_30m:
                item["delta_30m"] = round(cur_val - sample_30m[entity_id], 3)
            if sample_60m and entity_id in sample_60m:
                item["delta_60m"] = round(cur_val - sample_60m[entity_id], 3)

        entities.append(item)

    entities.sort(key=lambda e: e["entity_id"])
    snap: dict[str, Any] = {
        "ts": _utc_iso(ts),
        "entity_count": len(entities),
        "entities": entities,
    }
    # Guard against Linux MAX_ARG_STRLEN when passing prompt to the AI CLI
    if len(json.dumps(snap, separators=(",", ":"))) > MAX_SNAPSHOT_BYTES:
        trimmed: list[dict[str, Any]] = []
        size = 64
        for item in sorted(
            entities,
            key=lambda e: (0 if e["entity_id"].split(".", 1)[0].lower() in watched_domains else 1, e["entity_id"]),
        ):
            item_len = len(json.dumps(item, separators=(",", ":"))) + 1
            if size + item_len > MAX_SNAPSHOT_BYTES:
                continue
            trimmed.append(item)
            size += item_len
        snap["entities"] = trimmed
        snap["entity_count"] = len(trimmed)
        snap["truncated"] = True
    return snap


def evaluate_pre_gate(
    snapshot: dict[str, Any],
    prev_states: dict[str, str],
    last_ai_check_ts: float | None,
    now: float | None = None,
    full_check_minutes: int = DEFAULT_FULL_CHECK_MINUTES,
    local_hour: int | None = None,
    config: dict[str, Any] | None = None,
    gate_state: dict[str, Any] | None = None,
    cooling_active: bool = False,
) -> tuple[bool, list[str]]:
    """Zero-token pre-gate to skip LLM invocation during quiet intervals.

    With gate_state (kept by the caller across cycles), conditions that persist (overshoot, open cover, valve on,
    safety sensor, CO2/humidity above a threshold) fire once when they start and re-arm when they end, so a
    lasting condition does not wake the AI every cycle (the periodic sweep still sees it).
    """
    gate_cfg = (config or DEFAULT_WATCHDOG_CONFIG).get("pre_gate") or DEFAULT_WATCHDOG_CONFIG["pre_gate"]
    if not gate_cfg.get("enabled", True):
        return True, ["pre_gate_disabled"]

    ts = time.time() if now is None else float(now)
    hour = datetime.fromtimestamp(ts).hour if local_hour is None else local_hour
    effective_full_min = (
        full_check_minutes
        if gate_cfg.get("full_check_minutes") is None
        else int(gate_cfg["full_check_minutes"])
    )

    ignore_entities = {str(e).lower() for e in (gate_cfg.get("ignore_entities") or [])}
    temp_drop_domains = {str(d).lower() for d in (gate_cfg.get("temp_drop_domains") or ["climate"])}
    temp_drop_10m = float(gate_cfg.get("temp_drop_10m", -0.4))
    temp_drop_30m = float(gate_cfg.get("temp_drop_30m", -0.8))
    against_10m, against_30m = abs(temp_drop_10m), abs(temp_drop_30m)
    with_10m = float(gate_cfg.get("temp_with_mode_10m", 0.6))
    with_30m = float(gate_cfg.get("temp_with_mode_30m", 1.2))
    sc_ignore = tuple(str(s).lower() for s in (gate_cfg.get("state_change_ignore_substrings") or []))
    co2_hyst = float(gate_cfg.get("co2_hysteresis", 150.0))
    hum_hyst = float(gate_cfg.get("humidity_hysteresis", 3.0))
    overshoot_c = float(gate_cfg.get("climate_overshoot_c", 1.0))
    look_gap = float(gate_cfg.get("look_gap_c", 0.5))
    look_fraction = float(gate_cfg.get("look_rate_fraction", 0.3))
    look_min_driven = float(gate_cfg.get("look_min_driven_minutes", 30))
    learn_alpha = float(gate_cfg.get("rate_learn_alpha", 0.2))
    rates: dict[str, float] = gate_state.setdefault("rates", {}) if gate_state is not None else {}
    state_change_domains = {str(d).lower() for d in (gate_cfg.get("state_change_domains") or ["cover", "lock", "switch"])}
    cover_excl = tuple(str(s).lower() for s in (gate_cfg.get("open_cover_exclude_substrings") or []))
    open_cover_cold_c = float(gate_cfg.get("open_cover_cold_c", 12.0))
    night_start = int(gate_cfg.get("open_cover_night_start_hour", 22))
    night_end = int(gate_cfg.get("open_cover_night_end_hour", 7))
    water_valve_min = float(gate_cfg.get("water_valve_on_minutes", 20))
    safety_kw = tuple(str(s).lower() for s in (gate_cfg.get("safety_on_keywords") or []))
    co2_thresholds = [float(t) for t in (gate_cfg.get("co2_thresholds") or [1500.0, 2000.0])]
    co2_spike_min = float(gate_cfg.get("co2_spike_min", 1200.0))
    co2_spike_10m = float(gate_cfg.get("co2_spike_10m", 250.0))
    co2_spike_30m = float(gate_cfg.get("co2_spike_30m", 400.0))
    hum_high_thresholds = [float(t) for t in (gate_cfg.get("humidity_high_thresholds") or [65.0, 75.0])]
    hum_low_threshold = float(gate_cfg.get("humidity_low_threshold", 30.0))
    hum_spike_10m = float(gate_cfg.get("humidity_spike_10m", 8.0))
    hum_spike_30m = float(gate_cfg.get("humidity_spike_30m", 12.0))
    hum_excl = tuple(str(s).lower() for s in (gate_cfg.get("humidity_exclude_substrings") or []))

    entities = snapshot.get("entities") or []
    entity_map = {str(e.get("entity_id", "")): e for e in entities}

    outdoor_vals: list[float] = []
    for eid, entry in entity_map.items():
        if "outdoor" in eid.lower() and eid.startswith("sensor."):
            val = _try_float(entry.get("state"))
            if val is not None:
                outdoor_vals.append(val)
    outdoor_cold = any(v <= open_cover_cold_c for v in outdoor_vals)
    is_night = hour >= night_start or hour < night_end

    reasons: list[str] = []
    latches: dict[str, Any] | None = None
    if gate_state is not None:
        latches = gate_state.setdefault("latches", {})

    def edge(key: str, active: bool, reason: str) -> None:
        """Level-triggered without gate_state; with it, fire on the rising edge only."""
        if latches is None:
            if active:
                reasons.append(reason)
            return
        if active and not latches.get(key):
            latches[key] = True
            reasons.append(reason)
        elif not active and latches.get(key):
            latches.pop(key, None)

    def room_valve(room_prefix: str) -> dict[str, Any] | None:
        for v_id, v_entry in entity_map.items():
            if v_id.startswith("switch.") and "heating_valve" in v_id and room_prefix in v_id:
                return v_entry
        return None

    def room_valve_on(room_prefix: str) -> bool:
        valve = room_valve(room_prefix)
        return valve is not None and str(valve.get("state", "")).lower() == "on"

    for entry in entities:
        eid = str(entry.get("entity_id", ""))
        lower = eid.lower()
        if lower in ignore_entities:
            continue
        domain = lower.split(".", 1)[0]
        state = str(entry.get("state", ""))
        state_lower = state.lower()
        attrs = entry.get("attributes") or {}

        d10 = entry.get("delta_10m")
        d30 = entry.get("delta_30m")

        room_mode = "idle"
        if domain == "climate":
            hvac_action = str(attrs.get("hvac_action", "")).lower()
            room_prefix = lower.removeprefix("climate.").removesuffix("_thermostat")
            driven = hvac_action in ("heating", "cooling") or room_valve_on(room_prefix)
            if hvac_action == "cooling" or (driven and cooling_active):
                room_mode = "cooling"
            elif driven:
                room_mode = "heating"

        if domain in temp_drop_domains:
            # Direction the room is being driven: rising while heating (or idle: sun, people), falling while cooling
            expected = -1.0 if room_mode == "cooling" else 1.0
            for window, delta, lim_against, lim_with in (
                ("10m", d10, against_10m, with_10m),
                ("30m", d30, against_30m, with_30m),
            ):
                if delta is None:
                    continue
                along = delta * expected
                if along <= -lim_against:
                    kind = "temp_drop" if delta < 0 else "temp_rise"
                    reasons.append(f"{kind}:{eid}({room_mode},10m={d10},30m={d30})")
                    break
                if along >= lim_with:
                    kind = "temp_rise_fast" if delta > 0 else "temp_drop_fast"
                    reasons.append(f"{kind}:{eid}({room_mode},10m={d10},30m={d30})")
                    break

        if domain == "climate":
            cur_t = _try_float(attrs.get("current_temperature"))
            tgt_t = _try_float(attrs.get("temperature"))
            if cur_t is not None and tgt_t is not None:
                over = room_mode == "heating" and (cur_t - tgt_t) >= overshoot_c
                under = room_mode == "cooling" and (tgt_t - cur_t) >= overshoot_c
                edge(f"overshoot:{eid}", over, f"overshoot:{eid}")
                edge(f"undershoot:{eid}", under, f"undershoot:{eid}")
                # Driven toward the target but slower than this room normally manages (window or door open, valve
                # stuck, weak floor cooling on a hot day): worth a look; the AI judges with the context
                slow = False
                if d30 is not None and room_mode in ("heating", "cooling"):
                    gap = (tgt_t - cur_t) if room_mode == "heating" else (cur_t - tgt_t)
                    progress = d30 if room_mode == "heating" else -d30
                    rate_key = f"{eid}:{room_mode}"
                    normal = rates.get(rate_key)
                    # Learn only from normal-looking periods, so an open-window episode does not lower "normal"
                    if gap >= look_gap and progress > 0 and (normal is None or progress > look_fraction * normal):
                        rates[rate_key] = round(
                            progress if normal is None else (1 - learn_alpha) * normal + learn_alpha * progress, 3
                        )
                    valve = room_valve(room_prefix)
                    since = _parse_iso_ts((valve or {}).get("last_changed")) if valve else None
                    driven_long = since is None or (ts - since) >= look_min_driven * 60
                    limit = look_fraction * normal if normal else 0.0
                    slow = driven_long and gap >= look_gap and progress <= limit
                    reason = (
                        f"{room_mode}_slow:{eid}(now={cur_t},target={tgt_t},30m={d30},"
                        f"normal_30m={normal if normal is not None else 'unknown'})"
                    )
                else:
                    reason = ""
                edge(f"slow:{eid}", slow, reason)

        if eid in prev_states:
            prev = prev_states[eid]
            if domain in state_change_domains and prev != state and not any(tok in lower for tok in sc_ignore):
                reasons.append(f"state_change:{eid}:{prev}->{state}")
            if prev.lower() != "unavailable" and state_lower == "unavailable":
                reasons.append(f"became_unavailable:{eid}")

        if domain == "cover" and not any(tok in lower for tok in cover_excl):
            edge(f"open_cover:{eid}", state_lower == "open" and (is_night or outdoor_cold), f"open_cover:{eid}")

        if domain == "switch" and "heating_valve" not in lower and ("water" in lower or "valve" in lower):
            changed_ts = _parse_iso_ts(entry.get("last_changed"))
            on_long = (
                state_lower == "on" and changed_ts is not None and (ts - changed_ts) >= water_valve_min * 60
            )
            edge(f"valve_on_long:{eid}", on_long, f"valve_on_long:{eid}")

        if domain == "binary_sensor" and any(tok in lower for tok in safety_kw):
            edge(f"safety_on:{eid}", state_lower == "on", f"safety_on:{eid}")

        if domain == "sensor" and ("carbon_dioxide" in lower or "co2" in lower):
            cur_v = _try_float(state)
            prev_v = _try_float(prev_states.get(eid))
            if cur_v is not None:
                for t in co2_thresholds:
                    if latches is None:
                        if prev_v is not None and prev_v < t <= cur_v:
                            reasons.append(f"co2_crossed:{eid}={cur_v:.0f}")
                        continue
                    key = f"co2:{eid}:{t:.0f}"
                    if cur_v >= t and not latches.get(key):
                        latches[key] = True
                        reasons.append(f"co2_crossed:{eid}={cur_v:.0f}")
                    elif cur_v < t - co2_hyst:
                        latches.pop(key, None)
                spiking = cur_v >= co2_spike_min and (
                    (d10 is not None and d10 >= co2_spike_10m) or (d30 is not None and d30 >= co2_spike_30m)
                )
                edge(f"co2_spike:{eid}", spiking, f"co2_spike:{eid}={cur_v:.0f}(10m={d10},30m={d30})")

        if domain == "sensor" and "humidity" in lower and not any(tok in lower for tok in hum_excl):
            cur_v = _try_float(state)
            prev_v = _try_float(prev_states.get(eid))
            if cur_v is not None:
                if latches is None:
                    if prev_v is not None and any(prev_v < t <= cur_v for t in hum_high_thresholds):
                        reasons.append(f"humidity_high:{eid}={cur_v:.1f}%")
                    if prev_v is not None and prev_v > hum_low_threshold >= cur_v:
                        reasons.append(f"humidity_low:{eid}={cur_v:.1f}%")
                else:
                    for t in hum_high_thresholds:
                        key = f"hum_high:{eid}:{t:.0f}"
                        if cur_v >= t and not latches.get(key):
                            latches[key] = True
                            reasons.append(f"humidity_high:{eid}={cur_v:.1f}%")
                        elif cur_v < t - hum_hyst:
                            latches.pop(key, None)
                    key = f"hum_low:{eid}"
                    if cur_v <= hum_low_threshold and not latches.get(key):
                        latches[key] = True
                        reasons.append(f"humidity_low:{eid}={cur_v:.1f}%")
                    elif cur_v > hum_low_threshold + hum_hyst:
                        latches.pop(key, None)
                spiking = (d10 is not None and d10 >= hum_spike_10m) or (d30 is not None and d30 >= hum_spike_30m)
                edge(f"hum_spike:{eid}", spiking, f"humidity_spike:{eid}={cur_v:.1f}%(10m={d10},30m={d30})")

    if effective_full_min > 0 and last_ai_check_ts is not None and (ts - last_ai_check_ts) >= effective_full_min * 60:
        reasons.append(f"periodic_sweep:{effective_full_min}m")

    return bool(reasons), reasons


ROOM_SENSOR_KINDS = (("temp", ("temperature",)), ("co2", ("carbon_dioxide", "co2")), ("hum", ("humidity",)))


def compact_for_prompt(
    snapshot: dict[str, Any],
    gate_state: dict[str, Any] | None = None,
    cooling_active: bool = False,
) -> dict[str, Any]:
    """One line per thermostat room (mode, target, trends, valve, CO2, humidity, learned normal rate) plus the
    remaining entities, so the AI can compare rooms (e.g. neighbours cooling together = door open) cheaply."""
    entities = list(snapshot.get("entities") or [])
    by_id = {str(e.get("entity_id")): e for e in entities}
    rooms: dict[str, dict[str, Any]] = {}
    for eid, e in by_id.items():
        if eid.startswith("climate."):
            rooms[eid.removeprefix("climate.").removesuffix("_thermostat")] = {"climate": eid}
    keys = sorted(rooms, key=len, reverse=True)
    used: set[str] = set()
    for eid in by_id:
        if eid.startswith("climate."):
            used.add(eid)
            continue
        key = next((k for k in keys if k in eid), None)
        if key is None:
            continue
        if eid.startswith("switch.") and "heating_valve" in eid:
            rooms[key].setdefault("valve", eid)
            used.add(eid)
        elif eid.startswith("sensor."):
            for kind, toks in ROOM_SENSOR_KINDS:
                if any(t in eid for t in toks) and kind not in rooms[key]:
                    rooms[key][kind] = eid
                    used.add(eid)
                    break
    rates = (gate_state or {}).get("rates") or {}
    out_rooms = []
    for key in sorted(rooms):
        r = rooms[key]
        c = by_id[r["climate"]]
        attrs = c.get("attributes") or {}
        valve = by_id.get(r.get("valve", ""), {})
        action = str(attrs.get("hvac_action") or "")
        driven = action in ("heating", "cooling") or str(valve.get("state", "")).lower() == "on"
        mode = "cooling" if action == "cooling" or (driven and cooling_active) else ("heating" if driven else "idle")
        row: dict[str, Any] = {
            "room": key,
            "mode": mode,
            "now": attrs.get("current_temperature"),
            "target": attrs.get("temperature"),
        }
        for w in ("10m", "30m", "60m"):
            if c.get(f"delta_{w}") is not None:
                row[f"d{w}"] = c[f"delta_{w}"]
        if valve:
            row["valve"] = valve.get("state")
            row["valve_since"] = valve.get("last_changed")
        normal = rates.get(f"{r['climate']}:{mode}")
        if normal is not None:
            row["normal_30m"] = normal
        for kind in ("co2", "hum"):
            sensor = by_id.get(r.get(kind, ""))
            if sensor:
                row[kind] = sensor.get("state")
                if sensor.get("delta_30m") is not None:
                    row[f"{kind}_d30m"] = sensor["delta_30m"]
        out_rooms.append(row)
    others = []
    for e in entities:
        if str(e.get("entity_id")) in used:
            continue
        item = dict(e)
        # For plain sensors only a value and its trend matter (last_changed is kept when unavailable)
        if str(item.get("entity_id", "")).startswith("sensor.") and item.get("state") not in ("unavailable", "unknown"):
            item.pop("last_changed", None)
            attrs = {k: v for k, v in (item.get("attributes") or {}).items() if k != "unit_of_measurement"}
            if attrs:
                item["attributes"] = attrs
            else:
                item.pop("attributes", None)
        others.append(item)
    return {
        "ts": snapshot.get("ts"),
        "cooling_season": cooling_active,
        "rooms": out_rooms,
        "entity_count": len(others),
        "entities": others,
    }


def build_prompt(
    snapshot: dict[str, Any],
    rules_text: str,
    pre_gate_reasons: list[str] | None = None,
    previous_note: str | None = None,
) -> str:
    rules_block = rules_text.strip() or (
        "Flag clear anomalies only (e.g. rapid temperature drop indicating an open window, "
        "unexpected water/leak sensor, heating valve active against an open window or wide temperature overshoot, "
        "or stuck/unavailable critical device). Ignore normal daily schedules and minor noise."
    )
    trigger_section = ""
    if pre_gate_reasons:
        bullets = "\n".join(f"- {r}" for r in pre_gate_reasons[:20])
        trigger_section = f"\n## Pre-Gate Triggers\n{bullets}\n"
    note_section = f"\n## Your Note From The Previous Check\n{previous_note}\n" if previous_note else ""
    return (
        "You are a stateless Home Assistant anomaly watchdog.\n"
        "Analyze ONLY the JSON snapshot below against the Watchdog Rules.\n"
        "Do NOT invoke any tools, run shell commands, or read/write files.\n"
        "Judge in context instead of by fixed numbers: outdoor temperature, how strongly heating or cooling can act "
        "(floor heating/cooling is slow), each room's learned normal_30m rate, how long a situation has lasted, and "
        "what neighbouring rooms do (rooms changing together suggest an open interior door; one room alone suggests "
        "its window). Pre-gate triggers only say what is worth a look, not that something is wrong.\n"
        "If everything looks normal or uncertain, return anomaly=false with severity='none'.\n"
        "When reporting an anomaly, set a short stable lowercase dedup_key (e.g. 'open_window:office').\n"
        "If a situation should be followed (e.g. a room drifting that may be an open window), set recheck_minutes "
        "(5-180) and a short watch_note with what to verify next time; otherwise recheck_minutes=0 and watch_note=''.\n\n"
        f"## Watchdog Rules\n{rules_block}\n"
        f"{trigger_section}{note_section}\n"
        f"## Current Snapshot (JSON)\n{json.dumps(snapshot, separators=(',', ':'))}\n"
    )


def _extract_json_object(text: str) -> dict[str, Any] | None:
    stripped = text.strip()
    if not stripped:
        return None
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", stripped, re.DOTALL | re.IGNORECASE)
    candidates = [stripped]
    if fenced:
        candidates.insert(0, fenced.group(1))
    first_brace = stripped.find("{")
    last_brace = stripped.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        candidates.append(stripped[first_brace : last_brace + 1])
    for cand in candidates:
        try:
            obj = json.loads(cand)
            if isinstance(obj, dict) and "anomaly" in obj:
                return obj
        except json.JSONDecodeError:
            continue
    return None


def parse_agy_output(raw_stdout: str) -> tuple[dict[str, Any] | None, str | None]:
    """Parse JSON envelope from `agy -p`, `claude -p`, or NDJSON from `opencode run --format json`."""
    raw = raw_stdout.strip()
    if not raw:
        return None, None
    lines = [l for l in raw.splitlines() if l.strip().startswith("{")]
    if len(lines) > 1:
        text_parts: list[str] = []
        session_id: str | None = None
        for line in lines:
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(ev, dict):
                continue
            if not session_id and ev.get("sessionID"):
                session_id = str(ev["sessionID"])
            if ev.get("type") == "text" and isinstance(ev.get("part"), dict):
                txt = ev["part"].get("text")
                if isinstance(txt, str) and txt:
                    text_parts.append(txt)
        if text_parts:
            parsed = _extract_json_object("\n".join(text_parts))
            return parsed, session_id
    try:
        envelope = json.loads(raw)
    except json.JSONDecodeError:
        return _extract_json_object(raw), None

    if not isinstance(envelope, dict):
        return None, None

    conv_id = envelope.get("conversation_id")
    structured = envelope.get("structured_output")
    if isinstance(structured, dict):
        return structured, conv_id

    response_text = envelope.get("response") or envelope.get("result")
    if isinstance(response_text, str) and response_text.strip():
        parsed = _extract_json_object(response_text)
        if parsed is not None:
            return parsed, conv_id

    if "anomaly" in envelope:
        return envelope, conv_id

    return None, conv_id


def cleanup_conversation(conversation_id: str | None) -> None:
    if not conversation_id:
        return
    try:
        subprocess.run(
            [_resolve_agy_bin(), "conversations", "clean", "--yes", conversation_id],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
            check=False,
        )
    except Exception:
        pass


def should_escalate(
    result: dict[str, Any] | None,
    last_seen: dict[str, float],
    now: float | None = None,
    cooldown_seconds: int = DEFAULT_COOLDOWN_SECONDS,
    last_severity: dict[str, str] | None = None,
    cooldown_info_seconds: int | None = None,
) -> bool:
    """Return True if result represents a non-duplicate anomaly and record dedup timestamp.

    With last_severity, a repeat of the same dedup_key inside the cooldown still escalates when its severity
    rose (warning -> critical); info findings use the longer cooldown_info_seconds.
    """
    if not isinstance(result, dict) or not result.get("anomaly"):
        return False
    severity = str(result.get("severity", "none")).lower()
    if severity == "none":
        return False

    ts = time.time() if now is None else float(now)
    dedup_key = str(result.get("dedup_key") or "").strip().lower()
    if not dedup_key:
        entities = ",".join(sorted(str(e) for e in (result.get("entities") or [])))
        dedup_key = f"{severity}:{entities or result.get('title', 'anomaly')}"

    window = cooldown_seconds
    if severity == "info" and cooldown_info_seconds is not None:
        window = cooldown_info_seconds
    prev_ts = last_seen.get(dedup_key)
    if prev_ts is not None and (ts - prev_ts) < window:
        prev_sev = (last_severity or {}).get(dedup_key, "critical")
        if last_severity is None or SEVERITY_RANK.get(severity, 0) <= SEVERITY_RANK.get(prev_sev, 0):
            return False

    last_seen[dedup_key] = ts
    if last_severity is not None:
        last_severity[dedup_key] = severity
    cutoff = ts - 86400
    for k in [k for k, v in last_seen.items() if v < cutoff]:
        del last_seen[k]
        if last_severity is not None:
            last_severity.pop(k, None)
    return True


def append_anomaly_event(
    result: dict[str, Any],
    queue_path: Path = EVENT_QUEUE_PATH,
    now: float | None = None,
) -> None:
    queue_path.parent.mkdir(parents=True, exist_ok=True)
    if queue_path.exists() and queue_path.stat().st_size > MAX_QUEUE_BYTES:
        rotated = queue_path.with_name(f"{queue_path.name}.1")
        if rotated.exists():
            rotated.unlink()
        queue_path.rename(rotated)

    payload = {
        "ts": _utc_iso(now),
        "type": "watchdog_anomaly",
        "immediate": True,
        "data": result,
    }
    with queue_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, separators=(",", ":")) + "\n")


def run_once(
    model: str,
    history: deque[tuple[float, dict[str, float]]],
    last_seen: dict[str, float],
    dry_run: bool = False,
    prev_states: dict[str, str] | None = None,
    last_ai_check_ts: float | None = None,
    full_check_minutes: int = DEFAULT_FULL_CHECK_MINUTES,
    force_ai: bool = False,
    config: dict[str, Any] | None = None,
    profile: str = "antigravity",
    gate_state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    now = time.time()
    cfg = config if config is not None else load_watchdog_config()

    rules_text = ""
    if WATCHDOG_RULES_PATH.exists():
        rules_text = WATCHDOG_RULES_PATH.read_text(encoding="utf-8")[:12000]
    pinned = extract_rule_entity_ids(rules_text)

    states = fetch_states()
    snapshot = build_snapshot(states, list(history), now=now, pinned_entities=pinned, config=cfg)
    snap_ids = {str(e["entity_id"]) for e in snapshot["entities"]}
    history.append((now, {k: v for k, v in _numeric_readings(states).items() if k in snap_ids}))
    latches_before = copy.deepcopy((gate_state or {}).get("latches", {}))

    tracked_prev = prev_states if prev_states is not None else {}
    cooling_ids = {str(e) for e in ((cfg.get("pre_gate") or {}).get("cooling_mode_entities") or [])}
    cooling_active = any(
        str(st.get("entity_id")) in cooling_ids and str(st.get("state", "")).lower() == "on" for st in states
    )
    should_call_ai, reasons = evaluate_pre_gate(
        snapshot,
        tracked_prev,
        last_ai_check_ts=last_ai_check_ts,
        now=now,
        full_check_minutes=full_check_minutes,
        config=cfg,
        gate_state=gate_state,
        cooling_active=cooling_active,
    )
    if prev_states is not None:
        prev_states.clear()
        for entry in snapshot["entities"]:
            prev_states[str(entry["entity_id"])] = str(entry.get("state", ""))

    recheck = (gate_state or {}).get("recheck") or {}
    if recheck and float(recheck.get("at", 0)) <= now:
        should_call_ai = True
        reasons = reasons + [f"ai_recheck:{recheck.get('note') or 'requested'}"]
    compact = compact_for_prompt(snapshot, gate_state, cooling_active)
    snap_bytes = len(json.dumps(compact, separators=(",", ":")))
    if not force_ai and not should_call_ai:
        return {
            "ai_called": False,
            "skipped_by_pre_gate": True,
            "pre_gate_reasons": [],
            "escalated": False,
            "dry_run": dry_run,
            "entity_count": snapshot["entity_count"],
            "snapshot_bytes": snap_bytes,
            "result": None,
        }

    previous_note = None
    if recheck.get("note") and now - float(recheck.get("set", 0)) < 6 * 3600:
        set_at = datetime.fromtimestamp(float(recheck.get("set", now))).strftime("%H:%M")
        previous_note = f"({set_at}) {recheck['note']}"
    prompt = build_prompt(compact, rules_text, pre_gate_reasons=reasons, previous_note=previous_note)
    schema_str = json.dumps(WATCHDOG_JSON_SCHEMA, separators=(",", ":"))
    # Claude Code would load CLAUDE.md (= AGENTS.md) from the workspace into every check; keep it out.
    # OpenCode also runs in a fresh empty temp dir with a tool-disabled OPENCODE_CONFIG.
    if profile == "claude_code":
        cwd = str(WATCHDOG_CWD)
        WATCHDOG_CWD.mkdir(parents=True, exist_ok=True)
        proc = subprocess.run(
            build_cli_command(profile, prompt, model, schema_str),
            capture_output=True,
            text=True,
            cwd=cwd,
            timeout=110,
            check=False,
        )
    elif profile == "opencode":
        with tempfile.TemporaryDirectory(prefix="watchdog-opencode-") as oc_cwd:
            notools_path = Path(oc_cwd) / "opencode.json"
            opencode_config.write_notools_config(notools_path)
            oc_env = dict(os.environ, OPENCODE_CONFIG=str(notools_path))
            proc = subprocess.run(
                build_cli_command(profile, prompt, model, schema_str),
                capture_output=True,
                text=True,
                cwd=oc_cwd,
                env=oc_env,
                stdin=subprocess.DEVNULL,
                timeout=110,
                check=False,
            )
    else:
        cwd = str(WORKSPACE_DIR) if WORKSPACE_DIR.exists() else None
        proc = subprocess.run(
            build_cli_command(profile, prompt, model, schema_str),
            capture_output=True,
            text=True,
            cwd=cwd,
            timeout=110,
            check=False,
        )

    result, conv_id = parse_agy_output(proc.stdout)
    try:
        envelope = json.loads(proc.stdout.strip() or "{}")
    except ValueError:
        envelope = {}
    envelope = envelope if isinstance(envelope, dict) else {}
    cost_usd = envelope.get("total_cost_usd")
    if profile == "opencode" and cost_usd is None:
        oc_cost = 0.0
        has_oc_cost = False
        for line in (proc.stdout or "").splitlines():
            if not line.strip().startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("type") == "step_finish" and isinstance(ev.get("part"), dict):
                c = ev["part"].get("cost")
                if isinstance(c, (int, float)):
                    oc_cost += float(c)
                    has_oc_cost = True
        if has_oc_cost:
            cost_usd = round(oc_cost, 6)
    if profile in ("claude_code", "opencode"):
        conv_id = None  # --no-session-persistence / --archived: nothing to clean up
    else:
        cleanup_conversation(conv_id)

    if proc.returncode != 0 or result is None:
        # The AI never saw these triggers: re-arm the one-shot ones so the next cycle tries again
        if gate_state is not None:
            gate_state["latches"] = latches_before
        cli = {"claude_code": "claude", "opencode": "opencode"}.get(profile, "agy")
        raise RuntimeError(
            f"{cli} watchdog failed (rc={proc.returncode}): {(proc.stderr or proc.stdout)[:400]}"
        )

    if gate_state is not None:
        minutes = int(result.get("recheck_minutes") or 0)
        if minutes > 0:
            gate_state["recheck"] = {
                "at": now + min(180, max(5, minutes)) * 60,
                "set": now,
                "note": str(result.get("watch_note") or "")[:500],
            }
        else:
            gate_state.pop("recheck", None)

    cooldown = int(cfg.get("cooldown_seconds", DEFAULT_COOLDOWN_SECONDS))
    cooldown_info = int(cfg.get("cooldown_info_seconds", 3 * cooldown))
    sev_state = gate_state.setdefault("last_severity", {}) if gate_state is not None else None
    escalate = should_escalate(
        result,
        last_seen,
        now=now,
        cooldown_seconds=cooldown,
        last_severity=sev_state,
        cooldown_info_seconds=cooldown_info,
    )
    if escalate and not dry_run:
        append_anomaly_event(result, now=now)

    return {
        "ai_called": True,
        "skipped_by_pre_gate": False,
        "pre_gate_reasons": reasons,
        "escalated": escalate,
        "dry_run": dry_run,
        "conversation_cleaned": conv_id,
        "cost_usd": cost_usd,
        "duration_s": round(float(envelope.get("duration_ms") or 0) / 1000, 1) or None,
        "entity_count": snapshot["entity_count"],
        "snapshot_bytes": snap_bytes,
        "result": result,
    }


def record_check(outcome: dict[str, Any], model: str) -> None:
    """One Activity entry per check: quiet ones briefly, AI ones with the verdict and its reasoning."""
    if not outcome.get("ai_called"):
        activity.record(
            "watchdog",
            "quiet",
            "Quiet: nothing worth an AI look",
            entities=outcome.get("entity_count"),
        )
        return
    res = outcome.get("result") or {}
    if res.get("anomaly"):
        headline = f"{str(res.get('severity', '')).upper()}: {res.get('title') or res.get('dedup_key')}"
        if not outcome.get("escalated"):
            headline += " (repeat within cooldown, not passed on)"
    else:
        headline = f"OK: {res.get('title') or 'no anomaly'}"
    activity.record(
        "watchdog",
        "anomaly" if res.get("anomaly") else "check",
        headline,
        model=model,
        triggers=outcome.get("pre_gate_reasons") or [],
        verdict={k: res.get(k) for k in ("anomaly", "severity", "dedup_key", "title", "entities")},
        reasoning=res.get("summary"),
        suggested_action=res.get("suggested_action"),
        recheck_minutes=res.get("recheck_minutes"),
        watch_note=res.get("watch_note"),
        escalated=outcome.get("escalated"),
        cost_usd=outcome.get("cost_usd"),
        duration_s=outcome.get("duration_s"),
        prompt_bytes=outcome.get("snapshot_bytes"),
    )


def save_watchdog_state(
    path: Path,
    history: deque[tuple[float, dict[str, float]]],
    last_seen: dict[str, float],
    prev_states: dict[str, str],
    gate_state: dict[str, Any],
    last_ai_check_ts: float,
) -> None:
    """Persist what the pre-gate needs (10/30 min history, latches, dedup) so a restart does not blind it."""
    data = {
        "saved": time.time(),
        "history": [[ts, vals] for ts, vals in history],
        "last_seen": last_seen,
        "prev_states": prev_states,
        "gate_state": gate_state,
        "last_ai_check_ts": last_ai_check_ts,
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
        tmp.replace(path)
    except Exception as exc:
        print(f"watchdog: could not save state ({exc})", file=sys.stderr, flush=True)


def load_watchdog_state(path: Path, now: float | None = None) -> dict[str, Any]:
    """Load persisted state; history older than MAX_STATE_AGE_SECONDS is dropped (deltas would be wrong)."""
    now = time.time() if now is None else now
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    hist = [
        (float(ts), {str(k): float(v) for k, v in (vals or {}).items()})
        for ts, vals in (data.get("history") or [])
        if now - float(ts) <= MAX_STATE_AGE_SECONDS
    ]
    data["history"] = hist[-MAX_RING_ENTRIES:]
    if now - float(data.get("saved", 0)) > MAX_STATE_AGE_SECONDS:
        data["prev_states"] = {}  # too old to judge state changes against
    return data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ChaiRunner stateless anomaly watchdog")
    parser.add_argument("--once", action="store_true", help="Run a single check and exit")
    parser.add_argument("--dry-run", action="store_true", help="Do not enqueue anomaly events")
    parser.add_argument("--respect-pre-gate", action="store_true", help="Skip AI in --once mode when pre-gate is quiet")
    parser.add_argument("--model", help="Override watchdog model from options.json")
    args = parser.parse_args(argv)

    opts = load_options()
    interval_min = int(opts.get("watchdog_interval_minutes") or 0)
    if "watchdog_full_check_minutes" in opts and opts["watchdog_full_check_minutes"] is not None:
        full_check_minutes = int(opts["watchdog_full_check_minutes"])
    else:
        full_check_minutes = DEFAULT_FULL_CHECK_MINUTES
    profile = str(opts.get("agent_profile") or "antigravity").strip()
    model = args.model or resolve_watchdog_model(profile, opts.get("watchdog_model"), opts)

    history: deque[tuple[float, dict[str, float]]] = deque(maxlen=MAX_RING_ENTRIES)
    last_seen: dict[str, float] = {}
    prev_states: dict[str, str] = {}
    gate_state: dict[str, Any] = {}

    if args.once:
        outcome = run_once(
            model=model,
            history=history,
            last_seen=last_seen,
            dry_run=args.dry_run,
            prev_states=prev_states,
            last_ai_check_ts=time.time(),
            full_check_minutes=full_check_minutes,
            force_ai=not args.respect_pre_gate,
            profile=profile,
        )
        print(json.dumps(outcome, indent=2))
        return 0

    if interval_min <= 0:
        print("watchdog: watchdog_interval_minutes <= 0; exiting.", file=sys.stderr)
        return 0

    last_ai_check_ts = time.time()
    saved = load_watchdog_state(WATCHDOG_STATE_PATH)
    if saved:
        history.extend(saved.get("history") or [])
        last_seen.update(saved.get("last_seen") or {})
        prev_states.update(saved.get("prev_states") or {})
        gate_state.update(saved.get("gate_state") or {})
        last_ai_check_ts = float(saved.get("last_ai_check_ts") or last_ai_check_ts)
    print(
        f"watchdog: started (profile={profile}, interval={interval_min}m, full_check={full_check_minutes}m, "
        f"model={model}, restored_samples={len(history)})",
        flush=True,
    )
    # Initial delay so HA bridge and main agent session finish booting first
    time.sleep(30)

    while True:
        try:
            outcome = run_once(
                model=model,
                history=history,
                last_seen=last_seen,
                dry_run=args.dry_run,
                prev_states=prev_states,
                last_ai_check_ts=last_ai_check_ts,
                full_check_minutes=full_check_minutes,
                force_ai=False,
                profile=profile,
                gate_state=gate_state,
            )
            record_check(outcome, model)
            if outcome["ai_called"]:
                last_ai_check_ts = time.time()
                res = outcome["result"]
                print(
                    f"watchdog: AI checked {outcome['entity_count']} entities ({outcome['snapshot_bytes']}B) "
                    f"reasons={outcome['pre_gate_reasons']} anomaly={res.get('anomaly')} "
                    f"severity={res.get('severity')} escalated={outcome['escalated']}"
                    f"{' recheck=' + str(res.get('recheck_minutes')) + 'm' if res.get('recheck_minutes') else ''}",
                    flush=True,
                )
            else:
                print(
                    f"watchdog: pre-gate quiet (entities={outcome['entity_count']}, bytes={outcome['snapshot_bytes']}) "
                    "-> skipped AI (0 tokens)",
                    flush=True,
                )
        except Exception as exc:
            print(f"watchdog error: {exc}", file=sys.stderr, flush=True)
            activity.record("watchdog", "error", f"Check failed: {str(exc)[:200]}", error=str(exc))
        if not args.dry_run:
            save_watchdog_state(WATCHDOG_STATE_PATH, history, last_seen, prev_states, gate_state, last_ai_check_ts)
        time.sleep(max(1, interval_min) * 60)


if __name__ == "__main__":
    raise SystemExit(main())
