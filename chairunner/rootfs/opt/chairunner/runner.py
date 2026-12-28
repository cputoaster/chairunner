#!/opt/chairunner/venv/bin/python3
"""ChaiRunner job runner: one fresh, short AI session per scheduled job or per batch of events.

A single long-lived agent session re-reads its whole (ever-growing) conversation on every wake-up, which is what
burns through CLI quotas. The runner instead starts a new one-shot session (`claude -p` / `agy -p`) for each
job or event batch; durable knowledge lives in the workspace files (AGENTS.md, HOME.md, memory/, decision_log.jsonl).

Configuration: /data/workspace/jobs.json (live-reloaded on every loop, deep-merged on DEFAULT_CONFIG):
  jobs[]:   {"name", "cron" (5 fields, local time), "prompt", "model": "plan"|"light"|<model name>,
             "precheck": {"rules": [...]} (optional: run the AI only when the plan inputs changed),
             "baseline": true (optional: after a successful run, the current plan inputs become the baseline)}
  events:   batching / debouncing of the event queue written by ha_bridge.py and watchdog.py
  precheck: entities and tolerances for the zero-token plan-input check
"""

from __future__ import annotations

import argparse
import copy
import re
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import activity
import chatlog
import notify
import guestchat
import watchdog

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None  # type: ignore[assignment]

BRIDGE_URL = os.environ.get("CHAIRUNNER_BRIDGE_URL", "http://127.0.0.1:8765").rstrip("/")
OPTIONS_FILE = Path(os.environ.get("CHAIRUNNER_OPTIONS_PATH", "/data/options.json"))
WORKSPACE_DIR = Path(os.environ.get("CHAIRUNNER_WORKSPACE", "/data/workspace"))
JOBS_PATH = Path(os.environ.get("CHAIRUNNER_JOBS", str(WORKSPACE_DIR / "jobs.json")))
EVENT_QUEUE_PATH = Path(os.environ.get("CHAIRUNNER_EVENT_QUEUE", "/data/events/queue.jsonl"))
STATE_DIR = Path(os.environ.get("CHAIRUNNER_RUNNER_DIR", "/data/runner"))
# Day-ahead tariff feeds are downloaded once per day and kept here: <day>/<source name>.json
TARIFF_DIR = Path(os.environ.get("CHAIRUNNER_TARIFF_DIR", str(STATE_DIR / "tariffs")))

FOLLOWUPS_NAME = "followups.jsonl"
MAX_FOLLOWUP_MINUTES = 24 * 60

SEVERITY_RANK = {"none": 0, "info": 1, "warning": 2, "critical": 3}
LOOP_SECONDS = 15
MAX_RUN_FILES = 300
MAX_EVENTS_JSON = 60000
RETRY_DELAY_SECONDS = 15 * 60
MAX_ATTEMPTS = 3

DEFAULT_CONFIG: dict[str, Any] = {
    # IANA name (e.g. "Europe/Berlin"); null = the container's local time (Home Assistant passes its TZ)
    "timezone": None,
    "job_timeout_minutes": 15,
    "jobs": [],
    "events": {
        # Seconds an event waits before it wakes the AI; everything pending then rides along in the same run.
        "batch_seconds": {
            "chairunner_chat_request": 0,
            "chairunner_trigger": 0,
            "critical": 30,
            "warning": 600,
            "info": 3600,
            "state_changed": 300,
        },
        # Kinds held back during quiet hours until they end (critical never waits)
        "quiet_hours": {"start": "22:30", "end": "06:30", "hold": ["info"]},
        # A watchdog finding whose dedup_key the AI already handled in this window is dropped,
        # unless its severity is higher than last time
        "repeat_suppress_minutes": 180,
        "model": "plan",
    },
    "precheck": {
        "weather_entity": None,
        "outdoor_temp_entity": None,
        "gust_entity": None,
        "rain_rate_entity": None,
        "solar_forecast_entities": [],
        "solar_covered_entity": None,
        "plan_entity": None,
        "max_plan_age_hours": 25,
        # Day-ahead tariff feeds: {"name", "url" with {start}/{end} (ISO local midnight, URL-encoded) and/or
        # {date}, "list_key": dotted path to the list of price entries}. A day counts as published once every
        # source returns at least tariff_min_entries entries for it (88 = 15-min slots, allowing for DST).
        # Optional "valid_from" / "valid_until" (YYYY-MM-DD, inclusive) limit a source to the days it applies
        # to, so a tariff that is replaced at a fixed date can be set up in advance. A complete day is
        # downloaded once and kept in TARIFF_DIR; "reject_flat": true treats a day whose entries all carry the
        # same values (a placeholder) as not published yet, so it is fetched again later.
        "tariff_sources": [],
        "tariff_min_entries": 88,
        "horizon_hours": 30,
        "temp_c": 1.0,
        "obs_temp_c": 1.0,
        "sunshine_min": 20,
        "sunshine_sum_min": 60,
        "solar_kwh": 1.0,
        "solar_rel": 0.2,
        "gust_kmh": 30.0,
        "gust_delta_kmh": 10.0,
        "wet_mm": 0.2,
        "wet_prob": 50.0,
    },
}

ALL_RULES = ("temp", "sun", "wind", "rain", "observed", "solar", "plan_age", "tariffs")
# Not in ALL_RULES (opt-in per job): "tariffs_missing" = tomorrow's tariffs are still not published


# ---------------------------------------------------------------- helpers


def log(msg: str) -> None:
    print(f"runner: {msg}", flush=True)


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _deep_merge(merged[k], v)
        else:
            merged[k] = copy.deepcopy(v)
    return merged


def load_config(path: Path | None = None) -> dict[str, Any]:
    path = path or JOBS_PATH
    if not path.exists():
        return copy.deepcopy(DEFAULT_CONFIG)
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("must be a JSON object")
        return _deep_merge(DEFAULT_CONFIG, parsed)
    except Exception as exc:
        log(f"failed reading {path} ({exc}); using defaults (no jobs)")
        return copy.deepcopy(DEFAULT_CONFIG)


def load_options(path: Path | None = None) -> dict[str, Any]:
    path = path or OPTIONS_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def get_tz(name: str | None):
    if name and ZoneInfo is not None:
        try:
            return ZoneInfo(name)
        except Exception:
            log(f"unknown timezone {name!r}; using the container's local time")
    return datetime.now().astimezone().tzinfo


def _try_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_dt(raw: Any) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _hour_key(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H")


def _parse_hhmm(raw: str) -> tuple[int, int]:
    h, m = str(raw).split(":", 1)
    return int(h), int(m)


def write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)


# ---------------------------------------------------------------- cron


def _cron_field(spec: str, value: int, lo: int, hi: int) -> bool:
    for part in spec.split(","):
        step = 1
        if "/" in part:
            part, step_s = part.split("/", 1)
            step = int(step_s)
        if part == "*":
            a, b = lo, hi
        elif "-" in part:
            a_s, b_s = part.split("-", 1)
            a, b = int(a_s), int(b_s)
        else:
            a = int(part)
            b = hi if step > 1 else a
        if a <= value <= b and (value - a) % step == 0:
            return True
    return False


def cron_match(expr: str, dt: datetime) -> bool:
    """Standard 5-field cron (minute hour day-of-month month day-of-week; Sunday = 0 or 7)."""
    fields = expr.split()
    if len(fields) != 5:
        raise ValueError(f"cron needs 5 fields: {expr!r}")
    minute, hour, dom, month, dow = fields
    if not (
        _cron_field(minute, dt.minute, 0, 59)
        and _cron_field(hour, dt.hour, 0, 23)
        and _cron_field(month, dt.month, 1, 12)
    ):
        return False
    weekday = (dt.weekday() + 1) % 7
    dom_ok = _cron_field(dom, dt.day, 1, 31)
    dow_ok = _cron_field(dow, weekday, 0, 7) or (weekday == 0 and _cron_field(dow, 7, 0, 7))
    if dom != "*" and dow != "*":
        return dom_ok or dow_ok
    return dom_ok and dow_ok


# ---------------------------------------------------------------- Home Assistant via the bridge


def bridge_get(path: str, timeout: float = 30.0) -> Any:
    req = urllib.request.Request(f"{BRIDGE_URL}{path}", method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_states() -> dict[str, dict[str, Any]]:
    data = bridge_get("/ha/states")
    return {str(s.get("entity_id")): s for s in data if isinstance(s, dict)}


def fetch_hourly_forecast(entity_id: str) -> list[dict[str, Any]]:
    data = bridge_get(f"/ha/forecast/{urllib.parse.quote(entity_id)}?type=hourly")
    resp = data.get("service_response", data) if isinstance(data, dict) else {}
    return list(((resp.get(entity_id) or {}).get("forecast")) or [])


def source_valid_on(source: dict[str, Any], day: date) -> bool:
    """Whether a tariff source applies to a day (optional inclusive valid_from / valid_until dates)."""
    for key, ok in (("valid_from", lambda d: day >= d), ("valid_until", lambda d: day <= d)):
        raw = source.get(key)
        if raw:
            try:
                if not ok(date.fromisoformat(str(raw))):
                    return False
            except ValueError:
                log(f"tariff source {source.get('name', '?')}: invalid {key} {raw!r}, ignored")
    return True


def tariff_cache_path(source: dict[str, Any], day: date) -> Path:
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", str(source.get("name") or "tariff"))
    return TARIFF_DIR / day.isoformat() / f"{name}.json"


def _numeric_values(item: Any) -> tuple:
    """All numbers in one price entry, in a stable order (timestamps are strings and drop out)."""
    out: list[float] = []

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            for k in sorted(x):
                walk(x[k])
        elif isinstance(x, list):
            for v in x:
                walk(v)
        elif isinstance(x, (int, float)) and not isinstance(x, bool):
            out.append(float(x))

    walk(item)
    return tuple(out)


def is_flat(entries: list[Any]) -> bool:
    """True when every entry carries the same values (e.g. a placeholder day instead of real day-ahead prices)."""
    return len(entries) >= 2 and len({_numeric_values(e) for e in entries}) == 1


def _write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def fetch_tariff_entries(source: dict[str, Any], day: date, tz) -> int:
    """Number of price entries a day-ahead tariff feed has for one local day (downloaded once, then cached).

    A day is cached once it is complete (at least `_min_entries` entries) and, with `reject_flat`, not flat.
    A flat day counts as 0 (not published) and is kept next to the cache as `<name>.flat.json` for reference.
    """
    min_entries = int(source.get("_min_entries", 88))
    path = tariff_cache_path(source, day)
    try:
        cached = json.loads(path.read_text(encoding="utf-8"))
        if cached.get("complete"):
            return len(cached.get("entries") or [])
    except (OSError, ValueError, AttributeError):
        pass
    start = datetime(day.year, day.month, day.day, tzinfo=tz)
    end = start + timedelta(days=1)
    url = str(source["url"]).format(
        start=urllib.parse.quote(start.isoformat()),
        end=urllib.parse.quote(end.isoformat()),
        date=day.isoformat(),
    )
    req = urllib.request.Request(url, headers={"User-Agent": "ChaiRunner"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        data: Any = json.loads(resp.read().decode("utf-8"))
    meta = {k: v for k, v in data.items() if isinstance(v, (str, int, float))} if isinstance(data, dict) else {}
    for key in [k for k in str(source.get("list_key") or "").split(".") if k]:
        data = data.get(key) if isinstance(data, dict) else None
    entries = data if isinstance(data, list) else []
    if len(entries) < min_entries:
        return len(entries)
    record = {
        "source": source.get("name"),
        "day": day.isoformat(),
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "meta": meta,
        "entries": entries,
    }
    if source.get("reject_flat") and is_flat(entries):
        log(f"tariff source {source.get('name', '?')} {day}: all {len(entries)} entries identical, treated as not published")
        _write_json_atomic(path.with_name(path.stem + ".flat.json"), {**record, "complete": False, "flat": True})
        return 0
    _write_json_atomic(path, {**record, "complete": True})
    return len(entries)


def tariff_cache_note(pc: dict[str, Any], now_ts: float, tz) -> str | None:
    """Prompt line pointing the AI at the tariff days already downloaded, so it does not fetch them again."""
    sources = [s for s in (pc.get("tariff_sources") or []) if isinstance(s, dict) and s.get("url")]
    today = datetime.fromtimestamp(now_ts, tz).date()
    files = []
    for day in (today, today + timedelta(days=1)):
        for source in sources:
            path = tariff_cache_path(source, day)
            if source_valid_on(source, day) and path.exists():
                files.append(f"- {day.isoformat()} {source.get('name')}: {path}")
    if not files:
        return None
    return (
        "Tariff days already downloaded and checked (complete, placeholders rejected); read these JSON files "
        "(`entries` = the feed's price list) instead of downloading them again. Days not listed are not "
        "published yet:\n" + "\n".join(files)
    )


# ---------------------------------------------------------------- plan-input pre-check


def collect_facts(
    pc: dict[str, Any],
    now: datetime,
    tz,
    states_fn: Callable[[], dict[str, dict[str, Any]]] = fetch_states,
    forecast_fn: Callable[[str], list[dict[str, Any]]] = fetch_hourly_forecast,
    tariff_fn: Callable[[dict[str, Any], date, Any], int] = fetch_tariff_entries,
) -> dict[str, Any]:
    """Snapshot of everything a plan depends on: hourly forecast, observations, solar, plan age, tariff days."""
    local_now = now.astimezone(tz)
    facts: dict[str, Any] = {"ts": now.astimezone(timezone.utc).isoformat(timespec="seconds"), "forecast": {}}
    horizon = now + timedelta(hours=float(pc.get("horizon_hours", 30)))
    if pc.get("weather_entity"):
        for item in forecast_fn(str(pc["weather_entity"])):
            dt = _parse_dt(item.get("datetime"))
            if dt is None or dt < now - timedelta(hours=1) or dt > horizon:
                continue
            facts["forecast"][_hour_key(dt)] = {
                "t": _try_float(item.get("temperature")),
                "p": _try_float(item.get("precipitation")),
                "pp": _try_float(item.get("precipitation_probability")),
                "g": _try_float(item.get("wind_gust_speed")),
                "w": _try_float(item.get("wind_speed")),
                "s": _try_float(item.get("sunshine")),
                "c": item.get("condition"),
            }

    states = states_fn()

    def num(entity: str | None) -> float | None:
        return _try_float((states.get(entity) or {}).get("state")) if entity else None

    now_key = _hour_key(now)
    obs: dict[str, Any] = {
        "temp": num(pc.get("outdoor_temp_entity")),
        "gust": num(pc.get("gust_entity")),
        "rain_rate": num(pc.get("rain_rate_entity")),
    }
    fc_now = facts["forecast"].get(now_key) or {}
    if obs["temp"] is not None and fc_now.get("t") is not None:
        obs["dev"] = round(obs["temp"] - fc_now["t"], 2)
    facts["obs"] = obs

    facts["solar"] = {
        e: {"date": local_now.date().isoformat(), "v": num(e)} for e in (pc.get("solar_forecast_entities") or [])
    }
    weather = pc.get("weather_entity")
    if weather:
        attrs = (states.get(weather) or {}).get("attributes") or {}
        facts["weather_source"] = f"{weather} ({attrs.get('attribution') or 'no attribution'})"
    covered = pc.get("solar_covered_entity")
    facts["solar_covered"] = (states.get(covered) or {}).get("state") if covered else None
    plan_entity = pc.get("plan_entity")
    facts["plan_created"] = (states.get(plan_entity) or {}).get("state") if plan_entity else None

    tariffs: dict[str, int] = {}
    sources = [s for s in (pc.get("tariff_sources") or []) if isinstance(s, dict) and s.get("url")]
    if sources:
        for day in (local_now.date(), local_now.date() + timedelta(days=1)):
            counts = []
            for source in [s for s in sources if source_valid_on(s, day)]:
                try:
                    counts.append(tariff_fn({**source, "_min_entries": int(pc.get("tariff_min_entries", 88))}, day, tz))
                except Exception as exc:
                    log(f"tariff source {source.get('name', '?')} {day}: {exc}")
                    counts.append(0)
            tariffs[day.isoformat()] = min(counts) if counts else 0
    facts["tariffs"] = tariffs
    return facts


def _wet(hour: dict[str, Any], pc: dict[str, Any]) -> bool:
    return (hour.get("p") or 0.0) >= float(pc.get("wet_mm", 0.2)) or (hour.get("pp") or 0.0) >= float(
        pc.get("wet_prob", 50.0)
    )


def diff_facts(
    base: dict[str, Any] | None,
    cur: dict[str, Any],
    pc: dict[str, Any],
    now: datetime,
    rules: list[str] | tuple[str, ...] = ALL_RULES,
) -> list[str]:
    """Reasons to wake the AI: what changed in the plan inputs since the baseline of the last AI run."""
    reasons: list[str] = []
    rules = set(rules)
    if "plan_age" in rules and pc.get("plan_entity"):
        created = _parse_dt(cur.get("plan_created"))
        max_age = float(pc.get("max_plan_age_hours", 25))
        if created is None:
            reasons.append("plan_missing")
        elif (now - created).total_seconds() > max_age * 3600:
            reasons.append(f"plan_old:{created.isoformat()}")
    if "tariffs_missing" in rules and cur.get("tariffs"):
        tomorrow = max(cur["tariffs"])
        if int(cur["tariffs"][tomorrow]) < int(pc.get("tariff_min_entries", 88)):
            reasons.append(f"tariffs_missing:{tomorrow}")
    if rules <= {"plan_age", "tariffs_missing"}:
        return reasons
    if base is None:
        return reasons + ["no_baseline"]

    bf, cf = base.get("forecast") or {}, cur.get("forecast") or {}
    now_key = _hour_key(now)
    common = sorted(h for h in cf if h in bf and h >= now_key)

    if "temp" in rules:
        worst = None
        for h in common:
            bt, ct = bf[h].get("t"), cf[h].get("t")
            if bt is not None and ct is not None and (worst is None or abs(ct - bt) > abs(worst[1] - worst[0])):
                worst = (bt, ct, h)
        if worst and abs(worst[1] - worst[0]) >= float(pc.get("temp_c", 1.0)):
            reasons.append(f"forecast_temp:{worst[2]}Z {worst[0]:.1f}->{worst[1]:.1f}C")

    if "sun" in rules:
        deltas = []
        for h in common:
            bs, cs = bf[h].get("s"), cf[h].get("s")
            if bs is None or cs is None or (bs == 0 and cs == 0):
                continue
            deltas.append((cs - bs, h))
        if deltas:
            peak = max(deltas, key=lambda d: abs(d[0]))
            total = sum(d[0] for d in deltas)
            if abs(peak[0]) >= float(pc.get("sunshine_min", 20)) or abs(total) >= float(
                pc.get("sunshine_sum_min", 60)
            ):
                reasons.append(f"forecast_sun:{total:+.0f}min total, {peak[0]:+.0f}min at {peak[1]}Z")

    if "wind" in rules:
        gust_lim = float(pc.get("gust_kmh", 30.0))
        gust_delta = float(pc.get("gust_delta_kmh", 10.0))
        for h in common:
            bg, cg = bf[h].get("g"), cf[h].get("g")
            if bg is None or cg is None:
                continue
            if (bg >= gust_lim) != (cg >= gust_lim) or (
                max(bg, cg) >= gust_lim * 2 / 3 and abs(cg - bg) >= gust_delta
            ):
                reasons.append(f"forecast_gusts:{h}Z {bg:.0f}->{cg:.0f}km/h")
                break

    if "rain" in rules:
        for h in common:
            if _wet(bf[h], pc) != _wet(cf[h], pc):
                kind = "rain_now_expected" if _wet(cf[h], pc) else "rain_no_longer_expected"
                reasons.append(f"{kind}:{h}Z ({cf[h].get('p')}mm, {cf[h].get('pp')}%)")
                break

    if "observed" in rules:
        obs, bobs = cur.get("obs") or {}, base.get("obs") or {}
        bnow = bf.get(now_key) or {}
        if obs.get("temp") is not None and bnow.get("t") is not None:
            dev_now = obs["temp"] - bnow["t"]
            dev_base = bobs.get("dev") or 0.0
            if abs(dev_now - dev_base) >= float(pc.get("obs_temp_c", 1.0)):
                reasons.append(f"observed_temp:{obs['temp']:.1f}C vs forecast {bnow['t']:.1f}C")
        gust_lim = float(pc.get("gust_kmh", 30.0))
        if obs.get("gust") is not None and obs["gust"] >= gust_lim and (bnow.get("g") or 0.0) < gust_lim:
            reasons.append(f"observed_gust:{obs['gust']:.0f}km/h")
        if (obs.get("rain_rate") or 0.0) > 0 and bnow and not _wet(bnow, pc):
            reasons.append(f"observed_rain:{obs['rain_rate']}mm/h")

    if "solar" in rules:
        bsol, csol = base.get("solar") or {}, cur.get("solar") or {}
        for ent, cv in csol.items():
            bv = bsol.get(ent) or {}
            if bv.get("date") != cv.get("date") or bv.get("v") is None or cv.get("v") is None:
                continue
            lim = max(float(pc.get("solar_kwh", 1.0)), float(pc.get("solar_rel", 0.2)) * abs(bv["v"]))
            if abs(cv["v"] - bv["v"]) >= lim:
                reasons.append(f"solar_forecast:{ent} {bv['v']}->{cv['v']}kWh")
        if base.get("solar_covered") is not None and cur.get("solar_covered") != base.get("solar_covered"):
            reasons.append(f"solar_covered:{base.get('solar_covered')}->{cur.get('solar_covered')}")

    if "tariffs" in rules:
        min_entries = int(pc.get("tariff_min_entries", 88))
        btar = base.get("tariffs") or {}
        for day, count in sorted((cur.get("tariffs") or {}).items()):
            if count >= min_entries and int(btar.get(day, 0)) < min_entries:
                reasons.append(f"tariffs_published:{day}")
    return reasons


# ---------------------------------------------------------------- events


def event_kind(event: dict[str, Any]) -> str:
    etype = event.get("type")
    if etype == "watchdog_anomaly":
        sev = str((event.get("data") or {}).get("severity", "warning")).lower()
        return sev if sev in ("critical", "warning", "info") else "warning"
    if etype in ("chairunner_trigger", "chairunner_chat_request"):
        return etype
    return "state_changed"


def _in_quiet(local: datetime, quiet: dict[str, Any]) -> datetime | None:
    """End of the current quiet period (local time) if `local` is inside it, else None."""
    try:
        sh, sm = _parse_hhmm(quiet.get("start", "22:30"))
        eh, em = _parse_hhmm(quiet.get("end", "06:30"))
    except Exception:
        return None
    start = local.replace(hour=sh, minute=sm, second=0, microsecond=0)
    end = local.replace(hour=eh, minute=em, second=0, microsecond=0)
    if start <= end:
        return end if start <= local < end else None
    if local >= start:
        return end + timedelta(days=1)
    if local < end:
        return end
    return None


def intake_events(
    events: list[dict[str, Any]],
    state: dict[str, Any],
    ev_cfg: dict[str, Any],
    now_ts: float,
    tz,
) -> None:
    """Debounce new queue events into state['pending'] with a due time; drop repeats the AI already handled."""
    pending: list[dict[str, Any]] = state.setdefault("pending", [])
    handled: dict[str, Any] = state.setdefault("handled_alerts", {})
    batch = ev_cfg.get("batch_seconds") or {}
    quiet = ev_cfg.get("quiet_hours") or {}
    hold = set(quiet.get("hold") or [])
    repeat_window = float(ev_cfg.get("repeat_suppress_minutes", 180)) * 60
    for event in events:
        kind = event_kind(event)
        data = event.get("data") or {}
        if event.get("type") == "watchdog_anomaly":
            key = str(data.get("dedup_key") or data.get("title") or "").strip().lower()
            rank = SEVERITY_RANK.get(kind, 2)
            prev = handled.get(key)
            if key and prev and now_ts - float(prev.get("ts", 0)) < repeat_window and rank <= SEVERITY_RANK.get(
                prev.get("sev", "critical"), 3
            ):
                ago = int((now_ts - prev["ts"]) / 60)
                log(f"suppressed repeat alert {key} ({kind}); handled {ago} min ago")
                activity.record(
                    "runner",
                    "suppressed",
                    f"Dropped repeat alert {key} ({kind}): the AI handled it {ago} min ago and it is not worse",
                    event=data,
                )
                continue
            dup = next(
                (
                    p
                    for p in pending
                    if p["event"].get("type") == "watchdog_anomaly"
                    and str((p["event"].get("data") or {}).get("dedup_key") or "").strip().lower() == key
                ),
                None,
            )
            if key and dup is not None:
                if rank > SEVERITY_RANK.get(dup["kind"], 0):
                    dup.update(event=event, kind=kind, due=min(dup["due"], now_ts + float(batch.get(kind, 30))))
                continue
        due = now_ts + float(batch.get(kind, batch.get("state_changed", 300)))
        if kind in hold and kind != "critical":
            quiet_end = _in_quiet(datetime.fromtimestamp(now_ts, tz), quiet)
            if quiet_end is not None:
                due = max(due, quiet_end.timestamp())
        pending.append({"event": event, "kind": kind, "due": due, "received": now_ts, "attempts": 0})


def read_new_events(queue_path: Path, cursor_path: Path) -> list[dict[str, Any]]:
    if not queue_path.exists():
        return []
    size = queue_path.stat().st_size
    try:
        offset = int(cursor_path.read_text(encoding="utf-8").strip() or "0")
    except Exception:
        offset = size  # first start: only events from now on
    if offset > size:
        offset = 0  # rotated
    events: list[dict[str, Any]] = []
    with queue_path.open("rb") as fh:
        fh.seek(offset)
        for raw in fh:
            if not raw.endswith(b"\n"):
                break
            offset += len(raw)
            try:
                item = json.loads(raw.decode("utf-8"))
            except Exception:
                continue
            if isinstance(item, dict):
                events.append(item)
    cursor_path.parent.mkdir(parents=True, exist_ok=True)
    cursor_path.write_text(str(offset), encoding="utf-8")
    return events


# ---------------------------------------------------------------- running the AI CLI


CLAUDE_ALIASES = frozenset({"sonnet", "haiku", "opus", "default", "best"})


def _model_fits_profile(model: str, profile: str) -> str:
    """Drop model names belonging to another CLI so switching agent_profile works without retyping models."""
    m = (model or "").strip()
    if not m:
        return ""
    low = m.lower()
    if profile == "claude_code":
        if low.startswith("gemini-") or "/" in m:
            return ""
        return m
    if profile == "antigravity":
        if low in CLAUDE_ALIASES or "/" in m:
            return ""
        return m
    if profile == "opencode":
        return m if "/" in m else ""
    return m


def resolve_model(choice: str | None, profile: str, opts: dict[str, Any]) -> str | None:
    """'plan' -> options.model, 'light' -> options.light_model; anything else is taken as a model name."""
    plan = _model_fits_profile(str(opts.get("model") or ""), profile)
    light = _model_fits_profile(str(opts.get("light_model") or ""), profile)
    wd = _model_fits_profile(str(opts.get("watchdog_model") or ""), profile)
    if profile == "claude_code":
        defaults: dict[str, str | None] = {"plan": plan or "sonnet", "light": light or "haiku"}
    elif profile == "opencode":
        local_url = str(opts.get("local_llm_base_url") or "").strip()
        local_model = str(opts.get("local_llm_model") or "").strip()
        local_default = f"local_llm/{local_model}" if (local_url and local_model) else None
        plan_eff = plan or local_default
        defaults = {"plan": plan_eff, "light": light or wd or plan_eff}
    else:
        defaults = {
            "plan": plan or "gemini-pro-orchestrator-neon",
            "light": light or wd or "gemini-helium-low",
        }
    choice = (choice or "plan").strip()
    if choice in defaults:
        return defaults[choice]
    fitted = _model_fits_profile(choice, profile)
    return fitted or defaults["plan"]


# One-shot runs cannot answer "ask" prompts, so they must not inherit the interactive session's user settings
# (switching that session to auto mode, for example, rewrites them with "ask" rules, which a one-shot run
# treats as "deny"). They load only the workspace's project settings plus ChaiRunner's own fixed allowlist;
# what may actually change in Home Assistant is still decided by the bridge (restricted write mode, allowed domains
# and entities).
ONESHOT_SETTINGS_FILE = os.environ.get("CHAIRUNNER_ONESHOT_SETTINGS", "/opt/chairunner/oneshot-settings.json")
ONESHOT_SETTINGS_ARGS = ["--setting-sources", "project,local", "--settings", ONESHOT_SETTINGS_FILE]


def build_agent_command(profile: str, prompt: str, model: str | None, timeout_s: int) -> list[str] | None:
    if profile == "claude_code":
        # stream-json: the run's full course (text, tool calls, tool output) for the Activity panel
        cmd = [shutil.which("claude") or "/data/.local/bin/claude", "-p", prompt, "--output-format", "stream-json"]
        cmd += ["--verbose"]
        # --no-session-persistence: runs stay out of the interactive session's history and /resume list
        # (each run's prompt and result are kept in /data/runner/runs instead)
        cmd += ["--strict-mcp-config", "--no-session-persistence"]
        cmd += ONESHOT_SETTINGS_ARGS
    elif profile == "antigravity":
        cmd = [shutil.which("agy") or "/data/.local/bin/agy", "-p", prompt, "--output-format", "json"]
        cmd += ["--print-timeout", f"{timeout_s}s"]
    elif profile == "opencode":
        cmd = [
            shutil.which("opencode") or "/data/.opencode/bin/opencode",
            "run",
            "--format",
            "json",
            "--archived",
            "--auto",
            "--standalone",
        ]
        if model:
            cmd += ["--model", model]
        cmd.append(prompt)
        return cmd
    else:
        return None
    if model:
        cmd += ["--model", model]
    return cmd


def parse_envelope(stdout: str) -> dict[str, Any]:
    try:
        data = json.loads(stdout.strip() or "{}")
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return {}


MAX_STEP_CHARS = 6000


OPENCODE_EVENT_TYPES = frozenset({"step_start", "step_finish", "text", "tool_use", "reasoning", "error"})


def parse_stream(stdout: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse Claude stream-json, OpenCode --format json NDJSON, or plain single JSON (agy)."""
    lines = [l for l in stdout.splitlines() if l.strip().startswith("{")]
    if len(lines) <= 1:
        return parse_envelope(stdout), []
    parsed_msgs: list[dict[str, Any]] = []
    for raw in lines:
        try:
            msg = json.loads(raw)
            if isinstance(msg, dict):
                parsed_msgs.append(msg)
        except ValueError:
            continue
    if not parsed_msgs:
        return {}, []

    # OpenCode --format json NDJSON stream (events carry top-level `part` / `sessionID`)
    if any(m.get("type") in OPENCODE_EVENT_TYPES and ("part" in m or "sessionID" in m or m.get("type") == "error") for m in parsed_msgs):
        steps: list[dict[str, Any]] = []
        text_parts: list[str] = []
        num_turns = 0
        total_cost = 0.0
        has_cost = False
        is_error = False
        session_id = ""
        error_text = ""
        for msg in parsed_msgs:
            if not session_id and msg.get("sessionID"):
                session_id = str(msg["sessionID"])
            mtype = msg.get("type")
            part = msg.get("part") if isinstance(msg.get("part"), dict) else {}
            if mtype == "text":
                t = str(part.get("text") or "")
                if t:
                    text_parts.append(t)
                    steps.append({"type": "text", "text": t[:MAX_STEP_CHARS]})
            elif mtype == "reasoning":
                t = str(part.get("text") or "")
                if t:
                    steps.append({"type": "thinking", "text": t[:MAX_STEP_CHARS]})
            elif mtype == "tool_use":
                state = part.get("state") if isinstance(part.get("state"), dict) else {}
                call_id = str(part.get("id") or part.get("callID") or part.get("partID") or "")
                tool_name = str(part.get("tool") or "tool")
                tool_input = state.get("input") if isinstance(state.get("input"), dict) else {}
                steps.append({"type": "tool_use", "id": call_id, "name": tool_name, "input": tool_input})
                output = state.get("output")
                status = str(state.get("status") or "")
                if output is not None or status in ("completed", "error"):
                    err_val = state.get("error") if status == "error" else ""
                    text_out = str(output if output is not None else err_val or "")
                    steps.append({
                        "type": "tool_result",
                        "id": call_id,
                        "is_error": status == "error",
                        "text": text_out[:MAX_STEP_CHARS],
                    })
            elif mtype == "step_finish":
                num_turns += 1
                c = part.get("cost")
                if isinstance(c, (int, float)):
                    total_cost += float(c)
                    has_cost = True
            elif mtype == "error":
                is_error = True
                err_obj = msg.get("error")
                if isinstance(err_obj, dict):
                    error_text = str((err_obj.get("data") or {}).get("message") or err_obj.get("message") or err_obj.get("name") or "")
                else:
                    error_text = str(err_obj or "")
        result_text = "\n".join(text_parts).strip() or error_text
        envelope: dict[str, Any] = {
            "result": result_text,
            "is_error": is_error,
            "num_turns": num_turns,
        }
        if has_cost:
            envelope["total_cost_usd"] = round(total_cost, 6)
        if session_id:
            envelope["session_id"] = session_id
        return envelope, steps

    envelope = {}
    steps = []
    for msg in parsed_msgs:
        mtype = msg.get("type")
        if mtype == "result":
            envelope = msg
            continue
        if mtype not in ("assistant", "user"):
            continue
        for block in (msg.get("message") or {}).get("content") or []:
            if not isinstance(block, dict):
                continue
            btype = block.get("type")
            if btype == "text" and block.get("text"):
                steps.append({"type": "text", "text": block["text"][:MAX_STEP_CHARS]})
            elif btype == "thinking" and block.get("thinking"):
                steps.append({"type": "thinking", "text": block["thinking"][:MAX_STEP_CHARS]})
            elif btype == "tool_use":
                steps.append({"type": "tool_use", "id": block.get("id"), "name": block.get("name"), "input": block.get("input")})
            elif btype == "tool_result":
                content = block.get("content")
                if isinstance(content, list):
                    content = "\n".join(str(c.get("text", "")) for c in content if isinstance(c, dict))
                steps.append({
                    "type": "tool_result",
                    "id": block.get("tool_use_id"),
                    "is_error": bool(block.get("is_error")),
                    "text": str(content or "")[:MAX_STEP_CHARS],
                })
    return envelope, steps


ACTION_MARKERS = ("ha-api call-service", "ha-api fire-event", "ha-api notify", "ha-api release", "ha-followup", "fortknox-notify")


def extract_actions(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Commands that changed something in Home Assistant (services, events, notifications, follow-ups)."""
    results = {s.get("id"): s for s in steps if s.get("type") == "tool_result"}
    actions = []
    for step in steps:
        if step.get("type") != "tool_use":
            continue
        command = str((step.get("input") or {}).get("command") or "")
        if any(marker in command for marker in ACTION_MARKERS) and "fortknox-notify --list" not in command:
            res = results.get(step.get("id")) or {}
            actions.append({
                "command": command[:1000],
                "result": str(res.get("text") or "")[:500],
                "error": res.get("is_error") or any(m in str(res.get("text") or "") for m in ("blocked_by_restricted_write", "blocked_by_shadow_mode")),
            })
    return actions


def _first_sentence(text: str, limit: int = 220) -> str:
    text = " ".join(str(text or "").split())
    for stop in (". ", "! ", "? "):
        if stop in text[:limit]:
            return text[: text.index(stop, 0, limit) + 1]
    return text[:limit]


def _local_str(now_ts: float, tz) -> str:
    return datetime.fromtimestamp(now_ts, tz).strftime("%a %Y-%m-%d %H:%M %Z")


ONE_SHOT_RULES = (
    "This is a one-shot run in a fresh session; you remember nothing from earlier runs except what is in the "
    "workspace files. Durable knowledge lives in /data/workspace (HOME.md, schedules.md, memory/, decision_log.jsonl).\n"
    "Do NOT start ha-wait-event and do NOT create /schedule jobs, timers or background loops: the ChaiRunner "
    "runner schedules the jobs and delivers events, and it ends this session when you finish. If something must "
    "be checked or undone later (e.g. close a window you opened), run `ha-followup --in 15m \"<what to check or "
    "do, with all context needed>\"`; a new session gets that text at that time.\n"
    "Keep it efficient: read only the history/statistics you need. When done, append one JSON line to "
    "/data/workspace/decision_log.jsonl and end with a 1-3 sentence summary of what you did."
)


def open_notifications_text(now_ts: float, limit: int = 10) -> str:
    """What is still open on the phones, so runs close or update it instead of sending the same thing again."""
    try:
        items = [n for n in notify.list_open(now_ts) if n["age_hours"] < OPEN_NOTIFICATION_HOURS][-limit:]
    except Exception as exc:  # a broken log must not stop a run
        log(f"open notifications not readable: {exc}")
        return ""
    if not items:
        return ""
    lines = [
        f"- id {n['id']}" + (f", topic {n['topic']}" if n["topic"] else "") + f", {n['age_hours']} h ago: "
        + str(n["title"])[:120]
        + (f" (closes itself when {' and '.join(n['resolve_when'])})" if n["resolve_when"] else " (no automatic check)")
        for n in items
    ]
    return (
        "## Open notifications on the phones\n" + "\n".join(lines) + "\nIf you see while doing your task that one "
        "without an automatic check is settled, close it: `fortknox-notify --resolve <id> --note \"<short reason>\"`. "
        "For news about the same problem reuse its topic, so the new notification replaces the old one."
    )


def build_job_prompt(
    job: dict[str, Any], reasons: list[str], now_ts: float, tz, weather_source: str | None = None
) -> str:
    parts = [
        f"ChaiRunner scheduled job '{job.get('name')}' at {_local_str(now_ts, tz)}.",
        ONE_SHOT_RULES,
    ]
    if reasons:
        parts.append("Pre-check: these plan inputs changed since the last AI run:\n" + "\n".join(f"- {r}" for r in reasons))
    if weather_source:
        parts.append(f"Forecast used by the pre-check: {weather_source}.")
    still_open = open_notifications_text(now_ts)
    if still_open:
        parts.append(still_open)
    parts.append("## Job\n" + str(job.get("prompt") or "").strip())
    return "\n\n".join(parts)


def build_events_prompt(pending: list[dict[str, Any]], state: dict[str, Any], now_ts: float, tz) -> str:
    handled = state.get("handled_alerts") or {}
    recent = [
        f"- {k}: {v.get('sev')} at {_local_str(float(v.get('ts', 0)), tz)}"
        for k, v in sorted(handled.items(), key=lambda kv: -float(kv[1].get("ts", 0)))
        if now_ts - float(v.get("ts", 0)) < 86400
    ][:20]
    events = [p["event"] for p in sorted(pending, key=lambda p: p["received"])]
    events_json = json.dumps(events, ensure_ascii=False, separators=(",", ":"))
    if len(events_json) > MAX_EVENTS_JSON:
        events_json = events_json[:MAX_EVENTS_JSON] + " ...(truncated)"
    parts = [
        f"ChaiRunner event batch at {_local_str(now_ts, tz)}: {len(events)} Home Assistant event(s).",
        ONE_SHOT_RULES,
        "## Task\nHandle these events as AGENTS.md describes for ha-wait-event results: check the relevant states "
        "and history with ha-api, verify every watchdog_anomaly against current data before alerting (filter false "
        "positives), act or record recommendations in the decision log, and notify only when something is actionable.",
    ]
    if recent:
        parts.append(
            "Alerts already handled in the last 24 h (do not notify again for the same thing unless it got worse "
            "or needs a new action):\n" + "\n".join(recent)
        )
    still_open = open_notifications_text(now_ts)
    if still_open:
        parts.append(still_open)
    parts.append("## Events (JSON)\n" + events_json)
    return "\n\n".join(parts)


MAX_SCRIPT_OUTPUT = 4000
OPEN_NOTIFICATION_HOURS = 72


def run_script_job(
    job: dict[str, Any],
    timeout_s: int,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> tuple[bool, str]:
    """Run a job's `command` (list = argv, string = sh -c) in the workspace, without any AI (0 tokens).

    Its last output line becomes the Activity headline. `"record": "failures"` keeps successful runs out of the
    Activity log (useful for hourly data collection); failures are always recorded.
    """
    name = str(job.get("name"))
    command = job.get("command")
    argv = ["sh", "-c", command] if isinstance(command, str) else [str(a) for a in command or []]
    started = time.time()
    try:
        proc = runner(
            argv,
            cwd=str(WORKSPACE_DIR) if WORKSPACE_DIR.exists() else None,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            stdin=subprocess.DEVNULL,
        )
        ok, code = proc.returncode == 0, proc.returncode
        output = ((proc.stdout or "") + (("\n" + proc.stderr) if proc.stderr else "")).strip()
    except subprocess.TimeoutExpired:
        ok, code, output = False, None, f"timed out after {timeout_s} s"
    except OSError as exc:
        ok, code, output = False, None, f"could not start: {exc}"
    duration = round(time.time() - started, 1)
    lines = [l.strip() for l in output.splitlines() if l.strip()]
    last = lines[-1][:200] if lines else ("done" if ok else "failed")
    log(f"script {name}: {'ok' if ok else 'FAILED'} in {duration}s (exit {code}): {last}")
    if not ok or str(job.get("record") or "all") != "failures":
        activity.record(
            "runner",
            "script",
            f"Script {name}: {last}" if ok else f"Script {name} failed: {last}",
            ok=ok,
            exit_code=code,
            duration_s=duration,
            command=" ".join(argv) if not isinstance(command, str) else command,
            output=output[-MAX_SCRIPT_OUTPUT:],
        )
    return ok, output


def run_agent(
    profile: str,
    prompt: str,
    model: str | None,
    timeout_s: int,
    label: str,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    context: dict[str, Any] | None = None,
) -> tuple[bool, dict[str, Any]]:
    cmd = build_agent_command(profile, prompt, model, timeout_s)
    if cmd is None:
        log(f"{label}: agent_profile {profile!r} has no one-shot mode; skipped")
        return False, {}
    started = time.time()
    try:
        proc = runner(
            cmd,
            capture_output=True,
            text=True,
            cwd=str(WORKSPACE_DIR) if WORKSPACE_DIR.exists() else None,
            stdin=subprocess.DEVNULL,
            timeout=timeout_s + 60,
            check=False,
        )
        rc, stdout, stderr = proc.returncode, proc.stdout or "", proc.stderr or ""
    except subprocess.TimeoutExpired:
        rc, stdout, stderr = -1, "", f"timed out after {timeout_s + 60}s"
    env, steps = parse_stream(stdout)
    ok = rc == 0 and bool(env) and not env.get("is_error")
    duration = time.time() - started
    summary = str(env.get("result") or env.get("response") or stderr or stdout)[:300].replace("\n", " ")
    cost = env.get("total_cost_usd")
    log(
        f"{label}: {'ok' if ok else 'FAILED rc=' + str(rc)} in {duration:.0f}s"
        f"{' turns=' + str(env.get('num_turns')) if env.get('num_turns') is not None else ''}"
        f"{' cost=$' + format(cost, '.3f') if isinstance(cost, (int, float)) else ''} model={model or 'default'}: {summary}"
    )
    record = {
        "label": label,
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "ok": ok,
        "rc": rc,
        "duration_s": round(duration, 1),
        "model": model,
        "prompt": prompt,
        "envelope": env or {"stdout": stdout[-4000:], "stderr": stderr[-4000:]},
        "transcript": steps,
    }
    run_file = save_run(record)
    ctx = context or {}
    result_text = str(env.get("result") or env.get("response") or "")
    if ok:
        headline = f"{label}: {_first_sentence(result_text) or 'done'}"
    else:
        headline = f"{label}: FAILED ({_first_sentence(result_text or stderr or stdout, 160) or 'rc=' + str(rc)})"
    activity.record(
        "runner",
        ctx.get("kind", "run"),
        headline,
        ok=ok,
        model=model,
        triggers=ctx.get("reasons") or [],
        events=ctx.get("events"),
        result=result_text,
        actions=extract_actions(steps),
        steps=len(steps),
        turns=env.get("num_turns"),
        cost_usd=cost,
        duration_s=round(duration, 1),
        run_file=run_file,
    )
    return ok, env


def save_run(record: dict[str, Any]) -> str | None:
    runs = STATE_DIR / "runs"
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in record["label"])
    name = f"{time.strftime('%Y%m%d-%H%M%S')}_{safe}.json"
    try:
        runs.mkdir(parents=True, exist_ok=True)
        (runs / name).write_text(json.dumps(record, ensure_ascii=False, indent=1), encoding="utf-8")
        files = sorted(runs.glob("*.json"))
        for old in files[:-MAX_RUN_FILES]:
            old.unlink()
        return name
    except Exception as exc:
        log(f"could not save run record: {exc}")
        return None


# ---------------------------------------------------------------- follow-ups (ha-followup)


def parse_delay(raw: str) -> float:
    """'15m', '2h', '90s', '30' (minutes) -> seconds."""
    raw = str(raw).strip().lower()
    units = {"s": 1, "m": 60, "h": 3600}
    if raw and raw[-1] in units:
        return float(raw[:-1]) * units[raw[-1]]
    return float(raw) * 60


def add_followup(delay: str, prompt: str, model: str = "light", now_ts: float | None = None) -> dict[str, Any]:
    """Ask the runner to start a new one-shot session later (one-shot runs cannot keep timers)."""
    seconds = parse_delay(delay)
    if not 0 < seconds <= MAX_FOLLOWUP_MINUTES * 60:
        raise ValueError(f"delay must be between 1 s and {MAX_FOLLOWUP_MINUTES // 60} h")
    if not prompt.strip():
        raise ValueError("prompt is empty")
    now_ts = time.time() if now_ts is None else now_ts
    item = {
        "id": uuid.uuid4().hex,
        "at": now_ts + seconds,
        "prompt": prompt.strip()[:4000],
        "model": model or "light",
    }
    path = STATE_DIR / FOLLOWUPS_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(item, ensure_ascii=False) + "\n")
    return item


def due_followups(state: dict[str, Any], now_ts: float) -> list[dict[str, Any]]:
    path = STATE_DIR / FOLLOWUPS_NAME
    if not path.exists():
        return []
    done: dict[str, float] = state.setdefault("done_followups", {})
    due, keep_lines = [], 0
    for raw in path.read_text(encoding="utf-8").splitlines():
        try:
            item = json.loads(raw)
        except Exception:
            continue
        if item.get("id") in done:
            continue
        keep_lines += 1
        if float(item.get("at", 0)) <= now_ts:
            done[item["id"]] = now_ts
            due.append(item)
    for k in [k for k, v in done.items() if now_ts - float(v) > 2 * 86400]:
        del done[k]
    if keep_lines == len(due):  # nothing left waiting: start a fresh file
        try:
            path.unlink()
        except OSError:
            pass
    return due


MAX_CHAT_EVENT_CHARS = 18000
MAX_QUOTE_CHARS = 1500


def build_chat_prompt(data: dict[str, Any], recent_turns: list[dict[str, Any]], now_ts: float, tz) -> str:
    lines = [
        f"Direct Fort Knox mobile chat request at {_local_str(now_ts, tz)}.",
        "Answer the homeowner concisely and accurately. Inspect live HA states/history via `ha-api` and workspace knowledge in `/data/workspace/` (`HOME.md`, `decision_log.jsonl`, `memory/`) when relevant.",
    ]
    if data.get("room_context"):
        lines.append(f"Selected 3D room context: {data['room_context']}")
    if data.get("entity_context"):
        lines.append(f"Selected entity context: {data['entity_context']}")
    if recent_turns:
        lines.append("\nRecent Fort Knox chat history:")
        for t in recent_turns:
            lines.append(f"User: {str(t.get('user') or '')[:400]}")
            lines.append(f"FortKnox: {str(t.get('reply') or '')[:600]}")
        lines.append(
            f"(Only the latest exchanges are shown. The full log is {chatlog.LOG_DIR / chatlog.HISTORY_NAME}, one JSON "
            "object per line; search it with grep only if the homeowner refers to something older.)"
        )
    lines.append(f"\nHomeowner message:\n{str(data.get('text') or '').strip()}")
    quote = str(data.get("quote_text") or "").strip()
    if quote:
        source = str(data.get("quote_source") or "earlier message")
        lines.append(
            f"\nThe homeowner is replying to this {source[:60]} from {str(data.get('quote_ts') or '?')[:40]}:\n"
            f"{quote[:MAX_QUOTE_CHARS]}"
        )
        if "notification" in source:
            lines.append("(`decision_log.jsonl` may say why it was sent.)")
    still_open = open_notifications_text(now_ts)
    if still_open:
        lines.append("\n" + still_open)
    lines.append("\n" + ONE_SHOT_RULES)
    return "\n".join(lines)


def post_chat_response(
    request_id: str,
    reply: str,
    status: str = "ok",
    conversation_id: str = "default",
    bridge_url: str = BRIDGE_URL,
) -> bool:
    """Publish chairunner_chat_response event(s) back to Fort Knox over the HA bridge."""
    text = str(reply or "")
    chunks = [text[i : i + MAX_CHAT_EVENT_CHARS] for i in range(0, max(1, len(text)), MAX_CHAT_EVENT_CHARS)]
    total = len(chunks)
    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ok_all = True
    for idx, part in enumerate(chunks):
        payload = {
            "request_id": request_id,
            "conversation_id": conversation_id,
            "reply": part,
            "chunk_index": idx,
            "chunk_total": total,
            "status": status,
            "ts": ts,
        }
        req = urllib.request.Request(
            f"{bridge_url.rstrip('/')}/ha/events/chairunner_chat_response",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                if not (200 <= resp.status < 300):
                    ok_all = False
        except Exception as exc:
            log(f"chat response post failed (chunk {idx + 1}/{total}): {exc}")
            ok_all = False
    return ok_all


# ---------------------------------------------------------------- main loop


class Runner:
    def __init__(self, dry_run: bool = False) -> None:
        self.dry_run = dry_run
        self.state_path = STATE_DIR / "state.json"
        self.cursor_path = STATE_DIR / "events.cursor"
        self.state = self._load_state()
        self.queue: list[dict[str, Any]] = []  # due jobs: {"job", "not_before", "attempts"}

    def _load_state(self) -> dict[str, Any]:
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def save(self) -> None:
        if not self.dry_run:
            write_json_atomic(self.state_path, self.state)

    # --- jobs
    def schedule_due_jobs(self, cfg: dict[str, Any], now_ts: float, tz) -> None:
        local = datetime.fromtimestamp(now_ts, tz)
        minute_key = local.strftime("%Y-%m-%dT%H:%M")
        fired = self.state.setdefault("last_fired", {})
        for job in cfg.get("jobs") or []:
            name = str(job.get("name") or "")
            if not name or job.get("enabled") is False:
                continue
            try:
                due = cron_match(str(job.get("cron") or ""), local)
            except Exception as exc:
                log(f"job {name}: bad cron ({exc})")
                continue
            if due and fired.get(name) != minute_key:
                fired[name] = minute_key
                if not any(q["job"].get("name") == name for q in self.queue):
                    self.queue.append({"job": job, "not_before": now_ts, "attempts": 0})

    def run_job(self, item: dict[str, Any], cfg: dict[str, Any], opts: dict[str, Any], now_ts: float, tz) -> None:
        job = item["job"]
        name = str(job.get("name"))
        if job.get("command"):
            if self.dry_run:
                log(f"[dry-run] script {name}: {job.get('command')}")
                return
            run_script_job(job, int(float(job.get("timeout_minutes", 10)) * 60))
            return
        pc = cfg.get("precheck") or {}
        baselines = self.state.setdefault("baselines", {})
        reasons: list[str] = []
        facts = None
        precheck = job.get("precheck")
        if precheck or job.get("baseline"):
            try:
                facts = collect_facts(pc, datetime.fromtimestamp(now_ts, timezone.utc), tz)
            except Exception as exc:
                log(f"job {name}: pre-check failed ({exc}); running the AI anyway")
                reasons = [f"precheck_error:{exc}"]
        if precheck and facts is not None:
            rules = precheck.get("rules") if isinstance(precheck, dict) else None
            reasons = diff_facts(
                baselines.get("plan_inputs"),
                facts,
                pc,
                datetime.fromtimestamp(now_ts, timezone.utc),
                rules=rules or ALL_RULES,
            )
            if not reasons:
                log(f"job {name}: pre-check quiet, plan inputs unchanged -> skipped AI (0 tokens)")
                activity.record(
                    "runner",
                    "skipped",
                    f"Job {name}: skipped, plan inputs unchanged since the last AI run (0 tokens)",
                    facts={k: facts.get(k) for k in ("weather_source", "obs", "solar", "solar_covered", "plan_created", "tariffs")},
                )
                return
        prompt = build_job_prompt(job, reasons, now_ts, tz, (facts or {}).get("weather_source"))
        note = tariff_cache_note(pc, now_ts, tz)
        if note:
            prompt += "\n\n" + note
        model = resolve_model(job.get("model"), str(opts.get("agent_profile") or "antigravity"), opts)
        if self.dry_run:
            log(f"[dry-run] job {name} model={model} reasons={reasons}\n{prompt}")
            return
        timeout_s = int(float(cfg.get("job_timeout_minutes", 15)) * 60)
        ok, _ = run_agent(
            str(opts.get("agent_profile") or "antigravity"),
            prompt,
            model,
            timeout_s,
            f"job {name}",
            context={"kind": "job", "reasons": reasons},
        )
        if ok and facts is not None and (job.get("baseline") or precheck):
            baselines["plan_inputs"] = facts
        if not ok and item["attempts"] + 1 < MAX_ATTEMPTS:
            self.queue.append({"job": job, "not_before": now_ts + RETRY_DELAY_SECONDS, "attempts": item["attempts"] + 1})
            log(f"job {name}: retry {item['attempts'] + 1} in {RETRY_DELAY_SECONDS // 60} min")

    # --- events
    def run_events(self, cfg: dict[str, Any], opts: dict[str, Any], now_ts: float, tz) -> None:
        pending = self.state.get("pending") or []
        batch = [p for p in pending]
        prompt = build_events_prompt(batch, self.state, now_ts, tz)
        note = tariff_cache_note(cfg.get("precheck") or {}, now_ts, tz)
        if note:
            prompt += "\n\n" + note
        ev_cfg = cfg.get("events") or {}
        model = resolve_model(ev_cfg.get("model"), str(opts.get("agent_profile") or "antigravity"), opts)
        kinds = sorted({p["kind"] for p in batch})
        if self.dry_run:
            log(f"[dry-run] events {kinds} model={model}\n{prompt}")
            self.state["pending"] = []
            return
        timeout_s = int(float(cfg.get("job_timeout_minutes", 15)) * 60)
        summary = []
        for p in batch:
            ev, data = p["event"], p["event"].get("data") or {}
            if ev.get("type") == "watchdog_anomaly":
                summary.append({"kind": p["kind"], "dedup_key": data.get("dedup_key"), "title": data.get("title"),
                                "summary": data.get("summary"), "suggested_action": data.get("suggested_action")})
            else:
                summary.append({"kind": p["kind"], "type": ev.get("type"), "entity_id": ev.get("entity_id"),
                                "old": ev.get("old"), "new": ev.get("new"), "data": data or None})
        ok, _ = run_agent(
            str(opts.get("agent_profile") or "antigravity"),
            prompt,
            model,
            timeout_s,
            f"events {'+'.join(kinds)}",
            context={"kind": "events", "events": summary},
        )
        if ok:
            handled = self.state.setdefault("handled_alerts", {})
            for p in batch:
                data = p["event"].get("data") or {}
                if p["event"].get("type") == "watchdog_anomaly":
                    key = str(data.get("dedup_key") or data.get("title") or "").strip().lower()
                    if key:
                        handled[key] = {"ts": now_ts, "sev": p["kind"]}
            for k in [k for k, v in handled.items() if now_ts - float(v.get("ts", 0)) > 86400]:
                del handled[k]
            self.state["pending"] = [p for p in pending if p not in batch]
            return
        keep = []
        for p in batch:
            p["attempts"] = int(p.get("attempts", 0)) + 1
            if p["attempts"] < MAX_ATTEMPTS:
                p["due"] = now_ts + RETRY_DELAY_SECONDS
                keep.append(p)
            else:
                log(f"dropping event after {MAX_ATTEMPTS} failed runs: {json.dumps(p['event'])[:200]}")
        self.state["pending"] = keep

    def run_guest_chat(self, item: dict[str, Any], opts: dict[str, Any], now_ts: float, tz) -> None:
        """Chat of a user without admin rights: no tools, own log, no reply event (their app reads the log)."""
        ev = item["event"]
        data = ev.get("data") or {}
        user_id = str(ev.get("user_id") or "")
        text = str(data.get("text") or "").strip()[: guestchat.MAX_TEXT_CHARS]
        quote = str(data.get("quote_text") or "").strip()[: guestchat.MAX_QUOTE_CHARS]
        who = str(ev.get("user_name") or "") or "unknown user"
        self.state["pending"] = [p for p in self.state.get("pending") or [] if p is not item]
        if not user_id or not text:
            log("guest chat: request without user or text ignored")
            return
        profile = str(opts.get("agent_profile") or "")
        try:
            limit = max(0, int(opts.get("guest_chat_daily_limit", guestchat.DEFAULT_DAILY_LIMIT)))
        except (TypeError, ValueError):
            limit = guestchat.DEFAULT_DAILY_LIMIT
        earlier = chatlog.guest_exchanges(user_id)
        answered = [e for e in earlier if e.get("status") == "ok"]
        cost, status = None, "ok"
        started = time.time()
        guest_backend = guestchat.resolve_guest_backend(profile)
        if not opts.get("guest_chat"):
            reply, status = "The chat is not switched on for your account. Ask an administrator of the house.", "error"
        elif guest_backend is None:
            reply, status = "The chat for your account needs Claude Code or OpenCode installed for tool-free guest chat.", "error"
        elif guestchat.used_today(answered, now_ts, tz) >= limit:
            reply, status = f"That was your {limit} messages for today. You can chat again tomorrow.", "error"
        elif self.dry_run:
            reply = f"[dry-run] Echo: {text}"
        else:
            try:
                facts = guestchat.house_data(watchdog.fetch_states(), opts.get("guest_chat_entities") or [])
            except Exception as exc:
                log(f"guest chat: no house data ({exc})")
                facts = ""
            prompt = guestchat.build_prompt(text, quote, answered[-6:], facts, _local_str(now_ts, tz))
            guest_profile, guest_bin = guest_backend
            ok, reply, env = guestchat.ask(
                guest_bin,
                prompt,
                resolve_model("light", guest_profile, opts),
                parse_stream,
                profile=guest_profile,
            )
            cost = env.get("total_cost_usd")
            if not ok:
                reply, status = "I couldn't answer that just now. Please try again later.", "error"
        chatlog.add_exchange(
            request_id=str(data.get("request_id") or uuid.uuid4().hex)[:64],
            user_id=user_id,
            user=text,
            reply=reply,
            status=status,
            asked_iso=str(data.get("ts") or "")[:40],
            quote=quote,
            guest=True,
        )
        log(f"guest chat: {who}: {status} in {time.time() - started:.0f}s")
        activity.record(
            "runner", "guest_chat", f"Chat with {who} (no tools, text not recorded here)", ok=status == "ok", cost_usd=cost
        )

    def run_chat_request(self, item: dict[str, Any], cfg: dict[str, Any], opts: dict[str, Any], now_ts: float, tz) -> None:
        ev = item["event"]
        if ev.get("guest", True):
            self.run_guest_chat(item, opts, now_ts, tz)
            return
        data = ev.get("data") or {}
        req_id = str(data.get("request_id") or uuid.uuid4().hex)
        conv_id = str(data.get("conversation_id") or "default")
        user_text = str(data.get("text") or "").strip()
        user_id = str(ev.get("user_id") or "")
        recent = chatlog.recent_exchanges(user_id, 6)
        prompt = build_chat_prompt(data, recent, now_ts, tz)
        model = resolve_model(str(data.get("model") or "plan"), str(opts.get("agent_profile") or "antigravity"), opts)
        timeout_s = int(float(cfg.get("job_timeout_minutes", 15)) * 60)

        if self.dry_run:
            reply = f"[dry-run] Echo: {user_text}"
            ok = True
        else:
            ok, env = run_agent(
                str(opts.get("agent_profile") or "antigravity"),
                prompt,
                model,
                timeout_s,
                f"chat {req_id[:8]}",
                context={"kind": "chat", "events": [{"type": "chairunner_chat_request", "request_id": req_id}]},
            )
            reply = str(env.get("result") or env.get("response") or "").strip()
            if not ok and not reply:
                reply = "ChaiRunner encountered an error processing your request. Check the ChaiRunner Activity log."

        status = "ok" if ok else "error"
        # Log first: a phone that missed the reply event finds the answer in the log on its next sync
        try:
            chatlog.add_exchange(
                request_id=req_id,
                user_id=user_id,
                user=user_text,
                reply=reply,
                status=status,
                asked_iso=str(data.get("ts") or ""),
                room_context=str(data.get("room_context") or ""),
                entity_id=str(data.get("entity_context") or ""),
                quote=str(data.get("quote_text") or "")[:MAX_QUOTE_CHARS],
            )
        except OSError as exc:
            log(f"chat log write failed: {exc}")
        post_chat_response(req_id, reply, status=status, conversation_id=conv_id)
        pending = self.state.get("pending") or []
        self.state["pending"] = [p for p in pending if p is not item]

    # --- loop
    def step(self, now_ts: float | None = None) -> None:
        now_ts = time.time() if now_ts is None else now_ts
        # Pick up state written by a manual `runner.py --run-job` (e.g. a new baseline) since the last step
        if not self.dry_run and self.state_path.exists():
            self.state = self._load_state()
        cfg = load_config()
        opts = load_options()
        tz = get_tz(cfg.get("timezone"))
        self.schedule_due_jobs(cfg, now_ts, tz)
        for item in due_followups(self.state, now_ts):
            created = _local_str(float(item["at"]), tz)
            job = {
                "name": "followup",
                "model": item.get("model") or "light",
                "prompt": f"Follow-up you (an earlier run) asked for, due {created}:\n{item.get('prompt')}",
            }
            self.queue.append({"job": job, "not_before": now_ts, "attempts": 0})
        new_events = read_new_events(EVENT_QUEUE_PATH, self.cursor_path)
        if new_events:
            intake_events(new_events, self.state, cfg.get("events") or {}, now_ts, tz)
        self.save()

        pending = self.state.get("pending") or []
        chat_due = [p for p in pending if p["kind"] == "chairunner_chat_request" and p["due"] <= now_ts]
        other_pending = [p for p in pending if p["kind"] != "chairunner_chat_request"]
        critical_due = any(p["kind"] in ("critical", "chairunner_trigger") and p["due"] <= now_ts for p in other_pending)
        ready_jobs = [q for q in self.queue if q["not_before"] <= now_ts]
        if chat_due:
            self.run_chat_request(chat_due[0], cfg, opts, now_ts, tz)
        elif critical_due or (other_pending and not ready_jobs and min(p["due"] for p in other_pending) <= now_ts):
            self.run_events(cfg, opts, now_ts, tz)
        elif ready_jobs:
            item = ready_jobs[0]
            self.queue.remove(item)
            self.run_job(item, cfg, opts, now_ts, tz)
        self.save()

    def run_forever(self) -> None:
        cfg = load_config()
        names = [str(j.get("name")) for j in cfg.get("jobs") or []]
        log(f"started (jobs={names}, timezone={cfg.get('timezone')}, config={JOBS_PATH})")
        while True:
            try:
                self.step()
            except Exception as exc:
                log(f"error: {exc}")
            time.sleep(LOOP_SECONDS)


def followup_main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="ha-followup",
        description="Have the ChaiRunner runner start a new one-shot session later (e.g. to close a window again).",
    )
    parser.add_argument("--in", dest="delay", required=True, help="Delay: 90s, 15m, 2h (max 24h)")
    parser.add_argument("--model", default="light", help="plan, light (default) or a model name")
    parser.add_argument("prompt", help="What the later session should check or do (it remembers nothing else)")
    args = parser.parse_args(argv)
    try:
        item = add_followup(args.delay, args.prompt, args.model)
    except ValueError as exc:
        print(f"ha-followup: {exc}", file=sys.stderr)
        return 2
    when = datetime.fromtimestamp(item["at"], get_tz(load_config().get("timezone")))
    print(json.dumps({"scheduled": when.isoformat(timespec="minutes"), "id": item["id"]}))
    return 0


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "add-followup":
        return followup_main(argv[1:])
    parser = argparse.ArgumentParser(description="ChaiRunner one-shot job runner")
    parser.add_argument("--run-job", metavar="NAME", help="Run one job from jobs.json now (pre-check applies)")
    parser.add_argument("--precheck", action="store_true", help="Print plan-input facts and the diff to the baseline")
    parser.add_argument("--dry-run", action="store_true", help="Print prompts instead of calling the AI")
    args = parser.parse_args(argv)

    runner = Runner(dry_run=args.dry_run)
    cfg = load_config()
    tz = get_tz(cfg.get("timezone"))
    if args.precheck:
        now = datetime.now(timezone.utc)
        facts = collect_facts(cfg.get("precheck") or {}, now, tz)
        base = (runner.state.get("baselines") or {}).get("plan_inputs")
        print(json.dumps({"reasons": diff_facts(base, facts, cfg.get("precheck") or {}, now), "facts": facts}, indent=1))
        return 0
    if args.run_job:
        job = next((j for j in cfg.get("jobs") or [] if j.get("name") == args.run_job), None)
        if job is None:
            print(f"no job named {args.run_job!r} in {JOBS_PATH}", file=sys.stderr)
            return 2
        runner.run_job({"job": job, "not_before": 0, "attempts": MAX_ATTEMPTS}, cfg, load_options(), time.time(), tz)
        runner.save()
        return 0
    runner.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
