"""Shared activity log for the ChaiRunner panel: one JSON line per watchdog check, job, event run or decision.

Written by watchdog.py and runner.py, read by panel.py (Activity tab). Rotated at MAX_BYTES (one old file kept).
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

ACTIVITY_PATH = Path(os.environ.get("CHAIRUNNER_ACTIVITY", "/data/activity/activity.jsonl"))
MAX_BYTES = 5 * 1024 * 1024
MAX_FIELD_CHARS = 20000


def _trim(value: Any) -> Any:
    if isinstance(value, str) and len(value) > MAX_FIELD_CHARS:
        return value[:MAX_FIELD_CHARS] + " ...(truncated)"
    if isinstance(value, dict):
        return {k: _trim(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_trim(v) for v in value]
    return value


def record(source: str, kind: str, headline: str, path: Path | None = None, **fields: Any) -> None:
    """Append one activity entry. Never raises: logging must not break the watchdog or the runner."""
    path = path or ACTIVITY_PATH
    entry = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "epoch": round(time.time(), 1),
        "source": source,
        "kind": kind,
        "headline": headline[:300],
    }
    entry.update(_trim(fields))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.stat().st_size > MAX_BYTES:
            path.replace(path.with_name(path.name + ".1"))
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False, separators=(",", ":"), default=str) + "\n")
    except Exception:
        pass


def read(limit: int = 300, before: float | None = None, path: Path | None = None) -> list[dict[str, Any]]:
    """Newest first; `before` (epoch) pages back through the current and the rotated file."""
    path = path or ACTIVITY_PATH
    lines: list[str] = []
    for candidate in (path, path.with_name(path.name + ".1")):
        if candidate.exists():
            try:
                lines = candidate.read_text(encoding="utf-8").splitlines() + lines
            except OSError:
                continue
    out: list[dict[str, Any]] = []
    for raw in reversed(lines):
        try:
            item = json.loads(raw)
        except ValueError:
            continue
        if before is not None and float(item.get("epoch", 0)) >= before:
            continue
        out.append(item)
        if len(out) >= limit:
            break
    return out
