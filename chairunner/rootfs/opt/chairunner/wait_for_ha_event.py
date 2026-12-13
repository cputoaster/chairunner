#!/usr/bin/env python3
"""Cursor-tracked, coalescing waiter on ChaiRunner's Home Assistant event queue."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any


def read_coalesce_seconds(options_path: str | Path, default: int = 30) -> int:
    path = Path(options_path)
    if not path.exists():
        return default
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        val = int(data.get("event_coalesce_seconds", default))
        return max(0, val)
    except Exception:
        return default


def _init_cursor(queue_path: Path, cursor_path: Path, from_start: bool) -> int:
    if cursor_path.exists():
        try:
            offset = int(cursor_path.read_text(encoding="utf-8").strip() or "0")
        except ValueError:
            offset = 0
        if queue_path.exists() and offset > queue_path.stat().st_size:
            return 0
        return max(0, offset)
    if from_start or not queue_path.exists():
        offset = 0
    else:
        offset = queue_path.stat().st_size
    _write_cursor(cursor_path, offset)
    return offset


def _write_cursor(cursor_path: Path, offset: int) -> None:
    cursor_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = cursor_path.with_suffix(".tmp")
    tmp.write_text(str(offset), encoding="utf-8")
    tmp.replace(cursor_path)


def _read_new_events(queue_path: Path, offset: int) -> tuple[list[dict[str, Any]], int]:
    if not queue_path.exists():
        return [], 0
    size = queue_path.stat().st_size
    if offset > size:
        offset = 0
    if size == offset:
        return [], offset
    with queue_path.open("rb") as fh:
        fh.seek(offset)
        chunk = fh.read()
    last_nl = chunk.rfind(b"\n")
    if last_nl == -1:
        return [], offset
    complete = chunk[: last_nl + 1]
    new_offset = offset + len(complete)
    events: list[dict[str, Any]] = []
    for raw_line in complete.decode("utf-8", "replace").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            if isinstance(obj, dict):
                events.append(obj)
        except json.JSONDecodeError:
            continue
    return events, new_offset


def wait_for_events(
    queue_path: Path,
    cursor_path: Path,
    coalesce_seconds: float,
    timeout_seconds: float,
    from_start: bool = False,
    poll_interval: float = 0.5,
) -> dict[str, Any]:
    offset = _init_cursor(queue_path, cursor_path, from_start=from_start)
    deadline = time.monotonic() + max(0.0, timeout_seconds)

    while True:
        events, new_offset = _read_new_events(queue_path, offset)
        if events:
            if not any(ev.get("immediate") for ev in events) and coalesce_seconds > 0:
                coalesce_end = min(deadline, time.monotonic() + coalesce_seconds)
                while time.monotonic() < coalesce_end:
                    time.sleep(min(0.25, max(0.0, coalesce_end - time.monotonic())))
                    events, new_offset = _read_new_events(queue_path, offset)
                    if any(ev.get("immediate") for ev in events):
                        break
            _write_cursor(cursor_path, new_offset)
            return {"events": events, "count": len(events)}

        if time.monotonic() >= deadline:
            return {"events": [], "count": 0, "timeout": True}

        time.sleep(min(poll_interval, max(0.05, deadline - time.monotonic())))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ha-wait-event",
        description="Wait for debounced Home Assistant events queued by ChaiRunner.",
    )
    parser.add_argument(
        "--queue",
        default=os.environ.get("EVENT_QUEUE_PATH", "/data/events/queue.jsonl"),
    )
    parser.add_argument(
        "--cursor",
        default=os.environ.get("EVENT_CURSOR_PATH", "/data/events/cursor"),
    )
    parser.add_argument("--coalesce", type=float, default=None)
    parser.add_argument("--timeout", type=float, default=3600.0)
    parser.add_argument("--from-start", action="store_true")
    args = parser.parse_args(argv)

    options_path = os.environ.get("CHAIRUNNER_OPTIONS_PATH", "/data/options.json")
    coalesce = (
        args.coalesce
        if args.coalesce is not None
        else float(read_coalesce_seconds(options_path, 30))
    )

    result = wait_for_events(
        queue_path=Path(args.queue),
        cursor_path=Path(args.cursor),
        coalesce_seconds=coalesce,
        timeout_seconds=args.timeout,
        from_start=args.from_start,
    )
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
