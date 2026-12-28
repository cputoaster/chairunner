"""The central Fort Knox chat log: every exchange and every phone notification, kept for good.

Written by runner.py (exchanges) and notify.py (notifications); read by ha_bridge.py (app sync), panel.py (Chat tab)
and runner.py (the last few exchanges as AI context). Append-only JSON lines in /data/runner:

  chat_history.jsonl        {ts, asked_iso, request_id, user_id, user, reply, status, room_context?, quote?}
  chat_guests.jsonl         same, for users without admin rights (guestchat.py)
  chat_notifications.jsonl  {ts, iso, id, title, body, room_id?, state?, topic?, resolve_when?, resolve_minutes?}
                            and later {ts, id, state, state_iso, note?} lines that change the state of an earlier one

A notification's state is "open", "resolved", "done" (by a person) or "replaced" (by a newer one on the same topic);
purely informative and older ones have none.

`user_id` is the Home Assistant user who sent the message, taken from the event's context (set by Home Assistant, not
by the app). Each user sees their own exchanges; entries without a user (older versions) and notifications, which go to
every phone, are visible to all Home Assistant admins. Guests see only their own exchanges.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

LOG_DIR = Path(os.environ.get("CHAIRUNNER_RUNNER_DIR", "/data/runner"))
HISTORY_NAME = "chat_history.jsonl"
GUESTS_NAME = "chat_guests.jsonl"
NOTIFICATIONS_NAME = "chat_notifications.jsonl"
PAGE_CHARS = 18000  # keeps one Home Assistant event below its 32 KB limit for normal text


def _append(path: Path, entry: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def _read(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    out: list[dict[str, Any]] = []
    with path.open(encoding="utf-8", errors="replace") as fh:
        for raw in fh:
            try:
                item = json.loads(raw)
            except ValueError:
                continue
            if isinstance(item, dict) and isinstance(item.get("ts"), (int, float)):
                out.append(item)
    return out


def add_exchange(
    *,
    request_id: str,
    user_id: str | None,
    user: str,
    reply: str,
    status: str = "ok",
    asked_iso: str = "",
    room_context: str = "",
    entity_id: str = "",
    quote: str = "",
    ts: float | None = None,
    guest: bool = False,
    log_dir: Path | None = None,
) -> None:
    entry: dict[str, Any] = {
        "ts": time.time() if ts is None else ts,
        "asked_iso": asked_iso,
        "request_id": request_id,
        "user_id": user_id or "",
        "user": user,
        "reply": reply,
        "status": status,
    }
    if room_context:
        entry["room_context"] = room_context
    if entity_id:
        entry["entity_id"] = entity_id
    if quote:
        entry["quote"] = quote
    _append((log_dir or LOG_DIR) / (GUESTS_NAME if guest else HISTORY_NAME), entry)


def add_notification(
    *,
    notification_id: str,
    title: str,
    body: str,
    iso: str,
    room_id: str = "",
    entity_id: str = "",
    state: str = "",
    topic: str = "",
    resolve_when: list[dict[str, Any]] | None = None,
    resolve_minutes: float | None = None,
    log_dir: Path | None = None,
) -> None:
    entry: dict[str, Any] = {"ts": time.time(), "iso": iso, "id": notification_id, "title": title, "body": body}
    if room_id:
        entry["room_id"] = room_id
    if entity_id:
        entry["entity_id"] = entity_id
    if state:
        entry["state"] = state
    if topic:
        entry["topic"] = topic
    if resolve_when:
        entry["resolve_when"] = resolve_when
        entry["resolve_minutes"] = resolve_minutes
    _append((log_dir or LOG_DIR) / NOTIFICATIONS_NAME, entry)


def set_notification_state(notification_id: str, state: str, note: str = "", log_dir: Path | None = None) -> str:
    """Log a state change; it reaches every device through the normal sync. Returns its time."""
    now = time.time()
    entry = {"ts": now, "id": notification_id, "state": state, "state_iso": _iso(now)}
    if note:
        entry["note"] = note
    _append((log_dir or LOG_DIR) / NOTIFICATIONS_NAME, entry)
    return entry["state_iso"]


def notifications(log_dir: Path | None = None) -> list[dict[str, Any]]:
    """Every notification once with its current state, oldest first. `ts` = last change, `sent_ts` = when sent."""
    by_id: dict[str, dict[str, Any]] = {}
    for line in _read((log_dir or LOG_DIR) / NOTIFICATIONS_NAME):
        key = str(line.get("id") or "")
        if "body" in line or "title" in line:
            by_id[key] = {**line, "sent_ts": line["ts"]}
        elif key in by_id:
            by_id[key].update({k: line[k] for k in ("ts", "state", "state_iso", "note") if k in line})
    return list(by_id.values())


def open_notifications(log_dir: Path | None = None) -> list[dict[str, Any]]:
    return [n for n in notifications(log_dir) if n.get("state") == "open"]


def _visible(entry: dict[str, Any], user_id: str | None) -> bool:
    owner = str(entry.get("user_id") or "")
    return not owner or owner == (user_id or "")


def recent_exchanges(user_id: str | None, limit: int = 6, log_dir: Path | None = None) -> list[dict[str, Any]]:
    """The user's last successful exchanges, oldest first (AI context)."""
    turns = [
        t
        for t in _read((log_dir or LOG_DIR) / HISTORY_NAME)
        if _visible(t, user_id) and str(t.get("status") or "ok") == "ok"
    ]
    return turns[-limit:]


def guest_exchanges(user_id: str, log_dir: Path | None = None) -> list[dict[str, Any]]:
    """All of one guest's exchanges, oldest first."""
    return [t for t in _read((log_dir or LOG_DIR) / GUESTS_NAME) if user_id and t.get("user_id") == user_id]


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")


def _messages(entry: dict[str, Any]) -> list[dict[str, Any]]:
    """One log entry as the chat messages the app shows (same ids as the app uses itself)."""
    ts = float(entry["ts"])
    if "request_id" not in entry:
        msg = {
            "id": f"notif_{entry.get('id')}",
            "from_user": False,
            "text": str(entry.get("body") or entry.get("title") or ""),
            "ts": str(entry.get("iso") or _iso(ts)),
            "status": "ok",
            "notification_title": str(entry.get("title") or "Fort Knox"),
        }
        for key, field in (("state", "notification_state"), ("state_iso", "notification_state_ts"), ("note", "notification_note")):
            if entry.get(key):
                msg[field] = str(entry[key])
        eid = str(entry.get("entity_id") or "").strip()
        if not eid and isinstance(entry.get("resolve_when"), list):
            unique_entities = {
                str(c.get("entity") or "").strip()
                for c in entry["resolve_when"]
                if isinstance(c, dict) and str(c.get("entity") or "").strip()
            }
            if len(unique_entities) == 1:
                eid = next(iter(unique_entities))
        if eid:
            msg["entity_id"] = eid
        return [msg]
    rid = str(entry["request_id"])
    question: dict[str, Any] = {
        "id": rid,
        "from_user": True,
        "text": str(entry.get("user") or ""),
        "ts": str(entry.get("asked_iso") or _iso(ts)),
        "status": "ok",
    }
    if entry.get("room_context"):
        question["room_context"] = str(entry["room_context"])
    if entry.get("entity_id"):
        question["entity_id"] = str(entry["entity_id"])
    if entry.get("quote"):
        question["quote"] = str(entry["quote"])
    answer = {
        "id": f"resp_{rid}",
        "from_user": False,
        "text": str(entry.get("reply") or ""),
        "ts": _iso(ts),
        "status": str(entry.get("status") or "ok"),
    }
    return [question, answer]


def _entries(
    user_id: str | None, log_dir: Path | None, guest: bool = False, by_sent: bool = False
) -> list[dict[str, Any]]:
    """`by_sent`: a notification whose state changed later keeps its place instead of moving to the change."""
    if guest:
        return sorted(guest_exchanges(user_id or "", log_dir), key=lambda e: float(e["ts"]))
    base = log_dir or LOG_DIR
    notes = notifications(log_dir)
    if by_sent:
        notes = [{**n, "ts": n["sent_ts"]} for n in notes]
    entries = [e for e in _read(base / HISTORY_NAME) if _visible(e, user_id)] + notes
    return sorted(entries, key=lambda e: float(e["ts"]))


def page_after(
    user_id: str | None, after: float = 0.0, max_chars: int = PAGE_CHARS, log_dir: Path | None = None,
    guest: bool = False,
) -> dict[str, Any]:
    """Messages logged after `after`, oldest first, up to about `max_chars`; `cursor` is the next `after`."""
    items: list[dict[str, Any]] = []
    cursor, size, more = after, 0, False
    for entry in _entries(user_id, log_dir, guest):
        ts = float(entry["ts"])
        if ts <= after:
            continue
        msgs = _messages(entry)
        chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in msgs)
        if items and size + chars > max_chars and ts > cursor:
            more = True
            break
        items.extend(msgs)
        size += chars
        cursor = ts
    return {"items": items, "cursor": cursor, "more": more}


def page_before(
    user_id: str | None, before: float | None = None, limit: int = 100, log_dir: Path | None = None
) -> dict[str, Any]:
    """The newest `limit` entries logged before `before`, oldest first (Chat tab, scrolling back)."""
    entries = [e for e in _entries(user_id, log_dir, by_sent=True) if before is None or float(e["ts"]) < before]
    page = entries[-limit:]
    return {
        "items": [m for e in page for m in _messages(e)],
        "oldest": float(page[0]["ts"]) if page else None,
        "more": len(entries) > len(page),
    }
