#!/opt/chairunner/venv/bin/python3
"""fortknox-notify: Direct push notifications from ChaiRunner to Fort Knox Android.

Dispatches both:
  1. Local WebSocket broadcast (`chairunner_notify` event via HA bridge — zero latency on LAN/Nabu Casa)
  2. Outbound Firebase Cloud Messaging (FCM HTTP v1 API via /data/workspace/fcm_service_account.json)

Zero dependency on Home Assistant automations or the official HA Companion app.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

import chatlog
import resolve

BRIDGE_URL = os.environ.get("CHAIRUNNER_BRIDGE_URL", "http://127.0.0.1:8765").rstrip("/")
PUSH_DEVICES_PATH = Path(
    os.environ.get("CHAIRUNNER_PUSH_DEVICES_PATH", "/data/workspace/push_devices.json")
)
FCM_SA_PATH = Path(
    os.environ.get("CHAIRUNNER_FCM_SA_PATH", "/data/workspace/fcm_service_account.json")
)


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def build_google_jwt(sa: dict[str, Any], now_ts: int | None = None) -> str:
    """Sign a Google OAuth2 service-account JWT (RS256) for FCM scope."""
    now = int(time.time()) if now_ts is None else int(now_ts)
    header = {"alg": "RS256", "typ": "JWT"}
    if sa.get("private_key_id"):
        header["kid"] = sa["private_key_id"]
    claims = {
        "iss": sa["client_email"],
        "scope": "https://www.googleapis.com/auth/firebase.messaging",
        "aud": "https://oauth2.googleapis.com/token",
        "iat": now,
        "exp": now + 3600,
    }
    signing_input = (
        f"{_b64url(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url(json.dumps(claims, separators=(',', ':')).encode('utf-8'))}"
    )
    key = serialization.load_pem_private_key(sa["private_key"].encode("utf-8"), password=None)
    sig = key.sign(signing_input.encode("ascii"), padding.PKCS1v15(), hashes.SHA256())
    return f"{signing_input}.{_b64url(sig)}"


def fetch_fcm_access_token(sa: dict[str, Any]) -> str:
    assertion = build_google_jwt(sa)
    body = urllib.parse.urlencode(
        {
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        "https://oauth2.googleapis.com/token",
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return str(payload["access_token"])


def load_push_devices(path: Path = PUSH_DEVICES_PATH) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("devices"), list):
            return [d for d in data["devices"] if isinstance(d, dict) and d.get("fcm_token")]
    except Exception:
        pass
    return []


def save_push_devices(devices: list[dict[str, Any]], path: Path = PUSH_DEVICES_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"devices": devices}, indent=2), encoding="utf-8")
    tmp.replace(path)


def build_fcm_payload(
    *,
    token: str,
    notification_id: str,
    title: str,
    body: str,
    room_id: str = "",
    entity_id: str = "",
    chat_prompt: str = "",
    priority: str = "high",
    ts: str = "",
    replaces: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "message": {
            "token": token,
            "data": {
                "notification_id": notification_id,
                "title": title,
                "body": body,
                "room_id": room_id,
                "entity_id": entity_id,
                "chat_prompt": chat_prompt,
                "priority": priority,
                "replaces": ",".join(replaces or []),
                "ts": ts or datetime.now(timezone.utc).isoformat(timespec="seconds"),
            },
            "android": {
                "priority": "HIGH" if priority == "high" else "NORMAL",
            },
        }
    }


def build_clear_payload(
    *, token: str, notification_ids: list[str], state: str, note: str = "", ts: str = ""
) -> dict[str, Any]:
    """Silent message: the app removes these notifications. Normal priority, nothing to show or wake for."""
    return {
        "message": {
            "token": token,
            "data": {
                "type": "clear",
                "notification_ids": ",".join(notification_ids),
                "state": state,
                "note": note,
                "ts": ts,
            },
            "android": {"priority": "NORMAL"},
        }
    }


def send_local_ws(
    payload: dict[str, Any], bridge_url: str = BRIDGE_URL, event_type: str = "chairunner_notify"
) -> tuple[bool, str]:
    req = urllib.request.Request(
        f"{bridge_url.rstrip('/')}/ha/events/{event_type}",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return 200 <= resp.status < 300, f"HTTP {resp.status}"
    except Exception as exc:
        return False, str(exc)


def _send_fcm(
    build: Callable[[str], dict[str, Any]],
    wanted: Callable[[dict[str, Any]], bool] = lambda _dev: True,
    sa_path: Path = FCM_SA_PATH,
    devices_path: Path = PUSH_DEVICES_PATH,
) -> dict[str, Any]:
    if not sa_path.exists():
        return {"skipped": "missing_fcm_service_account", "sent": 0}
    devices = load_push_devices(devices_path)
    if not any(wanted(d) for d in devices):
        return {"skipped": "no_registered_devices", "sent": 0}

    sa = json.loads(sa_path.read_text(encoding="utf-8"))
    project_id = sa["project_id"]
    access_token = fetch_fcm_access_token(sa)
    endpoint = f"https://fcm.googleapis.com/v1/projects/{project_id}/messages:send"

    sent = 0
    errors: list[str] = []
    keep: list[dict[str, Any]] = []
    for dev in devices:
        if not wanted(dev):
            keep.append(dev)
            continue
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(build(str(dev["fcm_token"])), ensure_ascii=False).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                if 200 <= resp.status < 300:
                    sent += 1
                    keep.append(dev)
        except urllib.error.HTTPError as exc:
            err_raw = exc.read().decode("utf-8", "ignore")
            if "UNREGISTERED" in err_raw or exc.code == 404:
                errors.append(f"{dev.get('device_id', '?')}:pruned_unregistered")
                continue
            keep.append(dev)
            errors.append(f"{dev.get('device_id', '?')}:HTTP_{exc.code}")
        except Exception as exc:
            keep.append(dev)
            errors.append(f"{dev.get('device_id', '?')}:{exc}")

    if len(keep) != len(devices):
        save_push_devices(keep, devices_path)
    return {"sent": sent, "devices": len(keep), "errors": errors}


def send_fcm_all(
    *,
    notification_id: str,
    title: str,
    body: str,
    room_id: str = "",
    entity_id: str = "",
    chat_prompt: str = "",
    priority: str = "high",
    ts: str = "",
    replaces: list[str] | None = None,
    sa_path: Path = FCM_SA_PATH,
    devices_path: Path = PUSH_DEVICES_PATH,
) -> dict[str, Any]:
    return _send_fcm(
        lambda token: build_fcm_payload(
            token=token,
            notification_id=notification_id,
            title=title,
            body=body,
            room_id=room_id,
            entity_id=entity_id,
            chat_prompt=chat_prompt,
            priority=priority,
            ts=ts,
            replaces=replaces,
        ),
        sa_path=sa_path,
        devices_path=devices_path,
    )


def close_notifications(notification_ids: list[str], state: str, note: str = "") -> dict[str, Any]:
    """Log the new state and take the notifications off every phone."""
    ts = ""
    for nid in notification_ids:
        ts = chatlog.set_notification_state(nid, state, note)
    ok, detail = send_local_ws(
        {"notification_ids": ",".join(notification_ids), "state": state, "note": note, "ts": ts},
        event_type="chairunner_notify_clear",
    )
    result: dict[str, Any] = {"closed": notification_ids, "state": state, "local_ws": {"ok": ok, "detail": detail}}
    try:
        # Older app versions would show the silent message as an empty notification
        result["fcm"] = _send_fcm(
            lambda token: build_clear_payload(
                token=token, notification_ids=notification_ids, state=state, note=note, ts=ts
            ),
            wanted=lambda dev: bool(dev.get("supports_clear")),
        )
    except Exception as exc:  # already logged: the phone catches up when the app connects
        result["fcm"] = {"sent": 0, "errors": [str(exc)]}
    return result


def fetch_state(entity_id: str, bridge_url: str = BRIDGE_URL) -> dict[str, Any] | None:
    try:
        with urllib.request.urlopen(f"{bridge_url}/ha/states/{urllib.parse.quote(entity_id)}", timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data if isinstance(data, dict) and "state" in data else None
    except Exception:
        return None


def check_conditions(
    raw: list[str], fetch: Callable[[str], dict[str, Any] | None] = fetch_state
) -> tuple[list[dict[str, Any]], str]:
    """The usable conditions, or none plus the reason. The notification is sent either way."""
    if not raw:
        return [], ""
    try:
        conditions = [c for text in raw for c in resolve.parse(text)]
    except ValueError as exc:
        return [], str(exc)
    states = {c["entity"]: None for c in conditions}
    for entity_id in states:
        states[entity_id] = fetch(entity_id)
        if states[entity_id] is None:
            return [], f"{entity_id} does not exist or can't be read"
    if all(resolve.holds(c, states[c["entity"]]) for c in conditions):
        return [], "already true now, so it can't tell when the problem is over"
    return conditions, ""


def list_open(now: float | None = None) -> list[dict[str, Any]]:
    now = time.time() if now is None else now
    out = []
    for n in chatlog.open_notifications():
        item = {
            "id": n["id"],
            "topic": n.get("topic") or "",
            "title": n.get("title"),
            "sent": n.get("iso"),
            "age_hours": round((now - float(n["sent_ts"])) / 3600, 1),
            "resolve_when": [resolve.text(c) for c in n.get("resolve_when") or []],
        }
        out.append(item)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="fortknox-notify",
        description="Send push notifications directly from ChaiRunner to Fort Knox Android (FCM + local WS).",
    )
    parser.add_argument("--title")
    parser.add_argument("--body")
    parser.add_argument("--room", default="", help="Optional room_id deep link (e.g. office)")
    parser.add_argument("--entity", default="", help="Optional entity_id deep link")
    parser.add_argument("--chat-prompt", default="", help="Optional prompt to open in FortKnox Chat")
    parser.add_argument("--priority", choices=("normal", "high"), default="high")
    parser.add_argument(
        "--topic", default="",
        help="Short stable name of the problem (e.g. co2_bedrooms); replaces earlier notifications with it",
    )
    parser.add_argument(
        "--resolve-when", action="append", default=[], metavar="CONDITION",
        help="Settled when this holds, e.g. 'sensor.x < 1200' (repeat: all must hold); checked without AI",
    )
    parser.add_argument("--resolve-for", default="5m", help="How long the conditions must hold (default 5m)")
    parser.add_argument("--info", action="store_true", help="Only informs, nothing to settle (no status icon)")
    parser.add_argument("--resolve", metavar="ID_OR_TOPIC", help="Mark an open notification as settled, remove it from phones")
    parser.add_argument("--note", default="", help="With --resolve: short reason, shown in the chat")
    parser.add_argument("--list", action="store_true", help="List open notifications")
    parser.add_argument("--no-local", action="store_true")
    parser.add_argument("--no-fcm", action="store_true")
    args = parser.parse_args(argv)

    if args.list:
        print(json.dumps(list_open(), ensure_ascii=False))
        return 0
    if args.resolve:
        ids = [n["id"] for n in chatlog.open_notifications() if args.resolve in (n["id"], n.get("topic"))]
        if not ids:
            print(json.dumps({"error": f"no open notification with id or topic {args.resolve!r}"}))
            return 1
        print(json.dumps(close_notifications(ids, "resolved", args.note[:200]), ensure_ascii=False))
        return 0
    if not args.title or not args.body:
        parser.error("--title and --body are required")

    notif_id = uuid.uuid4().hex
    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
    topic = args.topic.strip()
    result: dict[str, Any] = {"notification_id": notif_id}
    conditions, problem = check_conditions(args.resolve_when)
    hold = resolve.DEFAULT_HOLD_MINUTES
    try:
        hold = resolve.parse_hold(args.resolve_for)
    except ValueError as exc:
        problem = problem or str(exc)
    if problem:
        result["warning"] = (
            f"sent, but without automatic resolving: {problem}. Close it with --resolve {notif_id} when it is settled."
        )
    replaced: list[str] = []
    try:
        if topic:
            replaced = [
                n["id"] for n in chatlog.notifications()
                if n.get("topic") == topic and n.get("state") not in ("resolved", "done", "replaced")
            ]
        for old in replaced:
            chatlog.set_notification_state(old, "replaced")
        chatlog.add_notification(
            notification_id=notif_id, title=args.title, body=args.body, iso=ts, room_id=args.room,
            entity_id=args.entity,
            state="" if args.info else "open", topic=topic,
            resolve_when=None if args.info else conditions, resolve_minutes=hold,
        )
    except OSError as exc:
        result["log_error"] = str(exc)
    if replaced:
        result["replaced"] = replaced
    payload = {
        "notification_id": notif_id,
        "title": args.title,
        "body": args.body,
        "room_id": args.room,
        "entity_id": args.entity,
        "chat_prompt": args.chat_prompt,
        "priority": args.priority,
        "replaces": ",".join(replaced),
        "ts": ts,
    }
    if not args.no_local:
        ok, detail = send_local_ws(payload)
        result["local_ws"] = {"ok": ok, "detail": detail}
    if not args.no_fcm:
        result["fcm"] = send_fcm_all(
            notification_id=notif_id,
            title=args.title,
            body=args.body,
            room_id=args.room,
            entity_id=args.entity,
            chat_prompt=args.chat_prompt,
            priority=args.priority,
            ts=ts,
            replaces=replaced,
        )
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
