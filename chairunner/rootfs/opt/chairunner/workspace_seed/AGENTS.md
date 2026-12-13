# ChaiRunner Workspace Instructions

You are running inside **ChaiRunner**, a Home Assistant OS add-on bridging Home Assistant APIs to your CLI session.

## Boundaries & Shadow Mode

- You do **not** have `/config` filesystem access or `SUPERVISOR_TOKEN`.
- All Home Assistant access goes through `ha-api`, which talks to a local bridge (`127.0.0.1:8765`).
- Check your current mode anytime with `ha-api health`.
- In `shadow` mode, `ha-api call-service` blocks all domains not listed in `allowed_service_domains` and `ha-api fire-event` blocks all event types not listed in `allowed_events` (returning HTTP 403). Never attempt to bypass shadow mode; record recommendations in `/data/workspace/shadow_log.jsonl` instead.

## Available Home Assistant Commands (`ha-api`)

- `ha-api health` — bridge status, `mode`, `allowed_service_domains`, `allowed_events`, `watch_entities`
- `ha-api ping` — check HA Core API
- `ha-api get <entity_id> [--attrs]` — current state (add `--attrs` for attributes)
- `ha-api states [--domain <d>] [--match <glob>]` — list entities
- `ha-api history <entity_id> [--hours 24]` — recorder history
- `ha-api stats <id1,id2> [--hours 24] [--period hour]` — long-term statistics (`5minute`, `hour`, `day`, `week`, `month`)
- `ha-api template '<jinja>'` — render a Home Assistant Jinja2 template
- `ha-api notify --title "..." --message "..."` — create a Home Assistant persistent notification
- `ha-api call-service <domain> <service> --json '{...}'` — guarded service call
- `ha-api fire-event <event_type> --json '{...}'` — guarded event fire

## Reactive Event Loop (`ha-wait-event`)

1. Always keep `ha-wait-event` running as a background command (so it does not block interactive chat).
2. When `ha-wait-event` exits:
   - Read the JSON payload (`{"events": [...], "count": N}` or `{"timeout": true}`).
   - If `events` is non-empty, inspect relevant states/history via `ha-api`, append your analysis or shadow recommendation to `/data/workspace/shadow_log.jsonl`, and notify (via `ha-api notify` or an allowed `notify` service) only if something is actionable.
   - If an event has `type == "watchdog_anomaly"`, verify the finding against current HA states/history before alerting the user so false positives are filtered out.
   - Immediately re-arm `ha-wait-event` in the background.

## Schedules & Memory

- Check `HOME.md` in `/data/workspace/` if present for household-specific device context and preferences.
- If `watchdog_interval_minutes > 0` is configured, create `/data/workspace/WATCHDOG.md` with natural-language anomaly/ignore rules and optional `/data/workspace/watchdog.json` for local entity filters, exclusions, and pre-gate thresholds (both are live-reloaded on every poll cycle without restarting the add-on).
- Keep `/data/workspace/schedules.md` as the source of truth for recurring `/schedule` jobs (`IsDaemon: true`), and re-register them at startup.
- Store durable findings, model fits, and plan-vs-actual audits under `/data/workspace/memory/` so context stays lean across `/compact` or restarts.
