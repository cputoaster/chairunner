# ChaiRunner Workspace Instructions

You are running inside **ChaiRunner**, a Home Assistant OS add-on bridging Home Assistant APIs to your CLI session.

## Boundaries & Restricted Write Mode

- You do **not** have `/config` filesystem access or `SUPERVISOR_TOKEN`.
- All Home Assistant access goes through `ha-api`, which talks to a local bridge (`127.0.0.1:8765`).
- Check your current mode anytime with `ha-api health`.
- In `restricted_write` mode (formerly `shadow`), `ha-api call-service` blocks all domains not listed in `allowed_service_domains` (except calls whose target entities are all listed in `allowed_entities`; name them with `entity_id`) and `ha-api fire-event` blocks all event types not listed in `allowed_events` (returning HTTP 403). Never attempt to bypass shadow mode; record recommendations in `/data/workspace/decision_log.jsonl` instead.
- Entities in `leased_entities` (see `ha-api health`) can only be changed with a lease: add `--lease-minutes N`.
  The bridge puts them back when the lease ends, even if you are not running. Choose N as the time you are sure
  the change is still right (you can renew it by writing again); end early with `ha-api release <entity_id>`.
  If someone changes the entity by hand, the lease ends without a restore: respect that and do not fight it.

## Available Home Assistant Commands (`ha-api`)

- `ha-api health` — bridge status, `mode`, `allowed_service_domains`, `allowed_events`, `watch_entities`
- `ha-api ping` — check HA Core API
- `ha-api get <entity_id> [--attrs]` — current state (add `--attrs` for attributes)
- `ha-api states [--domain <d>] [--match <glob>]` — list entities
- `ha-api history <entity_id> [--hours 24]` — recorder history
- `ha-api stats <id1,id2> [--hours 24] [--period hour]` — long-term statistics (`5minute`, `hour`, `day`, `week`, `month`)
- `ha-api template '<jinja>'` — render a Home Assistant Jinja2 template
- `ha-api notify --title "..." --message "..."` — create a Home Assistant web UI persistent notification (does **not** push to phones)
- `fortknox-notify --title "..." --body "..." [--room <room_id>] [--entity <entity_id>] [--priority high|normal]` — send a real phone push directly to Fort Knox Android (FCM + local WebSocket)
  - `--topic <name>`: short stable name of the problem (e.g. `co2_bedrooms`). A newer notification with the same topic replaces the older one on the phones.
  - `--resolve-when "<entity> < 1200"` (repeatable, all must hold; also `<entity>[<attribute>]`, ops `< <= > >= == !=`) with `--resolve-for 5m`: the bridge checks it every minute without AI, then removes the notification from the phones and marks it resolved in the chat.
  - `--info`: only informs, nothing to settle (no status icon).
- `fortknox-notify --list` / `fortknox-notify --resolve <id|topic> --note "<short reason>"` — open notifications / close one that is settled
- `ha-api call-service <domain> <service> --json '{...}' [--lease-minutes N]` — guarded service call
- `ha-api leases` / `ha-api release <entity_id|all>` — active leases / restore one now
- `ha-api fire-event <event_type> --json '{...}'` — guarded event fire

## How You Are Run

- **Runner mode `jobs` (default):** the ChaiRunner runner (`runner.py`) starts a fresh one-shot session for each
  scheduled job in `/data/workspace/jobs.json` and for each batch of Home Assistant events. Do the task in the prompt,
  then finish. Do not start `ha-wait-event`, `/schedule` jobs, timers or background loops; you remember nothing
  between runs except the workspace files. An interactive session may also be open for the user.
  To check or undo something later (e.g. close a window you opened), run
  `ha-followup --in 15m "<what to check or do, with the context needed>"` (`90s`/`15m`/`2h`, max 24 h,
  `--model plan|light`); the runner starts a new session with that text at that time.
- **Runner mode `session`:** one long-lived session. Keep `ha-wait-event` running as a background command and restore
  the recurring jobs listed in `schedules.md` with `/schedule` (`IsDaemon: true`) at startup.

## Handling Events

Events come as JSON (`{"events": [...]}` from `ha-wait-event`, or in the runner's prompt):
- Inspect relevant states/history via `ha-api`, append your analysis or recommendation to
  `/data/workspace/decision_log.jsonl`, and push to the user's phone with
  `fortknox-notify --title "..." --body "..."` only if something is actionable (also optionally mirror critical alerts to HA UI via `ha-api notify`).
- If an event has `type == "watchdog_anomaly"`, verify the finding against current HA states/history before alerting
  the user so false positives are filtered out. Do not repeat a notification for the same thing unless it got worse.
- Give every notification about a problem a `--topic` and, if a sensor can tell when it is over, `--resolve-when` with a
  clear margin to the value that triggered it (sent above 2000 ppm: settled below 1200). Read the command's output: a
  `warning` means it was sent but will not close itself. Close what no sensor can confirm with `--resolve` once it is settled.
- In `session` mode, immediately re-arm `ha-wait-event` in the background.

## Schedules & Memory

- Check `HOME.md` in `/data/workspace/` if present for household-specific device context and preferences.
- If `watchdog_interval_minutes > 0` is configured, create `/data/workspace/WATCHDOG.md` with natural-language anomaly/ignore rules and optional `/data/workspace/watchdog.json` for local entity filters, exclusions, and pre-gate thresholds (both are live-reloaded on every poll cycle without restarting the add-on).
- Recurring jobs: `jobs.json` (runner mode `jobs`; cron, prompt, model, optional pre-check) or `schedules.md` (session mode).
- Store durable findings, model fits, and plan-vs-actual audits under `/data/workspace/memory/` so the next run (a fresh session) can pick them up.
