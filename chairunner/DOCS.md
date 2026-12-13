# ChaiRunner Documentation

## First-Time Setup

1. Configure **AI CLI Profile** (`antigravity` by default, or `claude_code`, `opencode`, `custom`) and **Watched Entities** in the **Configuration** tab, then start the app.
2. On first boot, internet access is required so ChaiRunner can download the selected CLI into persistent `/data` (no AI binary is shipped in the container image).
3. Open **ChaiRunner** in the Home Assistant sidebar (Ingress; restricted to Home Assistant administrators via `panel_admin: true`).
   - For **Antigravity (`agy`)**: follow the displayed sign-in URL (`agy login --no-browser`) and paste the authorization code. Credentials persist under `/data/.gemini`. Once signed in, the session starts with `--remote-control` so you can drive it from `https://antigravity.google.com`.
   - For **Claude Code (`claude`)**: complete the first-run login prompt in Ingress (`/remote-control` can then be enabled inside the session).
   - For **OpenCode (`opencode`)**: to use a local OpenAI-compatible model (Ollama, LM Studio, llama.cpp), set **Local LLM Base URL** (e.g. `http://my-workstation.local:1234/v1`) and **Local LLM Model ID**, or pass API keys (such as `XAI_API_KEY=...` for Grok) via **Extra Environment Variables**.

## Security & Shadow Mode

- ChaiRunner does **not** mount `/config`.
- `ha_bridge.py` holds `SUPERVISOR_TOKEN` and exposes a local HTTP bridge on `127.0.0.1:8765`.
- `SUPERVISOR_TOKEN` and `HASSIO_TOKEN` are unset before `tmux` starts.
- In `shadow` mode (default), `ha-api call-service` returns `HTTP 403` for any domain not listed in `allowed_service_domains` (default: `persistent_notification`), and `ha-api fire-event` returns `HTTP 403` for any event not listed in `allowed_events` (default: `[]`).

## Using `ha-api` and Event Triggers

Available commands inside the agent workspace (`/data/workspace`):

- `ha-api ping` — test HA Core connectivity
- `ha-api get <entity_id> [--attrs]` — fetch entity state
- `ha-api states [--domain <d>] [--match <glob>]` — list matching entities
- `ha-api history <entity_id> [--hours 24]` — fetch recorder history
- `ha-api stats <id1,id2> [--hours 24] [--period hour]` — fetch long-term statistics
- `ha-api template '<jinja>'` — render a Home Assistant template
- `ha-api notify --title "..." --message "..."` — create a persistent notification
- `ha-api call-service <domain> <service> --json '{...}'` — guarded service call
- `ha-api fire-event <event_type> --json '{...}'` — guarded event fire
- `ha-wait-event [--timeout 3600]` — block until debounced HA events arrive

### Firing a Manual Event from Home Assistant

```yaml
action:
  - event: chairunner_trigger
    event_data:
      reason: "check_schedule"
      note: "Optional context for the agent"
```

`chairunner_trigger` events bypass cooldown and wake `ha-wait-event` immediately.

### Stateless Anomaly Watchdog (`watchdog_interval_minutes`)

When `watchdog_interval_minutes > 0` (with `agent_profile: antigravity`), ChaiRunner polls Home Assistant states every N minutes against a compact, high-signal snapshot (with 10-minute and 30-minute numeric deltas).

- **Zero-token Python pre-gate:** Quiet cycles with no cover/lock/valve state transitions, rapid temperature drops, climate heating overshoots, active safety alerts, or newly unavailable entities skip the LLM call (`0` tokens), falling back to a full AI sweep every `watchdog_full_check_minutes` (default `120`; set to `0` for trigger-only sweeps).
- **Local tuning without commits or restarts:** Create `/data/workspace/WATCHDOG.md` for prompt anomaly/ignore rules and `/data/workspace/watchdog.json` to override entity filters (`exclude_entities`, `include_entities`, `exclude_substrings`, `exclude_suffixes`) and `pre_gate` thresholds (`co2_thresholds`, `humidity_high_thresholds`, `open_cover_exclude_substrings`, `ignore_entities`, etc.). Both files are live-reloaded on every poll cycle, and any explicit HA `entity_id` named in `WATCHDOG.md` is auto-pinned unless listed in `exclude_entities`.
- **Escalation & cleanup:** Confirmed anomalies are deduplicated (60-minute cooldown) and pushed into `/data/events/queue.jsonl` as immediate `watchdog_anomaly` events so `ha-wait-event` wakes the main session for verification and optional mobile push notifications (add `"notify"` to `allowed_service_domains` to enable `ha-api call-service notify <target>`). Ephemeral watchdog conversations are cleaned up automatically after each AI run.
