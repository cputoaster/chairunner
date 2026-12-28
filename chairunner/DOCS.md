# ChaiRunner Documentation

## First-Time Setup

1. Configure **AI CLI Profile** (`antigravity` by default, or `claude_code`, `opencode`, `custom`) and **Watched Entities** in the **Configuration** tab, then start the app.
2. On first boot, internet access is required so ChaiRunner can download the selected CLI into persistent `/data` (no AI binary is shipped in the container image).
3. Open **ChaiRunner** in the Home Assistant sidebar (Ingress; restricted to Home Assistant administrators via `panel_admin: true`).
   - For **Antigravity (`agy`)**: follow the displayed sign-in URL (`agy login --no-browser`) and paste the authorization code. Credentials persist under `/data/.gemini`. Once signed in, the session starts with `--remote-control` so you can drive it from `https://antigravity.google.com`.
   - For **Claude Code (`claude`)**: follow the displayed sign-in URL (`claude auth login`) and paste the code. Credentials persist under `/data/.claude`. The session starts with `--remote-control chairunner`, so you can drive it from claude.ai or the Claude app.
   - For **OpenCode (`opencode`)**: to use a local OpenAI-compatible model (Ollama, LM Studio, llama.cpp), set **Local LLM Base URL** (e.g. `http://my-workstation.local:1234/v1`) and **Local LLM Model ID**, or pass API keys (such as `XAI_API_KEY=...` for Grok) via **Extra Environment Variables**.

## Activity Panel

The ChaiRunner sidebar panel has three tabs. **Terminal** is the tmux session (as before). **Chat** is the signed-in user's Fort Knox chat log, kept for good and shared by all of their devices (read-only; notifications and exchanges from before 0.8.0 are shown to every user who can open the panel). **Activity** is a timeline, newest first, of:

- watchdog checks: what triggered a look, the AI's verdict and reasoning, the suggested action, whether it was passed on, and the AI's note for its next look (quiet checks without AI are hidden unless enabled);
- scheduled jobs and alert runs: why they ran, what they changed or sent (service calls, events, notifications, follow-ups), the result, model, duration and cost, plus the full transcript (prompt, AI text and thinking, every command and its output);
- jobs skipped by the pre-check (with the plan inputs that were compared) and alerts dropped as repeats.

Data: `/data/activity/activity.jsonl`, `/data/runner/runs/`, `/data/runner/chat_history.jsonl` and `/data/runner/chat_notifications.jsonl`.

## Security & Restricted Write Mode

- ChaiRunner does **not** mount `/config`.
- `ha_bridge.py` holds `SUPERVISOR_TOKEN` and exposes a local HTTP bridge on `127.0.0.1:8765`.
- `SUPERVISOR_TOKEN` and `HASSIO_TOKEN` are unset before `tmux` starts.
- In `restricted_write` mode (default; called `shadow` before 0.6.5, which is still accepted) the agent can read everything, and it can operate what you allow: `ha-api call-service` returns `HTTP 403` for any domain not listed in `allowed_service_domains` (default: `persistent_notification`), and `ha-api fire-event` returns `HTTP 403` for any event not listed in `allowed_events` (default: `[]`).

### Allowing single entities (`allowed_entities`)

To let the agent control one device without opening its whole domain, list the entity in `allowed_entities` (e.g. `cover.roof_window` instead of the `cover` domain, which would include the garage door). A service call passes restricted write only if every entity it targets (`entity_id` or `target.entity_id`) is listed and belongs to the service's domain; calls by area, device, label or `all` are refused. Describe in your workspace instructions when the agent may use it.

### Leased entities (`leased_entities`)

For things that must not stay changed if the agent stops (a valve, a thermostat, a heat pump offset), list them in
`leased_entities` (glob patterns allowed). The agent can then change them only with a lease:
`ha-api call-service climate set_hvac_mode --json '{"entity_id":"climate.office","hvac_mode":"off"}' --lease-minutes 60`.

- Before the first leased write the bridge remembers the entity's state (or the fixed value from `lease_restore`,
  e.g. `climate.*=heat`) and restores it when the lease ends, whether or not the agent is still running.
  Leases survive add-on restarts (`/data/leases.json`); leases that ran out while the add-on was stopped are
  restored when it starts. Climate entities are restored last, so a thermostat takes its valve over again.
- Writing again extends or shortens the lease and keeps the original restore value. `ha-api leases` lists them,
  `ha-api release <entity_id|all>` restores now.
- A person changing a leased entity (a state change by another HA user) ends its lease without a restore.
- `lease_max_minutes` (default 240) caps the length. Supported domains: climate (hvac mode), switch,
  input_boolean, light, fan, number, input_number, select, input_select, cover.
- Listing an entity here allows leased writes to it in any mode; without `--lease-minutes` the call is refused
  (`lease_required`). Calls into a leased entity's domain by area, device or `all` are refused.
- The bridge mirrors the leases into `sensor.chairunner_leases` (state = number of leases; attributes `heartbeat`
  and `leases` with each restore call), so a Home Assistant automation can restore them itself if the add-on stops.
  The sensor is not kept across Home Assistant restarts; the bridge writes it again within 20 seconds.

## Chat for Users Without Admin Rights

Home Assistant lets only administrators fire events, so the app's normal chat works for administrators only. With
`guest_chat: true` (Claude Code or OpenCode sandbox; falls back to an installed Claude Code / OpenCode CLI under Antigravity) other users can chat too, through two scripts that run with the caller's
identity. The bridge asks Home Assistant who is an administrator; everybody else, and anybody it doesn't know, gets the
guest chat:

- the AI run has **no tools**, no workspace files and no instructions beyond a short fixed prompt, so it can't run
  commands, change anything or read other people's chats, whatever a message says;
- it sees the current state of `guest_chat_entities` and that user's last 6 exchanges;
- `guest_chat_daily_limit` answered messages per user and day, with the light model;
- the log is separate (`/data/runner/chat_guests.jsonl`), each guest sees only their own, and the Activity log notes who
  chatted and the cost but not the text. Anyone with access to the add-on's files can still read it.

Add the scripts as a Home Assistant package:

```yaml
script:
  fortknox_chat:
    alias: Fort Knox chat
    mode: parallel
    max: 10
    sequence:
      - event: chairunner_chat_request
        event_data:
          request_id: "{{ request_id | default('') | string }}"
          text: "{{ text | default('') | string | truncate(1000, true) }}"
          ts: "{{ ts | default('') | string }}"
          quote_text: "{{ quote_text | default('') | string | truncate(1000, true) }}"
  fortknox_chat_history:
    alias: Fort Knox chat history
    mode: parallel
    max: 10
    sequence:
      - event: chairunner_chat_history_request
        event_data:
          request_id: "{{ request_id | default('') | string }}"
          after: "{{ after | default(0) | float(0) }}"
      - wait_for_trigger:
          - trigger: event
            event_type: chairunner_chat_history
            event_data:
              request_id: "{{ request_id | default('') | string }}"
        timeout: 10
        continue_on_timeout: false
      - variables:
          page: "{{ wait.trigger.event.data }}"
      - stop: done
        response_variable: page
```

## Using `ha-api` and Event Triggers

Available commands inside the agent workspace (`/data/workspace`):

- `ha-api ping` — test HA Core connectivity
- `ha-api get <entity_id> [--attrs]` — fetch entity state
- `ha-api states [--domain <d>] [--match <glob>]` — list matching entities
- `ha-api history <entity_id> [--hours 24]` — fetch recorder history
- `ha-api stats <id1,id2> [--hours 24] [--period hour]` — fetch long-term statistics
- `ha-api template '<jinja>'` — render a Home Assistant template
- `ha-api notify --title "..." --message "..."` — create a persistent notification
- `ha-api call-service <domain> <service> --json '{...}' [--lease-minutes N]` — guarded service call (leased entities need `--lease-minutes`)
- `ha-api leases` / `ha-api release <entity_id|all>` — list leases / end one now and restore
- `ha-api fire-event <event_type> --json '{...}'` — guarded event fire
- `ha-wait-event [--timeout 3600]` — block until debounced HA events arrive

### Phone Notifications (`fortknox-notify`)

```
fortknox-notify --title "Bedroom CO2 2100 ppm" --body "Please air for 5-10 min." --room bedroom \
  --topic co2_bedroom --resolve-when "sensor.bedroom_co2 < 1200" --resolve-for 5m
```

- `--topic` names the problem: a newer notification with the same topic replaces the older one on the phones.
- `--resolve-when "<entity> <op> <value>"` (or `<entity>[<attribute>]`; `<`, `<=`, `>`, `>=`, `==`, `!=`; repeat it or
  join with `and`: all must hold) says when it is settled. The bridge checks this once a minute without AI. After
  `--resolve-for` (default 5 minutes) it removes the notification from the phones and marks it resolved in the chat.
  Unavailable entities never count as settled. A condition that is wrong or already true does not stop the
  notification; the output then has a `warning`.
- `--info` is for messages with nothing to settle: no status icon.
- `fortknox-notify --list` shows what is open, `--resolve <id|topic> --note "..."` closes it. In the app, "Done" does the same.
- A phone that is asleep may remove the notification only some minutes later.

### Firing a Manual Event from Home Assistant

```yaml
action:
  - event: chairunner_trigger
    event_data:
      reason: "check_schedule"
      note: "Optional context for the agent"
```

`chairunner_trigger` events bypass cooldown and wake `ha-wait-event` immediately.

### Job Runner (`runner_mode: jobs`, default)

A single long-lived agent session re-reads its whole conversation on every wake-up; after a day it can carry 300k+ tokens into every call. In `jobs` mode, `runner.py` instead starts a fresh one-shot session (`claude -p` or `agy -p`, working directory `/data/workspace`, so `AGENTS.md`/`CLAUDE.md`/`GEMINI.md` are loaded) for every scheduled job and every batch of events. Knowledge carried between runs lives in the workspace files (`HOME.md`, `memory/`, `decision_log.jsonl`). The interactive tmux session starts without a prompt and uses no tokens until you type. Each run's prompt and result are saved in `/data/runner/runs/`, and a one-line summary (duration, turns, cost) goes to the add-on log.

`/data/workspace/jobs.json` (live-reloaded):

```json
{
  "timezone": "Europe/Berlin",
  "job_timeout_minutes": 15,
  "jobs": [
    {"name": "evening_plan", "cron": "15 18 * * *", "model": "plan", "baseline": true,
     "prompt": "Run job 1 from schedules.md."},
    {"name": "weather_check", "cron": "15 8-22/2 * * *", "model": "light", "baseline": true,
     "precheck": {"rules": ["temp", "sun", "wind", "rain", "observed", "solar", "plan_age", "tariffs"]},
     "prompt": "Run job 3 from schedules.md."}
  ],
  "events": {
    "batch_seconds": {"chairunner_trigger": 0, "critical": 30, "warning": 600, "info": 3600, "state_changed": 300},
    "quiet_hours": {"start": "22:30", "end": "06:30", "hold": ["info"]},
    "repeat_suppress_minutes": 180,
    "model": "plan"
  },
  "precheck": {
    "weather_entity": "weather.home", "outdoor_temp_entity": "sensor.outdoor_temperature",
    "gust_entity": "sensor.wind_gust", "rain_rate_entity": "sensor.rain_rate",
    "solar_forecast_entities": ["sensor.solar_forecast_tomorrow"], "solar_covered_entity": null,
    "plan_entity": null, "max_plan_age_hours": 25,
    "tariff_sources": [{"name": "day_ahead", "url": "https://tariffs.example/api?from={start}&to={end}", "list_key": "prices"}],
    "tariff_min_entries": 88,
    "temp_c": 1.0, "obs_temp_c": 1.0, "sunshine_min": 20, "sunshine_sum_min": 60,
    "solar_kwh": 1.0, "solar_rel": 0.2, "gust_kmh": 30, "gust_delta_kmh": 10, "wet_mm": 0.2, "wet_prob": 50
  }
}
```

- **Models:** `plan` = the `model` option (Claude Code default `sonnet`), `light` = `light_model` (default `haiku`), or any model name.
- **Pre-check rules** (compared with the plan inputs saved after the last successful AI run, so slow drifts add up): `temp` (any forecast hour moved by `temp_c`), `sun` (sunshine minutes per hour or in total), `wind` (gusts crossing `gust_kmh` or moving by `gust_delta_kmh`), `rain` (an hour turning wet or dry), `observed` (outdoor temperature off the forecast by `obs_temp_c` more than at the last run; measured gust or rain the forecast did not have), `solar` (same-day solar forecast change), `plan_age` (plan entity older than `max_plan_age_hours`), `tariffs` (today's/tomorrow's day-ahead tariffs newly published); opt-in `tariffs_missing` (tomorrow's tariffs still missing, e.g. for a late outage notice).
- **Data sources stay in your workspace:** the forecast comes from any Home Assistant `weather` entity (`weather.get_forecasts`), observations and plan age from entities you name, and tariff feeds from URLs you configure in `tariff_sources` (`{start}`/`{end}` = local midnights as URL-encoded ISO timestamps, `{date}` = YYYY-MM-DD; `list_key` = dotted path to the list of price entries; optional `valid_from` / `valid_until` = YYYY-MM-DD, inclusive, so a tariff replaced at a fixed date can be set up in advance: each day is checked only against the sources valid that day). Each complete day is downloaded once and kept in `/data/runner/tariffs/<day>/<name>.json`; later checks and AI runs use that file (the prompt lists the files for today and tomorrow). With `"reject_flat": true` a day whose entries all carry the same values (a placeholder instead of real day-ahead prices) counts as not published and is fetched again later; it is kept as `<name>.flat.json` for reference. `timezone` defaults to the container's local time (Home Assistant's). The reasons are passed to the AI in the prompt.
- **Events:** each event waits `batch_seconds` for its kind before it wakes the AI, and everything pending then rides along in one run. Kinds in `quiet_hours.hold` wait until the quiet hours end (critical never waits). A watchdog finding whose `dedup_key` the AI handled within `repeat_suppress_minutes` is dropped unless its severity is higher; the prompt lists alerts already handled in the last 24 h.
- **Permissions of one-shot runs:** Claude Code runs load only `/opt/chairunner/oneshot-settings.json` (plus project settings in the workspace), not the user settings in `/data/.claude/settings.json` that the interactive terminal session uses and may change (switching it to auto mode, for example, adds "ask" rules, and a one-shot run cannot answer a question, so "ask" acts as "deny"). What may change in Home Assistant is decided by the bridge (restricted write mode, `allowed_service_domains`, `allowed_entities`, `allowed_events`).
- **Script jobs (no AI, 0 tokens):** a job with `"command"` instead of `"prompt"` runs that command in `/data/workspace` (a list = argv, a string = `sh -c`), e.g. `{"name": "data_refresh", "cron": "5 * * * *", "command": ["python3", "tools/refresh.py"], "timeout_minutes": 10, "record": "failures"}`. The last output line becomes the Activity entry; `"record": "failures"` logs only failed runs. Useful for scripts the AI maintains in the workspace (data collection, model fitting) whose results the AI jobs then read.
- **Follow-ups:** a one-shot session cannot keep timers, so it runs `ha-followup --in 15m "<what to check or do>"` (max 24 h, `--model plan|light`); the runner starts a new session with that text when it is due (state in `/data/runner/followups.jsonl`).
- **Manual run:** `runner.py --run-job <name>` (add `--dry-run` to print the prompt), `runner.py --precheck` to see the facts and what changed.

`runner_mode: session` keeps the previous behaviour: one long-lived session that runs `ha-wait-event` and its own `/schedule` jobs.

### Stateless Anomaly Watchdog (`watchdog_interval_minutes`)

When `watchdog_interval_minutes > 0` (with `agent_profile: antigravity`, `claude_code`, or `opencode`), ChaiRunner polls Home Assistant states every N minutes against a compact, high-signal snapshot (with 10-minute and 30-minute numeric deltas).

- **Zero-token Python pre-gate:** Quiet cycles with no cover/lock/valve state transitions, unexpected room temperature changes, climate overshoots, active safety alerts, or newly unavailable entities skip the LLM call (`0` tokens), falling back to a full AI sweep every `watchdog_full_check_minutes` (default `120`; set to `0` for trigger-only sweeps).
  - Room temperatures are judged against the room's mode: falling while heating or idle, or rising while cooling, triggers at `temp_drop_10m`/`temp_drop_30m` (0.4/0.8 °C); change in the direction the room is being driven (rising while heating or idle, falling while cooling) only beyond `temp_with_mode_10m`/`temp_with_mode_30m` (0.6/1.2 °C). Cooling is detected from `hvac_action` or `cooling_mode_entities` (e.g. a heat-pump cooling flag) together with the room's valve.
  - Heating valve switching (`state_change_ignore_substrings`) is normal and not a trigger by itself.
  - **Adaptive "worth a look" for rooms:** the watchdog learns, per room and per mode, how fast the room normally moves toward its target while heated or cooled (`normal_30m`, learned only from normal-looking periods). A room driven for at least `look_min_driven_minutes` (30), at least `look_gap_c` (0.5 °C) from its target and moving toward it slower than `look_rate_fraction` (30 %) of its normal rate (or not at all / the wrong way while nothing is learned) triggers one AI look (`heating_slow` / `cooling_slow`). The AI decides whether it is a problem, using the outdoor temperature, how strongly floor heating/cooling can act, how long it has lasted and what neighbouring rooms do (rooms changing together suggest an open interior door).
  - **The AI schedules its own follow-ups:** each answer may set `recheck_minutes` (5-180) and a `watch_note`; the watchdog looks again at that time even if the pre-gate is quiet and passes the note back, so the AI can follow a situation over several checks.
  - **Compact prompt:** thermostat rooms are summarized one line each (mode, now, target, 10/30/60-min trend, valve, CO2, humidity, learned normal rate); plain sensors are sent as value and trend only (about half the tokens).
  - The 10/30-minute history and trigger state are kept in `/data/watchdog/state.json`, so restarts do not reset the deltas; one-shot triggers re-arm when an AI check fails.
  - Lasting conditions (overshoot, open cover, valve on, safety sensor) fire once when they start; CO2 and humidity thresholds fire once and re-arm only after falling `co2_hysteresis` (150 ppm) / `humidity_hysteresis` (3 %) below the threshold.
- **Local tuning without commits or restarts:** Create `/data/workspace/WATCHDOG.md` for prompt anomaly/ignore rules and `/data/workspace/watchdog.json` to override entity filters (`exclude_entities`, `include_entities`, `exclude_substrings`, `exclude_suffixes`) and `pre_gate` thresholds (`co2_thresholds`, `humidity_high_thresholds`, `open_cover_exclude_substrings`, `ignore_entities`, etc.). Both files are live-reloaded on every poll cycle, and any explicit HA `entity_id` named in `WATCHDOG.md` is auto-pinned unless listed in `exclude_entities`.
- **Escalation & cleanup:** Confirmed anomalies are deduplicated (60-minute cooldown, 3 h for `info`; a repeat with higher severity still escalates) and pushed into `/data/events/queue.jsonl` as immediate `watchdog_anomaly` events so `ha-wait-event` wakes the main session for verification and optional mobile push notifications (add `"notify"` to `allowed_service_domains` to enable `ha-api call-service notify <target>`). Ephemeral watchdog conversations are cleaned up automatically after each AI run (Claude Code runs with `--no-session-persistence`, so nothing is saved).
