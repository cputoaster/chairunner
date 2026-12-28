# Changelog

All notable changes to **ChaiRunner** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.11.0] - 2026-12-28

### Added
- **Seamless switching between `claude_code`, `antigravity`, and `opencode`:**
  - OpenCode now supports scheduled jobs, events, admin chat (with full Activity transcripts parsed from `opencode run --format json`), the anomaly watchdog, and tool-free guest chat (`tools: {"*": false}`, `permission: {"*": "deny"}`, MCP stripped, isolated empty directory).
  - Guest chat stays available when switching to `antigravity` by automatically falling back to an installed `claude` or `opencode` tool-free sandbox.
- **Profile-safe model fallback:** `runner.py`, `watchdog.py`, and `start-agent.sh` automatically ignore leftover model names belonging to another CLI (e.g., `sonnet`/`haiku` on `antigravity`, `gemini-*` on `claude_code`, non-`provider/model` names on `opencode`), so changing `agent_profile` alone works without clearing model options.

### Verified
- All 91 unit tests + shell syntax checks pass.
- End-to-end verified live with `opencode v2.5.1` against a local Kapitsa server (`flint:4bit`): `runner.run_agent` (tool execution), `watchdog.run_once` (structured JSON anomaly detection), and `guestchat.ask` (tool-disabled sandbox).

## [0.10.0] - 2026-12-25

### Added
- **Notifications that go away when they are settled:** `fortknox-notify` takes `--topic`, `--resolve-when` (state
  conditions such as `sensor.x < 1200`) and `--resolve-for`. The bridge checks the conditions every minute without AI,
  removes a settled notification from all phones (silent push) and marks it resolved in the chat with the time and value.
  A newer notification with the same topic replaces the older one. `--list` and `--resolve <id|topic>` close the rest,
  `--info` is for messages with nothing to settle, and "Done" in the app closes one by hand.
- The chat log, the sync pages and the Chat tab carry each notification's state (open, resolved, done, replaced).
- AI runs are told which notifications are still open, so they close or replace them instead of repeating them.
- `fortknox-notify` commands are listed under "What it changed or sent" in the Activity tab.

### Notes
- Silent pushes only go to app versions that register with `supports_clear`. An existing workspace `AGENTS.md` is not
  overwritten; copy the new `fortknox-notify` lines from the documentation if you want the AI to use them.

## [0.9.0] - 2026-12-24

### Added
- **Guest chat** (`guest_chat`, off by default): Home Assistant users without administrator rights can chat with a
  separate AI run that has no tools and sees only `guest_chat_entities`, with a daily limit per user and its own log.
  See "Chat for Users Without Admin Rights" in the documentation for the two scripts it needs.

### Changed
- A chat request gets the normal AI, which can act, only if Home Assistant lists its user as an administrator.

## [0.8.0] - 2026-12-24

### Added
- **Central Fort Knox chat log per Home Assistant user:** every exchange (including failed ones) and every phone
  notification is kept in `/data/runner/chat_history.jsonl` and `chat_notifications.jsonl`. The user comes from the
  event's Home Assistant context. Apps fetch what is new with a `chairunner_chat_history_request` event
  (`request_id`, `after`) and get pages back as `chairunner_chat_history`, without using the AI, so all devices of a
  user show the same chat and a reply that arrives while the app is closed is not lost.
- **Chat tab** in the sidebar panel: the signed-in user's log, with search and scroll-back (read-only).
- **Quoting:** a chat request can carry `quote_text`, `quote_source` and `quote_ts`; only that message is added to the
  prompt (up to 1500 characters).

### Changed
- The AI still gets only the last 6 exchanges, now only those of the user who is asking, plus a pointer to the full log
  that it searches when the user refers to something older.

## [0.7.2] - 2026-12-17

### Fixed
- **Fort Knox event bridge routes:** `fortknox-notify` (`notify.py`) and `post_chat_response` (`runner.py`) now post to `/ha/events/chairunner_notify` and `/ha/events/chairunner_chat_response` matching `ha_bridge.py`, and workspace seed instructions explicitly direct alerts to `fortknox-notify`.

## [0.7.1] - 2026-12-16

### Added
- **Leased entities:** entities listed in `leased_entities` (glob patterns) can only be changed by the agent with a
  lease (`ha-api call-service ... --lease-minutes N`). The bridge records the state before the first leased write
  (or a fixed `lease_restore` value) and restores it when the lease ends, independent of the agent; leases survive
  add-on restarts, a change by hand ends a lease without a restore, and `ha-api leases` / `ha-api release` list and
  end them. Leases are mirrored into `sensor.chairunner_leases` so a Home Assistant automation can restore them if
  the add-on stops. New options `leased_entities`, `lease_max_minutes` (default 240), `lease_restore`.

## [0.7.0] - 2026-12-16

### Added
- **Fort Knox mobile app bridge & direct push:** Subscribes to `chairunner_chat_request` and `chairunner_device_register` events, runs interactive chat requests immediately in `runner.py` with short history in `/data/runner/chat_history.jsonl`, replies on `chairunner_chat_response` (allowed in restricted write mode alongside `chairunner_notify`), and adds `fortknox-notify` (`notify.py`) for direct outbound FCM HTTP v1 + local WebSocket notifications without HA automation dependencies.

## [0.6.6] - 2026-12-15

### Changed
- **The agent's decision log is now `decision_log.jsonl`** (was `shadow_log.jsonl`, named after the old mode). On start an existing `shadow_log.jsonl` is moved to the new name, and `shadow_log.jsonl` stays as a link to it, so older notes that mention it keep working.

## [0.6.5] - 2026-12-15

### Changed
- **"Shadow mode" is now called "restricted write"** (`mode: restricted_write`), because it does let the agent operate what you allow (`allowed_service_domains`, `allowed_entities`, `allowed_events`); only everything else is refused. The old value `shadow` is still accepted and means the same; unknown values also count as restricted write. A refused call now returns `"error": "blocked_by_restricted_write"`.

## [0.6.4] - 2026-12-15

### Added
- **Script jobs:** a `jobs.json` job with `command` instead of `prompt` runs a workspace script on its cron schedule without any AI (0 tokens), with a timeout (`timeout_minutes`, default 10). Output and exit status go to the Activity tab ("script (no AI)"); `"record": "failures"` keeps successful runs out of it. Lets the AI maintain scripts (e.g. data collection, a model it tunes) that run cheaply between AI runs.

## [0.6.3] - 2026-12-15

### Added
- **Tariff days are downloaded once:** a complete day from a `tariff_sources` feed is saved in `/data/runner/tariffs/<day>/<name>.json` and not downloaded again; job and event prompts list the saved files for today and tomorrow, so the AI reads them instead of calling the feed itself. The saved days also form a price history.
- **`reject_flat`** (per tariff source): a day whose entries all carry the same values counts as not published yet and is fetched again on the next check (kept as `<name>.flat.json`).

### Fixed
- **`ha-api history --hours` over 24 h returned only the first 24 h of the window** (Home Assistant's default end time); the bridge now passes `end_time`, so longer windows reach up to now.

## [0.6.2] - 2026-12-15

### Added
- **Tariff sources by date:** a `tariff_sources` entry can have `valid_from` / `valid_until` (YYYY-MM-DD, inclusive). The plan-input check asks each day only the sources valid that day, so a tariff that is replaced at a fixed date (e.g. at the turn of the year) can be configured in advance and switches over by itself.

## [0.6.1] - 2026-12-14

### Fixed
- **Alerts and device control refused in one-shot runs:** runs used the same Claude Code user settings as the interactive terminal session. Switching that session to auto mode rewrote them with an "ask" rule for `ha-api call-service`; a one-shot run cannot answer, so phone notifications and allowed device control were refused. Runs and watchdog checks now ignore user settings (`--setting-sources project,local`) and runs load ChaiRunner's own allowlist (`/opt/chairunner/oneshot-settings.json`). The bridge's shadow mode remains the guard for Home Assistant changes.

## [0.6.0] - 2026-12-14

### Added
- **Activity tab in the sidebar panel:** a timeline of what ChaiRunner did and why: every watchdog check (triggers, the AI's verdict, reasoning, suggested action and its own follow-up note; quiet checks optional), every scheduled job and alert run (why it ran, what it changed or sent, result, model, duration, cost), jobs skipped by the pre-check (with the plan inputs) and alerts dropped as repeats. Each run opens to its full transcript (prompt, AI text and thinking, every command and its output). Search and filters; refreshes every 30 s.
- Runs now use Claude Code's `stream-json` output to keep the transcript; entries are stored in `/data/activity/activity.jsonl` (rotated at 5 MB).

### Changed
- The Ingress port is served by `panel.py`; ttyd moved to `127.0.0.1:7682` under `/terminal` (Terminal tab) and is restarted if it exits.

## [0.5.4] - 2026-12-14

### Changed
- **Watchdog judges in context instead of fixed thresholds:** the 0.5.3 `stalled` trigger (3 °C) is replaced by an adaptive "worth a look": each room's normal rate toward its target is learned per mode (heating/cooling) from normal periods, and a room driven for 30 min, 0.5 °C or more off target and moving slower than 30 % of its own normal rate triggers one AI look. The prompt asks the AI to weigh outdoor temperature, the strength of floor heating/cooling, duration and neighbouring rooms (open interior doors).
- **AI follow-ups:** the watchdog's answer has `recheck_minutes` and `watch_note`; the watchdog looks again when asked and hands the note back.
- **Compact prompt:** one line per thermostat room plus trimmed plain sensors, about half the tokens per check; 60-minute trends; history kept 70 min.

## [0.5.3] - 2026-12-14

### Added
- **Watchdog `heating_stalled` / `cooling_stalled` trigger:** a room that is being heated (cooled) but is still `stalled_offset_c` (3 °C) from its target and has not moved more than `stalled_max_progress_30m` (0.1 °C) toward it in 30 min, e.g. a window left open after the sharp drop is over.

### Fixed
- **Watchdog state survives restarts:** the 10/30-minute history, latches and dedup state are saved to `/data/watchdog/state.json` and restored (samples up to 40 min old), so a restart no longer blinds the temperature-change triggers for half an hour.
- **Triggers are not lost when the AI check fails:** one-shot triggers (thresholds, lasting conditions) are re-armed when the CLI call fails (e.g. quota reached), so the next cycle tries again.

## [0.5.2] - 2026-12-14

### Added
- **`allowed_entities` option:** single entities the agent may control in shadow mode without allowing their whole domain (e.g. one cover, not every cover). A call passes only if every entity it targets is listed and belongs to the service's domain; area/device/label/`all` targets are refused.
- **`ha-followup --in 15m "<prompt>"`:** a one-shot session can ask the runner to start a new session later (e.g. to close a window it opened); max 24 h.

### Fixed
- **Claude Code permissions:** the workspace write rules used `/data/workspace/**`, which Claude Code reads as relative to the settings file, so writes to the workspace (e.g. `shadow_log.jsonl`) were denied; now `//data/workspace/**`. Plain `Bash` is allowed, because one-shot runs cannot ask for approval and `python3`/`curl` were already allowed; Home Assistant access stays guarded by the bridge. Existing settings get the new entries on start.
- **Runner state:** the runner reloads its state before each step, so a baseline saved by a manual `runner.py --run-job` is not overwritten.

## [0.5.1] - 2026-12-14

### Added
- **One-shot job runner (`runner_mode: jobs`, new default):** `runner.py` runs scheduled jobs from `/data/workspace/jobs.json` and debounced event batches each in a fresh `claude -p` / `agy -p` session instead of one ever-growing conversation (a day-old session re-read 300k+ tokens per call). Zero-token pre-checks skip jobs whose plan inputs (forecast temperature ±1 °C, sunshine, gusts, rain, observed vs forecast, solar forecast, plan age, configurable day-ahead tariff feeds) are unchanged. Events are batched by severity, held in quiet hours, and repeats already handled are dropped unless worse. New options `runner_mode` and `light_model`.
- **`ha-api forecast` / bridge `GET /ha/forecast/<weather entity>`:** read-only `weather.get_forecasts`, allowed in shadow mode.
- **Watchdog pre-gate:** room temperature changes in both directions judged against heating/cooling mode (`temp_with_mode_*`, `cooling_mode_entities`); heating valve switching no longer triggers; lasting conditions fire once; CO2/humidity thresholds with hysteresis; escalation cooldown is severity-aware (`cooldown_info_seconds`).
- **Watchdog on Claude Code:** with `agent_profile: claude_code` the watchdog runs `claude -p` (no tools, no saved session, structured JSON output) instead of `agy`. A leftover `gemini-*` `watchdog_model` falls back to `haiku`. It runs from `/data/watchdog` so the workspace `CLAUDE.md` is not sent with every check.
- **Claude Code session:** waits for `claude auth login` like the Antigravity profile and starts with `--remote-control chairunner`, so the session is reachable from claude.ai and the Claude app.

## [0.5.0] - 2026-12-13

### Added
- **Guarded HA REST/WebSocket bridge (`ha_bridge.py` & `ha-api`):** Local proxy on `127.0.0.1:8765` that keeps `SUPERVISOR_TOKEN` isolated from the agent shell while enforcing `shadow` mode (`HTTP 403` on non-allowlisted `call-service` and `fire-event` calls) and no `/config` mount.
- **Multi-CLI on-demand runtime:** Downloads only the chosen CLI (`antigravity`, `claude_code`, `opencode`, or `custom`) into persistent `/data` on first boot, with persistent `tmux` session, Home Assistant Ingress (`ttyd`, restricted via `panel_admin: true`), and Remote Control support.
- **Reactive WebSocket & manual event loop (`ha-wait-event`):** Streams debounced `state_changed` events for `watch_entities` and immediate `chairunner_trigger` events via `/data/events/queue.jsonl`.
- **Stateless AI anomaly watchdog (`watchdog.py`):** Polls compact Home Assistant snapshots with 10-minute and 30-minute deltas, gates calls via a zero-token Python pre-gate (`watchdog_full_check_minutes` fallback), cleans up ephemeral conversations, and live-reloads `/data/workspace/watchdog.json` and `/data/workspace/WATCHDOG.md` on every cycle without restarting the add-on.
- **Marketplace packaging:** Pre-built multi-architecture (`linux/amd64`, `linux/arm64`) GHCR container images, branding assets (`icon.png`, `logo.png`), `init: true`, `panel_admin: true`, and OCI image labels.
