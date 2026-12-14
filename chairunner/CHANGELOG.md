# Changelog

All notable changes to **ChaiRunner** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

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
