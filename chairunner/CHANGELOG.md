# Changelog

All notable changes to **ChaiRunner** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.5.0] - 2026-12-13

### Added
- **Guarded HA REST/WebSocket bridge (`ha_bridge.py` & `ha-api`):** Local proxy on `127.0.0.1:8765` that keeps `SUPERVISOR_TOKEN` isolated from the agent shell while enforcing `shadow` mode (`HTTP 403` on non-allowlisted `call-service` and `fire-event` calls) and no `/config` mount.
- **Multi-CLI on-demand runtime:** Downloads only the chosen CLI (`antigravity`, `claude_code`, `opencode`, or `custom`) into persistent `/data` on first boot, with persistent `tmux` session, Home Assistant Ingress (`ttyd`, restricted via `panel_admin: true`), and Remote Control support.
- **Reactive WebSocket & manual event loop (`ha-wait-event`):** Streams debounced `state_changed` events for `watch_entities` and immediate `chairunner_trigger` events via `/data/events/queue.jsonl`.
- **Stateless AI anomaly watchdog (`watchdog.py`):** Polls compact Home Assistant snapshots with 10-minute and 30-minute deltas, gates calls via a zero-token Python pre-gate (`watchdog_full_check_minutes` fallback), cleans up ephemeral conversations, and live-reloads `/data/workspace/watchdog.json` and `/data/workspace/WATCHDOG.md` on every cycle without restarting the add-on.
- **Marketplace packaging:** Pre-built multi-architecture (`linux/amd64`, `linux/arm64`) GHCR container images, branding assets (`icon.png`, `logo.png`), `init: true`, `panel_admin: true`, and OCI image labels.
