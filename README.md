# ChaiRunner

**ChaiRunner** is a guarded Home Assistant REST/WebSocket-to-AI-CLI bridge add-on (App) that hosts a persistent `tmux` session inside Home Assistant OS / Supervised and connects your chosen AI CLI (**Antigravity CLI**, **Claude Code**, **OpenCode**, or a custom command) to Home Assistant **exclusively through a write-guarding local API proxy** — with no `/config` filesystem mount and no `SUPERVISOR_TOKEN` exposed to the agent shell.

[![Open your Home Assistant instance and show the add app repository dialog with a specific repository URL pre-filled.](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2Fcputoaster%2Fchairunner)

## Highlights

- **No AI binaries redistributed:** Your selected CLI (`agy`, `claude`, or `opencode`) is downloaded on first start directly from its official installer into persistent `/data`.
- **Unbypassable restricted write mode:** `ha_bridge.py` holds `SUPERVISOR_TOKEN` in a separate process and exposes a local proxy (`127.0.0.1:8765`) for `ha-api`, while `SUPERVISOR_TOKEN` and `HASSIO_TOKEN` are **unset** inside the `tmux` / AI shell. In `restricted_write` mode (default; formerly `shadow`), `call-service` and `fire-event` calls outside your allowlists are blocked (`HTTP 403`) unless explicitly listed in `allowed_service_domains` (default: `persistent_notification`) or `allowed_events` (default: `[]`).
- **Optional stateless AI watchdog:** Setting `watchdog_interval_minutes > 0` (with `antigravity` or `claude_code`) polls compact Home Assistant state snapshots and 10m/30m deltas through a zero-token Python pre-gate, only invoking `watchdog_model` (`gemini-4-hydrogen-low`; `haiku` for Claude Code) on triggers or every `watchdog_full_check_minutes` (default `120`), live-reloading local `/data/workspace/WATCHDOG.md` and `/data/workspace/watchdog.json` on every poll without restarts or git commits, cleaning up ephemeral conversations, and waking `ha-wait-event` via `watchdog_anomaly` events.
- **No `/config` mount:** The agent cannot edit your YAML files directly; it interacts with Home Assistant strictly via `ha-api` (`ping`, `get`, `states`, `history`, `stats`, `template`, `notify`, and guarded `call-service` / `fire-event`).
- **One-shot job runner (`runner_mode: jobs`, default):** `runner.py` runs each scheduled job from `/data/workspace/jobs.json` (cron, prompt, `plan`/`light` model) and each debounced batch of events in a fresh one-shot CLI session (`claude -p` / `agy -p`), so no conversation grows without bound. Optional zero-token pre-checks skip a job when its plan inputs (hourly forecast temperature, sunshine, gusts, rain, observed vs forecast, solar forecast, plan age, configurable day-ahead tariff feeds) have not changed since the last AI run. Events are batched by severity, held during quiet hours, and repeats the AI already handled are dropped unless they got worse. The tmux session stays idle for you.
- **Reactive WebSocket event wakeup:** `ha_bridge.py` listens to `ws://supervisor/core/websocket` for `state_changed` (filtered to `watch_entities` with per-entity cooldown) and custom `chairunner_trigger` events, writing them to `/data/events/queue.jsonl`. In `runner_mode: session` the agent runs `ha-wait-event` as a background task, waking cleanly when coalesced events arrive — without fragile `tmux send-keys` injection; in `jobs` mode the runner reads the queue.
- **Multi-CLI + local LLM ready:**
  - `antigravity` (`agy --remote-control`, default model `gemini-pro-orchestrator-neon`)
  - `claude_code` (`claude`)
  - `opencode` (`opencode`, with built-in option fields to auto-generate `opencode.json` for local OpenAI-compatible servers like Ollama / LM Studio / llama.cpp, or pass `XAI_API_KEY` via `extra_env` for Grok)
  - `custom` (`agent_command` + optional `custom_install_command`)
- **Dual access:** Use **HA Sidebar Ingress (`ttyd`)** for first-time headless login (`agy login --no-browser` / `claude`) and local LAN access, plus native web/mobile **Remote Control** when using Antigravity or Claude Code.

## Architecture

```text
Home Assistant Core
  │  WS: state_changed + chairunner_trigger
  │  REST/WS: states, history, statistics, template, services
  ▼
ha_bridge.py  (holds SUPERVISOR_TOKEN; unexposed to agent)
  ├──► /data/events/queue.jsonl ──► ha-wait-event (wakes CLI cleanly)
  └──◄ 127.0.0.1:8765 (write-guarding proxy) ◄── ha-api CLI
                                                       ▲
  tmux session ("chairunner") [SUPERVISOR_TOKEN unset] ┘
    ├── selected CLI (agy / claude / opencode / custom)
    ├── /data/workspace (AGENTS.md -> CLAUDE.md, GEMINI.md; schedules.md)
    ├── Remote Control (Antigravity / Claude) ◄──► Browser / Mobile
    └── ttyd (:7681) ◄───────────────────────────► HA Sidebar Ingress
```

## Quickstart

1. Add `https://github.com/cputoaster/chairunner` to Home Assistant (**Settings → Apps → App Store → ⋮ → Repositories**), or click the badge above.
2. Install **ChaiRunner** (builds for `aarch64` or `amd64`).
3. Review the **Configuration** tab (defaults to `antigravity`, `gemini-pro-orchestrator-neon`, `restricted_write` mode) and click **Start**.
4. Open **ChaiRunner** in the Home Assistant sidebar (Ingress) on first boot to complete one-time CLI login (e.g. `agy login --no-browser`).
5. Once authenticated, manage the live session from **HA Ingress** or **Antigravity Remote Control** (`https://antigravity.google.com`).

## License

MIT — see [LICENSE](LICENSE).
