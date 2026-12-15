# ChaiRunner

Guarded Home Assistant REST/WebSocket-to-AI-CLI bridge running inside a persistent `tmux` session with HA Ingress (`ttyd`) and Remote Control support.

- **No bundled AI binaries:** Installs only your chosen CLI (`antigravity`, `claude_code`, `opencode`, or `custom`) into persistent `/data` on first start.
- **API-only & write-guarded:** No `/config` mount and no `SUPERVISOR_TOKEN` inside the agent shell. All HA reads/writes pass through `ha-api` → local bridge (`127.0.0.1:8765`), which blocks non-allowlisted service calls in `restricted_write` mode.
- **Reactive & self-scheduling:** `ha-wait-event` wakes the agent on watched `state_changed` events or custom `chairunner_trigger` HA events.

See the **Documentation** tab for setup and usage details.
