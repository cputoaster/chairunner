#!/usr/bin/env bash
set -euo pipefail

export HOME=/data
export TERM="${TERM:-xterm-256color}"
export PATH="/data/.local/bin:/data/.opencode/bin:/data/bin:/usr/local/bin:/usr/bin:/bin"

OPTIONS_FILE="${CHAIRUNNER_OPTIONS_PATH:-/data/options.json}"

mkdir -p \
    /data/workspace/memory \
    /data/events \
    /data/bin \
    /data/.local/bin \
    /data/.opencode/bin \
    /data/.gemini/antigravity-cli \
    /data/.claude \
    /data/.config/opencode

opt_str() {
    local key="$1"
    local default="${2:-}"
    if [ -f "$OPTIONS_FILE" ]; then
        jq -r --arg k "$key" --arg d "$default" '.[$k] // $d | if . == null then $d else tostring end' "$OPTIONS_FILE"
    else
        echo "$default"
    fi
}

AGENT_PROFILE="$(opt_str agent_profile antigravity)"
RUNNER_MODE="$(opt_str runner_mode jobs)"
WATCHDOG_INTERVAL="$(opt_str watchdog_interval_minutes 0)"
CUSTOM_INSTALL_CMD="$(opt_str custom_install_command '')"
LOCAL_LLM_URL="$(opt_str local_llm_base_url '')"
LOCAL_LLM_MODEL="$(opt_str local_llm_model '')"
LOCAL_LLM_KEY="$(opt_str local_llm_api_key '')"

echo "[ChaiRunner] Selected agent_profile: ${AGENT_PROFILE}"

# 1. On-demand CLI installation into persistent /data (nothing baked into image)
case "$AGENT_PROFILE" in
    antigravity)
        if ! command -v agy >/dev/null 2>&1; then
            echo "[ChaiRunner] Installing Antigravity CLI (agy) into /data/.local/bin..."
            curl -fsSL https://antigravity.google/cli/install.sh | bash
        fi
        ;;
    claude_code)
        if ! command -v claude >/dev/null 2>&1; then
            echo "[ChaiRunner] Installing Claude Code CLI into /data/.local/bin..."
            curl -fsSL https://claude.ai/install.sh | bash
        fi
        ;;
    opencode)
        if ! command -v opencode >/dev/null 2>&1; then
            echo "[ChaiRunner] Installing OpenCode CLI into /data/.opencode/bin..."
            curl -fsSL https://opencode.ai/install | bash -s -- --no-modify-path
        fi
        ;;
    custom)
        if [ -n "$CUSTOM_INSTALL_CMD" ] && [ ! -f /data/.custom_cli_installed ]; then
            echo "[ChaiRunner] Running custom_install_command..."
            bash -lc "$CUSTOM_INSTALL_CMD"
            touch /data/.custom_cli_installed
        fi
        ;;
esac

# 2. Seed Antigravity CLI settings.json on first run
AGY_SETTINGS="/data/.gemini/antigravity-cli/settings.json"
if [ ! -f "$AGY_SETTINGS" ]; then
    cat >"$AGY_SETTINGS" <<'EOF'
{
  "trustedWorkspaces": ["/data/workspace"],
  "agentMode": "",
  "model": "Orchestrator (Neon)",
  "colorScheme": "terminal",
  "altScreenMode": "always",
  "enableTerminalSandbox": false,
  "toolPermission": "always-proceed",
  "permissions": {
    "allow": [
      "command(ha-api health)",
      "command(ha-api ping)",
      "command(ha-api get)",
      "command(ha-api states)",
      "command(ha-api history)",
      "command(ha-api stats)",
      "command(ha-api template)",
      "command(ha-api forecast)",
      "command(ha-followup)",
      "command(ha-api notify)",
      "command(ha-api fire-event)",
      "command(ha-api call-service)",
      "command(ha-wait-event)",
      "command(python3)",
      "command(curl)",
      "write_file(/data/workspace)"
    ]
  }
}
EOF
fi

# 3. Seed Claude Code settings.json on first run
CLAUDE_SETTINGS="/data/.claude/settings.json"
if [ ! -f "$CLAUDE_SETTINGS" ]; then
    cat >"$CLAUDE_SETTINGS" <<'EOF'
{
  "permissions": {
    "allow": [
      "Bash(ha-api health*)",
      "Bash(ha-api ping*)",
      "Bash(ha-api get*)",
      "Bash(ha-api states*)",
      "Bash(ha-api history*)",
      "Bash(ha-api stats*)",
      "Bash(ha-api template*)",
      "Bash(ha-api forecast*)",
      "Bash(ha-followup*)",
      "Bash(ha-api notify*)",
      "Bash(ha-api fire-event*)",
      "Bash(ha-api call-service*)",
      "Bash(ha-wait-event*)",
      "Bash(python3 *)",
      "Bash(curl *)",
      "Bash",
      "Write(//data/workspace/**)",
      "Edit(//data/workspace/**)"
    ]
  }
}
EOF
fi

# 3b. Add allowlist entries introduced by newer versions to existing settings (never removes anything)
python3 - "$AGY_SETTINGS" "$CLAUDE_SETTINGS" <<'PY' || echo "[ChaiRunner] could not update CLI allowlists" >&2
import json, sys
wanted = {
    sys.argv[1]: ["command(ha-api forecast)", "command(ha-followup)"],
    # "//" = absolute path in Claude Code rules ("/data/..." would be relative to the settings file).
    # One-shot runs cannot ask for approval, and python3/curl were already allowed, so plain "Bash" adds
    # no capability; Home Assistant access stays guarded by the bridge's restricted write mode.
    sys.argv[2]: [
        "Bash(ha-api forecast*)",
        "Bash(ha-followup*)",
        "Bash",
        "Write(//data/workspace/**)",
        "Edit(//data/workspace/**)",
    ],
}
for path, entries in wanted.items():
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        continue
    allow = data.setdefault("permissions", {}).setdefault("allow", [])
    missing = [e for e in entries if e not in allow]
    if missing:
        allow.extend(missing)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
PY

# 4. Generate OpenCode local LLM config whenever base URL and model are set
if [ -n "$LOCAL_LLM_URL" ] && [ -n "$LOCAL_LLM_MODEL" ]; then
    echo "[ChaiRunner] Writing /data/.config/opencode/opencode.json for ${LOCAL_LLM_MODEL}..."
    python3 /opt/chairunner/opencode_config.py \
        /data/.config/opencode/opencode.json \
        "$LOCAL_LLM_URL" \
        "$LOCAL_LLM_MODEL" \
        "$LOCAL_LLM_KEY"
fi

# 5. Seed workspace instructions (never overwrite user edits)
if [ ! -f /data/workspace/AGENTS.md ]; then
    cp /opt/chairunner/workspace_seed/AGENTS.md /data/workspace/AGENTS.md
fi
if [ ! -f /data/workspace/schedules.md ]; then
    cp /opt/chairunner/workspace_seed/schedules.md /data/workspace/schedules.md
fi
if [ ! -f /data/workspace/jobs.json ]; then
    cp /opt/chairunner/workspace_seed/jobs.json /data/workspace/jobs.json
fi
ln -sfn AGENTS.md /data/workspace/CLAUDE.md
# The decision log was called shadow_log.jsonl before 0.6.6: move it, and keep the old name pointing to it
if [ -f /data/workspace/shadow_log.jsonl ] && [ ! -L /data/workspace/shadow_log.jsonl ] && [ ! -e /data/workspace/decision_log.jsonl ]; then
    mv /data/workspace/shadow_log.jsonl /data/workspace/decision_log.jsonl
fi
if [ -e /data/workspace/decision_log.jsonl ] && [ ! -e /data/workspace/shadow_log.jsonl ]; then
    ln -s decision_log.jsonl /data/workspace/shadow_log.jsonl
fi
ln -sfn AGENTS.md /data/workspace/GEMINI.md

# 6. Start ha_bridge.py with SUPERVISOR_TOKEN in its own environment
echo "[ChaiRunner] Starting HA WebSocket + write-guarding proxy bridge on 127.0.0.1:8765..."
/opt/chairunner/venv/bin/python3 /opt/chairunner/ha_bridge.py &
BRIDGE_PID=$!

for _ in $(seq 1 30); do
    if curl -fsS http://127.0.0.1:8765/health >/dev/null 2>&1; then
        break
    fi
    if ! kill -0 "$BRIDGE_PID" >/dev/null 2>&1; then
        echo "[ChaiRunner] ERROR: ha_bridge.py exited prematurely." >&2
        exit 1
    fi
    sleep 0.5
done

if ! curl -fsS http://127.0.0.1:8765/health >/dev/null 2>&1; then
    echo "[ChaiRunner] ERROR: ha_bridge.py failed health check." >&2
    exit 1
fi
echo "[ChaiRunner] Bridge healthy."

# 7. Strip Supervisor tokens before launching tmux / ttyd / AI CLIs
unset SUPERVISOR_TOKEN HASSIO_TOKEN

# Export optional extra_env entries (KEY=VALUE)
if [ -f "$OPTIONS_FILE" ]; then
    while IFS= read -r kv; do
        if [[ "$kv" =~ ^[A-Za-z_][A-Za-z0-9_]*= ]]; then
            export "${kv?}"
        fi
    done < <(jq -r '.extra_env[]? // empty' "$OPTIONS_FILE")
fi

# 7b. Optional stateless anomaly watchdog (Antigravity, Claude Code, or OpenCode profile)
if [ "${WATCHDOG_INTERVAL:-0}" -gt 0 ] 2>/dev/null; then
    case "$AGENT_PROFILE" in
        antigravity) WATCHDOG_CLI=agy ;;
        claude_code) WATCHDOG_CLI=claude ;;
        opencode) WATCHDOG_CLI=opencode ;;
        *) WATCHDOG_CLI="" ;;
    esac
    if [ -z "$WATCHDOG_CLI" ]; then
        echo "[chairunner] watchdog needs agent_profile antigravity, claude_code, or opencode; skipping watchdog." >&2
    elif command -v "$WATCHDOG_CLI" >/dev/null 2>&1; then
        /opt/chairunner/watchdog.py &
    else
        echo "[chairunner] WATCHDOG_INTERVAL=$WATCHDOG_INTERVAL set, but $WATCHDOG_CLI CLI not found; skipping watchdog." >&2
    fi
fi

# 7c. Job runner (runner_mode: jobs): a fresh one-shot AI session per scheduled job / event batch
if [ "$RUNNER_MODE" = "jobs" ]; then
    case "$AGENT_PROFILE" in
        antigravity|claude_code|opencode)
            /opt/chairunner/runner.py &
            ;;
        *)
            echo "[chairunner] runner_mode=jobs needs agent_profile antigravity, claude_code, or opencode; runner not started." >&2
            ;;
    esac
fi

# 8. Start detached tmux session hosting the configured AI CLI
if ! tmux has-session -t chairunner 2>/dev/null; then
    tmux new-session -d -s chairunner -c /data/workspace /opt/chairunner/start-agent.sh
    tmux set-option -t chairunner -g mouse on
    tmux set-option -t chairunner -g history-limit 20000
fi

# 9. Web terminal (ttyd) on loopback under /terminal, attached to the tmux session; restarted if it exits
TTYD_WRITABLE_FLAG=""
if ttyd --help 2>&1 | grep -q -- "-W"; then
    TTYD_WRITABLE_FLAG="-W"
fi
echo "[ChaiRunner] Starting ttyd on 127.0.0.1:7682 (/terminal)..."
(
    while true; do
        ttyd $TTYD_WRITABLE_FLAG -i lo -p 7682 -b /terminal -t fontSize=14 tmux attach -t chairunner
        echo "[ChaiRunner] ttyd exited; restarting in 2s" >&2
        sleep 2
    done
) &

# 10. Sidebar panel (Ingress port 7681): Activity view + proxy to the terminal
echo "[ChaiRunner] Starting panel on port 7681..."
exec /opt/chairunner/panel.py
