#!/usr/bin/env bash
set -uo pipefail

export HOME=/data
export PATH="/data/.local/bin:/data/.opencode/bin:/data/bin:/usr/local/bin:/usr/bin:/bin"
cd /data/workspace || exit 1

OPTIONS_FILE="${CHAIRUNNER_OPTIONS_PATH:-/data/options.json}"

opt_str() {
    local key="$1"
    local default="${2:-}"
    if [ -f "$OPTIONS_FILE" ]; then
        jq -r --arg k "$key" --arg d "$default" '.[$k] // $d | if . == null then $d else tostring end' "$OPTIONS_FILE"
    else
        echo "$default"
    fi
}

BOOTSTRAP_PROMPT="Read AGENTS.md (and HOME.md if present) plus schedules.md. Run 'ha-api ping' and 'ha-api health' to verify connectivity, start 'ha-wait-event' as a background task so Home Assistant events wake you, and restore any recurring schedules listed in schedules.md."

while true; do
    PROFILE="$(opt_str agent_profile antigravity)"
    MODEL="$(opt_str model '')"
    AGENT_CMD="$(opt_str agent_command '')"
    RESUME="$(opt_str resume_on_restart false)"
    RUNNER_MODE="$(opt_str runner_mode jobs)"
    LOCAL_LLM_URL="$(opt_str local_llm_base_url '')"
    LOCAL_LLM_MODEL="$(opt_str local_llm_model '')"

    echo "============================================================"
    echo "[ChaiRunner] Profile=${PROFILE} | Model=${MODEL:-default} | Runner=${RUNNER_MODE} | $(date)"
    if [ "$RUNNER_MODE" = "jobs" ]; then
        echo "[ChaiRunner] Jobs and events run as one-shot sessions (runner.py, /data/workspace/jobs.json)."
        echo "[ChaiRunner] This session is for you: it stays idle (no tokens) until you type."
    fi
    echo "============================================================"

    if [ -n "$AGENT_CMD" ]; then
        bash -lc "$AGENT_CMD"
        RC=$?
    elif [ "$PROFILE" = "antigravity" ]; then
        while ! agy login --status >/dev/null 2>&1; do
            echo ""
            echo "[ChaiRunner] Antigravity CLI is not signed in yet."
            echo "[ChaiRunner] Follow the URL below in your browser and paste the code:"
            echo ""
            agy login --no-browser || true
            sleep 2
        done

        ARGS=(--remote-control)
        if [ -n "$MODEL" ] && [[ "$MODEL" != */* ]] && [[ ! "$MODEL" =~ ^(sonnet|haiku|opus|default|best)$ ]]; then
            ARGS+=(--model "$MODEL")
        fi
        if [ "$RESUME" = "true" ]; then
            ARGS+=(--continue)
        elif [ "$RUNNER_MODE" != "jobs" ]; then
            clear
            # agy --remote-control ignores -i on startup, so inject bootstrap once RC is ready
            (
                for _ in $(seq 1 45); do
                    if tmux capture-pane -p -t chairunner 2>/dev/null | grep -q "Remote control on"; then
                        sleep 2
                        tmux send-keys -t chairunner -l "$BOOTSTRAP_PROMPT"
                        tmux send-keys -t chairunner Enter
                        exit 0
                    fi
                    sleep 1
                done
            ) &
            BOOTSTRAP_PID=$!
        fi
        agy "${ARGS[@]}"
        RC=$?
        if [ -n "${BOOTSTRAP_PID:-}" ]; then
            kill "$BOOTSTRAP_PID" >/dev/null 2>&1 || true
            unset BOOTSTRAP_PID
        fi
    elif [ "$PROFILE" = "claude_code" ]; then
        while ! claude auth status >/dev/null 2>&1; do
            echo ""
            echo "[ChaiRunner] Claude Code is not signed in yet."
            echo "[ChaiRunner] Follow the URL below in your browser and paste the code:"
            echo ""
            claude auth login || true
            sleep 2
        done

        ARGS=(--remote-control chairunner)
        if [ -n "$MODEL" ] && [[ "$MODEL" != gemini-* ]] && [[ "$MODEL" != */* ]]; then
            ARGS+=(--model "$MODEL")
        fi
        if [ "$RESUME" = "true" ]; then
            ARGS+=(--continue)
        fi
        if [ "$RUNNER_MODE" != "jobs" ]; then
            ARGS+=("$BOOTSTRAP_PROMPT")
        fi
        claude "${ARGS[@]}"
        RC=$?
    elif [ "$PROFILE" = "opencode" ]; then
        ARGS=(/data/workspace)
        if [ -z "$LOCAL_LLM_URL" ] || [ -z "$LOCAL_LLM_MODEL" ]; then
            if [ -n "$MODEL" ] && [[ "$MODEL" == */* ]]; then
                ARGS+=(--model "$MODEL")
            fi
        fi
        opencode "${ARGS[@]}"
        RC=$?
    else
        echo "[ChaiRunner] Profile '${PROFILE}' requires agent_command to be set."
        echo "[ChaiRunner] Dropping to interactive bash shell."
        bash
        RC=$?
    fi

    echo ""
    echo "[ChaiRunner] Agent exited with code ${RC}. Restarting in 10s (Ctrl+C for shell)..."
    sleep 10 || bash
done
