FROM python:3.13-slim-trixie

LABEL org.opencontainers.image.title="ChaiRunner" \
      org.opencontainers.image.description="Guarded Home Assistant REST/WebSocket to AI CLI bridge (Antigravity, Claude Code, OpenCode, or custom)" \
      org.opencontainers.image.vendor="cputoaster" \
      org.opencontainers.image.authors="cputoaster" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.url="https://github.com/cputoaster/chairunner" \
      org.opencontainers.image.source="https://github.com/cputoaster/chairunner" \
      org.opencontainers.image.documentation="https://github.com/cputoaster/chairunner/blob/main/chairunner/DOCS.md"

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    git \
    jq \
    procps \
    tmux \
    unzip \
    zstd \
    && rm -rf /var/lib/apt/lists/*

RUN arch="$(uname -m)" \
    && case "$arch" in \
        aarch64|arm64) ttyd_bin="ttyd.aarch64"; ttyd_sha="b38acadd89d1d396a0f5649aa52c539edbad07f4bc7348b27b4f4b7219dd4165" ;; \
        x86_64|amd64) ttyd_bin="ttyd.x86_64"; ttyd_sha="8a217c968aba172e0dbf3f34447218dc015bc4d5e59bf51db2f2cd12b7be4f55" ;; \
        *) echo "Unsupported arch: $arch" >&2; exit 1 ;; \
    esac \
    && curl -fsSL -o /usr/local/bin/ttyd "https://github.com/tsl0922/ttyd/releases/download/1.7.7/${ttyd_bin}" \
    && echo "${ttyd_sha}  /usr/local/bin/ttyd" | sha256sum -c - \
    && chmod +x /usr/local/bin/ttyd

RUN python3 -m venv /opt/chairunner/venv \
    && /opt/chairunner/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/chairunner/venv/bin/pip install --no-cache-dir aiohttp tzdata cryptography

COPY rootfs/ /

RUN chmod +x \
    /opt/chairunner/run.sh \
    /opt/chairunner/start-agent.sh \
    /opt/chairunner/ha_bridge.py \
    /opt/chairunner/ha_api.py \
    /opt/chairunner/wait_for_ha_event.py \
    /opt/chairunner/watchdog.py \
    /opt/chairunner/runner.py \
    /opt/chairunner/panel.py \
    /opt/chairunner/notify.py \
    && ln -sfn /opt/chairunner/ha_api.py /usr/local/bin/ha-api \
    && ln -sfn /opt/chairunner/notify.py /usr/local/bin/fortknox-notify \
    && ln -sfn /opt/chairunner/wait_for_ha_event.py /usr/local/bin/ha-wait-event \
    && printf '#!/bin/sh\nexec /opt/chairunner/runner.py add-followup "$@"\n' > /usr/local/bin/ha-followup \
    && chmod +x /usr/local/bin/ha-followup

WORKDIR /data/workspace

CMD ["/opt/chairunner/run.sh"]
