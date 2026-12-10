FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    git \
    jq \
    procps \
    tmux \
    ttyd \
    unzip \
    zstd \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/chairunner/venv \
    && /opt/chairunner/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/chairunner/venv/bin/pip install --no-cache-dir aiohttp

COPY rootfs/ /

RUN chmod +x \
    /opt/chairunner/run.sh \
    /opt/chairunner/start-agent.sh \
    /opt/chairunner/ha_bridge.py \
    /opt/chairunner/ha_api.py \
    /opt/chairunner/wait_for_ha_event.py \
    && ln -sfn /opt/chairunner/ha_api.py /usr/local/bin/ha-api \
    && ln -sfn /opt/chairunner/wait_for_ha_event.py /usr/local/bin/ha-wait-event

WORKDIR /data/workspace

CMD ["/opt/chairunner/run.sh"]
