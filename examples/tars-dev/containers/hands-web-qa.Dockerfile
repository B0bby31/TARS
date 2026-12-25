# syntax=docker/dockerfile:1
#
# Web / Browser / AG-UI Client QA Hands image for tars-web-qa.
# Inspired by agent-infra/sandbox (Chromium + CDP + VNC desktop + Node.js)
# compartmentalized for frontend/client QA: includes Node 22 for
# test/stockclient (@ag-ui/client), Go 1.26 solely so hack/stock-client.sh
# can build tars-orchestrator locally, Xvnc/openbox/Chromium with CDP on
# 127.0.0.1:9222, and scrot/xdotool for desktop verification.
#
# Excluded by design: kubectl, helm, PostgreSQL.

ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE} AS hands-bin

FROM golang:1.26-bookworm AS go-dist
FROM node:22-bookworm-slim AS node-dist

FROM debian:bookworm-slim AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        chromium \
        curl \
        fonts-dejavu-core \
        gh \
        git \
        jq \
        make \
        openbox \
        ripgrep \
        scrot \
        tigervnc-standalone-server \
        xdotool \
        xterm \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/sbin/groupadd --gid 1000 hands \
    && /usr/sbin/useradd --uid 1000 --gid 1000 --create-home --home-dir /home/hands --shell /bin/bash hands \
    && mkdir -p /workspace /home/hands/.config /home/hands/go/pkg/mod \
    && chown -R 1000:1000 /workspace /home/hands

COPY --from=hands-bin --chmod=0555 /usr/local/bin/tars-hands /usr/local/bin/tars-hands
COPY --from=go-dist /usr/local/go /usr/local/go
COPY --from=node-dist /usr/local/bin/node /usr/local/bin/node
COPY --from=node-dist /usr/local/lib/node_modules /usr/local/lib/node_modules

RUN ln -sf /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -sf /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx

ENV HOME="/home/hands" \
    PATH="/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin" \
    GOPATH="/home/hands/go" \
    GOCACHE="/tmp/go-build" \
    GOMODCACHE="/home/hands/go/pkg/mod" \
    npm_config_cache="/tmp/npm-cache" \
    XDG_CONFIG_HOME="/home/hands/.config" \
    XDG_CACHE_HOME="/tmp/xdg-cache" \
    TMPDIR="/tmp" \
    WORKSPACE_ROOT="/workspace" \
    REPO_DIR="/workspace" \
    MCP_HOST="0.0.0.0" \
    MCP_PORT="8000" \
    MCP_PATH="/mcp" \
    HANDS_DESKTOP="true" \
    HANDS_VIEW_PORT="8001" \
    # Chromium has no sandbox of its own to set up here: the container drops
    # every capability, and the pod/VM is the boundary.
    CHROMIUM_FLAGS="--no-sandbox --disable-dev-shm-usage --disable-gpu --remote-debugging-port=9222" \
    COMMAND_TIMEOUT_SECONDS="600" \
    MAX_OUTPUT_BYTES="262144"

USER 1000:1000

WORKDIR /workspace

EXPOSE 8000 8001

ENTRYPOINT ["/usr/local/bin/tars-hands"]
