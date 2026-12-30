# syntax=docker/dockerfile:1
#
# Minimal read-only Hands image for architect and security-reviewer profiles.
# Ships ONLY git and ripgrep alongside tars-hands: no curl, gh, kubectl, helm,
# compilers, Node, or browser. Paired with HANDS_READ_ONLY=true at runtime.

ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE} AS hands-bin

FROM debian:trixie-slim AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        git \
        ripgrep \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/sbin/groupadd --gid 1000 hands \
    && /usr/sbin/useradd --uid 1000 --gid 1000 --create-home --home-dir /home/hands --shell /bin/bash hands \
    && mkdir -p /workspace \
    && chown -R 1000:1000 /workspace /home/hands

COPY --from=hands-bin --chmod=0555 /usr/local/bin/tars-hands /usr/local/bin/tars-hands

ENV HOME="/home/hands" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    WORKSPACE_ROOT="/workspace" \
    REPO_DIR="/workspace" \
    MCP_HOST="0.0.0.0" \
    MCP_PORT="8000" \
    MCP_PATH="/mcp" \
    HANDS_READ_ONLY="true"

USER 1000:1000

WORKDIR /workspace

EXPOSE 8000

ENTRYPOINT ["/usr/local/bin/tars-hands"]
