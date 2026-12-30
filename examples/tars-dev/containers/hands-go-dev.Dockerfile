# syntax=docker/dockerfile:1
#
# Go backend Hands image for tars-go-engineer.
# Includes Go 1.26 (with CGO/gcc for `go test -race`), pinned govulncheck and
# staticcheck, and PostgreSQL server/client binaries with a rootless helper
# (tars-pg-ephemeral) for store and multi-replica tests.
#
# Excluded by design: kubectl, helm, Node, Chromium.

ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE} AS hands-bin

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS go-tools

ARG TARGETARCH
ENV GOBIN=/out \
    CGO_ENABLED=0

RUN mkdir -p /out \
    && GOOS=linux GOARCH=${TARGETARCH} go install golang.org/x/vuln/cmd/govulncheck@v1.1.4 \
    && GOOS=linux GOARCH=${TARGETARCH} go install honnef.co/go/tools/cmd/staticcheck@2026.1 \
    && chmod 0555 /out/govulncheck /out/staticcheck

FROM golang:1.26-bookworm AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        gh \
        git \
        jq \
        make \
        postgresql \
        postgresql-client \
        ripgrep \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/sbin/groupadd --gid 1000 hands \
    && /usr/sbin/useradd --uid 1000 --gid 1000 --create-home --home-dir /home/hands --shell /bin/bash hands \
    && mkdir -p /workspace /home/hands/go/pkg/mod /home/hands/go/bin \
    && chown -R 1000:1000 /workspace /home/hands

COPY --from=hands-bin --chmod=0555 /usr/local/bin/tars-hands /usr/local/bin/tars-hands
COPY --from=go-tools --chmod=0555 /out/govulncheck /usr/local/bin/govulncheck
COPY --from=go-tools --chmod=0555 /out/staticcheck /usr/local/bin/staticcheck
COPY --chmod=0555 examples/tars-dev/containers/scripts/tars-pg-ephemeral.sh /usr/local/bin/tars-pg-ephemeral

ENV HOME="/home/hands" \
    PATH="/usr/local/go/bin:/home/hands/go/bin:/usr/local/bin:/usr/bin:/bin" \
    GOPATH="/home/hands/go" \
    GOCACHE="/tmp/go-build" \
    GOMODCACHE="/home/hands/go/pkg/mod" \
    TMPDIR="/tmp" \
    PGHOST="/tmp/pgrun" \
    WORKSPACE_ROOT="/workspace" \
    REPO_DIR="/workspace" \
    MCP_HOST="0.0.0.0" \
    MCP_PORT="8000" \
    MCP_PATH="/mcp" \
    COMMAND_TIMEOUT_SECONDS="600" \
    MAX_OUTPUT_BYTES="262144"

USER 1000:1000

WORKDIR /workspace

EXPOSE 8000 8001

ENTRYPOINT ["/usr/local/bin/tars-hands"]
