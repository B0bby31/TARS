# syntax=docker/dockerfile:1
#
# API Spec, Codegen & Docs Hands image for tars-spec-docs.
# Ships Go 1.26 (CGO_ENABLED=0, no gcc toolchain) to run hack/typegen and
# pkg/api + pkg/agui tests, vacuum for OpenAPI linting, yq, and Python with
# jsonschema/pyyaml for schema validation.
#
# Excluded by design: gcc/CGO, PostgreSQL, kubectl, helm, Node, Chromium.

ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE} AS hands-bin

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS go-tools

ARG TARGETARCH
ENV GOBIN=/out \
    CGO_ENABLED=0

RUN mkdir -p /out \
    && GOOS=linux GOARCH=${TARGETARCH} go install github.com/daveshanley/vacuum@v0.16.8 \
    && chmod 0555 /out/vacuum

FROM golang:1.26-bookworm AS go-dist

FROM --platform=$BUILDPLATFORM debian:trixie-slim AS cli-fetcher

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
ARG YQ_VERSION="v4.45.1"

RUN set -eu; \
    case "${TARGETARCH}" in \
        amd64|arm64) ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    mkdir -p /out; \
    curl -fsSL -o /out/yq "https://github.com/mikefarah/yq/releases/download/${YQ_VERSION}/yq_linux_${TARGETARCH}"; \
    chmod 0555 /out/yq

FROM debian:trixie-slim AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        gh \
        git \
        jq \
        make \
        python3 \
        python3-jsonschema \
        python3-yaml \
        ripgrep \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/sbin/groupadd --gid 1000 hands \
    && /usr/sbin/useradd --uid 1000 --gid 1000 --create-home --home-dir /home/hands --shell /bin/bash hands \
    && mkdir -p /workspace /home/hands/go/pkg/mod \
    && chown -R 1000:1000 /workspace /home/hands

COPY --from=hands-bin --chmod=0555 /usr/local/bin/tars-hands /usr/local/bin/tars-hands
COPY --from=go-dist /usr/local/go /usr/local/go
COPY --from=go-tools --chmod=0555 /out/vacuum /usr/local/bin/vacuum
COPY --from=cli-fetcher --chmod=0555 /out/yq /usr/local/bin/yq

ENV HOME="/home/hands" \
    PATH="/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin" \
    CGO_ENABLED="0" \
    GOPATH="/home/hands/go" \
    GOCACHE="/tmp/go-build" \
    GOMODCACHE="/home/hands/go/pkg/mod" \
    TMPDIR="/tmp" \
    WORKSPACE_ROOT="/workspace" \
    REPO_DIR="/workspace" \
    MCP_HOST="0.0.0.0" \
    MCP_PORT="8000" \
    MCP_PATH="/mcp" \
    COMMAND_TIMEOUT_SECONDS="300" \
    MAX_OUTPUT_BYTES="262144"

USER 1000:1000

WORKDIR /workspace

EXPOSE 8000 8001

ENTRYPOINT ["/usr/local/bin/tars-hands"]
