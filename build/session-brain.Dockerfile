# syntax=docker/dockerfile:1
#
# The Brain of a session sandbox: tars-brain-runner as an ACP relay, and one
# harness. Targets:
#   e2e     the scripted fake harness; no model credentials
#   claude  claude-agent-acp and the Claude CLI (the default)

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.su[m] ./
COPY cmd/tars-brain-runner/ ./cmd/tars-brain-runner/
COPY cmd/tars-fake-harness/ ./cmd/tars-fake-harness/
COPY pkg/contract/ ./pkg/contract/
COPY internal/acp/ ./internal/acp/
COPY internal/relay/ ./internal/relay/
COPY internal/resulttool/ ./internal/resulttool/
COPY internal/fakeharness/ ./internal/fakeharness/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-session-brain-${TARGETARCH},target=/root/.cache/go-build \
    --mount=type=cache,id=go-mod-session-brain,target=/go/pkg/mod \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/tars-brain-runner ./cmd/tars-fake-harness


FROM --platform=$BUILDPLATFORM debian:trixie-slim AS claude-fetcher

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
ARG CLAUDE_ACP_VERSION="0.118.1"
# SHA-256 of the release archives; change them with the version.
ARG CLAUDE_ACP_SHA256_AMD64="803c87cf98d0b4e2b2ac14bf7d29b8c95618df77f6be6bf6b6d1170ec6b568d3"
ARG CLAUDE_ACP_SHA256_ARM64="fe94ba58d0057920098b038c367af9ccf8bdc129cdaaf4f158876b22a54907bb"

RUN set -eu; \
    case "${TARGETARCH}" in \
        amd64) arch="x64"; sha="${CLAUDE_ACP_SHA256_AMD64}" ;; \
        arm64) arch="arm64"; sha="${CLAUDE_ACP_SHA256_ARM64}" ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    url="https://github.com/agentclientprotocol/claude-agent-acp/releases/download/v${CLAUDE_ACP_VERSION}/claude-agent-acp-linux-${arch}.tar.gz"; \
    curl -fsSL -o /tmp/acp.tar.gz "${url}"; \
    echo "${sha}  /tmp/acp.tar.gz" | sha256sum -c -; \
    mkdir -p /out; \
    tar -xzf /tmp/acp.tar.gz -C /out claude-agent-acp claude; \
    chmod 0555 /out/claude-agent-acp /out/claude; \
    rm /tmp/acp.tar.gz


FROM gcr.io/distroless/cc-debian13:nonroot AS runtime-base

# HOME and /tmp are emptyDir volumes in the sandbox; the root is read-only.
ENV HOME="/home/brain" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    TARS_WORKSPACE_DIR="/workspace" \
    TARS_RESULT_SOCKET="/tmp/tars-result.sock"

WORKDIR /home/brain

COPY --from=builder --chown=65532:65532 --chmod=0555 /out/tars-brain-runner /usr/local/bin/tars-brain-runner

USER 65532:65532

ENTRYPOINT ["/usr/local/bin/tars-brain-runner"]


FROM runtime-base AS e2e

COPY --from=builder --chown=65532:65532 --chmod=0555 /out/tars-fake-harness /usr/local/bin/tars-fake-harness

CMD ["relay", "/usr/local/bin/tars-fake-harness"]


# Must stay the last stage: an untargeted build uses it.
FROM runtime-base AS claude

# The adapter looks for the CLI beside itself. Neither updates itself here.
ENV CLAUDE_CODE_EXECUTABLE="/usr/local/bin/claude" \
    DISABLE_AUTOUPDATER="1"

COPY --from=claude-fetcher --chown=65532:65532 --chmod=0555 /out/claude-agent-acp /usr/local/bin/claude-agent-acp
COPY --from=claude-fetcher --chown=65532:65532 --chmod=0555 /out/claude /usr/local/bin/claude

CMD ["relay", "/usr/local/bin/claude-agent-acp"]
