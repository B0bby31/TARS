# syntax=docker/dockerfile:1
#
# Unified Brain image for session sandboxes: tars-brain-runner as a
# harness-agnostic ACP relay, plus both supported harnesses (claude and agy).
# Targets:
#   e2e      the scripted fake harness; no model credentials
#   unified  claude-agent-acp + claude and agy (the default)

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.su[m] ./
COPY cmd/tars-brain-runner/ ./cmd/tars-brain-runner/
COPY cmd/tars-fake-harness/ ./cmd/tars-fake-harness/
COPY internal/acp/ ./internal/acp/
COPY internal/harness/ ./internal/harness/
COPY internal/relay/ ./internal/relay/
COPY internal/resulttool/ ./internal/resulttool/
COPY internal/fakeharness/ ./internal/fakeharness/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-session-brain-${TARGETARCH},target=/root/.cache/go-build \
    --mount=type=cache,id=go-mod-session-brain,target=/go/pkg/mod \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/tars-brain-runner ./cmd/tars-fake-harness

COPY build/session-brain/settings.json /out/app/settings.json
RUN chmod 0755 /out/app \
    && chmod 0444 /out/app/settings.json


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


FROM --platform=$BUILDPLATFORM debian:trixie-slim AS agy-fetcher

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
# Pinned agy 1.6.4: archive URL and SHA-512 per architecture.
ARG AGY_URL_AMD64="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.4-4620199824064512/linux-x64/cli_linux_x64.tar.gz"
ARG AGY_SHA512_AMD64="ec5844c3130cd78b9ccdb10ec9bf6f6ec960933b4cc3efe7c23c6a80b4635591d2a4b3cc9d8e25c5afe0b60adddca3452cbea67112bade42f09240ad5e1d3272"
ARG AGY_URL_ARM64="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.4-4620199824064512/linux-arm/cli_linux_arm64.tar.gz"
ARG AGY_SHA512_ARM64="4ccca64dd7eb8aafcc0513350f4d7f3b46c71c2a71751eca329a0c492b4c59fe627d9e741786dcba0fb02c70143747392eb1380573ce0629690868afee409265"
ARG AGY_DOWNLOAD_URL=""
ARG AGY_SHA512=""

RUN set -eu; \
    mkdir -p /tmp/agy /out; \
    if [ -n "${AGY_DOWNLOAD_URL}" ]; then \
        url="${AGY_DOWNLOAD_URL}"; \
        sha512="${AGY_SHA512}"; \
    else \
        case "${TARGETARCH}" in \
            amd64) url="${AGY_URL_AMD64}"; sha512="${AGY_SHA512_AMD64}" ;; \
            arm64) url="${AGY_URL_ARM64}"; sha512="${AGY_SHA512_ARM64}" ;; \
            *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
        esac; \
    fi; \
    if [ -z "${url}" ] || [ -z "${sha512}" ]; then \
        echo "agy is downloaded only with a SHA-512 to hold it to" >&2; \
        exit 1; \
    fi; \
    case "${url}" in \
        *.tar.gz*) \
            curl -fsSL -o /tmp/agy/payload.tar.gz "${url}"; \
            actual_sha="$(sha512sum /tmp/agy/payload.tar.gz | cut -d' ' -f1)"; \
            test "${actual_sha}" = "${sha512}"; \
            tar -xzf /tmp/agy/payload.tar.gz -C /tmp/agy antigravity; \
            mv /tmp/agy/antigravity /out/agy; \
            ;; \
        *) \
            curl -fsSL -o /out/agy "${url}"; \
            actual_sha="$(sha512sum /out/agy | cut -d' ' -f1)"; \
            test "${actual_sha}" = "${sha512}"; \
            ;; \
    esac; \
    chmod 0555 /out/agy; \
    rm -rf /tmp/agy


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
FROM runtime-base AS unified

ENV CLAUDE_CODE_EXECUTABLE="/usr/local/bin/claude" \
    DISABLE_AUTOUPDATER="1" \
    AGY_CLI_DISABLE_AUTO_UPDATE="true" \
    BRAIN_SETTINGS_FILE="/app/settings.json" \
    BRAIN_AGY_BIN="/usr/local/bin/agy" \
    BRAIN_CLAUDE_BIN="/usr/local/bin/claude-agent-acp"

COPY --from=builder --chown=65532:65532 /out/app /app
COPY --from=claude-fetcher --chown=65532:65532 --chmod=0555 /out/claude-agent-acp /usr/local/bin/claude-agent-acp
COPY --from=claude-fetcher --chown=65532:65532 --chmod=0555 /out/claude /usr/local/bin/claude
COPY --from=agy-fetcher --chown=65532:65532 --chmod=0555 /out/agy /usr/local/bin/agy

# Runtime harness selection on claim via TARS_HARNESS_CREDENTIAL_URL and
# TARS_SESSION_BUNDLE_URL.
CMD ["relay"]
