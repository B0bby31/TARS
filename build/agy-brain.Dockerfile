# syntax=docker/dockerfile:1
#
# The Brain of a session sandbox with the agy harness: tars-brain-runner as
# an ACP relay in front of "agy acp". An init container of the same image
# runs "seed-home" first, which builds $HOME from the OAuth bundle and the
# profile's configuration; without it agy finds no settings and does not
# start. See docs/architecture/components/brain.md.

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS runner-builder

WORKDIR /src
COPY go.mod go.su[m] ./
COPY cmd/tars-brain-runner/ ./cmd/tars-brain-runner/
# What a profile configures through files (stdlib-only package).
COPY pkg/contract/ ./pkg/contract/
# The relay: the envelope, and reading the harness's ACP lines.
COPY internal/acp/ ./internal/acp/
COPY internal/relay/ ./internal/relay/
# The result tool, an MCP server the harness starts.
COPY internal/resulttool/ ./internal/resulttool/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-brain-runner-${TARGETARCH},target=/root/.cache/go-build \
    --mount=type=cache,id=go-mod-brain-runner,target=/go/pkg/mod \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/tars-brain-runner ./cmd/tars-brain-runner

COPY build/agy-brain/settings.json /out/app/settings.json
RUN chmod 0755 /out/app \
    && chmod 0444 /out/app/settings.json


FROM --platform=$BUILDPLATFORM debian:trixie-slim AS agy-fetcher

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        jq \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
ARG AGY_MANIFEST_BASE_URL="https://antigravity-cli-auto-updater-974169037036.us-central1.run.app"
ARG AGY_DOWNLOAD_URL=""
ARG AGY_SHA512=""

RUN set -eu; \
    mkdir -p /tmp/agy /out; \
    if [ -n "${AGY_DOWNLOAD_URL}" ]; then \
        if [ -z "${AGY_SHA512}" ]; then \
            echo "AGY_SHA512 is required when AGY_DOWNLOAD_URL is set" >&2; \
            exit 1; \
        fi; \
        url="${AGY_DOWNLOAD_URL}"; \
        sha512="${AGY_SHA512}"; \
    else \
        case "${TARGETARCH}" in \
            amd64|arm64) ;; \
            *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
        esac; \
        manifest_url="${AGY_MANIFEST_BASE_URL}/manifests/linux_${TARGETARCH}.json"; \
        manifest_json="$(curl -fsSL "${manifest_url}")"; \
        url="$(printf '%s' "${manifest_json}" | jq -er '.url')"; \
        sha512="$(printf '%s' "${manifest_json}" | jq -er '.sha512')"; \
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


FROM gcr.io/distroless/cc-debian13:nonroot

# HOME and /tmp are emptyDir volumes in the sandbox; the root is read-only.
ENV HOME="/home/brain" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    TARS_WORKSPACE_DIR="/workspace" \
    TARS_RESULT_SOCKET="/tmp/tars-result.sock" \
    AGY_CLI_DISABLE_AUTO_UPDATE="true" \
    BRAIN_SETTINGS_FILE="/app/settings.json" \
    BRAIN_AGY_BIN="/usr/local/bin/agy"

WORKDIR /home/brain

COPY --from=runner-builder --chown=65532:65532 --chmod=0555 /out/tars-brain-runner /usr/local/bin/tars-brain-runner
COPY --from=runner-builder --chown=65532:65532 /out/app /app
COPY --from=agy-fetcher --chown=65532:65532 --chmod=0555 /out/agy /usr/local/bin/agy

USER 65532:65532

ENTRYPOINT ["/usr/local/bin/tars-brain-runner"]

# The settings are the ones seed-home rendered: the image's, tightened by
# the profile. "--settings" puts them above anything else agy would read.
CMD ["relay", "/usr/local/bin/agy", "--settings", "/home/brain/.gemini/antigravity-cli/settings.json", "acp", "--disable-telemetry"]
