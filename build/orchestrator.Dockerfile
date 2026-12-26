# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.su[m] ./
RUN go mod download

COPY cmd/tars-orchestrator/ ./cmd/tars-orchestrator/
COPY pkg/ ./pkg/
COPY internal/orchestrator/ ./internal/orchestrator/
COPY internal/taskstore/ ./internal/taskstore/
COPY internal/mcpserver/ ./internal/mcpserver/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-orchestrator-${TARGETARCH},target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/tars-orchestrator ./cmd/tars-orchestrator

COPY skills/local/policies/default.md /out/app/policies/default.md
RUN chmod 0755 /out/app /out/app/policies \
    && chmod 0444 /out/app/policies/default.md


FROM gcr.io/distroless/static-debian13:nonroot

ENV POLICY_FILE="/app/policies/default.md"

WORKDIR /app

COPY --from=builder --chown=65532:65532 --chmod=0555 /out/tars-orchestrator /usr/local/bin/tars-orchestrator
COPY --from=builder --chown=65532:65532 /out/app /app

USER 65532:65532

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/tars-orchestrator"]
