# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.su[m] ./
RUN go mod download

COPY cmd/tars-orchestrator/ ./cmd/tars-orchestrator/
COPY pkg/ ./pkg/
COPY internal/ ./internal/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-orchestrator-${TARGETARCH},target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/tars-orchestrator ./cmd/tars-orchestrator



FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=builder --chown=65532:65532 --chmod=0555 /out/tars-orchestrator /usr/local/bin/tars-orchestrator

USER 65532:65532

EXPOSE 8080 8081

ENTRYPOINT ["/usr/local/bin/tars-orchestrator"]
