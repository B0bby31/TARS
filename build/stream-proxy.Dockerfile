# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.su[m] ./
RUN go mod download

COPY cmd/tars-stream-proxy/ ./cmd/tars-stream-proxy/
COPY internal/streamproxy/ ./internal/streamproxy/
COPY internal/viewtoken/ ./internal/viewtoken/

ARG TARGETARCH

RUN --mount=type=cache,id=go-build-stream-proxy-${TARGETARCH},target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/tars-stream-proxy ./cmd/tars-stream-proxy


FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=builder --chown=65532:65532 --chmod=0555 /out/tars-stream-proxy /usr/local/bin/tars-stream-proxy

USER 65532:65532

EXPOSE 8082

ENTRYPOINT ["/usr/local/bin/tars-stream-proxy"]
