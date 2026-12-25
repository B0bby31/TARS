# syntax=docker/dockerfile:1
#
# Kubernetes / Helm / Kustomize / Container Ops Hands image for tars-k8s-ops.
# Ships pinned kubectl, helm, kustomize, kubeconform, yq, hadolint, plus
# shellcheck and yamllint for offline manifest, chart, Dockerfile, and script
# validation.
#
# Excluded by design: Go compiler, PostgreSQL, Node, Chromium.

ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE} AS hands-bin

FROM --platform=$BUILDPLATFORM debian:trixie-slim AS cli-fetcher

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
ARG KUBECTL_VERSION="v1.32.3"
ARG HELM_VERSION="v3.17.2"
ARG KUSTOMIZE_VERSION="v5.6.0"
ARG KUBECONFORM_VERSION="v0.6.7"
ARG YQ_VERSION="v4.45.1"
ARG HADOLINT_VERSION="v2.12.0"

RUN set -eu; \
    case "${TARGETARCH}" in \
        amd64) HADOLINT_ARCH="x86_64" ;; \
        arm64) HADOLINT_ARCH="arm64" ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    mkdir -p /tmp/cli /out; \
    curl -fsSL -o /out/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSL -o /tmp/cli/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256"; \
    echo "$(cat /tmp/cli/kubectl.sha256)  /out/kubectl" | sha256sum -c -; \
    curl -fsSL -o /tmp/cli/helm.tar.gz "https://get.helm.sh/helm-${HELM_VERSION}-linux-${TARGETARCH}.tar.gz"; \
    curl -fsSL -o /tmp/cli/helm.tar.gz.sha256 "https://get.helm.sh/helm-${HELM_VERSION}-linux-${TARGETARCH}.tar.gz.sha256sum"; \
    echo "$(cut -d' ' -f1 /tmp/cli/helm.tar.gz.sha256)  /tmp/cli/helm.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/cli/helm.tar.gz -C /tmp/cli "linux-${TARGETARCH}/helm"; \
    mv "/tmp/cli/linux-${TARGETARCH}/helm" /out/helm; \
    curl -fsSL -o /tmp/cli/kustomize.tar.gz "https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize%2F${KUSTOMIZE_VERSION}/kustomize_${KUSTOMIZE_VERSION}_linux_${TARGETARCH}.tar.gz"; \
    tar -xzf /tmp/cli/kustomize.tar.gz -C /out kustomize; \
    curl -fsSL -o /tmp/cli/kubeconform.tar.gz "https://github.com/yannh/kubeconform/releases/download/${KUBECONFORM_VERSION}/kubeconform-linux-${TARGETARCH}.tar.gz"; \
    tar -xzf /tmp/cli/kubeconform.tar.gz -C /out kubeconform; \
    curl -fsSL -o /out/yq "https://github.com/mikefarah/yq/releases/download/${YQ_VERSION}/yq_linux_${TARGETARCH}"; \
    curl -fsSL -o /out/hadolint "https://github.com/hadolint/hadolint/releases/download/${HADOLINT_VERSION}/hadolint-Linux-${HADOLINT_ARCH}"; \
    chmod 0555 /out/kubectl /out/helm /out/kustomize /out/kubeconform /out/yq /out/hadolint; \
    rm -rf /tmp/cli

FROM debian:trixie-slim AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        diffutils \
        gh \
        git \
        jq \
        make \
        ripgrep \
        shellcheck \
        yamllint \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/sbin/groupadd --gid 1000 hands \
    && /usr/sbin/useradd --uid 1000 --gid 1000 --create-home --home-dir /home/hands --shell /bin/bash hands \
    && mkdir -p /workspace /home/hands/.config/helm /home/hands/.local/share/helm \
    && chown -R 1000:1000 /workspace /home/hands

COPY --from=hands-bin --chmod=0555 /usr/local/bin/tars-hands /usr/local/bin/tars-hands
COPY --from=cli-fetcher --chmod=0555 /out/kubectl /usr/local/bin/kubectl
COPY --from=cli-fetcher --chmod=0555 /out/helm /usr/local/bin/helm
COPY --from=cli-fetcher --chmod=0555 /out/kustomize /usr/local/bin/kustomize
COPY --from=cli-fetcher --chmod=0555 /out/kubeconform /usr/local/bin/kubeconform
COPY --from=cli-fetcher --chmod=0555 /out/yq /usr/local/bin/yq
COPY --from=cli-fetcher --chmod=0555 /out/hadolint /usr/local/bin/hadolint

ENV HOME="/home/hands" \
    PATH="/usr/local/bin:/usr/bin:/bin" \
    HELM_CACHE_HOME="/tmp/helm/cache" \
    HELM_CONFIG_HOME="/home/hands/.config/helm" \
    HELM_DATA_HOME="/home/hands/.local/share/helm" \
    KUBECONFIG="/tmp/kubeconfig" \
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
