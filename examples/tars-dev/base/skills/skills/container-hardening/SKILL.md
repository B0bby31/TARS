---
name: container-hardening
description: >-
  Author and lint hardened, multi-stage, read-only-root Dockerfiles for TARS
  Hands and Brain images supporting amd64 and arm64.
---

# Container Hardening

Use this workflow when creating or modifying Dockerfiles under `build/` or `examples/*/containers/`.

## Checklist

- [ ] Use multi-stage builds so fetcher/compiler artifacts do not bloat runtime images.
- [ ] Pin external binary versions (`KUBECTL_VERSION`, `HELM_VERSION`, etc.) and verify checksums where upstream publishes them.
- [ ] Support both `amd64` and `arm64` via `ARG TARGETARCH`.
- [ ] Pass `--no-install-recommends` to `apt-get install` and remove `/var/lib/apt/lists/*` in the same layer.
- [ ] Run as a non-root numeric UID:GID (`1000:1000` for Hands, `65532:65532` for Brain).
- [ ] Direct all caches, build artifacts, sockets, and temp dirs to `/home/hands` or `/tmp` so `readOnlyRootFilesystem: true` works seamlessly.
- [ ] Install only the tools required by the target profile role (least-tool compartmentalization).
- [ ] Never bake credentials, `.env` files, or private keys into any layer.

## Lint Command

```sh
hadolint <Dockerfile>
```
And for bundled shell scripts:
```sh
shellcheck <script.sh>
```
