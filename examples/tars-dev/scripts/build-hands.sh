#!/usr/bin/env bash
# Build the five specialized Hands container images for examples/tars-dev.
#
# Environment variables:
#   REGISTRY     Image registry prefix (default: ghcr.io/b0bby31/tars)
#   TAG          Image tag (default: latest)
#   HANDS_IMAGE  Base tars-hands image supplying /usr/local/bin/tars-hands
#   PLATFORM     Target platform(s) passed to docker buildx (optional)
#   KIND_CLUSTER kind cluster name when using --kind-load (default: kind)
#
# Flags:
#   --push       Push images after building (uses docker buildx build --push)
#   --kind-load  Load built images into a local kind cluster
#   --only NAME  Build only one image (hands-readonly, hands-go-dev,
#                hands-k8s-ops, hands-web-qa, hands-spec-docs)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
REGISTRY="${REGISTRY:-ghcr.io/b0bby31/tars}"
TAG="${TAG:-latest}"
HANDS_IMAGE="${HANDS_IMAGE:-${REGISTRY}/tars-hands:${TAG}}"
PLATFORM="${PLATFORM:-}"
KIND_CLUSTER="${KIND_CLUSTER:-kind}"
PUSH=false
KIND_LOAD=false
ONLY=""

IMAGES=(
  hands-readonly
  hands-go-dev
  hands-k8s-ops
  hands-web-qa
  hands-spec-docs
)

while [[ $# -gt 0 ]]; do
  case "$1" in
    --push)
      PUSH=true
      shift
      ;;
    --kind-load)
      KIND_LOAD=true
      shift
      ;;
    --only)
      ONLY="${2:-}"
      if [[ -z "${ONLY}" ]]; then
        echo "error: --only requires an image name" >&2
        exit 2
      fi
      shift 2
      ;;
    -h|--help)
      sed -n '2,15p' "$0"
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ "${PUSH}" == "true" && "${KIND_LOAD}" == "true" ]]; then
  echo "error: --push and --kind-load cannot be combined" >&2
  exit 2
fi

if [[ -n "${ONLY}" ]]; then
  found=false
  for name in "${IMAGES[@]}"; do
    if [[ "${name}" == "${ONLY}" ]]; then
      found=true
      break
    fi
  done
  if [[ "${found}" != "true" ]]; then
    echo "error: unknown image '${ONLY}' (expected one of: ${IMAGES[*]})" >&2
    exit 2
  fi
  IMAGES=("${ONLY}")
fi

for name in "${IMAGES[@]}"; do
  dockerfile="${ROOT_DIR}/examples/tars-dev/containers/${name}.Dockerfile"
  ref="${REGISTRY}/${name}:${TAG}"
  echo "==> Building ${ref} from ${dockerfile}"

  args=(
    -f "${dockerfile}"
    --build-arg "HANDS_IMAGE=${HANDS_IMAGE}"
    -t "${ref}"
  )
  if [[ -n "${PLATFORM}" ]]; then
    args+=(--platform "${PLATFORM}")
  fi

  if [[ "${PUSH}" == "true" ]]; then
    docker buildx build "${args[@]}" --push "${ROOT_DIR}"
  else
    docker buildx build "${args[@]}" --load "${ROOT_DIR}"
    if [[ "${KIND_LOAD}" == "true" ]]; then
      echo "==> Loading ${ref} into kind cluster '${KIND_CLUSTER}'"
      kind load docker-image --name "${KIND_CLUSTER}" "${ref}"
    fi
  fi
done

echo "Done: built ${#IMAGES[@]} image(s)."
