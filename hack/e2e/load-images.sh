#!/usr/bin/env bash
# Preload images under the exact registry, repository and tag used by the workloads.
set -euo pipefail
set -f

images=("${OPERATOR_IMAGE:?}")
if [[ "$KIND_SUITE" == upgrade ]]; then
  images+=("${E2E_UPGRADE_IMAGE:?}")
fi
# KIND_LOAD_IMAGES is a whitespace-separated list of exact Docker references.
for ref in ${KIND_LOAD_IMAGES:-}; do
  images+=("$ref")
done

for ref in "${images[@]}"; do
  docker image inspect -- "$ref" >/dev/null
done
case "$KIND_SUITE" in
  install|network|adopt|adopt-edit|upgrade)
    if docker image inspect -- "$E2E_NETWORK_IMAGE" >/dev/null 2>&1; then
      images+=("$E2E_NETWORK_IMAGE")
    fi
    ;;
esac
kind load docker-image --name "${KIND_CLUSTER_NAME:?}" -- "${images[@]}"
