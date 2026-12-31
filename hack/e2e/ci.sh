#!/usr/bin/env bash
# Run one matrix entry with the same Kind workflow as a local make e2e-<suite>.
set -euo pipefail

release=config/kube-ovn/release.json
target=$(jq -er '.version | gsub("^\\s+|\\s+$"; "")' "$release")
images=("docker.io/kubeovn/kube-ovn:$target")
case "${KIND_SUITE:?}" in
  chart)
    # Exercise custom namespaces independently of the default install flow.
    export E2E_OPERATOR_NAMESPACE=network-operators E2E_OPERAND_NAMESPACE=network-components
    ;;
  adopt*)
    source=$(python3 hack/e2e/ci.py helm-source)
    images+=("docker.io/kubeovn/kube-ovn:$source")
    export E2E_HELM_CHART="$PWD/dist/upstream/charts/kube-ovn"
    export E2E_HELM_VALUES="$PWD/hack/e2e/adopt-values.yaml"
    ;;
  upgrade)
    source=$(jq -er '(.upgradeFrom // "") | gsub("^\\s+|\\s+$"; "")' "$release")
    if [[ -n "$source" && "$source" != "${target%%-*}" ]]; then
      images+=("docker.io/kubeovn/kube-ovn:$source")
    fi
    export E2E_TARGET_VERSION="$target" E2E_UPGRADE_IMAGE="${OPERATOR_IMAGE:?}"
    export OPERATOR_IMAGE="${E2E_SOURCE_IMAGE:?}"
    ;;
esac

for image in "${images[@]}"; do
  docker pull "$image"
done
if [[ -n "${E2E_NETWORK_IMAGE:-}" ]]; then
  docker pull "$E2E_NETWORK_IMAGE"
fi
export KIND_LOAD_IMAGES="${images[*]}"
make "e2e-$KIND_SUITE"
