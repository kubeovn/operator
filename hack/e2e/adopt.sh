#!/usr/bin/env bash
set -euo pipefail

kube=(kubectl --kubeconfig "${KUBECONFIG:?}" --context "${E2E_CONTEXT:?}")
# The legacy Chart's pre-install ImagePullJob needs a platform CRD absent on Kind.
helm install "${E2E_HELM_RELEASE:?}" "${E2E_HELM_CHART:?}" \
  --namespace "${E2E_HELM_NAMESPACE:?}" --create-namespace \
  --kubeconfig "$KUBECONFIG" --kube-context "$E2E_CONTEXT" \
  -f "${E2E_HELM_VALUES:?}" --no-hooks --wait --timeout "${E2E_TIMEOUT:?}"

# The legacy workload namespace can differ from the Helm storage namespace.
namespace=$("${kube[@]}" get deployments -A --field-selector metadata.name=ovn-central \
  -o jsonpath='{.items[0].metadata.namespace}')
replicas=$("${kube[@]}" -n "$namespace" get deployment ovn-central -o jsonpath='{.spec.replicas}')
if [[ "$replicas" != "${CENTRAL_REPLICAS:?}" ]]; then
  echo "Legacy ovn-central has $replicas replicas, expected $CENTRAL_REPLICAS" >&2
  exit 1
fi
# Wait for the original network before starting the handover. The Ginkgo
# suite checks release ownership, database identities and policy API versions.
"${kube[@]}" -n "$namespace" rollout status deployment/ovn-central --timeout="$E2E_TIMEOUT"
"${kube[@]}" wait --for=condition=Ready nodes --all --timeout="$E2E_TIMEOUT"
