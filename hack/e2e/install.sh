#!/usr/bin/env bash
set -euo pipefail

namespace="${E2E_OPERATOR_NAMESPACE:?}"
name="${E2E_OPERATOR_NAME:?}"
kube=(kubectl --kubeconfig "${KUBECONFIG:?}" --context "${E2E_CONTEXT:?}")

# Ginkgo submits the Installation after verifying the management plane.
helm install "$name" "${E2E_CHART_PATH:?}" \
  --namespace "$namespace" --create-namespace \
  --kubeconfig "$KUBECONFIG" --kube-context "$E2E_CONTEXT" \
  -f "${KIND_STATE_DIR:?}/operator.json" --wait --timeout "${E2E_TIMEOUT:?}"

"${kube[@]}" wait --for=condition=Established --timeout="$E2E_TIMEOUT" \
  crd/kubeovninstallations.operator.kubeovn.io crd/ovncentralmembers.operator.kubeovn.io
# Admission fails closed. A Ready Pod alone does not establish a Service backend.
# Avoid JSONPath range here. kubectl 1.34.1 can drop later watch events when it reuses that template.
python3 - "$namespace/$name-webhook" "${kube[@]}" -n "$namespace" --request-timeout="$E2E_TIMEOUT" \
  get endpointslices -l "kubernetes.io/service-name=$name-webhook" --watch --output-watch-events \
  -o 'jsonpath={.type}{" "}{.object.endpoints[*].conditions.ready}{"\n"}' <<'PY'
import subprocess
import sys

# kubectl lists existing EndpointSlices, then watches from that resource version.
with subprocess.Popen(sys.argv[2:], stdout=subprocess.PIPE, text=True) as watch:
    try:
        for line in watch.stdout:
            if line.startswith(("ADDED ", "MODIFIED ")) and "true" in line.split()[1:]:
                sys.exit(0)
        sys.exit(watch.wait() or f"No ready endpoint for webhook Service {sys.argv[1]}")
    finally:
        if watch.poll() is None:
            watch.terminate()
PY
