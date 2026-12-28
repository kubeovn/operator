#!/usr/bin/env bash
# Request statuses rather than dumping manifests, Secrets or kubeconfigs.
set -euo pipefail

out="${ARTIFACTS:?}/diagnostics"
mkdir -p "$out"

collect() {
  local file="$1"
  shift
  # A missing resource or unreachable API must not hide the original failure.
  kubectl --kubeconfig "${KUBECONFIG:?}" --context "${E2E_CONTEXT:?}" \
    --request-timeout=10s "$@" >"$out/$file" 2>&1 || true
}

collect nodes.txt get nodes -o wide
collect pods.txt get pods -A -o wide
collect workloads.txt get deployments,daemonsets -A -o wide
collect services.txt get services,endpointslices -A -o wide
collect events.txt get events -A --sort-by=.metadata.creationTimestamp
collect admission.txt get validatingadmissionpolicies,validatingadmissionpolicybindings -o wide
collect installation.txt get kubeovninstallations.operator.kubeovn.io cluster -o jsonpath='{.status}'
collect members.txt get ovncentralmembers.operator.kubeovn.io \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.nodeName}{" "}{.status}{"\n"}{end}'
logs=(logs -n "${E2E_OPERATOR_NAMESPACE:?}" "deployment/${E2E_OPERATOR_NAME:?}"
      --pod-running-timeout=3s --timestamps --tail=1000)
collect operator.log "${logs[@]}"
collect operator-previous.log "${logs[@]}" --previous
