#!/usr/bin/env bash
set -euo pipefail

namespace="${E2E_OPERATOR_NAMESPACE:?}"
name="${E2E_OPERATOR_NAME:?}"
timeout="${E2E_TIMEOUT:?}"
kube=(kubectl --kubeconfig "${KUBECONFIG:?}" --context "${E2E_CONTEXT:?}")

# The test fixture submits the Installation after this script verifies both CRDs,
# all five native admission policies/bindings, and a server-side dry-run denial.
# Operator Pod/Deployment readiness, /readyz, and leader election are not
# creation gates and are not waited for here. Fresh Helm installs omit --wait.
helm install "$name" "${E2E_CHART_PATH:?}" \
  --namespace "$namespace" --create-namespace \
  --kubeconfig "$KUBECONFIG" --kube-context "$E2E_CONTEXT" \
  -f "${KIND_STATE_DIR:?}/operator.json" --timeout "$timeout"

"${kube[@]}" wait --for=condition=Established --timeout="$timeout" \
  crd/kubeovninstallations.operator.kubeovn.io crd/ovncentralmembers.operator.kubeovn.io

# The Chart renders five native ValidatingAdmissionPolicy/Binding pairs. Wait
# until all five are installed and prove enforcement with a server-side dry-run
# before the first real Installation is created. No object is persisted or
# deleted by this check.
python3 - "$timeout" "${kube[@]}" <<'PY'
import re
import subprocess
import sys
import time

units = {
    "ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3,
    "s": 1, "m": 60, "h": 3600,
}
raw = sys.argv[1]
parts = re.findall(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)", raw)
if not parts or "".join(number + unit for number, unit in parts) != raw:
    sys.exit(f"Kind E2E: invalid E2E_TIMEOUT {raw!r}")
timeout = sum(float(number) * units[unit] for number, unit in parts)
kube = sys.argv[2:]
policies = (
    "kube-ovn-operator-installation",
    "kube-ovn-operator-member",
    "kube-ovn-operator-member-delete",
    "kube-ovn-operator-status",
    "kube-ovn-operator-network-warning",
)
resources = [f"{kind}/{name}" for kind in (
    "validatingadmissionpolicy", "validatingadmissionpolicybinding") for name in policies]
# Adopt CREATE with spec.config is denied by the installation policy. The probe
# is a server-side dry-run, so it never persists a singleton.
probe = """apiVersion: operator.kubeovn.io/v1alpha1
kind: KubeOVNInstallation
metadata:
  name: cluster
spec:
  adoption:
    mode: Adopt
    releaseName: admission-readiness-probe
    releaseNamespace: admission-readiness-probe
  config: {}
"""

def run(args, stdin=None):
    return subprocess.run(kube + args, input=stdin, text=True, capture_output=True)

deadline = time.monotonic() + timeout
last = ""
while True:
    missing = [resource for resource in resources if run(["get", resource, "-o", "name"]).returncode != 0]
    if missing:
        last = "missing native admission objects: " + ", ".join(missing)
    else:
        result = run(["create", "--dry-run=server", "-f", "-"], probe)
        output = (result.stdout + result.stderr).strip()
        if (result.returncode != 0 and "Forbidden" in output
                and "kube-ovn-operator-installation" in output
                and "ConfigImportRequired" in output):
            sys.exit(0)
        last = output or f"dry-run probe exited with status {result.returncode}"
    if time.monotonic() >= deadline:
        sys.exit(f"Kind E2E: native admission policies were not active within {raw}: {last}")
    time.sleep(0.5)
PY
