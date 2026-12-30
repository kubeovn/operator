# kube-ovn-operator Chart

This Chart installs the Kube-OVN Operator management plane only. It does not render or install any Kube-OVN operand workload. A separate `KubeOVNInstallation/cluster` resource activates network management.

The Chart ships the Operator Deployment, RBAC, the two management CRDs, and native `ValidatingAdmissionPolicy`/`ValidatingAdmissionPolicyBinding` pairs rendered from `templates/admission-policy.yaml`. There is no self-hosted admission Service, CA, TLS Secret, webhook configuration, init Job, or init ConfigMap.

Helm and OLM Classic are independent management-plane alternatives. Install only one in a cluster. This Chart is self-contained and requires no OLM or operator-sdk client.

## Prerequisites

- Kubernetes `1.30` or later (`kubeVersion: ">=1.30.0-0"`) with `admissionregistration.k8s.io/v1` `ValidatingAdmissionPolicy` and `ValidatingAdmissionPolicyBinding` enabled.
- Helm. The Chart is rendered with `--kube-version 1.30.0` or newer and rejects earlier Kubernetes versions.
- API access before the primary CNI exists, with `kube-proxy` or equivalent forwarding ClusterIPs from `hostNetwork` Pods.
- An Operator image whose entrypoint implements the Controller. The image carries the read-only component release manifest at `/etc/kube-ovn-operator/release.json` and runs as a non-root user. It has no `init` subcommand.

## Install the management plane

The default configuration installs both management CRDs, RBAC, the native admission policies and the host-networked Operator Deployment. It creates no `KubeOVNInstallation`, `OVNCentralMember`, operand workload or ConfigMap.

The two Operator replicas use a Lease to elect one active manager. Each replica needs the health port on a separate Linux node. With only one eligible node, add `--set operator.replicas=1` on install and upgrade to avoid a second Pod staying Pending.

```sh
helm install kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --create-namespace
```

The release Chart defaults to the image tag in `appVersion`. For a build from `main`, pass `--set-string operator.image.tag=<full-commit-sha>` or use `dev-latest` to follow the latest successful build. A push to `main` publishes both tags. A release tag requires a separate Git tag push.

The Operator Deployment and `KubeOVNInstallation/cluster` can be created in parallel. No Pod readiness or leader election is required before submitting a valid Installation. The API server stores the CR while the manager is Pending and status can be absent until startup. After leader election and cache sync, the initial reconcile processes the same UID without resubmission.

On fresh installs the standard post-install hook runs after ordinary resource submission, not after Pod readiness. If chosen, `--wait` (or implicit readiness waiting such as Helm 3 `--atomic` or Helm 4 `--rollback-on-failure`) delays the post-install hook until Deployment readiness. Upgrades may keep `--wait`.

Use `--namespace <name> --create-namespace` to install the Operator and store the Helm release in a custom namespace. If Helm uses the `default` namespace, the Chart uses `operator.namespace` for the Operator and Helm stores its release in `default`. The Chart creates the separate Operator namespace only when missing and retains it on uninstall. Set `operator.namespace=default` to place the Operator in `default` as well.

Keep one management release per cluster. Reuse the original release name, release namespace and Operator namespace for upgrades and reinstalls. RBAC and admission policies use the same identity, `system:serviceaccount:<operator namespace>:kube-ovn-operator`.

The Operator ServiceAccount disables automatic token mounting by default. The Operator Pod explicitly sets `automountServiceAccountToken: true` for Kubernetes API access and leader election. Other Pods using this account inherit the disabled default unless they explicitly opt in.

### Confirm CRDs and admission policies

After the management plane release is submitted, verify both CRDs and the five policy and binding pairs.

```sh
kubectl wait --for=condition=Established \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io
kubectl get validatingadmissionpolicies \
  kube-ovn-operator-installation \
  kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status \
  kube-ovn-operator-network-warning
kubectl get validatingadmissionpolicybindings \
  kube-ovn-operator-installation \
  kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status \
  kube-ovn-operator-network-warning
```

The two management CRDs are installed first from `crds/` and excluded from regular release templates. The five policy and binding pairs and the Deployment are submitted as ordinary resources along with RBAC, so no separate policy apply is needed on the Helm path. The hook neither waits for policy propagation nor checks enforcement. On the explicit path, confirm policy enforcement with the server-side negative dry-run in the [main README](../../README.md#install-the-management-plane).

## Submit the Installation

The default path uses `cluster.create: false`. Adapt `examples/fresh-install.yaml` and submit it once. Network components default to `kube-system` regardless of the Operator namespace. For a custom namespace, create it first and set `spec.config.namespace` before submitting the Installation. Adoption uses the existing workload namespace and requires `spec.config` to be absent.

```sh
kubectl create -f examples/fresh-install.yaml
```

Then check the Operator rollout and wait for the same Installation to become Available.

```sh
kubectl rollout status deployment/kube-ovn-operator -n kube-ovn-operator
kubectl wait --for=condition=Available kubeovninstallation/cluster --timeout=10m
```

### Optional one-shot hook

On a clean cluster, set `cluster.create: true` to create `KubeOVNInstallation/cluster` once during Helm install. The Chart submits the CR as a `post-install` hook outside Helm release ownership. The [Chart values](values.yaml) include the fresh installation defaults. Review the Pod, Service and join ranges, Central placement and tunnel interface before installing. Create any custom workload namespace first.

For three nodes labeled `kube-ovn/role=master` with the default network ranges, the following override is sufficient.

```yaml
cluster:
  create: true
```

```sh
helm install kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --create-namespace \
  -f values.yaml
```

Then run the same rollout and Available checks above.

For a fresh single-node cluster without a master label, use these values instead. Adjust the network CIDRs and tunnel interface for the cluster. `operator.replicas` controls the management Deployment independently of Central. The Kube-OVN controller defaults to one replica in this example.

```yaml
operator:
  replicas: 1
cluster:
  create: true
  spec:
    config:
      central:
        replicas: 1
        nodeSelector: {}
```

For Central on Nodes without the master label, use `cluster.spec.config.central.nodeSelector: {}`. Omitting the field or setting it to `null` inherits `global.nodeSelector`, falling back to `kube-ovn/role=master`. On empty hostPath storage the upstream image starts standalone databases for `replicas: 1` and three-member Raft groups for `replicas: 3`. Existing one-member Raft groups retain their format during adoption.

In a values file passed with `-f`, omitting `cluster.spec` or setting `spec: {}` under `cluster` keeps the fresh installation defaults. Setting `spec: null` removes those defaults and fails validation on install when `cluster.create` is true.

The hook accepts two adoption modes. `Disabled` requires a `spec.config` object. `Adopt` requires both `spec.adoption.releaseName` and `spec.adoption.releaseNamespace` and rejects any `spec.config` field.

#### Adopt an existing Helm release

**Remove the entire `cluster.spec.config` block for adoption.** The Operator imports the configuration from the existing release. If editing the Chart's own `values.yaml`, delete that block. If supplying a separate file with `-f`, set `config: null` as shown below, or pass `--set cluster.spec.config=null`. Helm merges overrides with the Chart defaults, so leaving out the key or setting `config: {}` keeps the fresh configuration and fails validation.

```yaml
cluster:
  create: true
  spec:
    config: null
    adoption:
      mode: Adopt
      releaseName: kube-ovn
      releaseNamespace: kube-system
    upgrade:
      paused: true
```

Replace the release name and namespace with the source Helm release. The example pauses takeover for review. The rendered Installation must omit `spec.config` entirely. When submitting a CR directly, omit this field from the start.

Save the override as `adopt-values.yaml` and verify that the rendered `spec` contains `adoption` and no `config` key. Some Helm versions merge defaults twice during `helm lint` and log `ConfigImportRequired` even when `config: null` takes effect during installation.

```sh
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --kube-version 1.30.0 -f adopt-values.yaml \
  --show-only templates/cluster-create.yaml
```

#### Hook lifecycle

The Chart validates `cluster.spec` and evaluates the hook only on install with `cluster.create: true`. It uses `lookup` to skip creation if `KubeOVNInstallation/cluster` already exists. Upgrades ignore `cluster.spec` and never create or edit the Installation.

The hook has annotations `helm.sh/hook: post-install`, `helm.sh/resource-policy: keep`, and an explicit `helm.sh/hook-delete-policy` that avoids Helm's default `before-hook-creation` deletion. Helm uninstall does not delete the Installation, and the Chart never templates operand resources.

### Upgrade and update CRDs explicitly

The selected Operator image supplies the Kube-OVN version. Check that your registry serves the required component tags. `spec.upgrade.paused` allows normal same-version reconciliation.

Before applying the CRDs, run `kubectl get kubeovninstallation cluster --ignore-not-found -o yaml`. If the command succeeds with no output, skip this check. Otherwise, inspect the stored `spec.config` on the existing Installation. Earlier CRDs could accept invalid strings.

- If present, `networking.pods.nicType` must be `veth-pair`, `offload-port` or `dpdk-port`.
- If present, `networkPolicies.enforcement` must be `standard` or `lax`.

Leave omitted fields unset. An explicit empty string is invalid. Stop on a read error or invalid value. Confirm the intended settings against the running Controller, correct the existing Installation and recheck it before applying the CRDs. Changing `cluster.spec` in Helm values cannot update the existing Installation.

Helm installs the files in `crds/` only on a fresh install and never upgrades or deletes them on `helm upgrade` or `helm uninstall`. Apply the updated CRDs explicitly before upgrading the Chart. Helm 3.19 installs ordinary CRDs with field manager `helm` via Update, so changing `.spec.versions` with `kubectl apply --server-side` conflicts with Helm. Review the CRD differences first. Use plain client-side apply without `--server-side` or `--force-conflicts`, optionally checking the update with a server dry-run.

```sh
kubectl apply --dry-run=server -f ./charts/kube-ovn-operator/crds/
kubectl apply -f ./charts/kube-ovn-operator/crds/
kubectl wait --for=condition=Established --timeout=120s \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io
```

Confirm both CRDs are Established and show the updated schema before upgrading the Chart. The first client-side apply can add the previously missing `kubectl.kubernetes.io/last-applied-configuration` annotation, which is normal. Keep standalone OLM policy prerequisites on `--server-side` and let OLM upgrade its CRDs through the InstallPlan. Helm submits its own VAPs and bindings with the Chart, so do not manually reapply them on this path.

```sh
helm upgrade kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --wait
```

## Values

| Value | Default | Purpose |
|---|---|---|
| `operator.namespace` | `kube-ovn-operator` | Operator namespace when Helm uses `default`. Any other Helm release namespace takes precedence. |
| `operator.replicas` | `2` | Number of Operator Pods. Set to `1` for a single eligible node. |
| `operator.image.repository` | `docker.io/kubeovn/operator` | Operator image repository. |
| `operator.image.tag` | Chart `appVersion` | Operator image tag. |
| `operator.image.pullPolicy` | `IfNotPresent` | Operator image pull policy. |
| `operator.imagePullSecrets` | `[]` | Optional image pull secret references. |
| `operator.healthProbe.port` | `8081` | TCP port for `/healthz` and `/readyz` on the primary Pod IP. |
| `operator.nodeSelector` | `kubernetes.io/os: linux` | Additional labels narrow the set of eligible Linux nodes. |
| `operator.resources` | `{}` | Operator container requests and limits. |
| `operator.tolerations` | Five `Exists` tolerations for `NoSchedule` | Allow bootstrap on control-plane nodes and before the primary CNI is ready. Replace the list to override it or set `[]` to clear it. |
| `operator.strategy.type` | `RollingUpdate` | Native Deployment strategy, `RollingUpdate` or `Recreate`. |
| `operator.strategy.rollingUpdate` | `maxSurge: 0`, `maxUnavailable: 1` | Native rolling limits that scale down the old ReplicaSet without waiting for a Ready surge Pod on a single eligible node. Overrides remain available for multi-node eligibility and are omitted for `Recreate`. |
| `cluster.create` | `false` | Render the one-time `post-install` Installation hook when no `KubeOVNInstallation/cluster` exists. |
| `cluster.spec` | [Fresh installation defaults](values.yaml) | Initial `KubeOVNInstallation.spec` used only on install when `cluster.create` is true. |
| `cluster.spec.adoption.mode` | `Disabled` | For `Adopt`, supply the source release name and namespace and [remove the fresh configuration](#adopt-an-existing-helm-release). |
| `cluster.spec.config.namespace` | `kube-system` | Namespace of the network components on fresh installation. Immutable once set. Omit the entire `config` block on adoption. |
| `cluster.spec.config.central.replicas` | `3` | Number of Central members, either `1` or `3`. |
| `cluster.spec.config.controller.replicas` | Central member count | Number of Kube-OVN controller Pods. |
| `cluster.spec.config.monitor.replicas` | `1` | Number of Kube-OVN monitor Pods. |

The Operator uses `hostNetwork: true` to reach the API before the primary CNI is available. The health server binds only to `status.podIP`, the primary IPv4 or IPv6 address the kubelet probes. With host networking this is normally the node's primary IP. Choose a free port on eligible nodes with `--set operator.healthProbe.port=18081`. Both probes use the named `health` port.

The default `RollingUpdate` limits (`maxSurge: 0`, `maxUnavailable: 1`) allow scaling down the old ReplicaSet without waiting for a Ready surge Pod. On a single eligible node the replacement Pod may briefly remain `Pending` until the old Pod releases the health port. Only `Recreate` waits for old Pods to terminate before starting replacements. Reconciliation pauses briefly during rotation while server-side CEL and native admission policies remain active. Explicit `operator.strategy.rollingUpdate` overrides remain available for multi-node eligibility. Operand rollout strategies and replicas are unchanged.

The Operator tolerates `node.kubernetes.io/not-ready`, `node.kubernetes.io/network-unavailable`, `node-role.kubernetes.io/control-plane`, `node-role.kubernetes.io/master` and `CriticalAddonsOnly` with effect `NoSchedule`. Tolerations allow scheduling on control-plane nodes without requiring them.

The Operator selects CIDRs, gateways and pinger targets for the active address families and derives the controller replica count from Central. It uses the native workload rollout strategies when omitted. On fresh installs, the standard Kube-OVN workloads select Linux nodes. The controller and monitor tolerate `NoSchedule` and `CriticalAddonsOnly`. Central, OVS, CNI and pinger also tolerate `NoExecute`. Omit `cluster.spec.config.global.tolerations` to preserve those differences. Explicit component settings and values imported during adoption take precedence.

Changing only `operator.strategy` does not change the Deployment Pod template. The Deployment controller applies the requested native strategy when a Pod template change rolls out. Other `operator` values also leave the existing `KubeOVNInstallation` spec untouched.

The Deployment also preserves startup scheduling controls and the non-root read-only-root-filesystem security context.

## Admission policies

Admission uses native `ValidatingAdmissionPolicy` and identically named `ValidatingAdmissionPolicyBinding` objects from `templates/admission-policy.yaml`. The policies use actual `system:serviceaccount:<operator namespace>:kube-ovn-operator` identities, match explicit resources only (no wildcard resources and no ConfigMaps), cover `CREATE`, `UPDATE`, `DELETE`, and `/status` as required, and retain a separate warning policy for `KubeOVNInstallation` deletion across allowed and denied requests. Domain configuration errors remain conditions on the Installation rather than admission failures. The admission protections are kept across Helm uninstall through `helm.sh/resource-policy: keep`.

Startup and `/readyz` verify both CRDs are `Established` and five readable matching policy and binding pairs, with `spec.policyName` matching, `Deny` on the guard bindings and `Warn` on the warning binding, independently of any `CREATE`.

The Chart does not install a validation webhook server, CA, TLS Secret, Service, Port, or certificate mount. OVN data and serving TLS remains configured by `spec.config.networking.tls`. The RBAC still allows the Operator to manage operand TLS Secrets.

## RBAC

The Operator ServiceAccount and ClusterRole cover management CRs and status, operand ConfigMaps, Secrets (including OVN TLS), ServiceAccounts, Services, Deployments and DaemonSets, Pod/Node observation and required patches, `pods/exec` for Raft maintenance, ReplicaSets, EndpointSlices, the support-network CRDs and RBAC bindings, leader-election Leases, read-only `kubeovn.io` VPCs and Subnets, and `get` restricted by `resourceNames` to the five required `ValidatingAdmissionPolicies` and `ValidatingAdmissionPolicyBindings` for readiness. A namespaced Role and RoleBinding named `<release fullname>-events` (for the default release, `kube-ovn-operator-events`) in the Operator namespace grant only `create` and `patch` on core `events` for event recording by the fixed `kube-ovn-operator` ServiceAccount. It has no init Job or operator-state ConfigMap permissions.

## Chart uninstall lifecycle

`helm uninstall` removes the management Deployment, ServiceAccount, RBAC and ordinary release resources but does not uninstall the network and does not delete CRDs from `crds/`. The admission policy protections and any `cluster.create` `KubeOVNInstallation/cluster` resource remain. Deleting the hook CR is never implicit.

To remove the network, uninstall `KubeOVNInstallation/cluster` explicitly while the Operator and admission policies are still available, using the protected uninstall request described in the project documentation. After network cleanup finishes, remove the management Chart as a separate operation, then remove the retained cluster-scoped admission objects and management CRDs explicitly only after the network is gone. Do not remove the Chart first, and do not delete the management CRDs while the network or an Installation CR still exists.

Reinstalling the management Chart in the same namespace preserves cluster-scoped policy identity and continues managing the same installation. If `cluster.create: true` is used again and `KubeOVNInstallation/cluster` was kept, the lookup guard skips creation and never replaces the existing CR.

## Verify the Chart

```sh
helm lint ./charts/kube-ovn-operator --kube-version 1.30.0
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --kube-version 1.30.0 \
  --include-crds
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --kube-version 1.29.0 # expected to fail
go test -mod=readonly ./charts/kube-ovn-operator/tests
```
