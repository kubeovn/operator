# OLM Classic installation

OLM Classic and the Helm management Chart are independent alternatives for installing, upgrading, removing and packaging the Kube-OVN Operator. Never install both management planes in one cluster, even in different namespaces. An OLM catalog administrator needs only `kubectl`, a Kubernetes cluster and published release artifacts; Helm, chart files and `operator-sdk` are not required. Bundle generation/validation and optional prerequisite rendering are publisher tasks.

Both alternatives use the same Operator image and identical CRD/policy semantics, with matching RBAC rules and five native `ValidatingAdmissionPolicy`/`ValidatingAdmissionPolicyBinding` pairs; however, in OLM AllNamespaces the namespaced `events` permission applies across all target namespaces as explained below. There is no Operator-owned admission webhook or `ValidatingWebhookConfiguration` (unrelated cluster webhooks may exist), Operator runtime-state ConfigMap (or archive/init ConfigMap), admission Service, CA, TLS Secret, init Job, init command, external Service or automatic manager write to admission policies. OLM may create its own unpacked bundle ConfigMap during installation, and the Operator creates operand ConfigMaps only when reconciling a Kube-OVN primary network.

Before starting reconciliation, the manager checks that both CRDs are `Established` and all five VAP/binding pairs exist with matching `.spec.policyName` and expected validation action (`Deny`, or `Warn` for `kube-ovn-operator-network-warning`). This startup check does not evaluate CEL expressions or ServiceAccount username matching; effective admission still depends on the applied policy rules and the exact identity `system:serviceaccount:<operator-namespace>:kube-ovn-operator`.

## OLM Classic prerequisites

OLM Classic requires:

- Kubernetes `1.30` or newer. Native `ValidatingAdmissionPolicy` and `ValidatingAdmissionPolicyBinding` come from the Kubernetes API server; no external admission service or TLS is needed.
- Working pod networking and DNS for OLM controllers, reachable Kubernetes API, catalog availability, bundle unpacking and image pulls. OLM controllers, catalog, unpacking and pulls must work independently of this Operator; this guide does not bootstrap cluster networking and does not guarantee that OLM runs before pod networking exists.
- OLM Classic's own CRDs and running controllers (`olm-operator`, `catalog-operator` and related deployments). Reuse a compatible running OLM installation; do not install another OLM stack or assume a specific distribution namespace.

These OLM control-plane dependencies are separate from the Kubernetes API server's native VAP/B support and from the Operator resources installed into the cluster.

Inspect the OLM API and running controllers across all namespaces rather than assuming their namespace:

```sh
kubectl get crd \
  catalogsources.operators.coreos.com \
  installplans.operators.coreos.com \
  operatorgroups.operators.coreos.com \
  subscriptions.operators.coreos.com \
  clusterserviceversions.operators.coreos.com
kubectl get deploy -A \
  -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,READY:.status.readyReplicas' \
  | grep -E 'catalog-operator|olm-operator|packageserver'
kubectl version
kubectl api-resources --api-group=admissionregistration.k8s.io \
  | grep -i 'validatingadmissionpolic'
```

If OLM is absent or unhealthy, stop and have the cluster administrator install or repair OLM Classic separately. `operator-sdk olm install` is only an optional clean disposable test-cluster bootstrap in the [Developer appendix](#developer-appendix); it is not part of the administrator path. No Helm installation is needed for OLM.

## Namespace and manager resources

The CSV suggests `kube-ovn-operator` for the Operator. Choose one namespace for the OperatorGroup, CatalogSource, Subscription, CSV, ServiceAccount and Deployment. For a custom namespace, change `OLM_NAMESPACE` once and render the matching admission prerequisites. Keep that namespace for upgrades and cleanup.

The network components default to `kube-system`. To use another namespace, create it first and set `spec.config.namespace` on the fresh `KubeOVNInstallation`. Adoption preserves the existing workload namespace and requires omitting `spec.config`.

```sh
export OLM_NAMESPACE=kube-ovn-operator
kubectl create namespace "$OLM_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
```

The manager runs as ServiceAccount `kube-ovn-operator` in `$OLM_NAMESPACE`; the effective admission identity is `system:serviceaccount:$OLM_NAMESPACE:kube-ovn-operator`. The CSV defines cluster-scoped `clusterPermissions` for cluster resources and a namespaced `permissions` entry for core `events` (`create`, `patch`); in AllNamespaces mode OLM applies that namespaced permission across target namespaces. VAP/VAPB access is read-only `get` for readiness.

The OLM Deployment defaults to one Operator replica to support single-node clusters. The Helm Chart defaults to two. OLM uses `hostNetwork: true`, a stable selector across upgrades and `RollingUpdate` with `maxSurge: 0` and `maxUnavailable: 1`.

Both installation methods select Linux nodes (`kubernetes.io/os: linux`) by default. To support primary-CNI bootstrap, both tolerate `NoSchedule` taints with `operator: Exists` for `node.kubernetes.io/not-ready`, `node.kubernetes.io/network-unavailable`, `node-role.kubernetes.io/control-plane`, `node-role.kubernetes.io/master` and `CriticalAddonsOnly`. Helm allows replacing the toleration list (including `[]`). OLM Subscriptions support native configuration fields such as `spec.config.nodeSelector`. There is no Operator runtime-state ConfigMap, Operator Service, init Job or runtime write to admission policies.

The OLM manager listens for health probes on the Pod's primary IPv4 or IPv6 address (`status.podIP`) at port `8081` by default. To change the port, update both `--health-probe-bind-address=[$(POD_IP)]:8081` and the `containerPort` named `health` in [manager.yaml](../config/manager/manager.yaml), then regenerate the bundle with `make bundle`. Helm values do not affect the OLM bundle.

Before installing, confirm there is no other management plane for this Operator. An existing primary CNI is acceptable for a management-only OLM installation; it must not be combined with a fresh Kube-OVN primary network. Never run the Helm management Chart and an OLM manager together, even in different namespaces, and never create a second Subscription or CatalogSource manager for the same cluster.

The CSV explicitly sets `automountServiceAccountToken: true` on the manager Pod for Kubernetes API access. OLM Classic creates its ServiceAccount from the CSV permissions, which specify only the account name and RBAC rules. The `automountServiceAccountToken: false` default in the native ServiceAccount manifest does not propagate through these permissions. If your cluster requires that default, set it on the OLM-created ServiceAccount and verify it after upgrades.

## Apply native admission prerequisites

The standalone release artifact `config/olm/prerequisites.yaml` contains the five VAP/B pairs. They are delivered outside the OLM `registry+v1` bundle because `operator-sdk` `1.42.3` rejects VAP/B objects in a bundle. Apply the matching file before creating the Subscription.

Default namespace (`OLM_NAMESPACE=kube-ovn-operator`):

```sh
kubectl apply --server-side -f config/olm/prerequisites.yaml
```

Custom namespace: pre-render the same artifact with the custom namespace, changing only the exact Operator ServiceAccount identity, then apply the rendered file. Pre-rendering requires `make`, Bash and the release sources; a publisher may instead provide the pre-rendered `dist/olm/prerequisites.yaml` so the administrator needs only `kubectl`:

```sh
make olm-prerequisites-render OLM_NAMESPACE="$OLM_NAMESPACE"
kubectl apply --server-side -f dist/olm/prerequisites.yaml
```

Apply exactly one matching file for the chosen namespace; never apply both the default file and a custom render. Rendering uses no Helm or SDK.

Verify all five pairs exist and each binding targets the matching policy with its expected action:

```sh
kubectl get validatingadmissionpolicies.admissionregistration.k8s.io \
  kube-ovn-operator-installation \
  kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status \
  kube-ovn-operator-network-warning
kubectl get validatingadmissionpolicybindings.admissionregistration.k8s.io \
  kube-ovn-operator-installation \
  kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status \
  kube-ovn-operator-network-warning \
  -o custom-columns='NAME:.metadata.name,POLICY:.spec.policyName,ACTIONS:.spec.validationActions'
```

Expect `POLICY` to equal `NAME` for every row and `ACTIONS` to be `Deny`, `Deny`, `Deny`, `Deny`, `Warn` in the order above. These checks confirm presence and binding metadata only. Applying prerequisites before the management CRDs exist is supported: the member policy uses `paramKind: KubeOVNInstallation`, and its binding uses `paramRef.name: cluster` with `parameterNotFoundAction: Deny`.

## Install from a catalog

Use a published OLM catalog image containing package `kube-ovn-operator`, channel `stable` (the default channel) and a valid upgrade graph. An individual bundle image is not a CatalogSource image.

Inspect existing OperatorGroups in `$OLM_NAMESPACE`; do not treat an API error as absence. Reuse the single compatible AllNamespaces OperatorGroup (empty `spec.targetNamespaces`, no selector). Stop and resolve multiple or incompatible groups:

```sh
kubectl get operatorgroups.operators.coreos.com -n "$OLM_NAMESPACE" -o yaml
```

Only if no compatible OperatorGroup exists, create one:

```sh
kubectl apply -f - <<EOF
apiVersion: operators.coreos.com/v1
kind: OperatorGroup
metadata:
  name: kube-ovn-operator-group
  namespace: ${OLM_NAMESPACE}
spec: {}
EOF
```

Create the CatalogSource in the same namespace and wait for it to become READY:

```sh
: "${CATALOG_IMAGE:?export CATALOG_IMAGE to the published catalog image}"
kubectl apply -f - <<EOF
apiVersion: operators.coreos.com/v1alpha1
kind: CatalogSource
metadata:
  name: kube-ovn-operator-catalog
  namespace: ${OLM_NAMESPACE}
spec:
  sourceType: grpc
  image: "$CATALOG_IMAGE"
EOF
kubectl wait --for=jsonpath='{.status.connectionState.lastObservedState}'=READY \
  catalogsource.operators.coreos.com/kube-ovn-operator-catalog \
  -n "$OLM_NAMESPACE" --timeout=300s
```

Create the Subscription with manual install-plan approval:

```sh
kubectl apply -f - <<EOF
apiVersion: operators.coreos.com/v1alpha1
kind: Subscription
metadata:
  name: kube-ovn-operator
  namespace: ${OLM_NAMESPACE}
spec:
  name: kube-ovn-operator
  channel: stable
  source: kube-ovn-operator-catalog
  sourceNamespace: ${OLM_NAMESPACE}
  installPlanApproval: Manual
EOF
```

Subscription resolution is asynchronous. Read it until `INSTALL_PLAN` is non-empty; stop on errors:

```sh
kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" \
  -o custom-columns='INSTALL_PLAN:.status.installPlanRef.name,STATE:.status.state'
INSTALL_PLAN="$(kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" -o jsonpath='{.status.installPlanRef.name}')"
printf '%s\n' "$INSTALL_PLAN"
```

Inspect the plan and require `.status.phase: RequiresApproval`, a non-empty `.status.plan`, no `BundleLookupPending`, `BundleLookupNotPersisted` or other error in `.status.bundleLookups`, a single expected CSV in `.spec.clusterServiceVersionNames`, and references only to the expected CSV, two management CRDs, ServiceAccount and RBAC. If the plan references only an unpacked bundle ConfigMap, inspect the matching published bundle artifacts/CSV permissions for the actual CRD and RBAC changes. Stop on unrelated items, unexpected CRD/RBAC changes or unpack errors:

```sh
kubectl get installplan.operators.coreos.com "$INSTALL_PLAN" -n "$OLM_NAMESPACE" -o yaml
```

Approve only this reviewed plan; never approve an empty plan, pending/failed bundle lookups or an old completed plan:

```sh
kubectl patch installplan.operators.coreos.com "$INSTALL_PLAN" \
  -n "$OLM_NAMESPACE" --type=merge -p '{"spec":{"approved":true}}'
```

Immediately after approval the management CRDs may not exist yet. Read both names with:

```sh
kubectl get crd \
  kubeovninstallations.operator.kubeovn.io \
  ovncentralmembers.operator.kubeovn.io \
  --ignore-not-found -o name
```

Repeat that read until BOTH CRD names are visible, stopping on an API or plan error or after a bounded timeout. Then wait for both CRDs to be `Established`:

```sh
kubectl wait --for=condition=Established \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io --timeout=300s
```

The CRDs and admission prerequisites are now ready for the optional network step. Do not wait for Deployment rollout or readiness, `/readyz`, leader election or CSV `Succeeded` before creating an Installation CR.

## Optional network installation

The OLM bundle installs only the management plane. A management-only installation needs no Installation CR, may coexist with an existing primary CNI, and must not overlay a fresh Kube-OVN primary network on that CNI. The CSV does not create `KubeOVNInstallation`, `OVNCentralMember` or operand workloads.

If you want Kube-OVN to provide the primary network, choose one path after both management CRDs are `Established` and the five VAP/B pairs are applied:

- **Fresh primary network**: follow [README: Fresh installation](../README.md#fresh-installation). Adapt the example CIDRs, node selector and interface (also `config/samples/operator_v1alpha1_kubeovninstallation.yaml`). Fresh installation requires an empty primary-network install with no other primary CNI.
- **Adopt an existing Helm-installed Kube-OVN network**: follow [README: Adopt an existing Helm cluster](../README.md#adopt-an-existing-helm-cluster). Do not install the Helm management Chart alongside OLM; adoption only reads the existing network release as source evidence.
- **Existing Installation/cluster**: preserve the same CR. Do not delete or recreate it, and do not rely on a failed CREATE.

Before creating the singleton, check whether it already exists:

```sh
kubectl get kubeovninstallation.operator.kubeovn.io cluster --ignore-not-found
```

Only if that output is empty, you may run this optional server-side dry-run to confirm the installation policy rejects an Adopt CREATE with config and returns `Forbidden` containing `ConfigImportRequired` and the `kube-ovn-operator-installation` ValidatingAdmissionPolicy:

```sh
kubectl create --dry-run=server -f - <<'YAML'
apiVersion: operator.kubeovn.io/v1alpha1
kind: KubeOVNInstallation
metadata:
  name: cluster
spec:
  adoption:
    mode: Adopt
    releaseName: admission-readiness-probe
    releaseNamespace: admission-readiness-probe
  config: {}
YAML
```

If the singleton already exists, skip the dry-run probe and preserve the existing CR; a schema error or unrelated validation error does not prove policy enforcement. Once both CRDs are `Established` and the five VAP/binding pairs are applied (and the optional dry-run passes when used), the API server can store a valid Installation CR while the Operator Deployment is Pending, unscheduled or without a leader, and before the CSV reaches `Succeeded`; manager rollout, `/readyz`, leader election and CSV success are not prerequisites for CREATE. Status may be absent until the manager starts; the same CR UID is reconciled after startup. Keep existing Installation and Member CRs across later OLM upgrades. Operator status, adoption, operand reconciliation and uninstall safeguards remain as described in the README; removing the management plane never uninstalls the network.

## Verify management plane health

`KubeOVNInstallation/cluster` may already have been submitted before these checks; waiting for them is not a prerequisite for that CREATE. After approval (and optional early CR submission), run these bounded success checks and stop on failure:

```sh
INSTALL_PLAN="$(kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" -o jsonpath='{.status.installPlanRef.name}')"
CSV_NAME="$(kubectl get installplan.operators.coreos.com "$INSTALL_PLAN" \
  -n "$OLM_NAMESPACE" -o jsonpath='{.spec.clusterServiceVersionNames[0]}')"
printf '%s\n' "$CSV_NAME"
```

The CSV object may be created asynchronously. If it is present, continue immediately; otherwise repeat this read until the object appears, stopping on API/plan errors or a bounded timeout:

```sh
kubectl get csv.operators.coreos.com "$CSV_NAME" \
  -n "$OLM_NAMESPACE" --ignore-not-found -o name
```

Once the CSV object exists, wait with bounded timeouts for plan completion, CSV success and rollout health; stop and resolve on any failure:

```sh
kubectl wait --for=jsonpath='{.status.phase}'=Complete \
  installplan.operators.coreos.com/"$INSTALL_PLAN" -n "$OLM_NAMESPACE" --timeout=300s
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded \
  csv.operators.coreos.com/"$CSV_NAME" -n "$OLM_NAMESPACE" --timeout=300s
kubectl rollout status deployment/kube-ovn-operator -n "$OLM_NAMESPACE" --timeout=300s
```

Inspect the current OLM and Operator state:

```sh
kubectl get installplan.operators.coreos.com "$INSTALL_PLAN" -n "$OLM_NAMESPACE"
kubectl get csv -n "$OLM_NAMESPACE"
kubectl get deployment kube-ovn-operator -n "$OLM_NAMESPACE"
kubectl get kubeovninstallations.operator.kubeovn.io,ovncentralmembers.operator.kubeovn.io
kubectl get validatingadmissionpolicies,validatingadmissionpolicybindings
kubectl get validatingwebhookconfigurations
```

For the initial `1.18.0` release, when healthy expect CSV `kube-ovn-operator.v1.18.0` in `Succeeded`, a ready Deployment, both CRDs `Established`, the five policy/binding pairs present, and no Operator-owned `ValidatingWebhookConfiguration` (unrelated cluster webhooks may exist). The bundle does not create an Installation or Member instance (an explicitly submitted Installation may already exist) and creates no Operator runtime-state ConfigMap; OLM may have its own unpacked bundle ConfigMap. On an update, preserve existing CRs, operand CRDs/workloads and network state while checking the new CSV and Deployment.

## Upgrade

Check the [component image tags](../config/kube-ovn/README.md#component-image-tags) required by the new Operator image before approving its InstallPlan. The OLM bundle version and the Kube-OVN version advance independently. See [component upgrade and pause behavior](../README.md#reconcile-configuration-and-component-versions).

Before approving the upgrade InstallPlan, [check the stored network settings](../README.md#check-stored-network-settings-before-upgrading) against the target Installation CRD. If an existing `nicType` or `enforcement` value is invalid, leave the plan unapproved until you correct the Installation and verify the result. Let OLM deliver the CRDs through the InstallPlan.

Use a new bundle version/tag and a new published catalog image. Before updating the catalog or approving a new InstallPlan, preapply the prerequisites matching the new release for the same `$OLM_NAMESPACE`: apply `config/olm/prerequisites.yaml` for the default namespace, or render with `make olm-prerequisites-render OLM_NAMESPACE="$OLM_NAMESPACE"` and apply `dist/olm/prerequisites.yaml` for a custom namespace. Verify the five policy/binding names, `policyName` and actions; if no Installation singleton exists, repeat the optional dry-run probe. Do not run a CREATE dry-run or recreate an existing singleton.

Update the dedicated CatalogSource to the new catalog image and wait for READY:

```sh
: "${NEW_CATALOG_IMAGE:?export NEW_CATALOG_IMAGE to the new catalog image}"
kubectl patch catalogsource.operators.coreos.com kube-ovn-operator-catalog \
  -n "$OLM_NAMESPACE" --type=merge \
  -p "{\"spec\":{\"image\":\"$NEW_CATALOG_IMAGE\"}}"
kubectl wait --for=jsonpath='{.status.connectionState.lastObservedState}'=READY \
  catalogsource.operators.coreos.com/kube-ovn-operator-catalog \
  -n "$OLM_NAMESPACE" --timeout=300s
```

With `installPlanApproval: Manual`, the new catalog creates a new InstallPlan. Repeat the Subscription resolution, InstallPlan inspection and single-plan approval steps for the new plan: re-read the Subscription until a new `installPlanRef.name` appears and capture it as `INSTALL_PLAN`, require `RequiresApproval` with populated `status.plan` and no pending/failed lookups, review the expected CSV/CRD/RBAC changes, and approve only that new plan. Do not reapprove an old completed plan. Use the new CSV from this new plan (do not reuse the old CSV), allow asynchronous CSV object creation as above, then run bounded success checks and stop on failure:

```sh
INSTALL_PLAN="$(kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" -o jsonpath='{.status.installPlanRef.name}')"
CSV_NAME="$(kubectl get installplan.operators.coreos.com "$INSTALL_PLAN" \
  -n "$OLM_NAMESPACE" -o jsonpath='{.spec.clusterServiceVersionNames[0]}')"
kubectl get csv.operators.coreos.com "$CSV_NAME" \
  -n "$OLM_NAMESPACE" --ignore-not-found -o name
kubectl wait --for=jsonpath='{.status.phase}'=Complete \
  installplan.operators.coreos.com/"$INSTALL_PLAN" -n "$OLM_NAMESPACE" --timeout=300s
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded \
  csv.operators.coreos.com/"$CSV_NAME" -n "$OLM_NAMESPACE" --timeout=300s
kubectl rollout status deployment/kube-ovn-operator -n "$OLM_NAMESPACE" --timeout=300s
kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" \
  -o custom-columns='INSTALLED_CSV:.status.installedCSV,STATE:.status.state'
```

Require Subscription `STATE` to be `AtLatestKnown` and `INSTALLED_CSV` to equal `CSV_NAME`; stop and resolve otherwise. Preserve all existing management CRs, operand resources and network state. OLM Subscriptions do not accept arbitrary Helm values, though supported native configuration fields such as `spec.config.nodeSelector` remain available.

## Remove the management plane

Removing OLM or the Operator Deployment is not network uninstall. Never delete `KubeOVNInstallation/cluster` to remove OLM. For primary-network removal, follow [README: Uninstall the network](../README.md#uninstall-the-network) while the management plane, CRDs and VAP/B pairs remain available. Do not remove the management plane while an Installation or Member exists.

Require both resource checks to return no resources before selective management-plane removal:

```sh
kubectl get kubeovninstallations.operator.kubeovn.io
kubectl get ovncentralmembers.operator.kubeovn.io
```

Read the Subscription, require a non-empty installed CSV for `kube-ovn-operator` and no pending upgrade (`STATE` is `AtLatestKnown`):

```sh
kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" \
  -o custom-columns='INSTALLED_CSV:.status.installedCSV,STATE:.status.state'
INSTALLED_CSV="$(kubectl get subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE" -o jsonpath='{.status.installedCSV}')"
printf '%s\n' "$INSTALLED_CSV"
```

Require `INSTALLED_CSV` to start with `kube-ovn-operator.` and `STATE` to be `AtLatestKnown`; otherwise stop and resolve. Remove the Subscription first; deleting the Subscription alone leaves the CSV and Deployment running:

```sh
kubectl delete subscription.operators.coreos.com kube-ovn-operator \
  -n "$OLM_NAMESPACE"
```

Then remove only the CSV that Subscription left installed, and verify its Deployment is gone:

```sh
kubectl delete csv.operators.coreos.com "$INSTALLED_CSV" \
  -n "$OLM_NAMESPACE"
kubectl get deployment kube-ovn-operator -n "$OLM_NAMESPACE" --ignore-not-found
```

Remove the dedicated CatalogSource:

```sh
kubectl delete catalogsource.operators.coreos.com kube-ovn-operator-catalog \
  -n "$OLM_NAMESPACE"
```

Only if you created `kube-ovn-operator-group` and no other operator uses it, remove that OperatorGroup separately:

```sh
kubectl delete operatorgroup.operators.coreos.com kube-ovn-operator-group \
  -n "$OLM_NAMESPACE"
```

Selective removal leaves the two management CRDs, the five VAP/B pairs, operand CRDs/workloads and network data in place. Keep the shared CRDs, any shared OperatorGroup and the retained admission policies. Removing the management plane does not require deleting the retained prerequisites. Only after intentional network cleanup and full Operator retirement, delete exactly the prerequisites file you applied (`config/olm/prerequisites.yaml` for the default namespace or `dist/olm/prerequisites.yaml` for a custom namespace) as a separate explicit action.

## Developer appendix

### Pins and build inputs

| Property | Value |
|---|---|
| Package / channel | `kube-ovn-operator` / `stable` (default `stable`) |
| Version / minimum Kubernetes | `1.18.0` / `1.30.0` |
| Install mode | `AllNamespaces` only |
| Default namespace / ServiceAccount | `kube-ovn-operator` / `kube-ovn-operator` |
| Operator SDK | `1.42.3` |
| Default Operator image | `docker.io/kubeovn/operator:v1.18.0` (override at bundle build) |

The OLM inputs are `config/manager` (manager Deployment/specs), `config/rbac`, `config/crd/bases` (the two management CRDs), `config/manifests/bases` (CSV base), `config/samples`, `config/scorecard` and standalone `config/olm/prerequisites.yaml`. The generated `bundle/` is a `registry+v1` bundle whose manifests contain the CSV, two management CRDs and metadata; they contain no operand CRDs, Installation/Member instance, Operator runtime-state ConfigMap, Operator admission webhook/TLS or VAP/B objects. OLM may create its own unpacked bundle ConfigMap at install time, and operand ConfigMaps are created by the Operator only after a primary network is reconciled. OLM bundle generation, validation, catalog publication and custom prerequisite rendering do not read `charts/`, do not require Helm, and must work in a checkout without `charts/`.

`make image` packages the [Kube-OVN release manifest](../config/kube-ovn/README.md) at `/etc/kube-ovn-operator/release.json` in the Operator image. The OLM bundle image built from `bundle.Dockerfile` contains the generated OLM bundle. The catalog image points to the published bundle. Administrators set `CATALOG_IMAGE` to that catalog image.

Tooling is not downloaded by Make targets. The SDK CLI is for publishing and optional testing only: place `operator-sdk` `1.42.3` on `PATH` for bundle generation/validation. Build and push the runtime image and bundle image to a registry the cluster can pull:

```sh
export BUNDLE_VERSION=1.18.0
export IMAGE=registry.example.com/kubeovn/operator
export TAG=v1.18.0
export VERSION="$TAG"
export BUNDLE_IMG="${IMAGE}-bundle:v${BUNDLE_VERSION}"

make image
make bundle
make bundle-validate
make bundle-build
docker push "$IMAGE:$TAG"
docker push "$BUNDLE_IMG"
```

`make bundle` generates the OLM bundle from the `config/` inputs above with the fixed CSV base; `make bundle-validate` validates it and `make bundle-build` builds `bundle.Dockerfile`. For a custom namespace, `make olm-prerequisites-render OLM_NAMESPACE=<namespace>` requires `make`, Bash and the release sources, and writes `dist/olm/prerequisites.yaml` by replacing only the exact Operator ServiceAccount identities from `config/olm/prerequisites.yaml` without Helm or SDK.

### Optional SDK test path

Use this only on a clean, disposable developer test cluster; it is not the catalog administrator path. The cluster still needs working pod networking, DNS and API, and Kubernetes `1.30` or newer. If no OLM exists on that disposable cluster, `operator-sdk olm install` can bootstrap OLM Classic as an optional test-only step. Apply prerequisites before installing the bundle, then run the SDK test path:

```sh
export OLM_NAMESPACE=kube-ovn-operator
# After applying config/olm/prerequisites.yaml (or the custom render):
operator-sdk run bundle "$BUNDLE_IMG" \
  --namespace "$OLM_NAMESPACE" \
  --install-mode AllNamespaces
```

For an SDK test upgrade, preapply the new release prerequisites first, then use `operator-sdk run bundle-upgrade "$BUNDLE_IMG" --namespace "$OLM_NAMESPACE"`. To clean up only the SDK test install without deleting shared CRDs, the OperatorGroup or the retained prerequisites, use `--delete-all=false`; post-check the retained resources and delete prerequisites explicitly only when intentionally retiring the management plane:

```sh
operator-sdk cleanup kube-ovn-operator \
  --namespace "$OLM_NAMESPACE" \
  --delete-all=false
kubectl get crd \
  kubeovninstallations.operator.kubeovn.io \
  ovncentralmembers.operator.kubeovn.io
kubectl get validatingadmissionpolicies,validatingadmissionpolicybindings
kubectl get validatingwebhookconfigurations
```
