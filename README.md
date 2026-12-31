# Kube-OVN Operator

`kube-ovn-operator` manages the primary Kube-OVN network directly through Kubernetes APIs. It renders and reconciles Kube-OVN components from its own templates and observes their state from live resources. The Operator management plane is installed by either the Helm Chart or OLM Classic. These are independent alternatives for installing, upgrading, removing and packaging this Operator. Never run the Helm-installed and OLM-installed Kube-OVN Operator managers in the same cluster. Installing Helm tooling and OLM Classic tooling together is not itself a conflict. Helm is also used during phase-one adoption to read an existing Kube-OVN operand release. Operand release import is independent of the management-plane installer. Helm is not part of ongoing component reconciliation.

See [`config/kube-ovn/release.json`](config/kube-ovn/release.json) for the Kube-OVN version and supported architectures on this branch. The [Kube-OVN release guide](config/kube-ovn/README.md) explains each field and how to update it.

Kube-OVN Operator is licensed under the [Apache License, Version 2.0](LICENSE).

## Architecture

The Operator management plane provides the Operator Deployment, ServiceAccount, RBAC, two management CRDs and five native ValidatingAdmissionPolicy and binding pairs. Both Helm and OLM Classic use the same Operator image with equivalent CRDs, admission policy and binding names, and guard semantics. RBAC scope is not identical in every mode. Under OLM Classic AllNamespaces, the namespaced event permission applies across target namespaces. The Helm Chart binds that permission only in the Operator namespace. Kubernetes `1.30` or later provides the required ValidatingAdmissionPolicy API.

The Helm Chart renders all five policies and bindings itself. SDK `1.42.3` rejects ValidatingAdmissionPolicy and binding objects in an OLM `registry+v1` bundle. OLM releases therefore deliver them separately in `config/olm/prerequisites.yaml`. Apply that artifact before creating an OLM Subscription. See [docs/olm.md](docs/olm.md) for the standalone OLM administrator procedure.

There is no admission webhook server, admission Service, admission CA or TLS material, init Job, `init` command, external service, extra Job, automatic manager VAP mutation, or Operator state ConfigMap.

| API | Name | Role |
|---|---|---|
| `KubeOVNInstallation` | `cluster` | Singleton desired state, lifecycle controls, and observed network status. |
| `OVNCentralMember` | `central-0` to `central-2` | Operator-owned placement slot for each OVN Central instance. Administrators can request a move in a three-member cluster by changing `spec.nodeName`. |

The Operator creates namespaced resources inside `spec.config.namespace`, Kube-OVN CRDs, Services, TLS material, and Kube-OVN workloads. Managed component health and applied state are derived from live workloads, services, EndpointSlices, and NB/SB state. The source Helm operand release storage is read only during adoption and is never a continuing source of desired state or managed health.

`spec.config.features.enableAnp` defaults to `false`. Fresh installations with this default have no Network Policy API CRDs, no policy API dependency, and keep the consumer flag false. Optional AdminNetworkPolicy/ClusterNetworkPolicy integration and its external preinstallation requirement are described in [Network Policy APIs (ANP)](#network-policy-apis-anp).

All network events feed one work queue with one active reconcile worker. Independent components can progress in the same pass, while Central restarts and database membership changes are serialized. A leader-election Lease prevents two Operator replicas from writing. The direct client performs live reads and writes, and metadata-only informers deliver change events without caching Secret contents.

The main workflows are:

- fresh installation
- existing Helm release adoption
- configuration and component-version reconciliation
- three-voter Central member replacement
- protected network uninstall

There is no built-in rollback token or automatic rollback to an earlier deployment. Reconciliation always converges toward the latest valid desired state and the Kube-OVN version specified by the running Operator.

## Network Policy APIs (ANP)

Fresh installations match the upstream [kubeovn/kube-ovn release-1.17](https://github.com/kubeovn/kube-ovn/tree/release-1.17) behavior. The upstream Kube-OVN Chart defaults `func.ENABLE_ANP=false` and `kube-ovn-controller` keeps `--enable-anp` false, so `spec.config.features.enableAnp` defaults to `false`. In this default mode the Operator installs no Network Policy API CRDs, has no dependency on those APIs, and leaves the feature disabled.

Before explicitly setting `spec.config.features.enableAnp: true` on a fresh Installation, or enabling it later on a non-adopted Installation, the administrator must preinstall the three Network Policy API CRDs externally and confirm they are Established and served/discoverable: `AdminNetworkPolicy` `v1alpha1` and `BaselineAdminNetworkPolicy` `v1alpha1` in group `policy.networking.k8s.io`, and `ClusterNetworkPolicy` `v1beta1` in the same group. Offline manifests are already included under `pkg/render/assets/crds/` (`policy.networking.k8s.io_adminnetworkpolicies.yaml`, `policy.networking.k8s.io_baselineadminnetworkpolicies.yaml`, and `policy.networking.k8s.io_clusternetworkpolicies.yaml`): AdminNetworkPolicy and BaselineAdminNetworkPolicy use the upstream [v0.1.7 manifests](https://github.com/kubernetes-sigs/network-policy-api/tree/v0.1.7/config/crd/experimental), and ClusterNetworkPolicy uses the [v0.3.1 manifest](https://github.com/kubernetes-sigs/network-policy-api/tree/v0.3.1/config/crd/experimental), which keeps `v1alpha2` served and uses `v1beta1` for storage. These manifests are distributed under the [Apache License 2.0](pkg/render/assets/crds/LICENSE.network-policy-api).

Verify that the target API Server accepts the supplied manifests (for example with a server-side dry-run) before enabling the feature, because CEL support varies by Kubernetes version. For example, Kubernetes 1.30.3 rejects the upstream ANP/BANP v0.1.7 CEL `isCIDR()`, and Kubernetes 1.31.0 rejects the packaged CNP manifest's CEL budget; the Operator still operates normally with ANP disabled on both versions. Do not assume blanket Kubernetes-version compatibility for enabling ANP. Create missing CRDs externally only after verifying acceptance. For fresh and non-adopted enabling, the Operator never creates, overwrites, replaces, takes ownership of, or deletes externally supplied policy CRDs or policy instances; it also must not be given a script that applies these manifests over already-installed, in-use policy CRDs. The Operator does not hardcode a Kubernetes version check, remove upstream CIDR validations, or silently disable ANP.

When `enableAnp` is enabled and a required API is missing or unsupported, the Operator reports `PolicyAPIsUnavailable` in status with the missing API name and version before any network writes or consumer rollout, and recovers when the API is supplied. Disabling ANP or uninstalling the network never deletes externally supplied policy CRDs or existing policy instances.

Adoption retains the imported Helm setting (`func.ENABLE_ANP` / `--enable-anp`) and reuses the existing AdminNetworkPolicy, BaselineAdminNetworkPolicy and ClusterNetworkPolicy APIs. A missing API while enabled remains a `PolicyAPIsUnavailable` diagnostic rather than a signal to disable ANP. For the tested legacy path where the existing ClusterNetworkPolicy CRD serves and stores only `v1alpha2`, the Operator updates that existing CRD in place before rolling out the Controller so it also serves `v1beta1` and stores `v1beta1`, while retaining `v1alpha2`, the CRD UID and existing policy instances without implicitly migrating instances. Upstream release-1.17's Kind test harness pins ANP/BANP v0.1.7 and CNP v0.3.0; this repository's packaged target release uses CNP v0.3.1 for that legacy upgrade.

## Durable state and admission

The two management custom resources are the only durable Operator state store. Reconciliation state and adoption preview details live in the structured status of `KubeOVNInstallation` and `OVNCentralMember`; there is no operator-state ConfigMap, archived ConfigMap, preview ConfigMap, `plan.json`, compressed whole-state blob, or Secret fallback. Operand ConfigMaps, OVN data and serving TLS, and source Helm operand release records remain as before.

The authoritative record is `KubeOVNInstallation.status.reconciliation`. It includes `installationUID`, `namespace`, `applied` (`config`, `configHash`, `revision`, `topologyRevision`, `bundle`, `bindings`), `bindings`, `inventory`, `pending` (present only while an unresolved generic writer intent exists), `adoptionPending` (a read-only derived boolean present only when true), `cleanup`, `activeSlot`, `moveRef` (`name`, `uid`, `digest` for the active replacement only), and scoped lifecycle state as needed. Workflow-specific adoption target and checkpoint fields stay in `status.reconciliation.adoption`, such as `lastCheckpoint`, `sharedReplicasTarget` and `scaleWriteStarted`. `adoptionPending` is derived in the same status commit from real unsettled adoption state: an in-flight adoption round, a nonempty `pendingMetadataObject`, or a `pendingPodPatch`. It is not a sticky flag, not a synthetic generic writer intent, and never appears in `spec`. Bindings and inventory use lower camel JSON names such as `nodeUID`, `storagePath`, `nbCID`, `nbSID`, `sbCID` and `sbSID`. The inventory records verified resource identities and last rendered managed fields, never Secret contents. Public status fields such as conditions, components, versions, adoption, Central topology, upgrade and uninstall remain. Each `OVNCentralMember` also carries `status.replacementCheckpoint` with `current` and optional `previous` entries containing `digest` and `move` (the existing move map, including replacement details); `previous` supports a cross-resource compare-and-swap.

During a supported adoption preview, the single sanitized preview is stored at `status.reconciliation.adoption.plan`, identified publicly by `status.adoption.planHash`. A verified Helm import is retained even when the pre-transfer target is invalid or unsupported. Before transfer starts, an invalid or unsupported target hides the public `planHash` until a valid preview or transfer starts. After commit the preview is kept once as `status.reconciliation.lastAdoption.plan`.

The global commit updates `KubeOVNInstallation/cluster` through the `/status` subresource with its UID and resourceVersion. Before the Installation references a replacement digest in `status.reconciliation.moveRef`, the Operator persists the new slot checkpoint in `OVNCentralMember.status.replacementCheckpoint`; the prior referenced entry is preserved across a failed compare-and-swap, and an older orphan checkpoint is ignored. Writes to the two CRs are not atomic across resources: a single global commit does not make Member and Installation updates a transaction. Recovery relies on the ordering, digests and fresh reads described above, not on assumption of atomic cross-resource writes.

Before deletion, the API server checks pending actions and the checkpoint UID on the stored object as described in [Uninstall the network](#uninstall-the-network). A populated CR that is missing required state is not treated as fresh. If a committed status loses `status.reconciliation.applied` while outer `status.appliedRevision` or other committed evidence remains, reconciliation stops with `RecoveryRequired` before dispatch or cleanup and never overwrites committed evidence with a new baseline or restarts bootstrap from revision 1. Pre-commit fresh installation and adoption requests remain valid. Earlier unreleased prototypes used Operator ConfigMaps for runtime state and adoption previews. Those ConfigMaps are not read or imported, and there is no automatic safe transition for an already populated development cluster.

After the first commit, the controller checks the working Central bindings in `status.reconciliation.bindings` against the verified slot count in `status.reconciliation.applied.bindings`. Both lists must contain one slot or both must contain three. Node identities may differ during a move. If either list is missing or the counts are inconsistent or unsupported, the controller reports `RecoveryRequired`, preserves the public revision and evidence, and blocks network writes and cleanup.

Admission is native Kubernetes admission:

- The Helm Chart renders five policies and identically named bindings from `charts/kube-ovn-operator/templates/admission-policy.yaml` with its normal resources.
- OLM Classic delivers the same five policies and identically named bindings separately in `config/olm/prerequisites.yaml`. Apply `kubectl apply --server-side -f config/olm/prerequisites.yaml` before creating the Subscription. The default namespace is `kube-ovn-operator`. For a custom namespace run `make olm-prerequisites-render OLM_NAMESPACE=<namespace>` and apply `dist/olm/prerequisites.yaml`. Only the exact Operator ServiceAccount identities change and the renderer needs no Helm.
- The five policy and binding names are `kube-ovn-operator-installation`, `kube-ovn-operator-member`, `kube-ovn-operator-member-delete`, `kube-ovn-operator-status`, and `kube-ovn-operator-network-warning`. The `member-delete` pair guards Operator-only Member deletion without requiring parent parameters.
- Policies guard Installation and Member CREATE, UPDATE and DELETE and both `/status` subresources. They match explicit resources only, with no wildcard resources and no ConfigMap rules. CRD CEL rules cover the singleton name, supported Central slots and immutable fields. Domain validation errors remain conditions rather than admission rejections.
- The Operator identity is the `kube-ovn-operator` ServiceAccount in the actual management namespace, `system:serviceaccount:<operator-namespace>:kube-ovn-operator`.
- A separate Warn action policy emits the network-loss warning for every Installation DELETE request, whether denied or allowed, independently of manager readiness. Refusals preserve the machine-readable reason strings `ProtectedNetworkUninstall`, `ManagementStateUnmanaged`, `PendingNetworkAction`, `MemberManagedByOperator`, `ConfigImportRequired` and `InvalidCentralMember` where applicable. See [Uninstall the network](#uninstall-the-network) for installation DELETE eligibility and precedence.
- The Operator never creates, updates or deletes admission policies or bindings. Helm keeps its policies and bindings on management Chart uninstall with `helm.sh/resource-policy: keep`. OLM bundle upgrades and removal do not manage the separately applied prerequisites. API server admission remains active while the Operator is stopped. Remove policies and bindings explicitly only after network cleanup.

## Repository layout

| Path | Responsibility |
|---|---|
| `cmd/main.go` | SDK-compatible long-running Operator entrypoint built from `./cmd`. |
| [`config/kube-ovn/release.json`](config/kube-ovn/release.json) | Kube-OVN release manifest for this branch. |
| `cmd/verify-release` | Release manifest validation for `make check` and `make image`. |
| `pkg/manager` | controller-runtime setup, leader election, readiness checks for CRDs and native admission policies, watches, and CLI dispatch. |
| `pkg/apis/operator/v1alpha1` | Typed phase-one API, status protocol types, and generated deepcopy code. |
| `pkg/controller` | Singleton reconciliation, status commit, checkpoint ordering and lifecycle evaluation. |
| `pkg/journal` | Structured status persistence and per-resource managed data (no ConfigMap storage). |
| `pkg/render` | Operator-owned component templates and native Kubernetes rendering. |
| `pkg/central` | Per-member Deployments, Services, placement, and membership transitions. |
| `pkg/adoption` | Helm import, verification, preview, and incremental takeover. |
| `pkg/health` | Workload, endpoint, database, and network observations. |
| `pkg/raft` | NB/SB inspection, version pin, and database membership operations. |
| `pkg/resource` | Native create/update/delete behavior and allocation preservation. |
| `pkg/uninstall` | Dependency-ordered cleanup of verified owned resources. |
| `charts/kube-ovn-operator` | Management-only Helm Chart, CRDs, and Helm `templates/admission-policy.yaml`. |
| `config/manager`, `config/rbac`, `config/crd/bases`, `config/manifests/bases`, `config/samples`, `config/scorecard` | OLM Classic SDK release inputs. |
| `config/olm/prerequisites.yaml` | Standalone OLM release artifact with the five native admission policy and binding pairs. |
| `PROJECT`, `bundle/`, `makefiles/olm.mk`, `hack/olm/` | OLM Classic SDK project metadata, bundle build, validation and prerequisite rendering. |
| [`docs/olm.md`](docs/olm.md) | Standalone OLM Classic administrator procedure for installation, catalog subscription, manual InstallPlan, update, verification and deactivation. |
| `test/integration` | Envtest API and reconciliation workflow tests. It remains a Helm fixture. |
| [`test/e2e`](test/e2e/README.md) | Ginkgo suites for installation, adoption, reconciliation, member replacement, networking and uninstall on a real cluster. |

## Initialization and generation

The project uses an Operator SDK `go/v4` layout with controller-runtime. The reviewed API schema is shared by both management-plane paths. `charts/kube-ovn-operator/crds/` and `config/crd/bases/` match, with parity tests guarding the equivalence. `controller-gen` generates only `pkg/apis/operator/v1alpha1/zz_generated.deepcopy.go` from the Go API types.

Helm and OLM packaging are independent build paths. OLM packaging uses the SDK release inputs under `config/manager`, `config/rbac`, `config/crd/bases`, `config/manifests/bases`, `config/samples` and `config/scorecard`, plus the separate `config/olm/prerequisites.yaml`. The generated OLM `bundle/` is independent of the component release manifest `config/kube-ovn/release.json` and is not built from the Helm Chart.

Use these commands after API type changes:

- `make generate` regenerates deepcopy code.
- `make verify-generated` verifies deepcopy output and runs the Chart and API tests.

The integration harness installs the exact CRDs and rendered admission policies from the Helm Chart into envtest and never uses a local kubeconfig or a live cluster. Existing envtest remains a Helm fixture.

## Build and test

[GitHub Actions](.github/workflows/ci.yaml) runs on pull requests, pushes to `main`,
`release-*` and `feature/**` branches, `v*` tags, and manual dispatch. It checks Go
formatting, lint, unit tests, the Helm Chart and Kind fixtures, and runs
the API and controller integration tests in envtest. Native Linux amd64
and arm64 runners each build and start the Operator image. Download either
image artifact and run `docker load -i operator.tar` to use it locally.
The [full Kind matrix](test/e2e/README.md#github-actions) runs every Ginkgo
case on amd64. Each lifecycle gets a fresh cluster and the same Operator
artifact. The coverage check compares the JUnit results with the discovered
test names and fails if any case lacks a passing result.

Prerequisites for the local gates are Go `1.27.5`, Helm for the Chart fixture and lint, Docker for image builds, and `golangci-lint` for `make lint`. OLM bundle generation and validation additionally require `operator-sdk` `1.42.3`. Chart users need no OLM or SDK. OLM catalog administrators need no Helm, Chart source or `operator-sdk` client. Integration tests require etcd, kube-apiserver, and kubectl from envtest. End-to-end targets require Kubernetes `1.30` or later.

```sh
make check
make verify-generated
make test-integration
helm lint ./charts/kube-ovn-operator
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator --include-crds
```

`make check` runs formatting verification, `go vet`, `make verify-release`, unit tests, and `make build`, producing `bin/kube-ovn-operator` from `./cmd`. `make test-integration` runs `./test/integration/...` with the `integration` build tag. When `KUBEBUILDER_ASSETS` is unset, the test tries to download envtest `1.34.1`. Set `KUBEBUILDER_ASSETS` to an existing binary directory for offline runs.

Use `make test-kind` to validate the Kind runner, fixtures and helper scripts offline, including the native admission dry-run enforcement check and no-wait management bootstrap regression, and `make test-e2e-list` to discover Ginkgo cases. With a local Operator image, `make e2e` provisions a three-node Kind cluster, installs the Operator, runs fresh installation and network checks, and deletes the cluster. For an existing cluster, `make test-e2e` defaults to read-only checks and requires an explicit kubeconfig and context. See the [E2E guide](test/e2e/README.md) for image requirements, adoption and debugging.

A passing suite covers only its fixture and build. The [scenario matrix](test/e2e/scenarios.md) distinguishes automated, partial, qualification, integration, fault-injection and manual evidence; this repository does not claim that every scenario is tested for every build.

## Kube-OVN release manifest and Operator image

Each branch carries its own [`config/kube-ovn/release.json`](config/kube-ovn/release.json). Both Helm and OLM use the Operator image built with that manifest. See the [Kube-OVN release guide](config/kube-ovn/README.md) for field definitions, component image tags, adoption and upgrade rules, and the optional OVN schema check.

After all checks pass, CI combines both native builds into one OCI image index
and verifies that it contains `linux/amd64` and `linux/arm64`. Only the following
pushes to `kubeovn/operator` publish to `docker.io/kubeovn/operator`.

| Push | Image tags |
|---|---|
| `main` branch | Full commit SHA. The current branch head also updates `dev-latest`. |
| `release-*` branch | Full commit SHA. The current branch head also updates the tag matching the branch name. |
| Git tag such as `v1.18.0` | The Git tag must match `operatorVersion` in the release manifest. The separate `version` field selects Kube-OVN. |

Set the Actions secrets `DOCKER_USERNAME` and `DOCKER_PASSWORD` to a Docker Hub
username and an access token with write access to the repository. Use a published
SHA or release tag for repeatable installs. Set `operator.image.repository` and
`operator.image.tag` in Helm, or set `IMAGE` and `TAG` when running `make bundle`.

GitHub retains the `operator-amd64` and `operator-arm64` artifacts for three days
by default. Set the Actions variable `OPERATOR_ARTIFACT_RETENTION_DAYS` to
change this period within the repository limit. Artifact expiration leaves
Docker Hub tags intact. The workflow never deletes published tags.

To build a local image, run the following commands.

```sh
make verify-release
make image VERSION=v1.18.0 IMAGE=registry.example.com/kubeovn/operator TAG=v1.18.0
```

## Install the management plane

Choose the two namespaces independently before installation.

| Resources | Default namespace | Override |
|---|---|---|
| Operator Deployment, ServiceAccount and leader Lease | `kube-ovn-operator` | Helm `--namespace` or OLM `OLM_NAMESPACE` with matching admission prerequisites |
| Kube-OVN network workloads | `kube-system` | `KubeOVNInstallation.spec.config.namespace` or `cluster.spec.config.namespace` for the Helm installation hook |

Use the existing namespaces on upgrades. Adoption imports the live network
workload namespace from the source release. Its Helm release records can be
in a different namespace.

Choose exactly one management-plane alternative for this Operator. The Helm Chart and OLM Classic are independent. Never run both Kube-OVN Operator managers in one cluster. Both provide the same Operator image, equivalent CRDs and guard semantics, and five native admission policy and binding pairs. RBAC scope differs as described in [Architecture](#architecture). Kubernetes `1.30` or later is required. API access must remain available before the primary CNI exists, and `kube-proxy` or equivalent must forward ClusterIPs from `hostNetwork` Pods before Kube-OVN is ready.

### Helm Chart

The Helm Chart is the default path for primary network bootstrap. The Chart defaults `cluster.create` to false. Its default configuration creates no `KubeOVNInstallation`, operand workload, or operand ConfigMap.

Helm starts two Operator replicas with Lease-based leader election. Each needs a separate Linux node with the health port available. If only one node is eligible, add `--set operator.replicas=1` to the install and upgrade commands.

Size Central independently. For a fresh single-node network, set `spec.config.central.replicas: 1` and `spec.config.central.nodeSelector: {}` in the Installation. The Kube-OVN controller defaults to the Central member count. See the [Helm hook example](charts/kube-ovn-operator/README.md#optional-one-shot-hook).

```sh
helm install kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator \
  --create-namespace
```

Using `--namespace` keeps the release records and the Operator together.
If Helm uses the `default` release namespace, the Chart places the Operator
in `operator.namespace` (default `kube-ovn-operator`) and keeps the release
records in `default`. Use the same release namespace for later Helm commands.

The Operator Deployment and a valid `KubeOVNInstallation/cluster` may be created in parallel. The API server stores a valid CR while the manager is Pending. Status may be absent until the Operator starts. After leader election and cache sync, the initial reconcile processes the same UID without resubmission.

Helm `--wait` delays a `post-install` hook until the Deployment is ready. Helm 3 `--atomic` and Helm 4 `--rollback-on-failure` also wait for readiness. Omit those options when the Operator Deployment and the Installation start concurrently. The standard hook runs after ordinary resource submission, not after Pod readiness. It does not wait for policy propagation or check enforcement. Upgrades can keep readiness waiting.

After the ordinary resources are submitted, confirm that both management CRDs are established and all five native policies and identically named bindings exist. The Chart submits the ValidatingAdmissionPolicies and bindings with its normal resources. No separate manual apply is needed for Helm.

```sh
kubectl wait --for=condition=Established \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io
kubectl get validatingadmissionpolicies \
  kube-ovn-operator-installation kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status kube-ovn-operator-network-warning
kubectl get validatingadmissionpolicybindings \
  kube-ovn-operator-installation kube-ovn-operator-member \
  kube-ovn-operator-member-delete \
  kube-ovn-operator-status kube-ovn-operator-network-warning
```

Explicit creation can check policy enforcement first. Run a server-side dry-run of an Adopt CREATE with an empty config. The Installation policy must reject it as `Forbidden` with `ConfigImportRequired`. A CRD schema error or unrelated validation error does not prove policy enforcement. The Helm `cluster.create` hook does not run this check.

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

Helm and OLM use `hostNetwork` for API access before the primary CNI is available. Both select Linux nodes and tolerate the `NoSchedule` taints for control-plane, legacy master, not-ready, network-unavailable and CriticalAddonsOnly. OLM defaults to one replica. See the [Chart values](charts/kube-ovn-operator/README.md#values) for scheduling and image overrides.

The health server binds to the primary Pod IP (`status.podIP`), normally the node's primary IP, and serves `/healthz` and `/readyz` on TCP port `8081`. To change the Helm port, use `--set operator.healthProbe.port=18081`.

The default `RollingUpdate` limits (`maxSurge: 0`, `maxUnavailable: 1`) scale down the old ReplicaSet without waiting for a Ready surge Pod. With one eligible node the replacement may briefly stay `Pending` until the old Pod releases the health port. Set `operator.strategy` to configure rolling limits or select `Recreate`, which waits for the old Pod to terminate and omits `rollingUpdate`. Changing only the strategy takes effect on the next Pod template rollout. Reconciliation pauses briefly during rotation while server-side CEL and native admission policies remain active. Operand strategies and replicas stay unchanged.

Network components use their own `spec.config.*.nodeSelector`, `tolerations`, resources and rollout settings. On fresh installs the Kube-OVN controller defaults to one replica per Central member (three by default). The monitor defaults to one replica. Explicit replica counts and counts imported during adoption take precedence.

Set `cluster.create: true` to create the singleton once during Helm install. Review the [fresh installation defaults](charts/kube-ovn-operator/values.yaml) and override the fields under `cluster.spec` that differ for your cluster. **For [Helm adoption](charts/kube-ovn-operator/README.md#adopt-an-existing-helm-release), remove the entire `cluster.spec.config` block.** Use `config: null` in a Helm override file to clear the Chart defaults. Omit `spec.config` entirely in a directly submitted Adopt CR.

The Chart validates the request and renders `KubeOVNInstallation/cluster` as a one-shot `post-install` hook. The hook skips an existing Installation. Helm upgrades and uninstall leave the Installation unchanged. To manage the request separately, keep `cluster.create: false` and submit the CR explicitly.

### OLM Classic

OLM Classic is an independent alternative for installing, upgrading, removing and packaging the Operator. Never run both Kube-OVN Operator managers in the same cluster. OLM catalog administrators need no Helm, Chart source or `operator-sdk` client. OLM packagers use `operator-sdk` `1.42.3` only for bundle generation and validation.

OLM Classic requires its own CRDs and running controllers, including `olm-operator` and `catalog-operator`, plus catalog, network, API and image-unpacking prerequisites. Reuse an existing OLM installation when present. OLM controllers and unpacked Operator Pods need a working cluster CNI, DNS and API access. Do not assume OLM can start on a CNI-less cluster. OLM startup does not require Helm. The cluster must not run another primary CNI beside Kube-OVN.

Apply the separately delivered release artifact `config/olm/prerequisites.yaml` before creating the Subscription. The default namespace is `kube-ovn-operator`.

```sh
kubectl apply --server-side -f config/olm/prerequisites.yaml
```

For a custom namespace, render the artifact with `make olm-prerequisites-render OLM_NAMESPACE=<namespace>` and apply `dist/olm/prerequisites.yaml`. Only the exact Operator ServiceAccount identities change and the renderer needs no Helm. SDK `1.42.3` rejects VAP and binding objects in a `registry+v1` bundle, so these five pairs ship outside the bundle.

Catalog administrators use a manual InstallPlan. Before approving an upgrade plan, preapply the matching updated VAP prerequisites. Once the two management CRDs are Established and the five admission policies and bindings are effective, an optional separate `KubeOVNInstallation/cluster` may be created even while the Operator Deployment is Pending. Do not wait for Deployment readiness, leader election or a Succeeded CSV before creating the CR. Follow [docs/olm.md](docs/olm.md) for the standalone OLM administrator procedure.

Continue with [Fresh installation](#fresh-installation) to create a new network. Continue with [Adopt an existing Helm cluster](#adopt-an-existing-helm-cluster) to import an existing Helm operand release. Both network workflows are identical for Helm and OLM Classic management planes.

## Management plane lifecycle, upgrades and reinstall

Management-plane operations are distinct from network uninstall and apply to either management-plane alternative. Never run both Kube-OVN Operator managers in one cluster. Upgrading, reinstalling or removing either management plane never deletes `KubeOVNInstallation/cluster`, Central members, operand workloads, tenant resources, host database directories, OVN TLS or source Helm release records.

### Check stored network settings before upgrading

Run this check on the target cluster before applying the Helm CRDs or approving an OLM upgrade InstallPlan. An older CRD could store values that the Operator rejected during reconciliation. The new schema checks both fields at admission.

```sh
kubectl get kubeovninstallation cluster --ignore-not-found \
  -o go-template='{{printf "nicType=%#v enforcement=%#v\n" .spec.config.networking.pods.nicType .spec.config.networkPolicies.enforcement}}'
```

If the command succeeds with no output, there is no Installation to check. Otherwise, `<nil>` means the field was omitted and can stay unset. An explicit empty string (`""`) is invalid.

| Field | Allowed explicit values |
| --- | --- |
| `spec.config.networking.pods.nicType` | `veth-pair`, `offload-port`, `dpdk-port` |
| `spec.config.networkPolicies.enforcement` | `standard`, `lax` |

Stop on a read error or an invalid value. Compare invalid settings with the running Controller's `--pod-nic-type` and `--np-enforcement` arguments. Correct the intended settings on the existing Installation and repeat the check before proceeding. Keep valid non-default settings intact.

### Helm Chart lifecycle

Helm installs the CRDs in `./charts/kube-ovn-operator/crds/` on first install and does not upgrade them on `helm upgrade`. Helm 3.19 records these CRDs with manager `helm` through `Update`, so server-side apply conflicts with that field ownership. Review the CRD differences first, then use client-side apply without `--server-side` or `--force-conflicts`; an optional server dry-run checks the update:

```sh
kubectl apply --dry-run=server -f ./charts/kube-ovn-operator/crds/
kubectl apply -f ./charts/kube-ovn-operator/crds/
kubectl wait --for=condition=Established --timeout=120s \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io
```

Confirm both CRDs are `Established` and carry the updated definitions before running the management upgrade. The first client-side apply normally adds the missing `last-applied-configuration` annotation. Helm submits its own admission policies and bindings through the Chart, so do not manually reapply them.

```sh
helm upgrade kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-operator --wait
```

Use the same release name and management namespace when upgrading, uninstalling or reinstalling the Chart. The cluster-scoped policy bindings name `system:serviceaccount:<operator-namespace>:kube-ovn-operator`; installing a second management release in another namespace requires deliberately replacing the cluster-scoped policies and bindings rather than running two management planes.

`helm uninstall` removes non-retained management resources such as the Deployment and RBAC, but it leaves the CRDs, the kept ValidatingAdmissionPolicies and bindings, the Installation, and the network in place. Reconciliation stops while the Operator is absent, and native admission continues to guard management objects. To remove a network, use the explicit authorized Installation deletion below first; remove the management Chart and then the retained admission objects separately only after network cleanup is complete.

### OLM Classic lifecycle

OLM updates use a new bundle version and catalog upgrade graph with a manual InstallPlan. Before approving the new plan, render and apply the matching updated VAP prerequisites from `config/olm/prerequisites.yaml` or the custom-namespace rendered artifact. OLM bundle updates do not manage those separately applied prerequisites. Removing the Subscription, CSV or CatalogSource leaves the two management CRDs and the five policy and binding pairs in place. Catalog administrators need no Helm, Chart source or `operator-sdk` client. Follow [docs/olm.md](docs/olm.md) for the standalone installation, manual InstallPlan, update and removal procedure.

## Fresh installation

This network workflow is identical for either management plane. Adapt the CIDRs, node selector and interface in [examples/fresh-install.yaml](examples/fresh-install.yaml). The example uses the existing `kube-system` namespace. To use a custom namespace, create it first and set `spec.config.namespace` before submitting the Installation. This field is immutable.

```sh
kubectl create -f examples/fresh-install.yaml
kubectl rollout status deployment/kube-ovn-operator -n kube-ovn-operator
kubectl wait --for=condition=Available kubeovninstallation/cluster --timeout=10m
kubectl get kubeovninstallation cluster -o yaml
```

The rollout command assumes the default management namespace. The `Available` wait applies only to successful fresh installs. For a failed or blocked request, inspect status and conditions instead.

Fresh installation applies only to an empty primary-network install. Existing Kube-OVN workloads, another primary CNI, conflicting retained objects, or a legacy Helm release must be resolved first. For an existing Helm cluster, use adoption instead.

The Operator selects the first matching Nodes in ascending name order. An omitted or null `spec.config.central.nodeSelector` inherits `spec.config.global.nodeSelector`. If neither selector is set, Central requires `kube-ovn/role=master`. Set `central.nodeSelector: {}` to allow any eligible Node, even when a global selector is set. Immediately after fresh binding, `replicas`, `nodeSelector`, network stack, network identity, MTU, and TLS trust mode become fixed by the safe-change rules.

The Operator uses `version` from [`config/kube-ovn/release.json`](config/kube-ovn/release.json) as the Kube-OVN image tag. The standard Central entrypoint initializes empty hostPath storage according to `spec.config.central.replicas`.

| Replicas | Fresh NB and SB databases | `status.central.mode` |
| --- | --- | --- |
| 1 | Standalone on the selected Node | `Standalone` |
| 3 (default) | One three-member Raft group per database | `Cluster` |

A single address can also identify an existing one-member Raft group, for example after a v1.16.23 Helm installation with `OVN_CENTRAL_MODE=cluster`. Adoption preserves that group and reports `Cluster`. The Operator queries `_Server.Database.model` on both local OVSDB sockets. The models must agree. The Operator never requests a database format conversion.

The Operator manages deployment, configuration, upgrades, adoption, member replacement and status. The official Kube-OVN image and OVSDB run the databases and handle recovery.

Before recreating a missing active Deployment or scaling a stopped member back to one, the Operator checks the bound Node UID, address and database host path and confirms that the previous processes have exited. This also applies during Helm handover. An in-place restart can proceed without a quorum or offline file checks. Fresh installs and new replacement targets still require empty, idle storage. Kubernetes handles individual container and Pod restarts within an active Deployment.

Replacing a disk while preserving the database directory at the same host path requires no change to the binding. After startup the Operator verifies the mounted path and the live Northbound and Southbound databases. For Raft it also verifies cluster IDs, server IDs and membership. A healthy standalone database alone cannot prove that the original data was restored.

After startup the Operator checks the live databases. In a three-member cluster, one member rejoining on its original Node, address and storage can receive a new server ID (SID) in either or both databases. The Operator records the pair together once both original cluster IDs (CIDs) match, both groups have one leader each and all three caught-up voters agree on the exact membership without the superseded SIDs. The verified topology revision advances once. During adoption this is allowed only after handover starts and preserves the original import evidence. Explicit member replacement follows its own checkpoint. A one-member Raft group must retain its original IDs.

The default fresh-install network profile is standalone Kubernetes with Geneve, IPv4, IPv6, or dual stack and hostPath database storage. An IPv4 or IPv6 Node InternalIP is required for every Central host independently of the Pod and Service address family. A single replica has control-plane downtime during restart.

The Operator creates the initial OVN TLS Secret when OVN TLS is enabled. After initialization, `kube-ovn-controller` owns certificate renewal. The Operator reports invalid or missing TLS state and does not generate replacement credentials.

Component HTTPS is independent of OVN database TLS. With metrics and `spec.config.networking.tls.secureServing` enabled, the controller, CNI and monitor serve HTTPS probes. They default to TLS 1.3 and use Go's default key exchange groups so older kubelets can negotiate a shared group.

## Adopt an existing Helm cluster

The source is an existing Helm-managed Kube-OVN operand release. Importing it is independent of how the Operator management plane was installed. Both the Helm Chart and OLM Classic management planes support this adoption workflow. Never run both Kube-OVN Operator managers in one cluster.

The adoption example is [examples/adopt-helm.yaml](examples/adopt-helm.yaml). Stop every external writer before starting the handover. Keep the source Helm record, original Chart, values, images, and host database files intact.

Adoption uses `spec.adoption.mode: Adopt` and supplies `releaseName` and `releaseNamespace`. The CREATE request must omit `spec.config`, including an empty object. The Operator reads the deployed Helm configuration, writes the imported value into that same Installation CR, verifies readback, and during a supported preview publishes the single sanitized preview at `status.reconciliation.adoption.plan`, identified publicly by `status.adoption.planHash`. Verified Helm import evidence is retained even if the target is invalid or unsupported before transfer. Before transfer starts, an invalid or unsupported target hides the public `planHash` until a valid preview or transfer starts. There is no separate preview ConfigMap or `plan.json`. Import failure keeps the source network unchanged. Imported `features.enableAnp` is retained and existing ANP/BANP/CNP APIs are reused; a missing API while enabled reports `PolicyAPIsUnavailable` instead of disabling ANP, and legacy `v1alpha2`-only ClusterNetworkPolicy upgrades in place as described in [Network Policy APIs (ANP)](#network-policy-apis-anp).

Set `spec.upgrade.paused: true` to complete import and preview without starting the component conversion. Inspect `status.reconciliation`, `spec.config`, `status.adoption.planHash`, `status.reconciliation.adoption.plan`, and Central bindings before clearing the pause.

The Operator records `status.adoption.sourceImageDigest` when a single digest identifies the Helm source. On mixed architectures, a tag can resolve to different platform manifests. In that case the Operator includes the observed image IDs in the source evidence hashed by `status.adoption.configImport.sourceHash` and omits the shared digest.

After `status.adoption.configImport.phase` reaches `Succeeded` and before editing the target, run the [network settings check](#check-stored-network-settings-before-upgrading). For example, if the source Controller uses `--pod-nic-type=offload-port` and `--np-enforcement=lax`, expect `nicType="offload-port" enforcement="lax"`. If the values differ, keep takeover paused and compare the original Helm values, live arguments and imported configuration. Resolve the discrepancy before continuing.

Once the preview matches the intended target and the live compatibility checks pass, resume takeover with `spec.managementState: Managed`.

```sh
kubectl patch kubeovninstallation cluster --type=merge \
  -p '{"spec":{"upgrade":{"paused":false}}}'
```

Moving a single replica from the shared Deployment to its dedicated Deployment interrupts both OVN databases. Start it inside a maintenance window. For a three-voter source, enabled non-Central client and agent workloads are applied before the first per-node migration reduction, and per-node migration does not wait for their readiness. Active Central members are converted and verified serially while preserving their original placement. All workloads and health checks must pass before adoption commits. Adoption makes no zero-downtime guarantee and preserves the existing Helm release record for administrator recovery. After adoption commits, the Operator resets `spec.adoption` to `{mode: Disabled}` while retaining history in `status.adoption` and `status.reconciliation`, keeps the committed sanitized preview once as `status.reconciliation.lastAdoption.plan`, keeps the source Helm record, and stops using Helm for reconciliation.

## Reconcile configuration and component versions

On a managed installation, the Operator compares the `MAJOR.MINOR.PATCH` numbers in its [release manifest](config/kube-ovn/README.md) with those in `status.reconciliation.applied.bundle.version`. It keeps full image tags in `status.desiredVersion` and `status.currentVersion`.

- **Version upgrade.** The last verified Kube-OVN version must be at least `upgradeFrom` in the target release manifest. For example, `"upgradeFrom": "v1.17.5"` allows upgrades from both `v1.17.5` and `v1.17.6` to `v1.18.0`. Omitting `upgradeFrom` disables forward upgrades. Downgrade permission does not relax this check.
- **Version downgrade.** A lower target reports `DowngradeNotSupported` unless `spec.upgrade.allowDowngrade` is true. Returning to the last committed version during an unfinished upgrade requires no downgrade permission.
- **Same-version reconciliation.** A change between `v1.18.0` and `v1.18.0-rc.1` in either direction follows normal reconciliation, even while upgrades are paused. If a previous version change already started and remains paused, resume it before the new tag can take effect. The Operator rolls out the full image tag and commits a new applied revision without requiring downgrade permission, pinning the OVN version or changing upgrade history. Configuration edits, template updates and drift correction also update only the affected resources.

Confirm the required [component image tags](config/kube-ovn/README.md#component-image-tags) are present in your registry before updating the Operator. Repushing an existing tag does not trigger a rollout.

During a version change, the Operator checks `ovn-match-northd-version` on `openvswitch` containers that are running and ready. A missing or unready OVS Pod does not block the rollout. If a Pod cannot pull its image or be scheduled, correct `spec.config`. The Operator applies the latest valid configuration to the affected workloads and checks new OVS instances as they start. Components can be temporarily unavailable.

After the workloads and network pass their health checks, the Operator restores the OVS settings it changed on the current target nodes and commits the version. If a node leaves the OVS scheduling scope before restoration, `Progressing=False` with reason `VersionUnpinDeferred` identifies the deferred cleanup. The Operator retains the original value in `status.reconciliation.upgrade.versionPin` and restores it when OVS runs on that node again. Deleting the node clears its record.

For an adopted ServiceAccount with managed image pull credentials, the Operator records a digest of the pull secret names on the Pod template. Changing the names triggers the workload's configured update strategy so new Pods inherit the current references. The first reconciliation after metadata transfer can also trigger a rollout. DaemonSets using `OnDelete` still require manual Pod replacement.

With `spec.upgrade.paused: true`, a pending Kube-OVN version change stops at the next verified safe checkpoint. The Operator continues observing the network and defers applying changes to `spec.config` until the transition resumes. When no version change is pending, normal reconciliation continues. [Helm adoption](#adopt-an-existing-helm-cluster) retains its separate pause and preview behavior.

To suspend all managed writes, set `spec.managementState: Unmanaged` and wait for `ReconciliationPaused=True`. The next reconciliation pass samples the state before writing, stops managed changes, and continues status observation. Return to `Managed` to resume from durable checkpoints stored in structured status.

The controller never waits forever on a vanished previous Pod. It verifies issued writes and applies the latest compatible target. Central updates remain serial in both paths.

If a workload remains unavailable, inspect `status.reconciliation`, `status.components`, `status.upgrade`, Pod events, and logs. Fix the configuration, scheduling, image availability, or cluster prerequisite and let reconciliation continue.

The Operator can report `RolloutHung` as soon as a managed Pod enters `CrashLoopBackOff`. This includes DaemonSet Pods. A Deployment can also trigger `RolloutHung` if its active rollout makes no progress for `spec.rolloutProgressTimeoutSeconds`. This timer does not apply to DaemonSets. `CentralMigrationTimedOut` warns about a stalled Central conversion step. Neither warning forces a restart or rollback.

### Authorize a Kube-OVN downgrade

The switch defaults to false. While enabled, it permits any lower `MAJOR.MINOR.PATCH` version packaged by the running Operator on a managed installation. Verify that the target Operator and installed CRD support the switch and that the target components can use the current configuration, CRDs and OVN database formats. The Operator does not restore earlier configuration or database files. Helm adoption keeps its own version limits.

1. Stage the change before switching Operator images.

   ```sh
   kubectl patch kubeovninstallation cluster --type=merge -p '{"spec":{"upgrade":{"paused":true,"allowDowngrade":true}}}'
   ```

2. Deploy the Operator that packages the intended lower version. Check `status.desiredVersion` and wait for `status.upgrade.phase: Paused`. Resume to run the normal version protection, rollout and health checks.

   ```sh
   kubectl patch kubeovninstallation cluster --type=merge -p '{"spec":{"upgrade":{"paused":false}}}'
   ```

3. Confirm `status.currentVersion` matches the target, `status.upgrade.phase` is `Completed` and the network is healthy. Disable permission so a later Operator change cannot trigger another downgrade.

   ```sh
   kubectl patch kubeovninstallation cluster --type=merge -p '{"spec":{"upgrade":{"allowDowngrade":false}}}'
   ```

## Replace a Central member

Administrators trigger a three-voter placement move by editing one Member's `spec.nodeName`. Do not delete or recreate `OVNCentralMember` objects; native admission rejects administrator creation and deletion of Member records.

```sh
kubectl get ovncentralmembers
kubectl patch ovncentralmember central-0 --type=merge \
  -p '{"spec":{"nodeName":"node-d"}}'
```

Only `spec.nodeName` is mutable by an administrator. Admission rejects changes to `installationRef`, ownership, finalizers, and deletion. Single-replica cross-node replacement is rejected before the source is stopped, including for a one-member Raft group.

The target Node must exist, be eligible, and differ from the other bound Nodes. The Operator retains two healthy voters, stops and isolates the source, removes the old NB and SB members, joins the target, waits for catch-up, updates consumers, and commits the new binding. NB and SB transitions are independent but progress serially. Member Services keep their UIDs and ClusterIPs across an in-place move, so clients continue using stable Service addresses.

For Raft, OVSDB assigns the server IDs on first start. The Operator records them in status after verifying both databases against the intended Node, host path, Raft addresses and cluster IDs. A replacement always lists a retained peer first in `NODE_IPS` so an unreachable peer cannot make the new member bootstrap its own cluster. The databases use Node addresses, northd uses the three member Services, and the leader checker uses its own Pod IP and the other two member Services. This lets the upstream checker exclude itself while keeping peer addresses stable across moves.

Inspect `status.replacement`, `status.currentNode`, `status.workloadRef`, and NB/SB status on the affected Member, and `status.replacementCheckpoint` on the Member plus `status.reconciliation.moveRef` on the Installation while the move runs. The new Member slot checkpoint is persisted before the Installation status references its digest, and a prior referenced checkpoint is preserved across a failed compare-and-swap. The Installation `moveRef` identifies only the active replacement. Do not edit another Member until the first move commits. A new desired node on the active slot is reconciled after the outstanding write is verified.

## Uninstall the network

Deleting `KubeOVNInstallation/cluster` removes the primary CNI and can interrupt Pod networking across the whole cluster. Keep the active management plane, whether Helm Chart or OLM Classic, the Operator, and the five native admission policies and bindings available until cleanup completes.

Ordinary deletion is denied by the Installation ValidatingAdmissionPolicy. Kubernetes does not expose the literal `kubectl --force` flag to admission. Authorization is checked through the actual `DeleteOptions`. The supported command sends zero grace and Background propagation.

```sh
kubectl delete kubeovninstallation cluster --force --cascade=background
```

Kubernetes checks authorization before admission. The independent warning policy warns about network disruption on allowed and denied Installation DELETE requests, even while the manager is down. The Installation policy checks the stored object and the request in this order.

1. Delete the named singleton `cluster` with explicit `gracePeriodSeconds: 0`, `propagationPolicy: Background` and no orphan intent. Collection deletion and invalid options are rejected with `ProtectedNetworkUninstall`. An otherwise valid request in `Unmanaged` receives `ManagementStateUnmanaged`.
2. In `Managed`, a present `status.reconciliation.pending` or `status.reconciliation.adoptionPending: true` blocks deletion with `PendingNetworkAction`, even if the checkpoint UID also mismatches.
3. Any present `status.reconciliation` must be an object with `installationUID` equal to `metadata.uid`. A checkpoint is required when status contains `appliedRevision`, `currentVersion`, `bootstrap.operandWriteStarted: true`, `adoption.lastCheckpoint` or `adoption.planHash`. Failure of either check returns `ProtectedNetworkUninstall: InvalidOperatorJournal`.

A failed import with no network evidence can be withdrawn without a checkpoint. A healthy paused preview with a matching checkpoint and no pending action is also eligible for withdrawal. Preview alone grants no ownership.

The finalizer keeps the Installation visible while the Operator settles outstanding effects and removes verified disposable resources in dependency order. Before starting cleanup, the finalizer checks the real unsettled adoption state and committed evidence. An unresolved adoption checkpoint such as `lastCheckpoint: ScalePending` with `scaleWriteStarted: true` surfaces `RecoveryRequired` and issues no cleanup writes. A committed record missing `status.reconciliation.applied` while `status.appliedRevision` remains is also held with `RecoveryRequired` before dispatch or cleanup and is never reset to a new baseline. Watch progress in `status.reconciliation.cleanup`, `status.uninstall.phase`, `reason`, `message`, and `blockingResources`. Resolve blockers without stripping the finalizer.

Cleanup does not delete CRDs (including externally supplied Network Policy API CRDs), namespaces, tenant `kubeovn.io` objects, source Helm release records, shared external resources, host CNI configuration files, or host database directories. Do not remove the active management plane first. Removing either management plane is a separate operation. Helm does not delete CRDs from its `crds/` directory and retains its policies and bindings with `helm.sh/resource-policy: keep`. OLM bundle removal does not delete the two management CRDs or the separately applied five policy and binding pairs. Remove retained cluster-scoped admission objects and management CRDs explicitly only after the network is gone. There is no implicit network uninstall.

## Status and recovery

Use the singleton as the primary operational view.

```sh
kubectl get kubeovninstallation cluster
kubectl get kubeovninstallation cluster -o yaml
kubectl get kubeovninstallation cluster -o jsonpath='{.status.reconciliation}'
kubectl get ovncentralmembers
kubectl get ovncentralmember central-0 -o jsonpath='{.status.replacementCheckpoint}'
kubectl get pods -n kube-system -l app.kubernetes.io/part-of=kube-ovn -o wide
```

Important conditions are `Available`, `Progressing`, `Degraded`, `Upgradeable`, `ReconciliationPaused`, and `CentralTopologyConsistent`. `status.operatorVersion` identifies the running Operator and `status.desiredVersion` identifies its target Kube-OVN version. `status.currentVersion`, `status.appliedRevision` and `status.appliedConfigHash` change only after a verified commit. Use `status.reconciliation` to inspect the authoritative structured record: `installationUID` and `namespace`, `applied`, `bindings`, `inventory`, `cleanup`, `activeSlot`, `moveRef`, `pending` only for an unresolved generic writer intent, and `adoptionPending` only when true. Inspect workflow-specific adoption target and checkpoint fields in `status.reconciliation.adoption`. Use `status.replacementCheckpoint` on each Member to inspect the slot move entries.

During a supported adoption preview, `status.adoption.planHash` identifies the single sanitized preview at `status.reconciliation.adoption.plan`; after commit that plan is retained once at `status.reconciliation.lastAdoption.plan`. Verified Helm import evidence is retained even when the pre-transfer target is invalid or unsupported. Before transfer starts, an invalid or unsupported target hides the public `planHash` until a valid preview or transfer starts. There is no `plan.json`, preview ConfigMap, or Operator-owned state ConfigMap.

For standalone Central, check `NorthboundReady`, `SouthboundReady`, `StorageReady` and `Ready` on `OVNCentralMember/central-0`. Standalone has no Raft leader, cluster ID or server ID. `CentralDatabaseUnavailable` means that the Operator cannot verify both databases and their client access. Check the bound Node, original hostPath and member Service before restarting the workload.

If you see `CentralQuorumLost`, check `status.central`, the conditions on each `OVNCentralMember`, and the live NB and SB Raft groups. A connected voter with uncommitted or unapplied log entries is excluded from the healthy member count. The Operator reports the outage and continues observing both groups. It does not remove voters to regain quorum, select a recovery source or repair database files. Missing or damaged files can still cause data loss even if the Pod becomes Ready.

Status is persisted in the custom resource status subresources and never stores Secret material. Admission restricts `/status` writes to the Operator ServiceAccount, and status is not a cross-resource transaction log. The Operator persists a Member replacement checkpoint before referencing its digest from the Installation and commits the single global record through Installation `/status` with UID and resourceVersion preconditions; a failed compare-and-swap preserves the previously referenced checkpoint.

There is no automatic rollback. The Operator repairs supported drift only after matching UID, ownership, placement, and database identity evidence. Foreign objects, missing required status on a populated Installation or an ambiguous write require administrator verification. A committed status that loses `status.reconciliation.applied` while `status.appliedRevision` or other committed evidence remains stops with `RecoveryRequired` before dispatch or cleanup. The Operator never overwrites committed evidence with a new baseline. Pre-commit fresh installation and adoption requests remain valid. Domain validation and reconciliation failures are reported as conditions. For a failed change, preserve live resources, database files, TLS material, status objects, and any original Helm evidence. Set `Unmanaged` before manual repair that competes with the Operator. Return to `Managed` only after the conflicting state is resolved so the Operator can verify ownership and continue toward the latest valid desired state. The earlier development ConfigMap journal and preview ConfigMap are neither read nor migrated; do not assume an automatic transition for a cluster that already had a populated development network.

## OLM packaging

OLM Classic is a standalone management-plane alternative. OLM catalog administrators need no Helm, Chart source or `operator-sdk` client. Both alternatives use the same Operator image. The Operator command entrypoint is `cmd/main.go`, built from `./cmd`. The OLM package is `kube-ovn-operator` on the stable channel, version `1.18.0`, default namespace `kube-ovn-operator`, ServiceAccount `kube-ovn-operator`, with `minKubeVersion` `1.30.0`. No `KubeOVNInstallation` instance ships alongside the CSV.

SDK release inputs live under `config/manager`, `config/rbac`, `config/crd/bases`, `config/manifests/bases`, `config/samples` and `config/scorecard`. `make bundle` builds the OLM bundle from these inputs with `operator-sdk` `1.42.3`. `make bundle-validate` validates the bundle. `make bundle-build` builds the bundle image. The generated OLM `bundle/` is independent of the component release manifest `config/kube-ovn/release.json`. The bundle contains the two management CRDs, RBAC, the single-replica Operator Deployment and CSV metadata. It uses the same host networking, rolling update limits, node selector and tolerations as Helm. It contains no operand CRDs, singleton CR instance, ConfigMap, admission webhook or TLS material, or init resources.

SDK `1.42.3` rejects ValidatingAdmissionPolicy and binding objects in a `registry+v1` bundle. Separately deliver `config/olm/prerequisites.yaml` as a release artifact ready for `kubectl apply --server-side -f config/olm/prerequisites.yaml` before the Subscription. The artifact contains the five policy and binding pairs and uses the actual Operator ServiceAccount identity in the deployment namespace. The default namespace is `kube-ovn-operator`. For a custom namespace run `make olm-prerequisites-render OLM_NAMESPACE=<namespace>` and apply `dist/olm/prerequisites.yaml`. Only the exact Operator ServiceAccount identities change and the renderer needs no Helm. See [docs/olm.md](docs/olm.md) for the standalone OLM administrator procedure.

Submitting a valid `KubeOVNInstallation/cluster` does not require a successful CSV or Operator readiness. Once the two management CRDs are Established and the five native admission policies and bindings are effective, create the Installation in parallel with the Operator. The API server stores the CR while the manager is Pending. Status may be absent until startup. The same UID is reconciled after leader election and cache sync. CSV success remains later health verification.

The OLM targets are `make bundle`, `make bundle-validate`, `make bundle-build`, and `make olm-prerequisites-render`, `make olm-prerequisites-apply` and `make olm-prerequisites-check` (also available as `vap-render`, `vap-apply` and `vap-check`). SDK generation and validation require `operator-sdk` `1.42.3` on `PATH`. No Make target downloads tools. OLM catalog administrators do not run these packaging targets and need no Helm or `operator-sdk` client.

## Supported boundaries

Phase one supports primary CNI on standalone Kubernetes, Geneve, IPv4, IPv6, or dual stack, hostPath database storage, and one or three Central instances. Kubernetes `1.30` or later is required for native ValidatingAdmissionPolicy admission. It relies on `kube-proxy` or equivalent ClusterIP forwarding from `hostNetwork` Pods before the primary CNI is ready. ANP is disabled by default; enabling it requires the externally supplied Network Policy API CRDs described in [Network Policy APIs (ANP)](#network-policy-apis-anp).

Unsupported profiles include mixed NB/SB database models, database format conversion, PVC-backed databases, hosted control planes, secondary CNI, and unsupported network modes. The project does not implement `KubeOVNOperation`, database backup/restore, image pre-pull, registry preflight, automatic rollback, or a rollback token. Supported Operator/component version pairs must be declared in a tested release manifest. This repository does not claim a production compatibility matrix without that release qualification.
