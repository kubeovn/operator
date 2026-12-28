# Kube-OVN Operator

`kube-ovn-operator` manages the primary Kube-OVN network directly through Kubernetes APIs. It renders and reconciles Kube-OVN components from its own templates and observes their state from live resources. Helm is used only to install the Operator management plane and, during phase-one adoption, to read an existing Kube-OVN release. Helm is not part of ongoing component reconciliation.

Supported component versions and transitions come from the immutable release bundle built into each Operator image.

## Architecture

The management Chart installs the Operator Deployment, admission service, webhook configuration, RBAC, and two management CRDs.

| API | Name | Role |
|---|---|---|
| `KubeOVNInstallation` | `cluster` | Singleton desired state, lifecycle controls, and observed network status. |
| `OVNCentralMember` | `central-0` to `central-2` | Operator-owned placement slot for each OVN Central voter. Administrators change only `spec.nodeName`. |

The Operator creates namespaced resources inside `spec.config.namespace`, Kube-OVN CRDs, Services, TLS material, and Kube-OVN workloads. Managed component health and applied state are derived from live workloads, services, EndpointSlices, and NB/SB state. Helm release storage is read only during adoption and is never a continuing source of desired state or managed health.

When `spec.config.features.enableAnp` is true, the Operator also reconciles the cluster-wide Network Policy API CRDs. AdminNetworkPolicy and BaselineAdminNetworkPolicy use the upstream [v0.1.7 manifests](https://github.com/kubernetes-sigs/network-policy-api/tree/v0.1.7/config/crd/experimental). ClusterNetworkPolicy uses the [v0.3.1 manifest](https://github.com/kubernetes-sigs/network-policy-api/tree/v0.3.1/config/crd/experimental), which keeps `v1alpha2` served and uses `v1beta1` for storage. These manifests are distributed under the [Apache License 2.0](pkg/render/assets/crds/LICENSE.network-policy-api). Disabling ANP or uninstalling the network retains the CRDs.

All network events feed one work queue with one active reconcile worker. Independent components can progress in the same pass, while Central restarts and database membership changes are serialized. A leader-election Lease prevents two Operator replicas from writing. The direct client performs live reads and writes, and metadata-only informers deliver change events without caching Secret contents.

The main workflows are:

- fresh installation
- existing Helm release adoption
- configuration and component-version reconciliation
- three-voter Central member replacement
- protected network uninstall

There is no built-in rollback token or automatic rollback to an earlier deployment. Reconciliation always converges toward the latest valid desired state and the running Operator's admitted component bundle.

## Repository layout

| Path | Responsibility |
|---|---|
| `cmd/kube-ovn-operator` | Long-running Operator entrypoint and one-shot `init` subcommand. |
| `cmd/verify-bundle` | Release bundle validation used during image assembly. |
| `pkg/manager` | controller-runtime setup, leader election, readiness, watches, and CLI dispatch. |
| `pkg/apis/operator/v1alpha1` | Typed phase-one API and generated deepcopy code. |
| `pkg/controller` | Singleton reconciliation, status, journal integration, and ordering. |
| `pkg/render` | Operator-owned component templates and native Kubernetes rendering. |
| `pkg/central` | Per-member Deployments, Services, placement, and membership transitions. |
| `pkg/adoption` | Helm import, verification, preview, and incremental takeover. |
| `pkg/health` | Workload, endpoint, database, and network observations. |
| `pkg/raft` | NB/SB inspection, version pin, and database membership operations. |
| `pkg/resource` | Native create/update/delete behavior and allocation preservation. |
| `pkg/admission` | Fail-closed validation for Installation, Member, and journal writes. |
| `pkg/uninstall` | Dependency-ordered cleanup of verified owned resources. |
| `charts/kube-ovn-operator` | Management-only Helm Chart and frozen CRDs. |
| `test/integration` | Envtest API and reconciliation workflow tests. |
| [`test/e2e`](test/e2e/README.md) | Ginkgo suites for installation, adoption, reconciliation, member replacement, networking and uninstall on a real cluster. |

## Initialization and generation

The project uses `controller-runtime` directly and was not generated with `kubebuilder init`. The reviewed CRD manifests in `charts/kube-ovn-operator/crds` are authoritative. `controller-gen` generates only `pkg/apis/operator/v1alpha1/zz_generated.deepcopy.go` from the Go API types.

Use these commands after API type changes:

- `make generate` regenerates deepcopy code.
- `make verify-generated` verifies deepcopy output and runs the Chart tests.

The integration harness installs the exact CRDs shipped in the Chart into envtest and never uses a local kubeconfig or a live cluster.

## Build and test

Prerequisites for the local gates are Go `1.27.5`, Helm, Docker for image builds, and `golangci-lint` for `make lint`. Integration tests require etcd, kube-apiserver, and kubectl from envtest.

```sh
make check
make verify-generated
make test-integration
helm lint ./charts/kube-ovn-operator
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-system --include-crds
```

`make check` runs formatting verification, `go vet`, unit tests, and `make build`, producing `bin/kube-ovn-operator`. `make test-integration` runs `./test/integration/...` with the `integration` build tag. When `KUBEBUILDER_ASSETS` is unset, the test tries to download envtest `1.34.1`. Set `KUBEBUILDER_ASSETS` to an existing binary directory for offline runs.

Use `make test-kind` to validate the Kind workflow offline and `make test-e2e-list` to discover Ginkgo cases. With a local Operator image, `make e2e` provisions a three-node Kind cluster, installs the Operator, runs fresh installation and network checks, and deletes the cluster. For an existing cluster, `make test-e2e` defaults to read-only checks and requires an explicit kubeconfig and context. See the [E2E guide](test/e2e/README.md) for image requirements, adoption and debugging.

## Release bundle and image

The image must contain one qualified release bundle at `/etc/kube-ovn-operator/bundle.json`. `bundle.json` is not committed to this repository because component versions, image digests, and compatibility ranges belong to a release build.

Required fields are `operatorVersion`, `version`, `templateRevision`, `profileID`, `digests`, and `architectures`. `digests` must contain lowercase `sha256` digests for `kubeovn`, `natGw`, and `dpdk`.

The optional `minimumAdoptVersion` is a stable semantic version no newer than `version`. Adoption admits stable Helm source versions from `minimumAdoptVersion` through `version`, inclusive. Omitting it disables adoption. The v1.18.0 baseline sets the minimum to `v1.16.23`. The optional `upgradeFrom` lists exact Operator-managed releases admitted for an upgrade. Version qualification is offline and never inferred at runtime.

```sh
go run -mod=readonly ./cmd/verify-bundle bundle.json
make verify-bundle
make image VERSION=v0.1.0 IMAGE=registry.example.com/kubeovn/kube-ovn-operator TAG=v0.1.0
```

`go run -mod=readonly ./cmd/verify-bundle bundle.json` and `make verify-bundle` check bundle structure and syntax only. They do not require target clients to read every source schema, adjacent source trees, or access to an image registry. `make image` runs `verify-bundle` before building the image. Running `docker build` directly skips it. The container runs as UID `65532`.

Release engineers can run an optional offline model diagnostic:

```sh
go run -mod=readonly ./cmd/verify-bundle -verify-schema \
  -kube-ovn-dir ../kube-ovn -schema-dir ovn-schemas bundle.json
```

This diagnostic checks the target Kube-OVN checkout's NB and SB `libovsdb` models against the source and target schemas. `-kube-ovn-dir` defaults to `../kube-ovn`. `-schema-dir` defaults to `ovn-schemas/` and must contain `<VERSION>/ovn-nb.ovsschema` and `<VERSION>/ovn-sb.ovsschema` for the target `version`, `minimumAdoptVersion` when set, and every `upgradeFrom` source. A model mismatch indicates a possible transient wait during a mixed-version rollout. The boundary check does not prove compatibility across the full admitted adoption range. Raise `minimumAdoptVersion` or add explicit upgrade sources only after qualifying storage compatibility, client behavior, mixed-version rollout, readiness, and the actual images.

## Install the management plane

The Chart requires Kubernetes `1.28` or later with `ValidatingWebhookConfiguration.matchConditions` support. API access must remain available before the primary CNI exists, and `kube-proxy` or equivalent must forward ClusterIPs from `hostNetwork` Pods before Kube-OVN is ready.

Install the management plane first. The default configuration creates no `KubeOVNInstallation`, operand workload, or operand ConfigMap.

```sh
helm install kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-system \
  --create-namespace
```

Confirm that both management CRDs are established and that the Operator is ready.

```sh
kubectl wait --for=condition=Established \
  crd/kubeovninstallations.operator.kubeovn.io \
  crd/ovncentralmembers.operator.kubeovn.io
kubectl rollout status deployment/kube-ovn-operator -n kube-ovn-system
```

The management Chart includes an admission CA, leaf certificate, and private key in a dedicated Secret. It reuses the existing Secret during Helm upgrades. Admission has three fail-closed webhooks for Installation, Member, and the protected Operator journal.

Chart values cover the Operator itself. `operator.nodeSelector`, `operator.tolerations`, `operator.resources`, `operator.image`, and `operator.imagePullSecrets` configure the management Deployment. `operator.strategy` accepts the native `RollingUpdate` or `Recreate` strategy. Changing only the strategy does not alter the Pod template, so Kubernetes applies it during the next Pod-template rollout.

Do not confuse Operator scheduling with operand scheduling. Operand components use their own `spec.config.*.nodeSelector`, `tolerations`, resources, and rollout settings.

Set `cluster.create: true` and place the desired Installation `spec` under `cluster.spec` to create the singleton once during a fresh Helm install. The Chart renders a `post-install` Job that waits for both management CRDs and calls `kube-ovn-operator init` through the API, so admission policy still applies and Job backoff covers transient startup delays. The Job is not created on upgrade and never renders operand resources. A retry never overwrites an existing request with different intent. Changing management Chart values never edits an existing Installation CR. The normal path is still to set `cluster.create: false` and submit the Installation CR explicitly.

## Fresh installation

The fresh-install example is [examples/fresh-install.yaml](examples/fresh-install.yaml). Replace its documented sample CIDRs, node selector, and interface before applying it. Create the configured operand namespace first.

```sh
kubectl create namespace kube-ovn
kubectl create -f examples/fresh-install.yaml
kubectl get kubeovninstallation cluster -o yaml --watch
```

Fresh installation applies only to an empty primary-network install. Existing Kube-OVN workloads, another primary CNI, conflicting retained objects, or a legacy Helm release must be resolved first. For an existing Helm cluster, use adoption instead.

The Operator selects the first matching Nodes in ascending name order from `spec.config.central.nodeSelector`, which defaults to `kube-ovn/role=master`. It supports `central.replicas` values `1` and `3`. A single voter has control-plane downtime during restart or replacement. Immediately after fresh binding, `replicas`, `nodeSelector`, network stack, network identity, MTU, and TLS trust mode become fixed by the safe-change rules.

The default fresh-install network profile is standalone Kubernetes with Geneve, IPv4, IPv6, or dual stack, hostPath database storage, and one or three clustered NB/SB voters. An IPv4 or IPv6 Node InternalIP is required for every Central host independently of the Pod and Service address family.

The Operator creates the initial OVN TLS Secret when OVN TLS is enabled. After initialization, `kube-ovn-controller` owns certificate renewal. The Operator reports invalid or missing TLS state and does not generate replacement credentials.

## Adopt an existing Helm cluster

The adoption example is [examples/adopt-helm.yaml](examples/adopt-helm.yaml). Stop every external writer before starting the handover. Keep the source Helm record, original Chart, values, images, and host database files intact.

Adoption uses `spec.adoption.mode: Adopt` and supplies `releaseName` and `releaseNamespace`. The CREATE request must omit `spec.config`, including an empty object. The Operator reads the deployed Helm configuration, writes the imported value into that same Installation CR, verifies readback, and publishes a preview. Import failure keeps the source network unchanged.

Set `spec.upgrade.paused: true` to complete import and preview without starting the component conversion. Inspect `status.adoption.configImport`, `spec.config`, `status.adoption.planRef`, and Central bindings before clearing the pause.

```sh
kubectl patch kubeovninstallation cluster --type=merge \
  -p '{"spec":{"upgrade":{"paused":false}}}'
```

A single-voter source interrupts both OVN databases during conversion. Start it inside a maintenance window. For a three-voter source, enabled non-Central client and agent workloads are applied before the first per-node migration reduction, and per-node migration does not wait for their readiness. Active Central members are converted and verified serially while preserving their original placement. All workloads and health checks must pass before adoption commits. Adoption makes no zero-downtime guarantee and preserves the existing Helm release record for administrator recovery. After adoption commits, the Operator resets `spec.adoption` to `{mode: Disabled}` while retaining history in `status.adoption`, keeps the source Helm record, and stops using Helm for reconciliation.

## Reconcile configuration and component versions

For the Operator, `spec.config` and its bundled component release are both desired state. A configuration edit, a newly deployed Operator bundle, or both enter the same managed update path. A configuration-only change can retain the applied component version. A bundle that changes any effective template, image digest, or component version creates a component release transition.

`spec.upgrade.paused: true` holds an eligible component release transition at its next verified safe checkpoint. It does not stop observation or a compatible configuration change that the installed renderer can apply. To suspend all managed writes, set `spec.managementState: Unmanaged` and wait for `ReconciliationPaused=True`. The next reconciliation pass samples the state before writing, stops managed changes, and continues status observation. Return to `Managed` to resume from durable checkpoints.

The controller never waits forever on a vanished previous Pod. It verifies issued writes and applies the latest compatible target. Central updates remain serial. A new target must be admitted by the running bundle. Incompatible downgrades and unqualified transitions are rejected instead of being guessed.

If a workload remains unavailable, inspect `status.components`, `status.upgrade`, Pod events, and logs. Fix the configuration, scheduling, image availability, or cluster prerequisite and let reconciliation continue.

The Operator can report `RolloutHung` as soon as a managed Pod enters `CrashLoopBackOff`. This includes DaemonSet Pods. A Deployment can also trigger `RolloutHung` if its active rollout makes no progress for `spec.rolloutProgressTimeoutSeconds`. This timer does not apply to DaemonSets. `CentralMigrationTimedOut` warns about a stalled Central conversion step. Neither warning forces a restart or rollback.

## Replace a Central member

Administrators trigger a three-voter placement move by editing one Member's `spec.nodeName`. Do not delete or recreate `OVNCentralMember` objects.

```sh
kubectl get ovncentralmembers
kubectl patch ovncentralmember central-0 --type=merge \
  -p '{"spec":{"nodeName":"node-d"}}'
```

Only `spec.nodeName` is mutable by an administrator. Admission rejects changes to `installationRef`, ownership, finalizers, and deletion. Single-voter cross-node replacement is rejected before the source is stopped.

The target Node must exist, be eligible, and differ from the other bound Nodes. The Operator retains two healthy voters, stops and isolates the source, removes the old NB and SB members, joins the target, waits for catch-up, updates consumers, and commits the new binding. NB and SB transitions are independent but progress serially. Member Services keep their UIDs and ClusterIPs across an in-place move, so clients continue using stable Service addresses.

Inspect `status.replacement`, `status.currentNode`, `status.workloadRef`, and NB/SB status on the affected Member while the move runs. Do not edit another Member until the first move commits. A new desired node on the active slot is reconciled after the outstanding write is verified.

## Uninstall the network

Deleting `KubeOVNInstallation/cluster` removes the primary CNI and can interrupt Pod networking across the whole cluster. Keep the management Chart, the Operator, and admission available until cleanup completes.

Ordinary deletion is denied. Kubernetes does not expose the literal `kubectl --force` flag to admission. Authorization is checked through the actual `DeleteOptions`. The supported command sends zero grace and Background propagation.

```sh
kubectl delete kubeovninstallation cluster --force --cascade=background
```

Admission requires all of these conditions. The name is exactly `cluster`, the request is not a collection delete, `gracePeriodSeconds` is `0`, propagation is `Background`, `spec.managementState` is `Managed`, and no issued network action is unresolved. Foreground, orphan, default-grace, and `Unmanaged` requests are rejected.

The finalizer keeps the Installation visible while the Operator settles outstanding effects and removes verified disposable resources in dependency order. Watch progress in `status.uninstall.phase`, `reason`, `message`, and `blockingResources`. Resolve blockers without stripping the finalizer.

Cleanup does not delete CRDs, namespaces, tenant `kubeovn.io` objects, source Helm release records, shared external resources, host CNI configuration files, or host database directories. Do not remove the management Chart first. After network cleanup finishes, removing the Chart is a separate operation and Helm does not delete CRDs from its `crds/` directory.

## Status and recovery

Use the singleton as the primary operational view.

```sh
kubectl get kubeovninstallation cluster
kubectl get kubeovninstallation cluster -o yaml
kubectl get ovncentralmembers
kubectl get pods -n kube-ovn -o wide
```

Important conditions are `Available`, `Progressing`, `Degraded`, `Upgradeable`, `ReconciliationPaused`, and `CentralTopologyConsistent`. `status.operatorVersion`, `desiredVersion`, and `desiredTemplateRevision` describe the running Operator bundle. `status.currentVersion`, `appliedRevision`, `appliedConfigHash`, `templateRevision`, and `imageDigest` change only after verified commit.

If you see `CentralQuorumLost`, check `status.central`, the conditions on each `OVNCentralMember`, and the live NB and SB Raft groups. A connected voter with uncommitted or unapplied log entries is excluded from the healthy member count. During a rollout, recheck whether both groups have a majority and a single leader before deciding on manual recovery.

The Operator records durable checkpoints in a protected ConfigMap journal. Reconciliation resumes from those checkpoints after Operator restart. Status and journals never store Secret material. Admission protects the journal from manual edits or deletion.

There is no automatic rollback. The Operator repairs supported drift only after matching UID, ownership, placement, and database identity evidence. Foreign objects, a missing journal on a populated installation, lost quorum, or an ambiguous write require administrator action rather than guessed replacement. For a failed change, preserve live resources, database files, the journal, TLS material, and any original Helm evidence. Set `Unmanaged` before manual repair that competes with the Operator. Return to `Managed` only after the conflicting state is resolved so the Operator can verify ownership and continue toward the latest valid desired state.

## Supported boundaries

Phase one supports primary CNI on standalone Kubernetes, Geneve, IPv4, IPv6, or dual stack, hostPath database storage, and one or three clustered NB/SB voters. It relies on `kube-proxy` or equivalent ClusterIP forwarding from `hostNetwork` Pods before the primary CNI is ready.

Unsupported profiles include standalone databases, PVC-backed databases, hosted control planes, secondary CNI, and unsupported network modes. The project does not implement `KubeOVNOperation`, database backup/restore, image pre-pull, registry preflight, automatic rollback, or a rollback token. Supported Operator/component version pairs must be declared by a tested release bundle. This repository does not claim a production compatibility matrix without that release qualification.
