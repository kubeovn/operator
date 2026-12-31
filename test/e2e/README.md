# Kube-OVN Operator end-to-end tests

These Ginkgo v2 suites exercise the installed Operator through Kubernetes APIs. They check the Installation and Member status, including the authoritative `status.reconciliation` record and `replacementCheckpoint`, against workloads, Service endpoints and live Pod traffic. Adoption previews are sanitized structured status, not ConfigMaps or `plan.json`. Admission checks use the native ValidatingAdmissionPolicy objects and identically named bindings and CRD CEL rules; there is no admission webhook server in the test fixture. See the [scenario matrix](scenarios.md) for the separate fixtures and failure cases. A passing run covers only its fixture and build and does not claim that every scenario is tested. These Kind fixtures use the Helm management plane. OLM Classic is an independent management-plane alternative with the same Operator image, equivalent CRDs and guard semantics, and five native policy and binding pairs. Installer RBAC scope differs, including OLM AllNamespaces namespaced event permissions. See the [OLM guide](../../docs/olm.md) for the standalone OLM administrator procedure.

## GitHub Actions

The [CI workflow](../../.github/workflows/ci.yaml) runs the full IPv4 matrix on
each configured push, pull request and manual dispatch. Each flow runs on a
separate amd64 runner with a fresh Kind cluster. A failure leaves the other
flows running. Each cluster runs its suites serially.

| Category | Kind flows | Main checks |
| --- | --- | --- |
| Bootstrap | `management`, `chart`, `placement`, `install` | Management without a network, blocked requests, Helm bootstrap, node selection, admission, readiness and Pod traffic |
| Reconciliation | `reconcile`, `rollout`, `tls`, `repair`, `failover` | Configuration changes, pause, drift, Subnet preservation, certificates, deleted resources and Operator leader election |
| Central | `central`, `single`, `replace`, `central-failure`, `replace-offline` | In-place restart, resource repair, standalone placement, quorum loss and explicit voter replacement |
| Helm adoption | `adopt`, `adopt-edit`, `adopt-failure` | Import, revised preview, staged transfer and withdrawal |
| Lifecycle | `upgrade`, `uninstall`, `worker` | Operator-only or component upgrade, switch back to the earlier Operator, worker registration and restart, deletion protection and cleanup |

The [matrix](../../hack/e2e/ci.py) selects flows from the [Kind runner](../../hack/e2e/kind.py).
The build job compiles the test binary once and collects test names with a
Ginkgo dry run. Each flow uploads `kind-junit-<flow>`. The final job checks
every expected suite report and counts distinct passing test names across
clusters. Filtered cases and dry runs contribute no passes. A repeated
installation case counts once. Use the job summary to locate missing cases.

Adoption uses the official `kubeovn/kube-ovn` chart at `minimumAdoptVersion`
with [Kind values](../../hack/e2e/adopt-values.yaml). The upgrade flow builds
a [test-only source Operator](../../hack/e2e/upgrade_source.py) in a temporary
directory. CI uses `upgradeFrom` as the baseline when its `MAJOR.MINOR.PATCH`
is lower than the target. If the minimum is absent, empty or numerically
equal to the target, CI uses the full target tag for an Operator-only change.
When upgrading from v1.17.x, the fixture adapts the templates for
single-container Central and the older controller flags. Operator-only
changes and v1.18.x baselines use the current templates.
The target is the regular amd64 CI artifact. Both Operators use the corresponding
official Kube-OVN images.

## Run on Kind

Kind uses `E2E_OPERATOR_NAMESPACE=kube-ovn-operator` for the manager and
`E2E_OPERAND_NAMESPACE=kube-system` for a fresh network. Set either variable
before creating the cluster to override its namespace. The CI `chart` flow
uses two custom namespaces. Adoption imports the existing workload namespace.

Run from the repository root on a Linux Docker host with Kind, kubectl, Helm, Python 3, Make and Go. Kubernetes `1.30` or later is required. The host must support privileged Kind nodes and the OVS kernel datapath for network tests. The runner uses a private kubeconfig and creates a cluster with kube-proxy enabled and the default CNI disabled. It waits for Node registration before installing the Operator. Nodes can remain NotReady until Kube-OVN starts.

Run `make -s kind-k8s-version` to see the Kubernetes version used for both
the default `kindest/node` image and CI's kubectl. Renovate updates
[`K8S_VERSION`](../../makefiles/kind.mk) from the published node image tags.
For a local run, set `K8S_VERSION` to select another tag and use a compatible
kubectl on the host. An explicit `KIND_NODE_IMAGE` takes precedence.

Build the image with a [qualified release manifest](../../config/kube-ovn/README.md) or use an existing local image by setting `OPERATOR_IMAGE=registry.example.com/kubeovn/operator:v1.18.0`. Set the same image variables for the build and the test.

```sh
export VERSION=v1.18.0
make image
make e2e
```

Kind loads the tagged Operator image from Docker. Nodes need the [component tags](../../config/kube-ovn/README.md#component-image-tags) for the Kube-OVN version in each Operator image. Set `E2E_IMAGE_REGISTRY` for a fresh installation from a mirror. Use `KIND_LOAD_IMAGES` for additional whitespace-separated local image references. For offline tests, match the registry, repository and tag exactly. When retesting a mutable tag, refresh the local image first to avoid reusing a stale copy. For traffic checks, a locally cached `E2E_NETWORK_IMAGE` is also loaded.

The management bootstrap uses Helm with `cluster.create=false`. It waits only for both CRDs to be established and all five native policy and binding pairs to exist. It then proves enforcement with a server-side dry-run request that the installation policy must deny. No object is created or deleted by that check. It does not wait for Operator readiness or leader election before tests submit an Installation. The runner does not wait for a webhook endpoint, an admission certificate, or an init Job. Native admission runs in the API server, so protection remains active while the Operator is stopped. Operator readiness remains later health verification.

Each invocation creates its own cluster unless you have explicitly kept or staged one. Use a different `KIND_CLUSTER_NAME` per parallel job. The default is `kube-ovn-operator-e2e`. A cluster with the same name and no matching local ownership record will be left alone.

| Target | Default fixture and sequence |
|---|---|
| `make e2e` or `make e2e-install` | Three nodes and three voters. Run fresh installation, smoke, admission and traffic checks in order. |
| `make e2e-management` | One node with the `node-role.kubernetes.io/control-plane:NoSchedule` taint. Verify Operator readiness without a primary network, then run blocked bootstrap cases. `make e2e-blocked` runs the blocked cases alone. |
| `make e2e-chart`, `make e2e-placement` | Let the selected suite create the Installation, then run smoke. `chart` uses `cluster.create=true` and the direct post-install Installation hook while holding the Operator Deployment at zero Ready for install, then upgrades with the original values to release the selector and verify the same UID converges before the strategy-only upgrade. `placement` defaults to six nodes and accepts a minimum of five. |
| `make e2e-adopt`, `make e2e-adopt-edit`, `make e2e-adopt-failure` | Install the legacy Helm source first, then the management Chart. Start from a paused Adopt request. Successful conversion runs smoke, and ordinary adoption also checks traffic. |
| `make e2e-single`, `make e2e-replace` | Install standalone Central on two nodes or three voters on four nodes. The runner selects an unbound node for the move. |
| `make e2e-repair` | Three nodes. Delete managed Deployments, DaemonSets and supporting resources individually. Check new UIDs, ownership, inventory and fresh cross-node traffic after workload repair. |
| `make e2e-failover` | Three nodes. Run two Operator replicas on separate workers. Delete the standby or leader, interrupt a pending rollout and pause the leader's worker. Verify the original standby acquires the Lease and writes to the cluster. |
| `make e2e-worker` | Three nodes with standalone Central. Hold back a worker until after installation, then restart a different worker. Verify registration, OVS, CNI and new Pod traffic. |
| `make e2e-central-failure` | Four nodes. Run Central on the three workers. Restart the Northbound leader's worker, then simulate a majority outage on two workers. Verify election, loss of quorum, native recovery and unchanged placement and database identities. |
| `make e2e-replace-offline` | Four nodes. Stop a Central worker permanently, remove its Node and explicitly request a move to the spare. Delete the elected Operator during the move. Verify the new placement, both voter sets and one topology revision increase. |
| `make e2e-upgrade` | Use a baseline `OPERATOR_IMAGE` with templates and startup commands matching its Kube-OVN version. Provide a locally available `E2E_UPGRADE_IMAGE` and the expected Kube-OVN `E2E_TARGET_VERSION`. The runner creates the baseline Installation. The upgrade suite checks its readiness and applied state before updating the Operator. Set `E2E_EXPECTED_TEMPLATE_CHANGES` before loading images only for intentional template changes with identical Kube-OVN tags. |
| `make e2e-uninstall` | Install a new network and pass the UID of that Installation to the removal suite. |
| `make e2e-<suite>` | For `smoke`, `admission`, `network`, `reconcile`, `rollout`, `central` and `tls`, install a fresh network before the selected suite. |

Override `KIND_NODES` (total), `CENTRAL_REPLICAS` (1 or 3) and `E2E_IP_FAMILY` (`ipv4`, `ipv6` or `dual`) as needed. One node hosts the Kubernetes control plane. All nodes are eligible for Central except the control plane in `central-failure`. The `install`, `single` and `replace` fixtures set `central.nodeSelector: {}` and omit the `kube-ovn/role` label on all Nodes. The `install`, `adopt`, `repair` and `network` workflows require at least two nodes for cross-node traffic, even with one replica. The generated Kind configuration and fresh Installation share the same Pod and Service CIDRs.

Kind uses the Chart default of two Operator replicas when at least two Linux nodes are eligible. Single-node clusters and the `worker` and `central-failure` fixtures set `operator.replicas=1` because only one node can host the Operator. Each host-network replica needs the health port on a separate node.

Fresh Kind installations use `/var/lib/kube-ovn-e2e/ovn` for `spec.config.ovsOvn.hostPaths.ovn`.
Each node has a private Docker volume at `/var` that survives a worker restart.
The volumes can share a filesystem and device number while keeping the database
directories separate. Adoption imports the original Helm release's storage path.

```sh
make e2e-network E2E_IP_FAMILY=dual
make e2e-adopt E2E_HELM_CHART=/path/to/kube-ovn-chart E2E_HELM_VALUES=/path/to/legacy-values.yaml
```

For adoption, supply the actual source Chart and values for the version under test. Match the node labels, address ranges and replica count to the Kind topology. The default source is release `kube-ovn` in `kube-system`. Override with `E2E_HELM_RELEASE` and `E2E_HELM_NAMESPACE`. The runner installs the source with `--no-hooks` because the platform's pre-install ImagePullJob CRD is absent on Kind. Use a source that can start without this hook. See [Helm adoption](#helm-adoption) for compatibility cases.

### Kind worker faults

Run `worker`, `failover`, `central-failure` and `replace-offline` through their
Kind targets. The runner records the original Docker worker IDs and checks
the cluster context. Worker operations use those IDs and leave the API
server running. Kind joins all nodes at creation, so `worker` stops one
kubelet and deletes its Node before installing the network. Starting that
kubelet after installation must produce a new Node UID.

Temporary outages stop and start the same container or pause and resume it.
The tests wait for the Node to lose readiness. Recovery checks allow an
interruption and create new Pods on separate nodes for HTTP, ICMP, ClusterIP
and DNS probes. The quorum test waits for `CentralQuorumLost`, restores the
original workers and checks both live databases. Only `replace-offline`
changes `OVNCentralMember.spec.nodeName`. Its retired worker stays stopped
until cluster deletion. Discard the whole cluster after that flow.

### Inspect and debug

`make kind-config` only writes the generated JSON files under `dist/kind/<name>/`. `make test-kind` verifies the runner, fixtures and E2E helpers offline, including the no-wait management bootstrap regression and native admission dry-run enforcement test. Use `make test-e2e-list` with `E2E_SUITE` unset for offline case discovery and `make lint-e2e` to lint the tagged code.

A one-shot run collects diagnostics on failure before deleting its cluster. JUnit reports for each executed suite, status dumps and admission policy state are under the printed run directory in `dist/e2e/` (override with `ARTIFACTS`). Use `KIND_KEEP=true` to retain the cluster for inspection. For a staged run, use the same environment throughout.

```sh
export KIND_SUITE=management
make kind-init
make kind-load-image
make kind-install
make e2e
kubectl --kubeconfig dist/kind/kube-ovn-operator-e2e/kubeconfig get pods -A
make kind-diagnose
make kind-clean
```

Staged clusters stay up until `make kind-clean`. The runner checks the control-plane container ID before reuse or deletion. It rejects conflicting settings such as a different `OPERATOR_IMAGE` or `E2E_IMAGE_REGISTRY` when loading, installing or running tests. For workflows that use `E2E_NETWORK_IMAGE` or `E2E_UPGRADE_IMAGE`, set these before loading images. Later stages reuse the recorded references and reject changes. Keep the state directory until cleanup. Create a clean cluster for each lifecycle. A retained Installation or host database can invalidate later tests.

If creation succeeds but recording ownership fails, automatic cleanup first checks the cluster CA against the private kubeconfig. With `KIND_KEEP=true` or if that check fails, the cluster can remain without an ownership record. In that case `make kind-clean` cannot remove it. Verify the cluster identity before manual cleanup.

## Run on an existing cluster

The Installation is cluster-scoped. Use a separate disposable cluster per lifecycle with no other writer and Kubernetes `1.30` or later. The cluster must have the management CRDs and all five native ValidatingAdmissionPolicy and identically named binding pairs already installed and active through either the Helm Chart or OLM Classic. Never run both Kube-OVN Operator managers in one cluster. Installing Helm and OLM tooling together is not itself a conflict. The Operator `/readyz` check is later health verification, not a creation gate. It reads required objects and does not evaluate full CEL at startup. There is no webhook endpoint readiness check. Once those CRDs and native safeguards are active, submit a valid Installation even if the Operator manager is Pending. Status may be absent until startup, and the same UID is reconciled after leader election and cache sync. `make test-e2e` uses the specified existing environment and does not create or delete a Kind cluster.

For a running, managed network, start with the read-only suite:

```sh
export KUBECONFIG=/absolute/path/to/lab.kubeconfig
export E2E_CONTEXT=ovn-lab
kubectl config current-context
kubectl --context "$E2E_CONTEXT" get nodes -o wide
E2E_SUITE=smoke make test-e2e
```

The context must match the current context in that single file. Set `E2E_OPERATOR_NAMESPACE` and `E2E_OPERATOR_NAME` if the Operator Deployment differs from `kube-ovn-operator/kube-ovn-operator`. The native admission policies use the `kube-ovn-operator` ServiceAccount in the Operator namespace. The network workload namespace is independent. Use absolute paths for input files because `go test` runs from the package directory.

### Select a lifecycle

The following examples change the primary network. Confirm the context and use a disposable cluster. Set `E2E_DISPOSABLE=true` only on the command that needs it. Never run multiple suites concurrently on the same cluster.

### Fresh installation

Start with Kubernetes, kube-proxy or equivalent Service forwarding from host-network Pods, and no primary CNI. Ensure the Operator image includes a qualified release manifest and the nodes can pull the required images. Provide one or three distinct Central hosts, plus a spare for replacement. Install the management plane through either the [Helm Chart](../../charts/kube-ovn-operator) with `cluster.create=false` or OLM Classic with its separately applied prerequisites. Helm remains the default path for a CNI-less primary network bootstrap. Helm schedules two host-network replicas on distinct Linux nodes by default. The Operator tolerates the control-plane, legacy master, not-ready, network-unavailable and CriticalAddonsOnly NoSchedule taints. Set `operator.replicas=1` when only one node is eligible. OLM Classic requires a working cluster CNI for OLM and the unpacked operator Pods. Confirm both CRDs are established and all five native ValidatingAdmissionPolicies and identically named bindings exist. The Operator Deployment need not be Ready before submitting the Installation. Status may be absent while the manager is Pending, and the same UID is reconciled after leader election and cache sync. Use rollout status as later health verification. There is no admission webhook, certificate Secret, init Job, or init command. Prepare the operand namespace, selector, interface, Pod, Service and join ranges in a copy of [fresh-install.yaml](../../examples/fresh-install.yaml).

```sh
export E2E_INSTALLATION=/absolute/path/to/fresh.yaml
E2E_DISPOSABLE=true E2E_SUITE=install make test-e2e
E2E_SUITE=smoke make test-e2e
E2E_DISPOSABLE=true E2E_SUITE=network make test-e2e
```

For the alternative creation path, start a **different empty cluster** without the Operator. Set `cluster.create: true` in the Helm values file to use the Chart defaults. Override `operator.image` and individual fields in `cluster.spec.config` as needed for the test cluster.

```sh
E2E_CHART_VALUES=/absolute/path/to/values.yaml E2E_DISPOSABLE=true E2E_SUITE=chart make test-e2e
```

With `cluster.create=true`, the Chart renders the first `KubeOVNInstallation/cluster` directly as a one-shot `post-install` hook outside Helm release ownership, after ordinary resources are submitted and not after Pod readiness. The hook does not wait for policy propagation or check enforcement. The explicit path can verify enforcement with a server-side dry-run. It creates no Job, init ConfigMap, or other install artifact. The Installation is kept on Chart removal, is not recreated on upgrade, and an existing request is not overwritten.

The `chart` suite deliberately holds the Operator Deployment at zero Ready with an unmatched `operator.nodeSelector` only for the install, observes exactly one hook-created Installation while the manager is Pending, and then upgrades with the original values to release the selector. It verifies that all requested replicas become Ready and that the same Installation UID converges without resubmission. The subsequent strategy-only upgrade must preserve all Operator Pod UIDs.

Two other suites start with the management plane alone.

- `blocked` requires a registered Linux node with an InternalIP and an empty network fixture. It tests missing Helm history, an unmatched Central selector across restart and suspension, and a foreign `kube-system/ovn-nb` Service. Test requests and the temporary Service are removed by UID.
- `placement` needs at least five Linux nodes with distinct InternalIPs. It uses `E2E_INSTALLATION`, temporarily labels nodes, omits the replica count and releases five candidates. After binding, it adds an earlier-sorting candidate or, on five nodes, removes a selected node's test label. Both cases check that the committed bindings stay stable. Run it on a separate fixture in place of `install`.

### Network Policy APIs (ANP)

Fresh fixtures default to `spec.config.features.enableAnp: false`, matching upstream [kubeovn/kube-ovn release-1.17](https://github.com/kubeovn/kube-ovn/tree/release-1.17): the upstream Kube-OVN Chart uses `func.ENABLE_ANP=false`, the Controller keeps `--enable-anp` false, and no Network Policy API CRDs or API dependency are needed. Normal Kubernetes `1.30`-or-later fixtures run without ANP.

To exercise an explicitly enabled fresh configuration, or to enable ANP later on a non-adopted Installation, preinstall the three Network Policy API CRDs externally before creating or updating the Installation: `AdminNetworkPolicy` and `BaselineAdminNetworkPolicy` `v1alpha1`, plus `ClusterNetworkPolicy` `v1beta1` in `policy.networking.k8s.io`, all Established and served/discoverable. Offline manifests are already under `pkg/render/assets/crds/`: ANP/BANP use upstream v0.1.7 and CNP uses the packaged v0.3.1 manifest (serving `v1alpha2` and `v1beta1`, storing `v1beta1`). Verify that the target API Server accepts the manifests (for example with a server-side dry-run) before enabling the feature; CEL support varies by Kubernetes version. Kubernetes 1.30.3 rejects the upstream ANP/BANP v0.1.7 CEL `isCIDR()` and Kubernetes 1.31.0 rejects the packaged CNP manifest's CEL budget, while ANP-disabled fixtures still work on both. For fresh and non-adopted enabling, the Operator never creates, overwrites, replaces, takes ownership of, or deletes externally supplied policy CRDs or policy instances, and no test script should apply these manifests over in-use policy CRDs. It does not hardcode a Kubernetes version check, remove upstream CIDR validations, or silently disable ANP. When enabled and a required API is missing or unsupported, status reports `PolicyAPIsUnavailable` with the API name and version before network writes or consumer rollout; supply the API and let reconciliation recover.

### Helm adoption

The Kind adoption suites submit `installation.json` directly and omit `spec.config`. The generated Helm file `values.json` sets `cluster.spec.config: null` so that Helm removes the fresh install defaults before rendering the Adopt request.

Start with a healthy Helm-managed network, the management Chart only (with all five native admission policy and binding pairs active), and no Installation. Stop external writers. Configure the release name and namespace in [adopt-helm.yaml](../../examples/adopt-helm.yaml). Use a paused request without `spec.config`. The source version must fall within the adoption range in the target Operator manifest. When present, compare `status.adoption.sourceImageDigest` with the original source image before takeover. For tags that resolve to different platform manifests, verify that the source hash covers the individual image IDs. Import evidence is persisted in structured status (`status.reconciliation` and `status.adoption`); there is no Operator ConfigMap journal. A supported preview stores the single sanitized plan at `status.reconciliation.adoption.plan`, identified publicly by `status.adoption.planHash`. Verified Helm import evidence is retained even when the pre-transfer target is invalid or unsupported. Before transfer starts, an invalid or unsupported target hides public `planHash` until a valid preview or transfer starts. There is no preview ConfigMap or `plan.json`. Adoption retains the imported Helm `features.enableAnp` setting and reuses the existing ANP/BANP and CNP APIs; a missing API while enabled reports `PolicyAPIsUnavailable` rather than disabling ANP.

```sh
export E2E_INSTALLATION=/absolute/path/to/adopt.yaml
E2E_DISPOSABLE=true E2E_SUITE=adopt make test-e2e
E2E_SUITE=smoke make test-e2e
E2E_DISPOSABLE=true E2E_SUITE=network make test-e2e
```

Use independent source clusters to exercise same-version conversion and a qualified forward transition. The source requires a shared `ovn-central`, Helm-owned Controller and shared NB, SB and northd Services. The runner needs permission to read Helm metadata and execute OVN status commands in Central Pods.

- `adopt` imports and previews the unchanged target, checks `status.adoption.planHash` with the sanitized plan at `status.reconciliation.adoption.plan`, interrupts conversion after a scale-down, and verifies the final topology against the original voters.
- `adopt-edit` additionally changes the Controller worker count and delays its readiness probe by 60 seconds during preview. It checks that `status.adoption.planHash` and the sanitized preview change while the original import evidence remains stable. It requires observing a Central reduction while the Controller rollout is incomplete. The new settings remain on the adopted cluster.
- `adopt-failure` exercises an unresolved source (including an invalid or unsupported pre-transfer target that retains verified import evidence and hides public `planHash`) and withdrawal of a valid paused request. Both cases check that the existing network and Helm records remain intact and that no Operator state or preview ConfigMap exists.

For the v1.16.23 to v1.18.0 regression, use a matching source Chart and running v1.16.23 images. Check `global.images.kubeovn.tag` in the source values and verify the deployed images. Changing the Chart's `appVersion` alone is insufficient. The current release manifest sets `minimumAdoptVersion` to `v1.16.23`. Use older sources such as v1.16.21 only to test rejection with `UnsupportedReleaseProfile`.

Enable ANP and Pinger, use RollingUpdate DaemonSets, and start with the ClusterNetworkPolicy CRD serving and storing only `v1alpha2` and no policies. Upstream release-1.17's Kind test harness pins ANP/BANP v0.1.7 and CNP v0.3.0; the target release package uses CNP v0.3.1 for this legacy upgrade. Run `adopt` once with `E2E_CNP_MODE=empty` and again on a fresh source with `E2E_CNP_MODE=policy`. The second run provisions a scoped policy and checks traffic before and after conversion. Do not manually add `v1beta1` during the test. Before updating the Controller, the Operator must update the existing ClusterNetworkPolicy CRD in place to keep `v1alpha2` served, make `v1beta1` available and switch storage to `v1beta1`, preserving the CRD UID and existing policy instances without implicit instance migration. A pass with no stored policies does not establish compatibility of existing rules.

### Reconciliation and disruption

Start each suite with a healthy managed network. Ordinary restarts delete only Pods owned through the Operator Deployment's ReplicaSets and wait for Ready replacements. The `replace` suite temporarily stops the Deployment. Inspect the final state before reusing a cluster. A timed-out operation can still be in progress on the server.

| `E2E_SUITE` | What the test changes or observes |
|---|---|
| `admission` | Dry-run API requests exercise native ValidatingAdmissionPolicy and CRD CEL admission, singleton and immutable checks, `/status` and Member ownership protection, and the absence of Operator state or preview ConfigMaps while unrelated ConfigMaps remain allowed. Safe server-side dry-run probes verify denial before creating the first or only CR; no real deletion is performed by these probes. |
| `network` | Pod and Service reachability, DNS, NetworkPolicy and Operator restart. Set `E2E_NETWORK_IMAGE` to a BusyBox image with httpd, wget, ping and nslookup in offline labs. Cross-node checks require two schedulable nodes. |
| `reconcile` | Configuration edits, reserved environment variables, CPU requests, management suspension, drift and restart. Status checkpoints and previews live in structured status, not a ConfigMap journal or preview ConfigMap. Enable the Controller and Monitor. |
| `rollout` | Native DaemonSet updates, manual replacement and workload recovery. The test injects a low memory limit and an unavailable container image. Start with Pinger enabled and using RollingUpdate. |
| `tls` | Remove a key or delete the entire initialized Secret on a disposable TLS-enabled fixture. Restore the same credentials from memory and verify the Operator accepts externally restored trust under a new UID. |
| `central` | Restart and update Central in place. Recovery cases also delete one Pod, Member Service and dedicated Deployment in separate steps. A single replica loses control-plane availability during restart. |
| `single` | Use a single replica and a different `E2E_REPLACEMENT_NODE`. Verify that a rejected move leaves its Pod and databases intact. |
| `replace` | Set `E2E_REPLACEMENT_NODE` to a different eligible host with clean storage. Use a disposable cluster with permission to patch the Operator Deployment. The test scales the Operator to zero, checks the uncommitted move and restart checkpoint by re-reading the live Installation `status.reconciliation.moveRef` and the corresponding Member `status.replacementCheckpoint`, then restores the original replica count. Native admission policies remain enforced while the Operator is stopped; there is no webhook availability interval. After a failure, check that the original replicas are Ready. A successful move changes cluster placement. |
| `upgrade` | Set `E2E_UPGRADE_IMAGE` to the target Operator image and `E2E_TARGET_VERSION` to the full Kube-OVN tag. Use a managed, unpaused source cluster with RollingUpdate DaemonSets and the same traffic image as `network`. The suite checks that existing Pod and Service addresses, TCP, ICMP and DNS still work after the upgrade and Operator restart. During a Pinger image rollout, it verifies that retired Pods release their IPs and their replacements receive matching allocations on the same nodes and Subnets. For a forward upgrade, the baseline `MAJOR.MINOR.PATCH` must be at least `upgradeFrom` and below the target's numeric version. A failed rollout leaves the target Operator image and pause state in place. |

Before changing the Operator image, the suite pauses version upgrades, changes the OVS CPU request and restores it. Both steps roll the affected OVS DaemonSets and check that Central and the other workloads keep their Pods. Allow enough capacity for the configured surge. The suite verifies traffic after each rollout.

After restarting the Operator, the suite removes a Subnet CRD short name and waits for the new leader to restore it. This confirms reconciliation resumed before the suite checks upgrade history, Pod identities and network traffic.

The fourth test switches back to the source Operator image and then restores the target image. At the same `MAJOR.MINOR.PATCH`, both switches must preserve upgrade history and network allocations for surviving endpoints. The suite waits for old Pods and retired Pinger IPs to disappear after each rollout. After a forward upgrade, it expects `DowngradeNotSupported` with unchanged workloads and network allocations. Leave `spec.upgrade.allowDowngrade` unset or false for that case.

For identical Kube-OVN tags, build the target Operator with a different `operatorVersion` in `release.json`. The suite waits for `status.operatorVersion` to change and expects the applied revision to stay unchanged. It checks managed regular and init container images against the configured repository and full tag, using `status.reconciliation.inventory` to exclude injected sidecars.

- **Equivalent templates (scenario 63).** Leave `E2E_EXPECTED_TEMPLATE_CHANGES` unset. Every workload must keep its Pod template and Pod UIDs.
- **Intentional template changes.** Set a comma-separated list of the exact Deployment and DaemonSet names, for example `E2E_EXPECTED_TEMPLATE_CHANGES=kube-ovn-controller,ovs-ovn`. Each listed workload must update its template in place and replace its Pods. All other templates and Pod UIDs must stay unchanged. Kind records the list at image load time. This option requires identical tags.

To exercise a suffix change, use two Operators with different tags for the same `MAJOR.MINOR.PATCH`, such as `v1.18.0-rc.1` and `v1.18.0`. Leave `E2E_EXPECTED_TEMPLATE_CHANGES` unset. Each switch must roll out all managed images, publish the full tag and advance the applied revision once.

### Authorized downgrade qualification

Use a separate disposable cluster with a committed upgrade. Verify that the older Operator supports `allowDowngrade` and that the target Kube-OVN release can use the current CRDs and OVN database formats. The Operator does not restore database files.

1. Set `spec.upgrade.paused: true` and `spec.upgrade.allowDowngrade: true` together. Switch to the Operator image that packages the lower Kube-OVN version. Check that `status.desiredVersion` changes and `status.upgrade.phase` becomes `Paused` while the applied version, revision and workload templates stay unchanged.
2. Clear `spec.upgrade.paused`. Verify the lower version in managed workloads and `status.currentVersion`, a new applied revision and `status.upgrade.phase: Completed` with the expected `fromVersion` and `toVersion`. Check Central membership, Pod connectivity and Service traffic.
3. Confirm the Operator left `spec.config` and `spec.upgrade.allowDowngrade` unchanged. Set `allowDowngrade` back to false.

### Uninstall

Run last. This removes the primary CNI. Keep the active management plane, whether Helm Chart or OLM Classic, the Operator, and the native ValidatingAdmissionPolicies and bindings available; admission is enforced by the API server and remains active even if the Operator is stopped. Inspect the Installation and pass its UID explicitly. Native admission rejects deletion with `PendingNetworkAction` while a generic pending intent exists or derived `status.reconciliation.adoptionPending` is true.

```sh
kubectl --context "$E2E_CONTEXT" get kubeovninstallation cluster -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
E2E_SUITE=uninstall E2E_DISPOSABLE=true E2E_UNINSTALL_UID='<verified UID>' make test-e2e
```

The uninstall suite leaves the management plane, retained admission policies and bindings, CRDs and data for inspection. The finalizer refuses cleanup with `RecoveryRequired` while real adoption state is unsettled or a committed record is missing `status.reconciliation.applied` while outer `status.appliedRevision` remains. Destroy the disposable cluster after collecting results. Never assume a failed migration, a deleted Installation or an uninstalled release leaves clean hosts for another fresh installation.

## Management lifecycle and data boundaries

Management-plane upgrade, reinstall and removal are distinct from network uninstall and apply to either management-plane alternative. Never run both Kube-OVN Operator managers in one cluster. A Helm Chart upgrade changes the Operator Deployment, RBAC and admission policy objects, and never deletes `KubeOVNInstallation/cluster` or operands. Helm does not upgrade the CRDs under `charts/kube-ovn-operator/crds/` on upgrade; apply updated CRD manifests explicitly before the management update. Upgrade or reinstall the management Chart in the same namespace because the policy bindings authorize `system:serviceaccount:<operator-namespace>:kube-ovn-operator`. `helm uninstall` leaves the CRDs and the `helm.sh/resource-policy: keep` policies and bindings behind. OLM updates use a new bundle and manual InstallPlan; preapply matching updated VAP prerequisites before approval. OLM removal leaves the two management CRDs and the separately applied five policy and binding pairs in place. OLM catalog administrators need no Helm, Chart source or `operator-sdk` client. Remove retained policies and CRDs explicitly only after authorized network cleanup. There is no implicit network uninstall. See the [OLM guide](../../docs/olm.md) for standalone OLM procedures.

Operator state is stored only in structured CR status, never in an Operator state or preview ConfigMap, `plan.json`, or Secret fallback. During a supported adoption preview, `status.adoption.planHash` identifies the single sanitized preview at `status.reconciliation.adoption.plan`; after commit that plan is retained once at `status.reconciliation.lastAdoption.plan`. Verified Helm import evidence is retained even when the pre-transfer target is invalid or unsupported. Before transfer starts, an invalid or unsupported target hides public `planHash` until a valid preview or transfer starts. `status.reconciliation.pending` records only an unresolved generic writer intent. `status.reconciliation.adoptionPending` is a read-only derived boolean present only when true from real unsettled adoption state, while workflow-specific target and checkpoint fields stay in `status.reconciliation.adoption`. Delete admission returns `PendingNetworkAction` when either is present. A populated CR missing required state is not treated as fresh. A committed record that loses `status.reconciliation.applied` while outer `status.appliedRevision` remains stops with `RecoveryRequired` before dispatch or cleanup and never overwrites committed evidence with a new baseline. Pre-commit fresh installation and adoption requests remain valid. Earlier development runtime and preview ConfigMaps are not imported automatically. Do not claim an automatic safe transition for an already populated cluster; preserve evidence and recover deliberately. Status writes are not atomic across the Installation and Member resources: the Member checkpoint is persisted before the Installation references its digest, and the single global commit uses Installation `/status` with UID and resourceVersion preconditions. See the [root README](../../README.md#status-and-recovery) for the protocol and recovery procedure.

## Interpreting a run

Check the selected suite and the Ginkgo pass, fail and skip counts. A suite can share a workflow with another suite. Run the whole ordered workflow together. After a failure, inspect the live Installation `status.reconciliation` and conditions, Member status and `replacementCheckpoint`, admission policy objects, and workload events before retrying.

```sh
kubectl --context "$E2E_CONTEXT" get kubeovninstallation cluster -o yaml
kubectl --context "$E2E_CONTEXT" get ovncentralmembers -o wide
kubectl --context "$E2E_CONTEXT" get validatingadmissionpolicies,validatingadmissionpolicybindings
kubectl --context "$E2E_CONTEXT" get events -A --sort-by=.lastTimestamp
```

## Running from a Linux host

Build a standalone test executable using `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 make build-e2e`. Use `GOARCH=amd64` for x86-64 runners. Copy `bin/e2e.test` to the runner, provide the same environment, and run `./e2e.test -test.v -test.timeout=90m -ginkgo.v`. For `chart`, install Helm and point `E2E_CHART_PATH` at a copy of the management Chart. For Kind, set `E2E_BIN` to the absolute path of the executable to skip compilation on the runner. Never commit credentials, kubeconfigs, release data or test reports. Set `E2E_TIMEOUT` for an individual convergence wait and `E2E_GO_TIMEOUT` for each suite process.
