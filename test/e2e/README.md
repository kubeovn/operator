# Kube-OVN Operator end-to-end tests

These Ginkgo v2 suites exercise the installed Operator through Kubernetes APIs. They check the Installation and Member status against workloads, Service endpoints and live Pod traffic. See the [scenario matrix](scenarios.md) for the separate fixtures and failure cases.

## Run on Kind

Run from the repository root on a Linux Docker host with Kind, kubectl, Helm, Python 3, Make and Go. The host must support privileged Kind nodes and the OVS kernel datapath for network tests. The runner uses a private kubeconfig and creates a cluster with kube-proxy enabled and the default CNI disabled. It waits for Node registration before installing the Operator. Nodes can remain NotReady until Kube-OVN starts.

Build the image with a [qualified release bundle](../../README.md#release-bundle-and-image) or use an existing local image by setting `OPERATOR_IMAGE=registry.example.com/kubeovn/kube-ovn-operator:v0.1.0`. Set the same image variables for the build and the test.

```sh
export VERSION=v0.1.0
make image
make e2e-management
make e2e
```

Kind loads the tagged Operator image from Docker. Nodes must be able to pull the bundle's exact Kube-OVN image digests. Set `E2E_IMAGE_REGISTRY` for a fresh installation from a mirror. Use `KIND_LOAD_IMAGES` for additional whitespace-separated local image references. A cached tag alone cannot satisfy a different digest. For traffic checks, a locally cached `E2E_NETWORK_IMAGE` is also loaded.

Each invocation creates its own cluster unless you have explicitly kept or staged one. Use a different `KIND_CLUSTER_NAME` per parallel job. The default is `kube-ovn-operator-e2e`. A cluster with the same name and no matching local ownership record will be left alone.

| Target | Default fixture and sequence |
|---|---|
| `make e2e` or `make e2e-install` | Three nodes and three voters. Run management, fresh installation, smoke, admission and traffic checks in order. |
| `make e2e-management` | One node. Run management and blocked bootstrap cases without a running primary network. `make e2e-blocked` runs the latter alone. |
| `make e2e-chart`, `make e2e-placement` | Let the selected suite create the Installation, then run smoke. Placement defaults to six nodes and accepts a minimum of five. |
| `make e2e-adopt`, `make e2e-adopt-edit`, `make e2e-adopt-failure` | Install the legacy Helm source first, then the management Chart. Start from a paused Adopt request. Successful conversion runs smoke, and ordinary adoption also checks traffic. |
| `make e2e-single`, `make e2e-replace` | Install one voter on two nodes or three voters on four nodes. The runner selects an unbound node for the move. |
| `make e2e-upgrade` | Install the baseline `OPERATOR_IMAGE`. Provide a locally available `E2E_UPGRADE_IMAGE` and the expected Kube-OVN `E2E_TARGET_VERSION`. |
| `make e2e-uninstall` | Install a new network and pass the UID of that Installation to the removal suite. |
| `make e2e-<suite>` | For `smoke`, `admission`, `network`, `reconcile`, `rollout`, `central` and `tls`, install a fresh network before the selected suite. |

Override `KIND_NODE_IMAGE` (default `kindest/node:v1.34.3`), `KIND_NODES` (total), `CENTRAL_REPLICAS` (1 or 3) and `E2E_IP_FAMILY` (`ipv4`, `ipv6` or `dual`) as needed. One node hosts the Kubernetes control plane. All nodes are eligible for Central. The `install`, `adopt` and `network` workflows require at least two nodes for cross-node traffic, even with one voter. The generated Kind configuration and fresh Installation share the same Pod and Service CIDRs.

```sh
make e2e-network E2E_IP_FAMILY=dual
make e2e-adopt E2E_HELM_CHART=/path/to/kube-ovn-chart E2E_HELM_VALUES=/path/to/legacy-values.yaml
```

For adoption, supply the actual source Chart and values for the version under test. Match the node labels, address ranges and replica count to the Kind topology. The default source is release `kube-ovn` in `kube-system`. Override with `E2E_HELM_RELEASE` and `E2E_HELM_NAMESPACE`. The runner installs the source with `--no-hooks` because the platform's pre-install ImagePullJob CRD is absent on Kind. Use a source that can start without this hook. See [Helm adoption](#helm-adoption) for compatibility cases.

### Inspect and debug

`make kind-config` only writes the generated JSON files under `dist/kind/<name>/`. `make test-kind` verifies the runner, fixtures and E2E helpers offline. Use `make test-e2e-list` with `E2E_SUITE` unset for offline case discovery and `make lint-e2e` to lint the tagged code.

A one-shot run collects diagnostics on failure before deleting its cluster. JUnit reports for each executed suite and diagnostics are under the printed run directory in `dist/e2e/` (override with `ARTIFACTS`). Use `KIND_KEEP=true` to retain the cluster for inspection. For a staged run, use the same environment throughout.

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

The Installation is cluster-scoped. Use a separate disposable cluster per lifecycle with no other writer. `make test-e2e` uses the specified existing environment and does not create or delete a Kind cluster.

For a running, managed network, start with the read-only suite:

```sh
export KUBECONFIG=/absolute/path/to/lab.kubeconfig
export E2E_CONTEXT=ovn-lab
kubectl config current-context
kubectl --context "$E2E_CONTEXT" get nodes -o wide
E2E_SUITE=smoke make test-e2e
```

The context must match the current context in that single file. Set `E2E_OPERATOR_NAMESPACE` and `E2E_OPERATOR_NAME` if the Operator Deployment differs from `kube-ovn-system/kube-ovn-operator`. Use absolute paths for input files because `go test` runs from the package directory.

### Select a lifecycle

The following examples change the primary network. Confirm the context and use a disposable cluster. Set `E2E_DISPOSABLE=true` only on the command that needs it. Never run multiple suites concurrently on the same cluster.

### Fresh installation

Start with Kubernetes, kube-proxy or equivalent Service forwarding from host-network Pods, and no primary CNI. Ensure the Operator image includes a qualified release bundle and the nodes can pull the required images. Provide one or three distinct Central hosts, plus a spare for replacement. Install the [management Chart](../../charts/kube-ovn-operator) with `cluster.create=false` before this sequence. On a CNI-less node include tolerations for its NotReady taints. Prepare the operand namespace, selector, interface, Pod, Service and join ranges in a copy of [fresh-install.yaml](../../examples/fresh-install.yaml).

```sh
export E2E_INSTALLATION=/absolute/path/to/fresh.yaml
E2E_DISPOSABLE=true E2E_SUITE=management make test-e2e
E2E_DISPOSABLE=true E2E_SUITE=install make test-e2e
E2E_SUITE=smoke make test-e2e
E2E_DISPOSABLE=true E2E_SUITE=network make test-e2e
```

For the alternative creation path, start a **different empty cluster** without the Operator. Supply Helm values including the Operator image and `cluster.create=true` with a complete `cluster.spec`.

```sh
E2E_CHART_VALUES=/absolute/path/to/values.yaml E2E_DISPOSABLE=true E2E_SUITE=chart make test-e2e
```

Two other suites start with the management plane alone.

- `blocked` requires a registered Linux node with an InternalIP and an empty network fixture. It tests missing Helm history, an unmatched Central selector across restart and suspension, and a foreign `kube-system/ovn-nb` Service. Test requests and the temporary Service are removed by UID.
- `placement` needs at least five Linux nodes with distinct InternalIPs. It uses `E2E_INSTALLATION`, temporarily labels nodes, omits the replica count and releases five candidates. After binding, it adds an earlier-sorting candidate or, on five nodes, removes a selected node's test label. Both cases check that the committed bindings stay stable. Run it on a separate fixture in place of `install`.

### Helm adoption

Start with a healthy Helm-managed network, the management Chart only, and no Installation. Stop external writers. Configure the release name and namespace in [adopt-helm.yaml](../../examples/adopt-helm.yaml). Use a paused request without `spec.config`. The source must be admitted by the target Operator bundle.

```sh
export E2E_INSTALLATION=/absolute/path/to/adopt.yaml
E2E_DISPOSABLE=true E2E_SUITE=adopt make test-e2e
E2E_SUITE=smoke make test-e2e
E2E_DISPOSABLE=true E2E_SUITE=network make test-e2e
```

Use independent source clusters to exercise same-version conversion and a qualified forward transition. The source requires a shared `ovn-central`, Helm-owned Controller and shared NB, SB and northd Services. The runner needs permission to read Helm metadata and execute OVN status commands in Central Pods.

- `adopt` imports and previews the unchanged target, interrupts conversion after a scale-down, and verifies the final topology against the original voters.
- `adopt-edit` additionally changes the Controller worker count and delays its readiness probe by 60 seconds during preview. It checks that the preview changes while the original import evidence remains stable. It requires observing a Central reduction while the Controller rollout is incomplete. The new settings remain on the adopted cluster.
- `adopt-failure` exercises an unresolved source and withdrawal of a valid paused request. Both cases check that the existing network and Helm records remain intact.

For the v1.16.23 to v1.18.0 regression, use a matching source Chart and running v1.16.23 images. Check `global.images.kubeovn.tag` in the source values and verify the deployed images. Changing the Chart's `appVersion` alone is insufficient. The current bundle baseline sets `minimumAdoptVersion` to `v1.16.23`. Use older sources such as v1.16.21 only to test rejection with `UnsupportedReleaseProfile`.

Enable ANP and Pinger, use RollingUpdate DaemonSets, and start with the ClusterNetworkPolicy CRD serving and storing only `v1alpha2` and no policies. Run `adopt` once with `E2E_CNP_MODE=empty` and again on a fresh source with `E2E_CNP_MODE=policy`. The second run provisions a scoped policy and checks traffic before and after conversion. Do not manually add `v1beta1` during the test. Before updating the Controller, the Operator must keep `v1alpha2` served, make `v1beta1` available and switch storage to `v1beta1`. A pass with no stored policies does not establish compatibility of existing rules.

### Reconciliation and disruption

Start each suite with a healthy managed network. Ordinary restarts delete only Pods owned through the Operator Deployment's ReplicaSets and wait for Ready replacements. The `replace` suite temporarily stops the Deployment. Inspect the final state before reusing a cluster. A timed-out operation can still be in progress on the server.

| `E2E_SUITE` | What the test changes or observes |
|---|---|
| `admission` | Dry-run API requests exercise validation and protection of management records. |
| `network` | Pod and Service reachability, DNS, NetworkPolicy and Operator restart. Set `E2E_NETWORK_IMAGE` to a BusyBox image with httpd, wget, ping and nslookup in offline labs. Cross-node checks require two schedulable nodes. |
| `reconcile` | Configuration edits, reserved environment variables, CPU requests, management suspension, drift and restart. Enable the Controller and Monitor. |
| `rollout` | Native DaemonSet updates, manual replacement and workload recovery. The test injects a low memory limit and an unavailable container image. Start with Pinger enabled and using RollingUpdate. |
| `tls` | Failure and repair of existing OVN TLS material on a TLS-enabled fixture. |
| `central` | Restart and update Central in place. Recovery cases also delete one Pod, Member Service and dedicated Deployment in separate steps. A single voter loses control-plane availability during restart. |
| `single` | Use a single voter and a different `E2E_REPLACEMENT_NODE`. Verify that an unsupported move preserves the only voter. |
| `replace` | Set `E2E_REPLACEMENT_NODE` to a different eligible host with clean storage. Use a disposable cluster with permission to patch the Operator Deployment and read the journal. The test scales the Operator to zero, checks the uncommitted move, then restores the original replica count. The admission webhook is unavailable during this interval. After a failure, check that the original replicas are Ready. A successful move changes cluster placement. |
| `upgrade` | Set `E2E_UPGRADE_IMAGE` to the target Operator image and `E2E_TARGET_VERSION` to the expected Kube-OVN version. Use a managed, unpaused source cluster with RollingUpdate DaemonSets and the same traffic image as `network`. The suite checks that existing Pod and Service addresses, TCP, ICMP and DNS still work after the upgrade and Operator restart. During a Pinger image rollout, it verifies that retired Pods release their IPs and their replacements receive matching allocations on the same nodes and Subnets. The release-change case temporarily removes the Subnet CRD short name and checks its restoration. A forward transition also tests rejection of the earlier bundle. A failed rollout leaves the target Operator image and pause state in place. |

### Uninstall

Run last. This removes the primary CNI. Keep the Operator and admission webhook available. Inspect the Installation and pass its UID explicitly.

```sh
kubectl --context "$E2E_CONTEXT" get kubeovninstallation cluster -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
E2E_SUITE=uninstall E2E_DISPOSABLE=true E2E_UNINSTALL_UID='<verified UID>' make test-e2e
```

The uninstall suite leaves the management plane and retained data for inspection. Destroy the disposable cluster after collecting results. Never assume a failed migration, a deleted Installation or an uninstalled release leaves clean hosts for another fresh installation.

## Interpreting a run

Check the selected suite and the Ginkgo pass, fail and skip counts. A suite can share a workflow with another suite. Run the whole ordered workflow together. After a failure, inspect the live Installation, Members and workload events before retrying.

```sh
kubectl --context "$E2E_CONTEXT" get kubeovninstallation cluster -o yaml
kubectl --context "$E2E_CONTEXT" get ovncentralmembers -o wide
kubectl --context "$E2E_CONTEXT" get events -A --sort-by=.lastTimestamp
```

## Running from a Linux host

Build a standalone test executable using `GOOS=linux GOARCH=arm64 CGO_ENABLED=0 make build-e2e`. Use `GOARCH=amd64` for x86-64 runners. Copy `bin/e2e.test` to the runner, provide the same environment, and run `./e2e.test -test.v -test.timeout=90m -ginkgo.v`. For `chart`, install Helm and point `E2E_CHART_PATH` at a copy of the management Chart. For Kind, set `E2E_BIN` to the absolute path of the executable to skip compilation on the runner. Never commit credentials, kubeconfigs, release data or test reports. Set `E2E_TIMEOUT` for an individual convergence wait and `E2E_GO_TIMEOUT` for each suite process.
