# Kube-OVN release manifest

The `version` field in [`release.json`](release.json) selects the Kube-OVN
version for this branch. The build copies the manifest into the Operator
image at `/etc/kube-ovn-operator/release.json` with mode `0444`.
Helm and OLM select the Operator image. The [OLM bundle](../../docs/olm.md)
packages the management resources separately.

Both installers use the default path in the image. When running locally
from the repository root, pass `--release=config/kube-ovn/release.json`.

To check a running cluster, compare `status.desiredVersion` with
`status.currentVersion` on `KubeOVNInstallation/cluster`. The former comes
from the running Operator image. The latter records the last verified rollout.

## Fields

All fields are required except `minimumAdoptVersion` and `upgradeFrom`.

| Field | Meaning |
| --- | --- |
| `operatorVersion` | Operator version published in `status.operatorVersion`. Keep it aligned with the build's `VERSION`. |
| `version` | Target Kube-OVN version and image tag, including the leading `v`. It must fit the `app.kubernetes.io/version` label (at most 63 characters). Published in `status.desiredVersion`. |
| `architectures` | Nonempty list of supported node architectures. Every node must match an entry. |
| `minimumAdoptVersion` | Optional. Lowest stable Helm-managed Kube-OVN version eligible for adoption. The upper bound is `version`, inclusive. Omit this field to disable adoption. |
| `upgradeFrom` | Optional. Exact applied Kube-OVN versions eligible for a managed upgrade to a higher `version`. Omitting the list disables forward upgrades. |

For example, with `minimumAdoptVersion` set to `v1.16.23` and `version` set
to `v1.18.0`, a Helm installation at `v1.16.23` meets the adoption version
check. An installation already managed by the Operator at `v1.16.23` needs
that exact version in `upgradeFrom` to upgrade.

A lower target requires [explicit downgrade permission](../../README.md#authorize-a-kube-ovn-downgrade)
on the Installation. This check is independent of `upgradeFrom` and does
not change the Helm adoption range.

At the same Kube-OVN version, the Operator reconciles configuration edits,
updates to its resource templates and drift in managed resources. The
Operator updates only the resources whose managed fields differ. No
`upgradeFrom` entry is needed. See [upgrade and pause behavior](../../README.md#reconcile-configuration-and-component-versions).

## Component image tags

The Operator uses the following references with the default registry and
repositories. Substitute `version` exactly, for example `v1.18.0`.

| Component | Default reference | Supported node architectures |
| --- | --- | --- |
| Kube-OVN | `docker.io/kubeovn/kube-ovn:<version>` | amd64, arm64 |
| VPC NAT gateway | `docker.io/kubeovn/vpc-nat-gateway:<version>` | amd64, arm64 |
| DPDK datapath | `docker.io/kubeovn/kube-ovn:<version>-dpdk-x86` | amd64 only |

To use a mirror, set `spec.config.image.registry` and, if needed,
`spec.config.image.repositories.kubeovn` and `spec.config.image.repositories.natGw`.
DPDK shares the Kube-OVN repository. Mirror the exact tags and preserve
the platforms needed by your nodes. The container runtime selects the
platform when pulling a multi-architecture image.

The Operator does not query the registry. Repushing a tag does not trigger
a rollout. With the default `spec.config.image.pullPolicy: IfNotPresent`,
nodes can reuse cached images. With `Always`, the kubelet resolves the tag
when starting a container. Use immutable tags for reproducible deployments.

## Update a branch

1. Edit `release.json` on the target branch. Set the Operator and Kube-OVN
   versions independently and list the supported node architectures.
2. Confirm the required tags are available for every intended platform.
   Check that the component templates use the startup scripts and flags
   provided by those images. For example, the v1.18 Central template uses
   separate containers and startup scripts that v1.17.5 does not ship.
   Use the source branch's Operator as the upgrade baseline. Review the
   adoption range and each managed upgrade source independently.
3. Run the checks below and the applicable [E2E scenarios](../../test/e2e/scenarios.md)
   with the intended images before publishing. Commit the manifest with the
   corresponding code and build the Operator image from that revision.

## Validate and build

Run from the repository root.

```sh
make verify-release
make image VERSION=v0.1.0 IMAGE=registry.example.com/kubeovn/kube-ovn-operator TAG=v0.1.0
```

`make check` and `make image` both run `make verify-release`. It checks the
manifest locally without contacting a registry. A passing check does not
establish image availability or compatibility. Direct `docker build` skips
this check. The runtime container runs as UID `65532`.

For an optional offline check of the target Kube-OVN client's Northbound
and Southbound database models, run the following command.

```sh
go run -mod=readonly ./cmd/verify-release -verify-schema \
  -kube-ovn-dir ../kube-ovn -schema-dir ovn-schemas config/kube-ovn/release.json
```

Use a checkout of the target Kube-OVN version. For cross-version checks,
provide `<version>/ovn-nb.ovsschema` and `<version>/ovn-sb.ovsschema` under
`ovn-schemas/` for the target, the adoption minimum and every upgrade source.
The check skips duplicate versions and needs no schemas when all versions
match. A model mismatch can cause a transient wait during a mixed-version
rollout. Testing the lower bound alone cannot establish compatibility across
the full adoption range.
