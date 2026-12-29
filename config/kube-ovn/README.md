# Kube-OVN release manifest

The `version` field in [`release.json`](release.json) selects the Kube-OVN
version for this branch. The build copies the manifest into the Operator
image at `/etc/kube-ovn-operator/release.json` with mode `0444`.
Helm and OLM select the Operator image. The [OLM bundle](../../docs/olm.md)
packages the management resources separately.

Both installers use the default path in the image. When running locally
from the repository root, pass `--release=config/kube-ovn/release.json`.
Older Deployments that pass the former default via `--bundle` still load
the packaged manifest after an image update.

To check a running cluster, compare `status.desiredVersion` with
`status.currentVersion` on `KubeOVNInstallation/cluster`. The former comes
from the running Operator image. The latter records the last verified rollout.

## Fields

All fields are required except `minimumAdoptVersion` and `upgradeFrom`.

| Field | Meaning |
| --- | --- |
| `operatorVersion` | Operator version published in `status.operatorVersion`. Keep it aligned with the build's `VERSION`. |
| `version` | Target Kube-OVN version published in `status.desiredVersion`. |
| `templateRevision` | Identifies the native workload templates. Change it when the rendered templates change, even if the Kube-OVN version stays the same. |
| `profileID` | Identifies the release profile used for adoption and upgrade checks. |
| `digests.kubeovn` | Digest of the main Kube-OVN image. |
| `digests.natGw` | Digest of the VPC NAT gateway image. |
| `digests.dpdk` | Digest of the DPDK image in the main Kube-OVN repository. |
| `architectures` | Nonempty list of supported node architectures. Every node must match an entry. |
| `minimumAdoptVersion` | Optional. Lowest stable Helm-managed Kube-OVN version eligible for adoption. The upper bound is `version`, inclusive. Omit this field to disable adoption. |
| `upgradeFrom` | Optional. Exact previously applied Kube-OVN versions eligible for a managed release change. Omitting the list admits no release changes. Downgrades are always rejected. |

For example, with `minimumAdoptVersion` set to `v1.16.23` and `version` set
to `v1.18.0`, a Helm installation at `v1.16.23` meets the adoption version
check. An installation already managed by the Operator at `v1.16.23` needs
that exact version in `upgradeFrom` to upgrade.

A change to **any** image digest, the template revision or the component
version requires the previously applied version in `upgradeFrom`. This also
applies to image rebuilds at the same Kube-OVN version. Configuration-only
edits and Operator-only updates with the same component release need no entry.

## Update a branch

1. Edit `release.json` on the target branch. Update the versions, template
   revision, profile and architectures together with the changes they describe.
2. Resolve all three upstream images to lowercase `sha256:` digests. Check
   the platform of each manifest. For multiple architectures, use an image
   index covering every listed architecture for each component.
3. Review the adoption range and each managed upgrade source independently.
   Run the checks below and the applicable [E2E scenarios](../../test/e2e/scenarios.md)
   with the exact images before publishing. Commit the manifest with the
   corresponding code and build the Operator image from that revision.

The Linux amd64 development profile uses the following upstream tags.
Substitute the exact `version` value, including its leading `v`. Tags can
move. The digests in `release.json` determine what nodes pull.

| Field | Upstream tag |
| --- | --- |
| `digests.kubeovn` | `docker.io/kubeovn/kube-ovn:<version>` |
| `digests.natGw` | `docker.io/kubeovn/vpc-nat-gateway:<version>` |
| `digests.dpdk` | `docker.io/kubeovn/kube-ovn:<version>-dpdk-x86` |

The Operator combines `spec.config.image.registry` and
`spec.config.image.repositories` with the pinned digests to form
`registry/repository@sha256:…`. A mirror must serve those exact digests.
DPDK uses `repositories.kubeovn`. Changing the registry leaves the target
version and digests unchanged.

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
