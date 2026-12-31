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
| `version` | Target Kube-OVN image tag, published in `status.desiredVersion`. Semantic versions must start with `v`. The tag must fit the `app.kubernetes.io/version` label (at most 63 characters). |
| `architectures` | Nonempty list of supported node architectures. Every node must match an entry. |
| `minimumAdoptVersion` | Optional. Lowest stable Helm-managed Kube-OVN version eligible for adoption. The upper bound is `version`, inclusive. Omit this field to disable adoption. |
| `upgradeFrom` | Optional. Minimum Kube-OVN version eligible for a managed upgrade, inclusive. Set a single stable semantic version string no higher than `version`. Omit this field to disable forward upgrades. |

Both minimums use stable tags in `vMAJOR.MINOR.PATCH` format. If either is
set, `version` must be a semantic version. With both omitted, a development
tag such as `dev` supports installation and same-tag reconciliation.
The full Kind CI matrix requires a published `minimumAdoptVersion` for
the Helm adoption flows. If it is missing, those flows fail while the
other flows can still run.

Managed upgrades, downgrades and the `upgradeFrom` boundary compare only
`MAJOR.MINOR.PATCH`. A change from `v1.18.0-1a` to `v1.18.0-2` or back
updates the full image tag and applied snapshot through normal reconciliation.
Helm adoption still requires a stable source and checks the full target version.

With `version` set to `v1.18.0` and `upgradeFrom` set to `v1.17.5`, the
Operator can upgrade a managed installation from `v1.17.5-rc.1`, `v1.17.5`
or `v1.17.6` directly to `v1.18.0`. A managed installation at `v1.16.23` falls
below the upgrade minimum. A Helm installation at that same version passes
the separate adoption version check when `minimumAdoptVersion` is `v1.16.23`.

A lower target requires [explicit downgrade permission](../../README.md#authorize-a-kube-ovn-downgrade)
on the Installation. This check is independent of `upgradeFrom` and does
not change the Helm adoption range.

At the same Kube-OVN version, the Operator reconciles configuration edits,
updates to its resource templates and drift in managed resources. The
Operator updates only the resources whose managed fields differ, regardless
of `upgradeFrom`. See [upgrade and pause behavior](../../README.md#reconcile-configuration-and-component-versions).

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

## Automated dependency updates

[Renovate](../../renovate.json) groups Kubernetes and Go dependencies on
`main` and skips digest-only updates. On the release branches below, it
limits routine updates to Go and Kube-OVN. For Kube-OVN it changes only
`version` in this manifest. The Operator release, supported architectures
and both minimum versions remain independent release decisions.

| Operator branch | Source for `version` |
| --- | --- |
| `main` | The value of [Kube-OVN master/VERSION](https://github.com/kubeovn/kube-ovn/blob/master/VERSION), which names the upstream multi-architecture images |
| `release-X.Y` | Stable `vX.Y.Z` [Kube-OVN releases](https://github.com/kubeovn/kube-ovn/releases) in the same major and minor series |

Renovate discovers existing `release-X.Y` branches on each run. For example,
when cutting `release-1.19`, use compatible Operator templates and set
`version` to a `v1.19.x` tag. Renovate then tracks stable patches automatically.
If the manifest still targets another series, Renovate skips the Kube-OVN
update until the starting version matches the branch.

On `main`, Renovate can create update branches daily from 15:00 to 23:59
UTC. A new upstream commit that keeps the same `VERSION` produces no
manifest change. Before running E2E, CI checks the Kube-OVN and VPC NAT
gateway image indexes for every Linux architecture listed in `release.json`.
If upstream changes `VERSION` before publishing the images, rerun the failed
checks once the tags are available. Renovate merges eligible updates after
PR checks pass, subject to branch protection.

## Update a branch

1. Edit `release.json` on the target branch. Set the Operator and Kube-OVN
   versions independently and list the supported node architectures.
2. Confirm the required tags are available for every intended platform.
   Check that the component templates use the startup scripts and flags
   provided by those images. For example, the v1.18 Central template uses
   separate containers and startup scripts that v1.17.5 does not ship.
   Use the source branch's Operator as the upgrade baseline. Review the
   adoption and managed upgrade minimums independently.
3. Run the checks below and the applicable [E2E scenarios](../../test/e2e/scenarios.md)
   with the intended images before publishing. Commit the manifest with the
   corresponding code and build the Operator image from that revision.

## Validate and build

Run from the repository root.

```sh
make verify-release
make image VERSION=v1.18.0 IMAGE=registry.example.com/kubeovn/operator TAG=v1.18.0
```

`make check` and `make image` both run `make verify-release`. It checks the
manifest locally without contacting a registry. A passing check does not
establish image availability or compatibility. Direct `docker build` skips
this check. The Operator runs as UID and GID `65532`.

The [Dockerfile](../../Dockerfile) upgrades Ubuntu 26.04 packages, installs
CA certificates and time zone data, and removes APT caches and temporary
files. It copies the updated filesystem into one layer and adds the Operator,
release manifest and licenses in a separate layer. To use a mirror, set
`--build-arg RUNTIME_IMAGE=registry.example.com/library/ubuntu:26.04`.
The build needs access to Ubuntu package repositories. Cross-platform builds
also need a native builder or emulation for the target architecture.

CI refreshes the `ubuntu` stage on each native build. Local builds can reuse
that stage. To fetch the latest base image and package updates locally, run
the following command after `make verify-release`.

```sh
docker buildx build --pull --no-cache-filter ubuntu --load \
  --build-arg VERSION=v1.18.0 -t kubeovn/operator:v1.18.0 .
```

For an optional offline check of the target Kube-OVN client's Northbound
and Southbound database models, run the following command.

```sh
go run -mod=readonly ./cmd/verify-release -verify-schema \
  -kube-ovn-dir ../kube-ovn -schema-dir ovn-schemas config/kube-ovn/release.json
```

Use a checkout of the target Kube-OVN version. For cross-version checks,
provide `<version>/ovn-nb.ovsschema` and `<version>/ovn-sb.ovsschema` under
`ovn-schemas/` for the target and the minimum versions declared in
`minimumAdoptVersion` and `upgradeFrom`. The check skips duplicate sources
and compares `upgradeFrom` to the target by `MAJOR.MINOR.PATCH`. It needs
no schemas if neither minimum requires a cross-version check. It does not
check intermediate versions. A model mismatch can cause a transient wait
during a mixed-version rollout.
