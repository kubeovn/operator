# kube-ovn-operator Chart

This Chart installs the Kube-OVN Operator management plane only. It does not render or install any Kube-OVN operand workload. A separate `KubeOVNInstallation/cluster` resource activates network management.

## Prerequisites

- Kubernetes with `ValidatingWebhookConfiguration.matchConditions` support.
- A running `kube-proxy` or equivalent that forwards ClusterIPs from `hostNetwork` Pods before the primary CNI is available.
- An Operator image whose entrypoint implements the Controller, webhook server and `init` subcommand. The image carries the immutable component release bundle at `/etc/kube-ovn-operator/bundle.json` and runs as a non-root user.

## Install the management plane

The default configuration installs both management CRDs, RBAC, admission and the host-networked Operator Deployment. It creates no `KubeOVNInstallation`, `OVNCentralMember`, workload or ConfigMap.

```sh
helm install kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-system \
  --create-namespace
```

Create `KubeOVNInstallation/cluster` separately after the Operator is ready. To create it once during a fresh installation, set `cluster.create` and provide `cluster.spec`:

```yaml
cluster:
  create: true
  spec:
    config:
      namespace: kube-ovn
      central:
        replicas: 3
        nodeSelector:
          kube-ovn/role: master
```

With `cluster.create: true`, Helm renders a post-install hook ConfigMap and Job. The Job runs only `init --file=/etc/kube-ovn-operator/installation.yaml` against the Operator image. It is not a normal release resource, is never run on upgrade, and never templates operand resources. The second creation path is to submit the same `spec` directly as `KubeOVNInstallation/cluster`.

## Values

| Value | Default | Purpose |
|---|---|---|
| `operator.image.repository` | `registry.alauda.io/kubeovn/kube-ovn-operator` | Operator image repository. |
| `operator.image.tag` | Chart `appVersion` | Operator image tag. |
| `operator.image.pullPolicy` | `IfNotPresent` | Operator image pull policy. |
| `operator.imagePullSecrets` | `[]` | Optional image pull secret references. |
| `operator.nodeSelector` | `{}` | Node labels selecting Operator Pods. |
| `operator.resources` | `{}` | Operator container requests and limits. |
| `operator.tolerations` | `[]` | Operator Pod tolerations. |
| `operator.strategy.type` | `RollingUpdate` | Native Deployment strategy, `RollingUpdate` or `Recreate`. |
| `operator.strategy.rollingUpdate` | omitted | Optional native rolling limits. It is omitted in rendered output for `Recreate`. |
| `cluster.create` | `false` | Render the one-time `post-install` singleton creation hook. |
| `cluster.spec` | `{}` | `KubeOVNInstallation.spec` used only when `cluster.create` is true. |

Changing only `operator.strategy` does not change the Deployment Pod template. The Deployment controller applies the requested native strategy when a Pod template change rolls out. Other `operator` values also leave the existing `KubeOVNInstallation` spec untouched.

## Admission and TLS

The Chart generates a separate admission CA, leaf certificate and private key in `<release>-webhook-cert`; it preserves an existing Secret on upgrade through Helm `lookup`. The private key is mounted read-only at `/etc/webhook`. The generated certificate covers the webhook Service DNS names. This admission trust is independent of OVN TLS, including when OVN TLS is disabled.

Three fail-closed webhooks listen on the Service port 443 and container port 9443:

- `/validate-installation` for `kubeovninstallations.operator.kubeovn.io/v1alpha1` (`CREATE`, `UPDATE`, `DELETE`)
- `/validate-member` for `ovncentralmembers.operator.kubeovn.io/v1alpha1` (`CREATE`, `UPDATE`, `DELETE`)
- `/validate-configmap` for core ConfigMaps. A CEL `matchConditions` entry restricts calls to `kube-ovn-operator-applied-config`, including `DELETE` via `oldObject`.

## RBAC

The Operator ServiceAccount and ClusterRole include management CRDs, core journal and workload resources, `pods/exec`, Node patch access, EndpointSlices, leader-election Leases, app/batch workloads, CRDs, RBAC objects and the `kubeovn.io` API group. The same identity runs the optional singleton creation Job.

## Verify the Chart

```sh
helm lint ./charts/kube-ovn-operator
helm template kube-ovn-operator ./charts/kube-ovn-operator \
  --namespace kube-ovn-system --include-crds
go test -mod=readonly ./charts/kube-ovn-operator/tests
```
