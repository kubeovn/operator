package helmimport

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func checkConfig(t *testing.T, s *Source, want map[string]any) {
	t.Helper()
	for key, value := range want {
		if actual := get(s.Config, key); !reflect.DeepEqual(actual, value) {
			t.Errorf("%s = %#v, want %#v", key, actual, value)
		}
	}
}

func TestImport(t *testing.T) {
	f := newFixture(3)
	f.nodes[0].Annotations = map[string]string{"ovn.kubernetes.io/tunnel_interface": "eth1"}
	f.nodes[1].Annotations = map[string]string{"ovn.kubernetes.io/tunnel_interface": "ignored"}
	f.nodes[1].Labels = map[string]string{"ovn.kubernetes.io/ovs_dp_type": "userspace"}
	f.manifest(t)
	newer := f.release
	newer.Version, newer.Info.Status = 8, "failed"
	var hash string
	for _, cm := range []bool{true, false} {
		for _, gzip := range []bool{true, false} {
			s, err := f.run(t, record(t, newer, cm, gzip), record(t, f.release, cm, gzip))
			if err != nil {
				t.Fatal(err)
			}
			if s.Namespace != workloadNS || s.Revision != 7 || s.Version != "v1.16.21" || s.ImageDigest != "sha256:"+strings.Repeat("a", 64) || len(s.Hash) != 64 {
				t.Fatalf("wrong source identity: %#v", s)
			}
			if hash != "" && hash != s.Hash {
				t.Fatal("storage encoding changed source hash")
			}
			hash = s.Hash
			if s.Shared.UID != f.shared.UID || len(s.Resources) != 4 || !s.AccountPullSecrets["ovn-ovs"] || len(s.Bindings) != 3 {
				t.Fatal("incomplete inventory")
			}
			ips := []string{"192.0.2.33", "192.0.2.11", "192.0.2.22"}
			for i, b := range s.Bindings {
				if b.Node != f.nodes[i].Name || b.NodeUID != f.nodes[i].UID || b.Address != ips[i] || b.StoragePath != storagePath ||
					b.Mode != "restart" || !slices.Equal(b.StartupIPs, ips) || b.NBCID != "" || b.NBSID != "" || b.SBCID != "" || b.SBSID != "" || b.StorageID != "" {
					t.Fatalf("incorrect binding %d: %#v", i, b)
				}
			}
			checkConfig(t, s, map[string]any{
				"namespace": workloadNS, "image.registry": "mirror.example", "image.repositories.kubeovn": "acp/kube-ovn",
				"image.pullSecrets": []any{"pull-one", "pull-two"}, "networking.tls.enabled": false,
				"networking.pods.excludeIps": "", "networking.stack": "IPv4", "networking.pods.cidr.v4": "10.24.0.0/16",
				"networking.pods.cidr.v6": nil, "central.replicas": int64(3), "central.databaseInactivityProbeIntervalMs": int64(0),
				"agent.tunnelInterface.overrides": map[string]any{"node-3": "eth1"}, "ovsOvn.hostPaths.ovn": storagePath,
			})
			b, err := json.Marshal(s)
			if err != nil || strings.Contains(string(b), "DO-NOT-EXPORT") || strings.Contains(string(b), "external-admission-only") {
				t.Fatal("sensitive or admitted data escaped")
			}
		}
	}
}

func TestReleaseValidation(t *testing.T) {
	f := newFixture(1)
	f.manifest(t)
	for _, tc := range []struct {
		name   string
		mutate func(*release)
		want   string
	}{
		{"name", func(r *release) { r.Name = "foreign" }, "disagrees"},
		{"namespace", func(r *release) { r.Namespace = workloadNS }, "disagrees"},
		{"status", func(r *release) { r.Info.Status = "superseded" }, "no stable deployed"},
		{"chart", func(r *release) { r.Chart.Metadata.Name = "kube-ovn-operator" }, "unsupported Helm chart"},
		{"version", func(r *release) { r.Chart.Metadata.Version = "broken" }, "chart version"},
		{"manifest", func(r *release) { r.Manifest = "apiVersion: [" }, "invalid Helm manifest"},
		{"layout", func(r *release) { r.Manifest = strings.ReplaceAll(r.Manifest, "ovn-central", "ovn-central1") }, "missing shared"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := f.release
			tc.mutate(&r)
			expectFailure(t, f, tc.want, record(t, r, false, true))
		})
	}
	expectFailure(t, f, "no stable deployed", &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "unrelated", Namespace: storageNS}})
	sec := record(t, f.release, false, true).(*corev1.Secret)
	expectFailure(t, f, "ambiguous Helm storage", sec, record(t, f.release, true, true))
	r := f.release
	r.Version = 8
	expectFailure(t, f, "multiple deployed", sec, record(t, r, false, true))
	r.Info.Status = "pending-upgrade"
	expectFailure(t, f, "no stable deployed", sec, record(t, r, false, true))
	sec.Type = corev1.SecretTypeOpaque
	expectFailure(t, f, "unsupported Helm Secret type", sec)
	sec.Type = "helm.sh/release.v1"
	sec.Labels["version"] = "8"
	expectFailure(t, f, "revision metadata", sec)
	sec.Labels["version"] = "7"
	r = f.release
	r.Info.Status = "failed"
	bad := record(t, r, false, true)
	bad.GetLabels()["status"] = "deployed"
	expectFailure(t, f, "disagrees", bad)
	sec.Data["release"] = []byte("H4sI")
	expectFailure(t, f, "gzip header", sec)
	sec.Data["release"] = []byte("bm90LWpzb24=")
	expectFailure(t, f, "release JSON", sec)
	sec.Data["release"] = []byte("DO-NOT-EXPORT")
	expectFailure(t, f, "invalid Helm release base64", sec)
}

func expectFailure(t *testing.T, f *fixture, want string, storage ...client.Object) {
	t.Helper()
	s, err := f.run(t, storage...)
	if s != nil || err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "DO-NOT-EXPORT") {
		t.Fatalf("expected rejection containing %q, got source=%t err=%v", want, s != nil, err)
	}
}

func TestRejectInvalidSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*fixture)
		want   string
	}{
		{"missing UID", func(f *fixture) { f.services[0].UID = "" }, "UID"},
		{"missing manifest resource", func(f *fixture) { f.inventory = f.inventory[:len(f.inventory)-1] }, "read Helm resource"},
		{"observed replicas", func(f *fixture) { f.shared.Status.ReadyReplicas = 2 }, "unsettled replicas"},
		{"unsupported replica count", func(f *fixture) { f.shared.Spec.Replicas = ptr(int32(2)); f.manifest(t) }, "one or three"},
		{"chart replica count", func(f *fixture) { put(f.release.Config, "central.replicas", int64(1)) }, "central.replicas"},
		{"chart app version", func(f *fixture) { f.release.Chart.Metadata.AppVersion = "latest" }, "appVersion"},
		{"inline registry credentials", func(f *fixture) { put(f.release.Config, "global.registry.password", "DO-NOT-EXPORT") }, "credentials"},
		{"unmapped option", func(f *fixture) { f.shared.Spec.Template.Spec.Containers[0].Args = []string{"--unknown=DO-NOT-EXPORT"} }, "unsupported central workload option"},
		{"competing leader", func(f *fixture) { f.pods[2].Labels["ovn-nb-leader"] = "true" }, "exactly one"},
		{"empty backend", func(f *fixture) { f.slices[1].Endpoints[0].Conditions.Ready = ptr(false) }, "no ready"},
		{"address type", func(f *fixture) { f.slices[0].AddressType = "IPv6" }, "address"},
		{"wrong endpoint port", func(f *fixture) { f.slices[1].Ports[0].Port = ptr(int32(6641)) }, "TCP port"},
		{"service address collision", func(f *fixture) { f.services[0].Spec.ClusterIP = f.pods[0].Status.PodIP }, "collides"},
		{"conflicting image IDs", func(f *fixture) {
			f.pods[0].Status.ContainerStatuses[0].ImageID = "mirror.example/acp/kube-ovn@sha256:" + strings.Repeat("c", 64)
		}, "different digests"},
		{"recorded UID", func(f *fixture) {
			f.release.Manifest = strings.Replace(f.release.Manifest, `"name":"ovn-central"`, `"name":"ovn-central","uid":"stale"`, 1)
		}, "UID"},
		{"labels", func(f *fixture) { f.account.Labels = nil }, "ownership"},
		{"release", func(f *fixture) { f.shared.Annotations["meta.helm.sh/release-name"] = "other" }, "ownership"},
		{"storage namespace", func(f *fixture) { f.shared.Annotations["meta.helm.sh/release-namespace"] = workloadNS }, "ownership"},
		{"controller", func(f *fixture) { f.services[0].OwnerReferences = f.pods[0].OwnerReferences }, "ownership"},
		{"foreign workload", func(f *fixture) { f.release.Config["namespace"] = "other" }, "values.namespace"},
		{"standalone", func(f *fixture) { f.release.Config["OVN_CENTRAL_MODE"] = "single" }, "OVN_CENTRAL_MODE"},
		{"replicas", func(f *fixture) { f.shared.Spec.Replicas = ptr(int32(2)) }, "replica count"},
		{"dedicated", func(f *fixture) {
			f.external = append(f.external, &appsv1.Deployment{ObjectMeta: owned("ovn-central1")})
		}, "dedicated"},
		{"pvc", func(f *fixture) {
			f.shared.Spec.Template.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}
		}, "hostPath"},
		{"host network", func(f *fixture) { f.shared.Spec.Template.Spec.HostNetwork = false }, "hostNetwork"},
		{"deployment order", func(f *fixture) {
			f.shared.Spec.Template.Spec.Containers[0].Env[0].Value = "192.0.2.11,192.0.2.33,192.0.2.22"
		}, "order"},
		{"chart order", func(f *fixture) { f.release.Config["MASTER_NODES"] = "192.0.2.11,192.0.2.33,192.0.2.22" }, "MASTER_NODES"},
		{"pod order", func(f *fixture) { f.pods[0].Spec.Containers[0].Env[0].Value = "192.0.2.22,192.0.2.33,192.0.2.11" }, "NODE_IPS"},
		{"duplicate address", func(f *fixture) {
			f.shared.Spec.Template.Spec.Containers[0].Env[0].Value = "192.0.2.33,192.0.2.33,192.0.2.22"
		}, "NODE_IPS"},
		{"wrong slot", func(f *fixture) { f.pods[0].Labels[model.SlotLabel] = "central-1" }, "identity"},
		{"wrong node", func(f *fixture) { f.nodes[0].Status.Addresses[1].Address = "192.0.2.44" }, "Node"},
		{"node uid", func(f *fixture) { f.nodes[1].UID = f.nodes[0].UID }, "Node"},
		{"pod storage", func(f *fixture) { f.pods[0].Spec.Volumes[0].HostPath.Path = "/other" }, "storage"},
		{"pod owner", func(f *fixture) { f.pods[0].OwnerReferences[0].UID = "replaced" }, "ReplicaSet UID"},
		{"rs owner", func(f *fixture) { f.rs.OwnerReferences[0].UID = "old" }, "Deployment UID"},
		{"unready", func(f *fixture) { f.pods[1].Status.Conditions = nil }, "not ready"},
		{"co-located", func(f *fixture) { f.pods[1].Spec.NodeName = f.nodes[0].Name }, "distinct Nodes"},
		{"sb component", func(f *fixture) {
			c := f.pods[0].Spec.Containers[0]
			c.Name = "ovn-sb"
			c.Env = append(c.Env, corev1.EnvVar{Name: "OVN_CENTRAL_COMPONENT", Value: "nb"})
			f.pods[0].Spec.Containers = append(f.pods[0].Spec.Containers, c)
		}, "NODE_IPS"},
		{"nb port", func(f *fixture) { f.services[0].Spec.Ports[0].Port = 6642 }, "ovn-nb"},
		{"sb owner", func(f *fixture) { f.slices[1].OwnerReferences[0].UID = "old" }, "Service UID"},
		{"nb UID", func(f *fixture) { f.slices[0].Endpoints[0].TargetRef.UID = "foreign" }, "backend"},
		{"sb IP", func(f *fixture) { f.slices[1].Endpoints[0].Addresses[0] = "192.0.2.98" }, "address"},
		{"missing slice", func(f *fixture) { f.external = f.external[:len(f.external)-1] }, "no ready"},
		{"collision", func(f *fixture) {
			f.external = append(f.external, &corev1.Service{ObjectMeta: owned(model.CentralName(1))})
		}, "collision"},
		{"inline secret", func(f *fixture) {
			c := &f.shared.Spec.Template.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: "PASSWORD", Value: "DO-NOT-EXPORT"})
		}, "credentials"},
	} {
		t.Run(tc.name, func(t *testing.T) { f := newFixture(3); f.manifest(t); tc.mutate(f); expectFailure(t, f, tc.want) })
	}
}

func clientDeployment(name string, args ...string) *appsv1.Deployment {
	return &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: owned(name),
		Spec: appsv1.DeploymentSpec{Replicas: ptr(int32(2)), Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			ServiceAccountName: "ovn-ovs", Containers: []corev1.Container{{Name: name, Image: sourceImage, Args: args}},
		}}},
	}
}

func TestLiveSettingsAndDrift(t *testing.T) {
	f := newFixture(1)
	ctrl := clientDeployment("kube-ovn-controller", "--enable-np=false", "--np-enforcement=lax", "--ovsdb-con-timeout=0", "--ovsdb-con-maxretry=0", "--enable-lb=false", "--default-exclude-ips=", "--secure-serving=true", "--tls-min-version=TLSv1.2", "--tls-cipher-suites=TLS_AES_128_GCM_SHA256", "--vmodule=client=2")
	ctrl.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "KUBE_OVN_TLS_ROTATION_INTERVAL", Value: "0"}, {Name: "GOGC", Value: "off"}}
	monitor := clientDeployment("kube-ovn-monitor", "--tls-curve-preferences=X25519MLKEM768")
	monitor.Spec.Strategy.Type = appsv1.RecreateDeploymentStrategyType
	ovs := &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"}, ObjectMeta: owned("ovs-ovn"),
		Spec: appsv1.DaemonSetSpec{Template: clientDeployment("openvswitch").Spec.Template},
	}
	nat := &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: owned("ovn-vpc-nat-config"), Data: map[string]string{"image": "mirror.example/acp/nat:v1.16.21", "imagePullSecret": "DO-NOT-EXPORT"}}
	enabled := &corev1.ConfigMap{TypeMeta: nat.TypeMeta, ObjectMeta: owned("ovn-vpc-nat-gw-config"), Data: map[string]string{"enable-vpc-nat-gw": "false"}}
	f.inventory = append(f.inventory, ctrl, monitor, ovs, nat, enabled)
	f.manifest(t)
	ctrl.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{
		MaxUnavailable: ptr(intstr.FromInt32(0)), MaxSurge: ptr(intstr.FromString("50%")),
	}}
	ovs.Spec.Template.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("450m"), corev1.ResourceEphemeralStorage: resource.MustParse("1Gi")}
	s := f.success(t)
	checkConfig(t, s, map[string]any{
		"central.replicas": int64(1), "central.strategy": nil,
		"controller.replicas": int64(2), "monitor.replicas": int64(2),
		"controller.strategy.rollingUpdate.maxSurge": "50%", "controller.strategy.rollingUpdate.maxUnavailable": int64(0),
		"monitor.strategy.type": "Recreate", "monitor.strategy.rollingUpdate": nil,
		"controller.ovsdb.connectionTimeout": "0s", "controller.ovsdb.maxRetries": int64(0),
		"controller.extraArgs": []any{"--vmodule=client=2"}, "controller.extraEnv": []any{map[string]any{"name": "GOGC", "value": "off"}},
		"networking.tls.enabled": false, "networking.tls.minVersion": "TLS12", "networking.tls.maxVersion": nil, "networking.tls.renewalCheckInterval": "0s",
		"networkPolicies.enabled": false, "networkPolicies.enforcement": "lax", "loadBalancer.enabled": false,
		"ovsOvn.resources.requests.cpu": "450m", "ovsOvn.resources.requests.ephemeralStorage": "1Gi", "image.repositories.natGw": "acp/nat", "natGw.enabled": false,
	})
	if !strings.Contains(strings.Join(s.Drift, " "), "kube-ovn-controller.spec") {
		t.Fatalf("missing drift: %v", s.Drift)
	}
	if data, _ := json.Marshal(s); strings.Contains(string(data), "DO-NOT-EXPORT") {
		t.Fatal("Secret material in result")
	}
	ctrl.Spec.Template.Spec.Containers[0].Args[0] = "--enable-np=true"
	if s.Hash == f.success(t).Hash {
		t.Fatal("settings change did not invalidate evidence")
	}
}
