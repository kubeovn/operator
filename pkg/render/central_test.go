package render_test

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func centralInput(t *testing.T, voters int) model.RenderInput {
	t.Helper()
	cfg := map[string]any{
		"central": map[string]any{
			"replicas":     int64(voters),
			"nodeSelector": map[string]any{"role": "control"},
		},
		"ovsOvn": map[string]any{"hostPaths": map[string]any{"ovn": "/srv/ovn"}},
	}
	// Neither the Node order nor the address order is lexical.
	var nodes []corev1.Node
	for i, name := range []string{"node-c", "node-a", "node-b"} {
		nodes = append(nodes, corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), Labels: map[string]string{"role": "control"}},
			Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("2001:db8::%d", i+1)},
				{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("192.0.2.%d", i+1)},
			}},
		})
	}
	bindings, err := central.Select(nodes, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := range bindings {
		b := &bindings[i]
		b.StorageID = "fs-" + b.Node + ":" + b.StoragePath
		if b.Standalone {
			continue
		}
		b.NBCID = "11111111-1111-4111-8111-111111111111"
		b.SBCID = "22222222-2222-4222-8222-222222222222"
		b.NBSID = fmt.Sprintf("33333333-3333-4333-8333-%012d", i)
		b.SBSID = fmt.Sprintf("44444444-4444-4444-8444-%012d", i)
	}
	return model.RenderInput{
		Config: cfg, Namespace: "network-system", UID: "cluster-uid",
		Bundle: model.Bundle{Version: "v1.18.0"}, Bindings: bindings,
		Images:     map[string]string{"kubeovn": "registry.example.test/ovn@sha256:" + strings.Repeat("c", 64)},
		ServiceIPs: []string{"10.96.0.42", "10.96.0.7", "10.96.0.19"}[:voters],
	}
}

func centralDeployment(t *testing.T, in model.RenderInput, slot int, replicas int32) *appsv1.Deployment {
	t.Helper()
	deployment, err := render.Central(in, slot, replicas)
	if err != nil {
		t.Fatal(err)
	}
	return deployment
}

func centralEnv(t *testing.T, c corev1.Container) map[string]string {
	t.Helper()
	result := map[string]string{}
	for _, e := range c.Env {
		if _, exists := result[e.Name]; exists {
			t.Fatalf("duplicate %s env %q", c.Name, e.Name)
		}
		result[e.Name] = e.Value
	}
	return result
}

func TestNativeCentralPeerAddresses(t *testing.T) {
	in := centralInput(t, 3)
	for slot := range in.Bindings {
		b := &in.Bindings[slot]
		b.NBSID, b.SBSID = "", ""
		if slot == 0 {
			b.NBCID, b.SBCID = "", ""
		}
		want := slices.Clone(in.ServiceIPs)
		want[slot] = b.Address
		for _, c := range centralDeployment(t, in, slot, 1).Spec.Template.Spec.Containers {
			env := centralEnv(t, c)
			if _, ok := env["KUBE_OVN_OPERATOR"]; ok {
				t.Fatalf("%s is using the managed entrypoint", c.Name)
			}
			ips := b.StartupIPs
			switch c.Name {
			case "ovn-central":
				ips = want
			case "ovn-northd":
				ips = in.ServiceIPs
			}
			if got := env["NODE_IPS"]; got != strings.Join(ips, ",") {
				t.Fatalf("%s NODE_IPS=%s, want %v", c.Name, got, ips)
			}
		}
	}
	in.Bindings[0].Mode = "join"
	if _, err := render.Central(in, 0, 1); err == nil {
		t.Fatal("a joiner cannot be its own fallback seed")
	}
}

func TestCentralServices(t *testing.T) {
	for _, voters := range []int{1, 3} {
		for _, legacy := range []bool{false, true} {
			t.Run(fmt.Sprintf("voters=%d/legacy=%t", voters, legacy), func(t *testing.T) {
				in := centralInput(t, voters)
				in.Legacy = legacy
				in.ServiceIPs = nil
				in.Config["networking"] = map[string]any{"stack": "Dual"}
				in.Config["central"].(map[string]any)["service"] = map[string]any{
					"type": "LoadBalancer", "loadBalancerIP": "192.0.2.100", "externalTrafficPolicy": "Local",
				}
				// Services precede bootstrap, database identities and image resolution.
				in.Bindings = make([]model.Binding, voters)
				in.Images = nil
				objects, err := render.Services(in)
				if err != nil {
					t.Fatal(err)
				}
				if len(objects) != voters+3 {
					t.Fatalf("got %d objects", len(objects))
				}
				for i, obj := range objects {
					svc, ok := obj.(*corev1.Service)
					if !ok || svc.Namespace != in.Namespace || svc.Kind != "Service" || svc.APIVersion != "v1" ||
						metav1.GetControllerOf(svc).UID != in.UID || svc.Spec.ClusterIP != "" || len(svc.Spec.ClusterIPs) != 0 {
						t.Fatalf("unexpected Service %#v", obj)
					}
					selector := map[string]string{"app.kubernetes.io/name": "ovn-central", "app.kubernetes.io/part-of": "kube-ovn"}
					if legacy {
						selector = map[string]string{"app": "ovn-central"}
					}
					var ports []int32
					if i < voters {
						selector[model.SlotLabel] = model.SlotName(i)
						if svc.Name != fmt.Sprintf("ovn-central%d", i+1) || svc.Spec.Type != corev1.ServiceTypeClusterIP ||
							svc.Spec.LoadBalancerIP != "" || svc.Spec.ExternalTrafficPolicy != "" || svc.Spec.IPFamilyPolicy != nil {
							t.Fatalf("slot %d inherited shared settings: %#v", i, svc)
						}
						ports = []int32{6641, 6642}
					} else {
						name := []string{"ovn-nb", "ovn-sb", "ovn-northd"}[i-voters]
						selector[name+"-leader"] = "true"
						if svc.Name != name || svc.Spec.Type != corev1.ServiceTypeLoadBalancer ||
							svc.Spec.LoadBalancerIP != "192.0.2.100" || svc.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal ||
							svc.Spec.IPFamilyPolicy == nil || *svc.Spec.IPFamilyPolicy != corev1.IPFamilyPolicyPreferDualStack {
							t.Fatalf("shared %s: %#v", name, svc)
						}
						ports = []int32{int32(6641 + i - voters)}
					}
					if !maps.Equal(svc.Spec.Selector, selector) || len(svc.Spec.Ports) != len(ports) {
						t.Fatalf("%s selector or ports: %#v", svc.Name, svc.Spec)
					}
					for j, port := range svc.Spec.Ports {
						if port.Protocol != corev1.ProtocolTCP || port.Port != ports[j] || port.TargetPort != intstr.FromInt32(ports[j]) || port.NodePort != 0 {
							t.Fatalf("%s port %#v", svc.Name, port)
						}
					}
				}
			})
		}
	}
}

func TestSingleReplicaRequiresStandaloneOrExistingRaftIdentity(t *testing.T) {
	in := centralInput(t, 1)
	b := &in.Bindings[0]
	b.Standalone = false
	if _, err := render.Central(in, 0, 1); err == nil {
		t.Fatal("accepted an unverified single Raft seed")
	}
	b.Mode = "restart"
	b.NBCID, b.NBSID = "nb-cluster", "nb-server"
	b.SBCID, b.SBSID = "sb-cluster", "sb-server"
	for _, c := range centralDeployment(t, in, 0, 1).Spec.Template.Spec.Containers {
		if got := centralEnv(t, c)["NODE_IPS"]; got != b.Address {
			t.Fatalf("existing Raft address = %s, want %s", got, b.Address)
		}
	}
	b.Standalone = true
	if _, err := render.Central(in, 0, 1); err == nil {
		t.Fatal("accepted a standalone binding containing Raft identities")
	}
}

func TestCentralStandaloneTemplate(t *testing.T) {
	in := centralInput(t, 1)
	d := centralDeployment(t, in, 0, 1)
	if d.Name != "ovn-central1" || d.Kind != "Deployment" || d.APIVersion != "apps/v1" || d.Namespace != in.Namespace ||
		metav1.GetControllerOf(d).UID != in.UID || *d.Spec.Replicas != 1 ||
		d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || d.Spec.Strategy.RollingUpdate != nil {
		t.Fatalf("unexpected Deployment %s: %#v", d.Name, d.Spec.Strategy)
	}
	pod := d.Spec.Template.Spec
	if pod.NodeName != "node-a" || !pod.HostNetwork || pod.ServiceAccountName != "ovn-ovs" ||
		pod.AutomountServiceAccountToken == nil || !*pod.AutomountServiceAccountToken ||
		pod.PriorityClassName != "system-cluster-critical" || len(pod.Tolerations) != 3 ||
		pod.Affinity.NodeAffinity != nil || pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey != corev1.LabelHostname ||
		pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault || !*pod.ShareProcessNamespace ||
		*pod.TerminationGracePeriodSeconds != corev1.DefaultTerminationGracePeriodSeconds {
		t.Fatalf("unexpected placement or security %#v", pod)
	}
	if len(pod.InitContainers) != 1 || pod.InitContainers[0].Image != in.Images["kubeovn"] || !*pod.InitContainers[0].SecurityContext.Privileged {
		t.Fatalf("init containers: %#v", pod.InitContainers)
	}
	if len(pod.Containers) != 4 || len(pod.ImagePullSecrets) != 0 {
		t.Fatalf("unexpected Central containers or secrets")
	}
	checkCentralVolume(t, pod, "host-config-ovn", "/srv/ovn")
	for _, v := range pod.Volumes {
		if v.Secret != nil {
			t.Fatalf("TLS off but Secret present: %s", v.Name)
		}
	}
	for i, c := range pod.Containers {
		if c.Name != []string{"ovn-central", "ovn-nb", "ovn-sb", "ovn-northd"}[i] || c.Image != in.Images["kubeovn"] ||
			c.ImagePullPolicy != corev1.PullIfNotPresent || !slices.Equal(c.Command, []string{"bash", "/kube-ovn/start-ovn-component.sh"}) ||
			*c.SecurityContext.RunAsUser != 65534 || *c.SecurityContext.Privileged {
			t.Fatalf("container %d unexpected command, image or security: %#v", i, c)
		}
		env := centralEnv(t, c)
		for _, key := range []string{"KUBE_OVN_OPERATOR", "OVN_MEMBER", "OVN_START_MODE", "OVN_STORAGE_ID", "OVN_NB_CID", "OVN_NB_SID", "OVN_SB_CID", "OVN_SB_SID", "OVN_DB_IPS", "LOCAL_SERVICE_IP"} {
			if _, found := env[key]; found {
				t.Fatalf("unexpected managed setting %s on %s", key, c.Name)
			}
		}
		for key, want := range map[string]string{
			"OVN_CENTRAL_COMPONENT": []string{"manager", "nb", "sb", "northd"}[i],
			"NODE_IPS":              "2001:db8::2", "ENABLE_SSL": "false",
		} {
			if env[key] != want {
				t.Fatalf("%s %s = %q, want %q", c.Name, key, env[key], want)
			}
		}
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "host-config-ovn" && m.MountPath == "/etc/ovn" }) ||
			slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" }) {
			t.Fatalf("%s mounts: %#v", c.Name, c.VolumeMounts)
		}
		for _, probe := range []*corev1.Probe{c.StartupProbe, c.ReadinessProbe, c.LivenessProbe} {
			if i == 0 && probe != nil || i > 0 && (probe == nil || probe.Exec == nil || !slices.Equal(probe.Exec.Command, []string{"bash", "/kube-ovn/ovn-healthcheck.sh"})) {
				t.Fatalf("%s probe: %#v", c.Name, probe)
			}
		}
		if i > 0 && (c.StartupProbe.SuccessThreshold != 1 || c.ReadinessProbe.SuccessThreshold != 1 ||
			c.LivenessProbe.SuccessThreshold != 1 || c.ReadinessProbe.FailureThreshold != 3) {
			t.Fatalf("%s probe thresholds differ from API defaults", c.Name)
		}
	}
}

func centralResourceTotals(pod corev1.PodSpec) (limits, requests corev1.ResourceList) {
	limits, requests = corev1.ResourceList{}, corev1.ResourceList{}
	for _, c := range pod.Containers {
		for name, quantity := range c.Resources.Limits {
			total := limits[name]
			total.Add(quantity)
			limits[name] = total
		}
		for name, quantity := range c.Resources.Requests {
			total := requests[name]
			total.Add(quantity)
			requests[name] = total
		}
	}
	return limits, requests
}

func TestCentralContainerResources(t *testing.T) {
	in := centralInput(t, 3)
	pod := centralDeployment(t, in, 0, 1).Spec.Template.Spec
	if pod.Resources != nil {
		t.Fatalf("Central Pod must not set Pod-level resources: %#v", pod.Resources)
	}
	limits, requests := centralResourceTotals(pod)
	for _, tc := range []struct {
		name string
		got  corev1.ResourceList
		want corev1.ResourceList
	}{
		{"limits", limits, corev1.ResourceList{
			corev1.ResourceCPU:              resource.MustParse("3"),
			corev1.ResourceMemory:           resource.MustParse("4Gi"),
			corev1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
		}},
		{"requests", requests, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("300m"),
			corev1.ResourceMemory: resource.MustParse("200Mi"),
		}},
	} {
		if len(tc.got) != len(tc.want) {
			t.Fatalf("%s totals = %v, want %v", tc.name, tc.got, tc.want)
		}
		for name, want := range tc.want {
			got, exists := tc.got[name]
			if !exists || got.Cmp(want) != 0 {
				t.Fatalf("%s %s total = %s, want %s", tc.name, name, got.String(), want.String())
			}
		}
	}

	in = centralInput(t, 3)
	in.Config["central"].(map[string]any)["resources"] = map[string]any{
		"limits":   map[string]any{"cpu": "2", "memory": "1Gi"},
		"requests": map[string]any{"cpu": "250m"},
	}
	pod = centralDeployment(t, in, 0, 1).Spec.Template.Spec
	if pod.Resources != nil {
		t.Fatalf("Central Pod must not set Pod-level resources after override: %#v", pod.Resources)
	}
	manager := pod.Containers[0]
	for _, tc := range []struct {
		name string
		got  resource.Quantity
		want string
	}{
		{"limit cpu", manager.Resources.Limits[corev1.ResourceCPU], "2"},
		{"limit memory", manager.Resources.Limits[corev1.ResourceMemory], "1Gi"},
		{"limit ephemeral-storage", manager.Resources.Limits[corev1.ResourceEphemeralStorage], "256Mi"},
		{"request cpu", manager.Resources.Requests[corev1.ResourceCPU], "250m"},
		{"request memory", manager.Resources.Requests[corev1.ResourceMemory], "32Mi"},
	} {
		if got := tc.got; got.Cmp(resource.MustParse(tc.want)) != 0 {
			t.Fatalf("manager %s = %s, want %s", tc.name, got.String(), tc.want)
		}
	}
	if pod.Containers[1].Resources.Limits.Cpu().Cmp(resource.MustParse("1")) != 0 ||
		pod.Containers[1].Resources.Limits.Memory().Cmp(resource.MustParse("1536Mi")) != 0 {
		t.Fatal("manager override changed another Central container")
	}
}

func checkCentralVolume(t *testing.T, pod corev1.PodSpec, name, want string) {
	t.Helper()
	for _, v := range pod.Volumes {
		if v.Name == name && v.HostPath != nil && v.HostPath.Path == want {
			return
		}
	}
	t.Fatalf("missing %s hostPath %s", name, want)
}

func TestCentralReplacementDoesNotRollPeers(t *testing.T) {
	in := centralInput(t, 3)
	in.Legacy = true
	seed := centralDeployment(t, in, 0, 1)
	third := centralDeployment(t, in, 2, 1)
	original := centralDeployment(t, in, 1, 1)
	stopped := centralDeployment(t, in, 1, 0)
	if *stopped.Spec.Replicas != 0 || !reflect.DeepEqual(stopped.Spec.Template, original.Spec.Template) {
		t.Fatal("stopping a member changed the template")
	}
	b := &in.Bindings[1]
	b.Node, b.NodeUID, b.Address = "node-d", "uid-node-d", "2001:db8::4"
	b.StoragePath, b.StorageID = "/mnt/new-ovn", "fs-node-d:/mnt/new-ovn"
	b.StartupIPs = []string{"2001:db8::2", "2001:db8::4", "2001:db8::1"}
	b.NBSID, b.SBSID = "55555555-5555-4555-8555-555555555555", "66666666-6666-4666-8666-666666666666"
	joined := centralDeployment(t, in, 1, 1)
	if !reflect.DeepEqual(seed.Spec, centralDeployment(t, in, 0, 1).Spec) || !reflect.DeepEqual(third.Spec, centralDeployment(t, in, 2, 1).Spec) {
		t.Fatal("remote replacement changed a retained member")
	}
	if joined.Spec.Template.Spec.NodeName != "node-d" || joined.Name != "ovn-central2" || !reflect.DeepEqual(joined.Spec.Selector, original.Spec.Selector) {
		t.Fatal("replacement lost the dedicated slot")
	}
	checkCentralVolume(t, joined.Spec.Template.Spec, "host-config-ovn", b.StoragePath)
	want := map[string]string{"app.kubernetes.io/name": "ovn-central", "app.kubernetes.io/part-of": "kube-ovn", model.SlotLabel: "central-1", model.Group + "/installation-uid": string(in.UID)}
	if !maps.Equal(joined.Spec.Selector.MatchLabels, want) || !labels.SelectorFromSet(want).Matches(labels.Set(joined.Spec.Template.Labels)) {
		t.Fatalf("dedicated labels: %v", joined.Spec.Template.Labels)
	}
	services, err := render.Services(in)
	if err != nil {
		t.Fatal(err)
	}
	member := services[1].(*corev1.Service)
	serviceSelector := labels.SelectorFromSet(member.Spec.Selector)
	source := labels.Set{"app": "ovn-central", model.SlotLabel: "central-1"}
	if labels.SelectorFromSet(want).Matches(source) || !serviceSelector.Matches(source) ||
		!serviceSelector.Matches(labels.Set(joined.Spec.Template.Labels)) || serviceSelector.Matches(labels.Set(seed.Spec.Template.Labels)) {
		t.Fatal("legacy Service or dedicated Deployment selected the wrong Pod")
	}
	for _, c := range joined.Spec.Template.Spec.Containers {
		want := "2001:db8::2,2001:db8::4,2001:db8::1"
		switch c.Name {
		case "ovn-central":
			want = "10.96.0.42,2001:db8::4,10.96.0.19"
		case "ovn-northd":
			want = "10.96.0.42,10.96.0.7,10.96.0.19"
		}
		if ips := centralEnv(t, c)["NODE_IPS"]; ips != want {
			t.Fatalf("%s NODE_IPS = %q, want %q", c.Name, ips, want)
		}
	}
}

func TestRebindCentralKeepsIssuedTemplate(t *testing.T) {
	in := centralInput(t, 3)
	issued := centralDeployment(t, in, 0, 0)
	target := &in.Bindings[0]
	target.Node, target.NodeUID, target.Address = "node-d", "uid-node-d", "2001:db8::4"
	target.Mode = "join"
	target.StartupIPs = []string{in.Bindings[1].Address, target.Address, in.Bindings[2].Address}
	want := centralDeployment(t, in, 0, 1)
	in.Images["kubeovn"] = "deferred.example.net/kube-ovn:v1.18.1"
	in.Config["central"].(map[string]any)["podLabels"] = map[string]any{"deferred": "true"}
	if err := render.RebindCentral(&issued.Spec.Template.Spec, in, 0); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(issued.Spec.Template, want.Spec.Template) {
		t.Fatal("paused replacement must apply only the new host and peer addresses")
	}
}

func TestCentralSelectorOverridesGlobalPlacement(t *testing.T) {
	for _, selector := range []map[string]any{{}, {"role": "control"}} {
		in := centralInput(t, 3)
		in.Config["global"] = map[string]any{"nodeSelector": map[string]any{"pool": "other"}}
		in.Config["central"].(map[string]any)["nodeSelector"] = selector
		pod := centralDeployment(t, in, 0, 1).Spec.Template.Spec
		if pod.NodeName != in.Bindings[0].Node || pod.Affinity.NodeAffinity != nil ||
			!maps.Equal(pod.NodeSelector, map[string]string{"kubernetes.io/os": "linux"}) {
			t.Fatalf("bound Pod has unexpected placement constraints for %v: %q, %v, %v", selector, pod.NodeName, pod.NodeSelector, pod.Affinity)
		}
	}
}

func TestCentralRestartTLSAndOverrides(t *testing.T) {
	in := centralInput(t, 3)
	in.ServiceIPs = []string{"fd00:96::20", "fd00:96::1", "fd00:96::f"}
	b := &in.Bindings[2]
	b.Mode, b.StoragePath, b.Address = "restart", "", "192.0.2.1"
	b.StartupIPs = []string{"192.0.2.2", "192.0.2.3", "192.0.2.1"}
	in.Config["image"] = map[string]any{"pullPolicy": "Always", "pullSecrets": []any{"primary", "fallback"}}
	in.Config["networking"] = map[string]any{
		"stack": "Dual", "enableCompact": true,
		"tls": map[string]any{"enabled": true, "secureServing": false, "minVersion": "TLS12", "maxVersion": "TLS13", "cipherSuites": []any{"TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384"}},
	}
	in.Config["global"] = map[string]any{"nodeSelector": map[string]any{"kubernetes.io/os": "linux", "pool": "infrastructure"}, "logging": map[string]any{"level": int64(3), "maxSizeMB": int64(200)}}
	in.Config["logging"] = map[string]any{"directory": "/mnt/log"}
	in.Config["central"] = map[string]any{
		"replicas": int64(3), "tolerations": []any{map[string]any{"key": "control", "operator": "Exists", "effect": "NoExecute"}},
		"podLabels": map[string]any{"team": "network"}, "podAnnotations": map[string]any{"record": "yes"},
		"affinity": map[string]any{"podAntiAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": []any{
			map[string]any{"topologyKey": "topology.kubernetes.io/zone", "labelSelector": map[string]any{"matchLabels": map[string]any{"test": "blocked"}}},
		}}},
		"northd":                            map[string]any{"threads": int64(4), "probeIntervalMs": int64(80)},
		"databaseInactivityProbeIntervalMs": int64(10000), "leaderCheckIntervalSeconds": int64(8),
		"startupProbe": map[string]any{"failureThreshold": int64(12)}, "livenessProbe": map[string]any{"timeoutSeconds": int64(9)},
		"readinessProbe": map[string]any{"successThreshold": int64(2), "periodSeconds": int64(7)},
		"logging":        map[string]any{"level": int64(0)},
		"resources":      map[string]any{"limits": map[string]any{"ephemeralStorage": "2Gi", "cpu": int64(2)}},
	}
	d := centralDeployment(t, in, 2, 1)
	pod := d.Spec.Template.Spec
	if pod.NodeName != "node-c" || pod.NodeSelector["pool"] != "infrastructure" || len(pod.Tolerations) != 1 || pod.Tolerations[0].Key != "control" ||
		len(pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 2 ||
		d.Spec.Template.Labels["team"] != "network" || d.Spec.Template.Annotations["record"] != "yes" || d.Spec.Selector.MatchLabels["team"] != "" {
		t.Fatalf("lost scheduling or Pod settings: %#v", d.Spec.Template.ObjectMeta)
	}
	checkCentralVolume(t, pod, "host-config-ovn", "/srv/ovn")
	checkCentralVolume(t, pod, "host-log-ovn", "/mnt/log/ovn")
	if !slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool {
		return v.Name == "kube-ovn-tls" && v.Secret != nil && v.Secret.SecretName == "kube-ovn-tls" && v.Secret.Optional == nil
	}) {
		t.Fatal("missing required TLS volume")
	}
	if !slices.Equal(pod.ImagePullSecrets, []corev1.LocalObjectReference{{Name: "primary"}, {Name: "fallback"}}) || pod.InitContainers[0].ImagePullPolicy != corev1.PullAlways {
		t.Fatal("missing Pod pull settings")
	}
	for i, c := range pod.Containers {
		env := centralEnv(t, c)
		for key, want := range map[string]string{
			"ENABLE_SSL": "true", "TLS_MIN_VERSION": "TLS12", "TLS_MAX_VERSION": "TLS13", "TLS_CIPHER_SUITES": "TLS_AES_128_GCM_SHA256,TLS_AES_256_GCM_SHA384",
			"PROBE_INTERVAL": "10000", "OVN_NORTHD_N_THREADS": "4", "OVN_NORTHD_PROBE_INTERVAL": "80",
			"OVN_LEADER_PROBE_INTERVAL": "8", "ENABLE_COMPACT": "true",
		} {
			if env[key] != want {
				t.Fatalf("%s %s = %q, want %q", c.Name, key, env[key], want)
			}
		}
		if c.ImagePullPolicy != corev1.PullAlways || !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" && m.MountPath == "/var/run/tls" }) {
			t.Fatalf("%s pull policy or TLS mount missing", c.Name)
		}
		if i == 0 {
			if !slices.Equal(c.Args, []string{"--v=0", "--log_file_max_size=200"}) ||
				c.Resources.Limits.Cpu().Value() != 2 || c.Resources.Limits.StorageEphemeral().String() != "2Gi" {
				t.Fatalf("manager overrides: %#v", c)
			}
		} else if c.StartupProbe.FailureThreshold != 12 || c.LivenessProbe.TimeoutSeconds != 9 || c.ReadinessProbe.SuccessThreshold != 2 || c.ReadinessProbe.PeriodSeconds != 7 {
			t.Fatalf("%s probe timings were not applied", c.Name)
		}
	}
	in.Legacy = true
	in.AccountPullSecrets = map[string]bool{"ovn-ovs": true}
	if len(centralDeployment(t, in, 2, 1).Spec.Template.Spec.ImagePullSecrets) != 0 {
		t.Fatal("copied managed ServiceAccount pull secrets onto Pod")
	}
	in.AccountPullSecrets = map[string]bool{"ovn": true}
	if len(centralDeployment(t, in, 2, 1).Spec.Template.Spec.ImagePullSecrets) != 2 {
		t.Fatal("unrelated ServiceAccount changed pull secrets")
	}
}

func TestCentralBootstrapHealthTargets(t *testing.T) {
	in := centralInput(t, 3)
	in.Bindings[1].StorageID = ""
	in.Bindings[2].StorageID = ""
	for slot := range in.Bindings {
		c := centralDeployment(t, in, slot, 1).Spec.Template.Spec.Containers[0]
		want := []string{
			"ENABLE_SSL", "TLS_MIN_VERSION", "TLS_MAX_VERSION", "TLS_CIPHER_SUITES", "TLS_CURVE_PREFERENCES",
			"OVN_CENTRAL_COMPONENT", "NODE_IPS", "POD_IP", "POD_NAME", "POD_NAMESPACE", "POD_IPS",
			"ENABLE_BIND_LOCAL_IP", "PROBE_INTERVAL", "OVN_NORTHD_PROBE_INTERVAL",
			"OVN_LEADER_PROBE_INTERVAL", "OVN_NORTHD_N_THREADS", "ENABLE_COMPACT",
		}
		var names []string
		for _, e := range c.Env {
			names = append(names, e.Name)
			if e.Name == "POD_IP" && (e.ValueFrom == nil || e.ValueFrom.FieldRef == nil || e.ValueFrom.FieldRef.FieldPath != "status.podIP") {
				t.Fatal("checker local address must follow the host-network Pod IP")
			}
		}
		if !slices.Equal(names, want) {
			t.Fatalf("environment order = %v", names)
		}
	}
}

func TestCentralRejectsInvalidInputs(t *testing.T) {
	in := centralInput(t, 3)
	for _, test := range []struct {
		slot     int
		replicas int32
	}{{-1, 1}, {3, 1}, {0, -1}, {1, 2}, {0, 3}} {
		if _, err := render.Central(in, test.slot, test.replicas); err == nil {
			t.Errorf("accepted slot and replicas %+v", test)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*model.RenderInput)
	}{
		{"namespace", func(in *model.RenderInput) { in.Namespace = "" }},
		{"owner", func(in *model.RenderInput) { in.UID = "" }},
		{"two slots", func(in *model.RenderInput) { in.Bindings = in.Bindings[:2] }},
		{"count mismatch", func(in *model.RenderInput) { in.Config["central"] = map[string]any{"replicas": int64(1)} }},
		{"invalid shared type", func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"service": map[string]any{"type": "ExternalName"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := centralInput(t, 3)
			tc.change(&in)
			if _, err := render.Services(in); err == nil {
				t.Fatal("expected Service error")
			}
		})
	}
	for name, change := range map[string]func(*model.RenderInput){
		"mode":              func(in *model.RenderInput) { in.Bindings[0].Mode = "init" },
		"node":              func(in *model.RenderInput) { in.Bindings[0].Node = "" },
		"image":             func(in *model.RenderInput) { in.Images = nil },
		"storage":           func(in *model.RenderInput) { in.Bindings[0].StorageID = "" },
		"path":              func(in *model.RenderInput) { in.Bindings[0].StoragePath = "/mnt/../" },
		"identity":          func(in *model.RenderInput) { in.Bindings[0].NBSID = "" },
		"missing service":   func(in *model.RenderInput) { in.ServiceIPs = in.ServiceIPs[:2] },
		"duplicate service": func(in *model.RenderInput) { in.ServiceIPs = []string{"fd00::1", "fd00::2", "fd00::01"} },
		"invalid service":   func(in *model.RenderInput) { in.ServiceIPs[1] = "[fd00::1]" },
		"mixed services":    func(in *model.RenderInput) { in.ServiceIPs[2] = "fd00::3" },
		"wrong peer":        func(in *model.RenderInput) { in.Bindings[0].StartupIPs[0] = "2001:db8::9" },
		"missing peers":     func(in *model.RenderInput) { in.Bindings[0].StartupIPs = nil },
		"invalid TLS": func(in *model.RenderInput) {
			in.Config["networking"] = map[string]any{"tls": map[string]any{"enabled": "true"}}
		},
		"invalid pull secret": func(in *model.RenderInput) { in.Config["image"] = map[string]any{"pullSecrets": []any{""}} },
		"leader label": func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"podLabels": map[string]any{"ovn-nb-leader": "true"}}
		},
		"slot label": func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"podLabels": map[string]any{model.SlotLabel: "central-2"}}
		},
		"env collision": func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"extraEnv": []any{map[string]any{"name": "OVN_DB_IPS", "value": "fake"}}}
		},
		"checker override": func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"extraArgs": []any{"--localServiceAddress=10.0.1.2"}}
		},
		"invalid probe": func(in *model.RenderInput) {
			in.Config["central"] = map[string]any{"startupProbe": map[string]any{"successThreshold": int64(2)}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			in := centralInput(t, 3)
			change(&in)
			if _, err := render.Central(in, 0, 1); err == nil {
				t.Fatal("expected Deployment error")
			}
		})
	}
}
