package health

import (
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func networkResource(kind, name string, spec, status map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"spec": spec, "status": status}}
	obj.SetAPIVersion("kubeovn.io/v1")
	obj.SetKind(kind)
	obj.SetName(name)
	return obj
}

func readySubnet(name, vpc, cidr string) *unstructured.Unstructured {
	return networkResource("Subnet", name, map[string]any{"cidrBlock": cidr, "vpc": vpc}, map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}})
}

func TestNetworkAcceptanceAndReobservation(t *testing.T) {
	d, rs, pod := deployment("kube-ovn-controller")
	vpc := networkResource("Vpc", "ovn-cluster", nil, map[string]any{"default": true, "standby": true, "router": "ovn-cluster", "defaultLogicalSwitch": "ovn-default"})
	pods := readySubnet("ovn-default", "ovn-cluster", "10.16.0.0/16")
	join := readySubnet("join", "ovn-cluster", "100.64.0.0/16")
	p := newPass(d, rs, pod)
	if got := evaluate(t, p, d); got.Done || got.Reason != "WaitingForNetwork" || !strings.Contains(got.Message, "ovn-cluster") || !strings.Contains(got.Message, "join") {
		t.Fatal(got)
	}
	p.Config = map[string]any{"networking": map[string]any{"pods": map[string]any{"cidr": map[string]any{"v4": "10.16.0.0/24"}}}}
	check := func(done bool) {
		t.Helper()
		p.Client = fakeClient(d, rs, pod, vpc, pods, join)
		got := evaluate(t, p, d)
		if got.Done != done {
			t.Fatal(got)
		}
	}
	check(true)
	p.State.Applied = &model.Snapshot{}
	p.Status["currentVersion"] = "verified"
	p.Client = fakeClient(d, rs, pod, vpc, pods)
	if got := evaluate(t, p, d); got.Done || !strings.Contains(got.Message, "Subnet join") || got.Reason != "NetworkVerificationFailed" || p.Status["currentVersion"] != "verified" {
		t.Fatal(got)
	}
	check(true)
	asMap(vpc.Object["status"])["standby"] = false
	check(false)
	asMap(vpc.Object["status"])["standby"] = true
	condition := asMap(asSlice(asMap(join.Object["status"])["conditions"])[0])
	condition["status"] = "False"
	check(false)
	condition["status"] = "True"
	check(true)
	asMap(join.Object["spec"])["cidrBlock"] = "fd01::/64"
	check(false)
	asMap(p.Config["networking"])["stack"] = "IPv6"
	asMap(pods.Object["spec"])["cidrBlock"] = "fd00:10::/32"
	asMap(join.Object["spec"])["cidrBlock"] = "fd00:100::/32"
	check(true)
	asMap(p.Config["networking"])["stack"] = "Dual"
	check(false)
	asMap(pods.Object["spec"])["cidrBlock"] = "fd00:10::/32,10.0.0.0/8"
	asMap(join.Object["spec"])["cidrBlock"] = "fd00:100::/32,100.64.0.0/16"
	check(true)
}

func TestNetworkUsesConfiguredNamesAndReturnsErrors(t *testing.T) {
	d, rs, pod := deployment("kube-ovn-controller")
	vpc := networkResource("Vpc", "router", nil, map[string]any{"default": true, "standby": true})
	pods, join := readySubnet("pods", "router", "10.16.0.0/16"), readySubnet("nodes", "router", "100.64.0.0/16")
	p := newPass(d, rs, pod, vpc, pods, join)
	p.Config = map[string]any{"networking": map[string]any{"defaultVpcName": "router", "pods": map[string]any{"subnetName": "pods"}, "join": map[string]any{"subnetName": "nodes"}}}
	if got := evaluate(t, p, d); !got.Done {
		t.Fatal(got)
	}
	cause := errors.New("denied")
	p.Client = readFailure{p.Client, cause}
	if _, err := Evaluate(t.Context(), p, []client.Object{d}); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	for _, bad := range []any{"not a cidr", int64(7)} {
		asMap(join.Object["spec"])["cidrBlock"] = bad
		p.Client = fakeClient(d, rs, pod, vpc, pods, join)
		if _, err := Evaluate(t.Context(), p, []client.Object{d}); err == nil || !strings.Contains(err.Error(), "Subnet nodes") {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, value string
	}{
		{"malformed", "not a cidr"},
		{"wrong_family", "fd00::/64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asMap(join.Object["spec"])["cidrBlock"] = "100.64.0.0/16"
			p.Config = map[string]any{"networking": map[string]any{
				"defaultVpcName": "router", "pods": map[string]any{
					"subnetName": "pods", "cidr": map[string]any{"v4": tc.value},
				}, "join": map[string]any{"subnetName": "nodes"},
			}}
			p.Client = fakeClient(d, rs, pod, vpc, pods, join)
			_, err := Evaluate(t.Context(), p, []client.Object{d})
			if err == nil || !strings.Contains(err.Error(), "networking.pods.cidr.v4") {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestFullPassAfterInterruptedRollout(t *testing.T) {
	p, probe, targets := centralFixture(1)
	d, rs, pod := deployment("kube-ovn-controller")
	ovs, ovsObjects := daemonSet("ovs-ovn", 1)
	cni, cniObjects := daemonSet("kube-ovn-cni", 1)
	targets = append(targets, d, ovs, cni)
	objects := []client.Object{
		d, rs, pod, networkResource("Vpc", "ovn-cluster", nil, map[string]any{"standby": true, "default": true}),
		readySubnet("ovn-default", "ovn-cluster", "10.0.0.0/8"), readySubnet("join", "ovn-cluster", "100.64.0.0/16"),
	}
	objects = append(objects, ovsObjects...)
	objects = append(objects, cniObjects...)
	for _, obj := range objects {
		if err := p.Client.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	observe(t, p)
	if res := evaluate(t, p, targets...); !res.Done || len(asSlice(p.Status["components"])) != 4 {
		t.Fatal(res)
	}
	uid := p.Pods[0].UID
	sample := probe.samples[uid]
	sample.SB.Role = "candidate"
	probe.samples[uid] = sample
	if err := p.Client.Delete(t.Context(), cniObjects[1]); err != nil {
		t.Fatal(err)
	}
	observe(t, p)
	if got := evaluate(t, p, targets...); got.Reason != "CentralQuorumLost" || !strings.Contains(got.Message, "kube-ovn-cni") {
		t.Fatal(got)
	}
	// No new generation or Pod event after handover. Rebuild from live reads.
	next := newPass()
	next.Client, next.State, next.DB, next.Bindings = p.Client, p.State, p.DB, p.Bindings
	next.Members = p.Members
	sample.SB.Role = "leader"
	probe.samples[uid] = sample
	observe(t, next)
	if got := evaluate(t, next, targets...); got.Done || got.After != 0 || got.Reason == "CentralQuorumLost" || !strings.Contains(got.Message, "kube-ovn-cni") {
		t.Fatal(got)
	}
	replacement := readyPod("cni-replacement", "node-0", cni.Spec.Template)
	replacement.OwnerReferences = owner("DaemonSet", cni)
	if err := p.Client.Create(t.Context(), replacement); err != nil {
		t.Fatal(err)
	}
	observe(t, next)
	if got := evaluate(t, next, targets...); !got.Done || got.Changed || got.After != 0 {
		t.Fatal(got)
	}
}

func TestNetworkCIDRExpansionByStack(t *testing.T) {
	d, rs, pod := deployment("kube-ovn-controller")
	for _, tc := range []struct {
		name, stack, podCIDR, joinCIDR, configuredPodsV4 string
		ok                                               bool
	}{
		{name: "ipv4_default", stack: "IPv4", podCIDR: "10.16.0.0/16", joinCIDR: "100.64.0.0/16", ok: true},
		{name: "ipv4_expansion", stack: "IPv4", podCIDR: "10.0.0.0/8", joinCIDR: "100.0.0.0/8", ok: true},
		{name: "ipv4_narrow", stack: "IPv4", podCIDR: "10.16.0.0/24", joinCIDR: "100.64.0.0/16"},
		{name: "ipv4_host_bits", stack: "IPv4", podCIDR: "10.16.1.7/16", joinCIDR: "100.64.2.9/16", ok: true},
		{name: "ipv6_equivalent", stack: "IPv6", podCIDR: "FD00:0010:0016::/112", joinCIDR: "FD00:0100:0064::/112", ok: true},
		{name: "ipv6_expansion", stack: "IPv6", podCIDR: "fd00:10::/32", joinCIDR: "fd00:100::/32", ok: true},
		{name: "ipv6_narrow", stack: "IPv6", podCIDR: "fd00:10:16::/120", joinCIDR: "fd00:100:64::/112"},
		{name: "dual_requires_both", stack: "Dual", podCIDR: "10.0.0.0/8", joinCIDR: "100.0.0.0/8"},
		{name: "dual_expansion", stack: "Dual", podCIDR: "10.0.0.0/8,fd00:10::/32", joinCIDR: "100.0.0.0/8,fd00:100::/32", ok: true},
		{name: "configured_cidr_expanded", stack: "IPv4", podCIDR: "10.0.0.0/8", joinCIDR: "100.64.0.0/16", configuredPodsV4: "10.20.0.0/16", ok: true},
		{name: "configured_cidr_narrow", stack: "IPv4", podCIDR: "10.16.0.0/16", joinCIDR: "100.64.0.0/16", configuredPodsV4: "10.20.0.0/16"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vpc := networkResource("Vpc", "ovn-cluster", nil, map[string]any{
				"default": true, "standby": true, "router": "ovn-cluster", "defaultLogicalSwitch": "ovn-default",
			})
			pods := readySubnet("ovn-default", "ovn-cluster", tc.podCIDR)
			join := readySubnet("join", "ovn-cluster", tc.joinCIDR)
			p := newPass(d, rs, pod, vpc, pods, join)
			p.Config = map[string]any{"networking": map[string]any{"stack": tc.stack}}
			if tc.configuredPodsV4 != "" {
				asMap(p.Config["networking"])["pods"] = map[string]any{
					"cidr": map[string]any{"v4": tc.configuredPodsV4},
				}
			}
			got := evaluate(t, p, d)
			if got.Done != tc.ok {
				t.Fatal(got)
			}
			if !tc.ok && (got.Reason != "WaitingForNetwork" || !strings.Contains(got.Message, "does not cover configured CIDR")) {
				t.Fatal(got)
			}
		})
	}
}

func TestNetworkInitializationAndPostCommitFailures(t *testing.T) {
	d, rs, pod := deployment("kube-ovn-controller")
	for _, tc := range []struct {
		name                     string
		applied                  bool
		includeVPC, pods, join   bool
		podCIDR, joinStatus      string
		reason, messageSubstring string
	}{
		{name: "initial_missing_vpc", pods: true, join: true, joinStatus: "True", reason: "WaitingForNetwork", messageSubstring: "Vpc ovn-cluster"},
		{name: "initial_missing_pods", includeVPC: true, join: true, joinStatus: "True", reason: "WaitingForNetwork", messageSubstring: "Subnet ovn-default"},
		{name: "initial_missing_join", includeVPC: true, pods: true, podCIDR: "10.16.0.0/16", reason: "WaitingForNetwork", messageSubstring: "Subnet join"},
		{name: "committed_missing_join", applied: true, includeVPC: true, pods: true, podCIDR: "10.16.0.0/16", reason: "NetworkVerificationFailed", messageSubstring: "Subnet join"},
		{name: "committed_narrow_cidr", applied: true, includeVPC: true, pods: true, join: true, podCIDR: "10.16.0.0/24", joinStatus: "True", reason: "NetworkVerificationFailed", messageSubstring: "does not cover configured CIDR 10.16.0.0/16"},
		{name: "committed_unready_join", applied: true, includeVPC: true, pods: true, join: true, podCIDR: "10.16.0.0/16", joinStatus: "False", reason: "NetworkVerificationFailed", messageSubstring: "Subnet join is not Ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []client.Object{d, rs, pod}
			if tc.includeVPC {
				objects = append(objects, networkResource("Vpc", "ovn-cluster", nil, map[string]any{
					"default": true, "standby": true, "router": "ovn-cluster", "defaultLogicalSwitch": "ovn-default",
				}))
			}
			if tc.pods {
				objects = append(objects, readySubnet("ovn-default", "ovn-cluster", tc.podCIDR))
			}
			if tc.join {
				join := readySubnet("join", "ovn-cluster", "100.64.0.0/16")
				if tc.joinStatus != "" {
					asMap(asSlice(asMap(join.Object["status"])["conditions"])[0])["status"] = tc.joinStatus
				}
				objects = append(objects, join)
			}
			p := newPass(objects...)
			if tc.applied {
				p.State.Applied = &model.Snapshot{}
			}
			got := evaluate(t, p, d)
			if got.Done || got.Reason != tc.reason || !strings.Contains(got.Message, tc.messageSubstring) {
				t.Fatal(got)
			}
		})
	}
}
