package central

import (
	"context"
	"net/netip"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestSelectDefaultThreeSortedAndIgnoresReadiness(t *testing.T) {
	nodes := []corev1.Node{
		*testNode("node-c", "192.0.2.13"),
		*testNode("node-a", "192.0.2.11"),
		*testNode("node-b", "192.0.2.12"),
		*testNode("node-d", "192.0.2.14"),
	}
	nodes[2].Status.Conditions[0].Status = corev1.ConditionFalse

	bindings, err := Select(nodes, nil)
	if err != nil {
		t.Fatalf("Select() error = %v", err)
	}
	if len(bindings) != 3 {
		t.Fatalf("len(bindings) = %d, want 3", len(bindings))
	}
	for i, want := range []string{"node-a", "node-b", "node-c"} {
		if bindings[i].Node != want {
			t.Fatalf("binding %d node = %s, want %s", i, bindings[i].Node, want)
		}
	}
	if bindings[0].Mode != "seed" || bindings[1].Mode != "join" || bindings[2].Mode != "join" {
		t.Fatalf("unexpected startup modes: %#v", bindings)
	}
	for i := range bindings {
		if len(bindings[i].StartupIPs) != 3 || bindings[i].StartupIPs[i] != bindings[i].Address {
			t.Fatalf("startup IPs for slot %d = %v", i, bindings[i].StartupIPs)
		}
	}
}

func TestCentralSelectorForPlacementAndReplacement(t *testing.T) {
	f, _ := startReplacement(t)
	candidate := f.nodes["node-d"]
	delete(candidate.Labels, defaultCentralSelector)
	if err := f.client.Update(t.Context(), candidate); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		central map[string]any
		allow   bool
	}{
		{"omitted", map[string]any{}, false},
		{"null", map[string]any{"nodeSelector": nil}, false},
		{"typed nil", map[string]any{"nodeSelector": map[string]string(nil)}, false},
		{"empty", map[string]any{"nodeSelector": map[string]any{}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.central["replicas"] = int64(3)
			f.pass.Config = map[string]any{"central": tc.central}
			nodes := []corev1.Node{*f.nodes["node-a"], *f.nodes["node-b"], *candidate}
			_, err := Select(nodes, f.pass.Config)
			if (err == nil) != tc.allow || err != nil && !strings.Contains(err.Error(), "found 2") {
				t.Fatalf("fresh placement allow=%v, got %v", tc.allow, err)
			}
			_, blocked, err := validateReplacementTarget(t.Context(), f.pass, 0, candidate.Name)
			if err != nil || (blocked == nil) != tc.allow || blocked != nil && !strings.Contains(blocked.Message, "nodeSelector") {
				t.Fatalf("replacement allow=%v, got %+v, %v", tc.allow, blocked, err)
			}
		})
	}
}

func TestSelectExplicitOneAndCustomSelector(t *testing.T) {
	nodes := []corev1.Node{
		*testNode("node-b", "192.0.2.12"),
		*testNode("node-a", "192.0.2.11"),
		*testNode("node-c", "192.0.2.13"),
	}
	nodes[0].Labels = map[string]string{"zone": "blue", corev1.LabelArchStable: "amd64"}
	nodes[1].Labels = map[string]string{"zone": "blue", corev1.LabelArchStable: "amd64"}
	nodes[2].Labels = map[string]string{"zone": "green", corev1.LabelArchStable: "amd64"}

	cfg := map[string]any{
		"central": map[string]any{"replicas": int64(1), "nodeSelector": map[string]any{"zone": "blue"}},
	}
	bindings, err := Select(nodes, cfg)
	if err != nil {
		t.Fatalf("Select() error = %v", err)
	}
	if len(bindings) != 1 || bindings[0].Node != "node-a" {
		t.Fatalf("bindings = %#v, want node-a", bindings)
	}
}

func TestSelectIPv6CanonicalAddressAndStoragePath(t *testing.T) {
	node := testNode("node-v6", "2001:0db8:0:0::1")
	node.UID = types.UID("uid-v6")
	cfg := map[string]any{
		"central": map[string]any{"replicas": int64(1), "nodeSelector": map[string]any{}},
		"ovsOvn":  map[string]any{"hostPaths": map[string]any{"ovn": "/var/lib/ovn"}},
	}
	bindings, err := Select([]corev1.Node{*node}, cfg)
	if err != nil {
		t.Fatalf("Select() error = %v", err)
	}
	if bindings[0].Address != "2001:db8::1" {
		t.Fatalf("address = %q, want compressed IPv6", bindings[0].Address)
	}
	if bindings[0].StoragePath != "/var/lib/ovn" {
		t.Fatalf("storage path = %q", bindings[0].StoragePath)
	}
}

func TestSelectRejectsDuplicateSelectedInternalIP(t *testing.T) {
	tests := []struct {
		name      string
		addressA  string
		addressB  string
		addressC  string
		addressD  string
		canonical string
	}{
		{
			name: "IPv4", addressA: "192.0.2.11", addressB: "192.0.2.12",
			addressC: "192.0.2.11", addressD: "192.0.2.14", canonical: "192.0.2.11",
		},
		{
			name: "IPv6 alternate spellings", addressA: "2001:0db8:0:0:0:0:0:1", addressB: "2001:db8::2",
			addressC: "2001:db8::1", addressD: "2001:db8::4", canonical: "2001:db8::1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodes := []corev1.Node{
				*testNode("node-c", tt.addressC),
				*testNode("node-d", tt.addressD),
				*testNode("node-b", tt.addressB),
				*testNode("node-a", tt.addressA),
			}
			if _, err := Select(nodes, nil); err == nil {
				t.Fatal("Select() accepted duplicate selected InternalIP")
			} else {
				for _, expected := range []string{"node-a", "node-c", "share InternalIP", tt.canonical} {
					if !strings.Contains(err.Error(), expected) {
						t.Fatalf("Select() error = %q, want %q", err, expected)
					}
				}
			}
		})
	}
}

func TestSelectAllowsDuplicateInternalIPOutsideSelectionAndKeepsOrder(t *testing.T) {
	nodes := []corev1.Node{
		*testNode("node-c", "192.0.2.13"),
		*testNode("node-f", "192.0.2.70"),
		*testNode("node-a", "192.0.2.11"),
		*testNode("node-d", "192.0.2.11"),
		*testNode("node-e", "192.0.2.13"),
		*testNode("node-b", "192.0.2.12"),
	}

	bindings, err := Select(nodes, nil)
	if err != nil {
		t.Fatalf("Select() error = %v", err)
	}
	wantNodes := []string{"node-a", "node-b", "node-c"}
	wantAddresses := []string{"192.0.2.11", "192.0.2.12", "192.0.2.13"}
	for i := range bindings {
		if bindings[i].Node != wantNodes[i] || bindings[i].Address != wantAddresses[i] {
			t.Fatalf("binding %d = %s/%s, want %s/%s", i, bindings[i].Node, bindings[i].Address, wantNodes[i], wantAddresses[i])
		}
		if len(bindings[i].StartupIPs) != len(wantAddresses) {
			t.Fatalf("binding %d startup IPs = %v, want %v", i, bindings[i].StartupIPs, wantAddresses)
		}
		for j := range wantAddresses {
			if bindings[i].StartupIPs[j] != wantAddresses[j] {
				t.Fatalf("binding %d startup IPs = %v, want %v", i, bindings[i].StartupIPs, wantAddresses)
			}
		}
	}
}

func TestSelectRequiresPresentLabelForEmptySelectorValue(t *testing.T) {
	const controlPlane = "node-role.kubernetes.io/control-plane"
	missing := testNode("node-a", "192.0.2.11")
	delete(missing.Labels, controlPlane)
	presentEmpty := testNode("node-b", "192.0.2.12")
	presentEmpty.Labels[controlPlane] = ""
	wrongValue := testNode("node-c", "192.0.2.13")
	wrongValue.Labels[controlPlane] = "true"

	cfg := map[string]any{
		"central": map[string]any{
			"replicas":     int64(1),
			"nodeSelector": map[string]any{controlPlane: ""},
		},
	}
	bindings, err := Select([]corev1.Node{*missing, *presentEmpty, *wrongValue}, cfg)
	if err != nil {
		t.Fatalf("Select() error = %v", err)
	}
	if len(bindings) != 1 || bindings[0].Node != "node-b" {
		t.Fatalf("bindings = %#v, want node-b", bindings)
	}
	selector := map[string]string{controlPlane: ""}
	if matchesSelector(missing, selector) {
		t.Fatal("matchesSelector() matched a missing label with empty expected value")
	}
	if !matchesSelector(presentEmpty, selector) {
		t.Fatal("matchesSelector() rejected a present empty label")
	}
}

func TestReplacementSelectorRequiresPresentLabelForEmptySelectorValue(t *testing.T) {
	f, _ := startReplacement(t)
	const controlPlane = "node-role.kubernetes.io/control-plane"
	f.pass.Config = map[string]any{
		"central": map[string]any{
			"replicas":     int64(3),
			"nodeSelector": map[string]any{controlPlane: ""},
		},
		"ovsOvn": map[string]any{"hostPaths": map[string]any{"ovn": defaultStoragePath}},
	}

	_, blocked, err := validateReplacementTarget(context.Background(), f.pass, 0, "node-d")
	if err != nil {
		t.Fatalf("validateReplacementTarget() error = %v", err)
	}
	if blocked == nil || blocked.Reason != reasonReplacementBlocked ||
		!strings.Contains(blocked.Message, "does not match config.central.nodeSelector") {
		t.Fatalf("validateReplacementTarget() result = %#v, want selector block", blocked)
	}
}

func TestSelectSkipsIncompleteNodesAndRejectsBadConfig(t *testing.T) {
	readyLabel := map[string]string{defaultCentralSelector: defaultCentralValue, corev1.LabelArchStable: "amd64"}
	nodes := []corev1.Node{
		{ObjectMeta: metav1.ObjectMeta{Name: "no-uid", Labels: readyLabel}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.11"}}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "no-ip", UID: "uid-no-ip", Labels: readyLabel}},
		{ObjectMeta: metav1.ObjectMeta{Name: "bad-ip", UID: "uid-bad-ip", Labels: readyLabel}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "not-an-ip"}}}},
		*testNode("good", "192.0.2.12"),
	}
	if _, err := Select(nodes, map[string]any{"central": map[string]any{"replicas": int64(3)}}); err == nil {
		t.Fatal("Select() expected insufficient nodes error")
	}

	badConfigs := []map[string]any{
		{"central": map[string]any{"replicas": int64(2)}},
		{"central": map[string]any{"replicas": "three"}},
		{"central": map[string]any{"nodeSelector": testStringMap{"zone": "blue"}}},
		{"ovsOvn": map[string]any{"hostPaths": map[string]any{"ovn": "relative/path"}}},
	}
	for _, cfg := range badConfigs {
		if _, err := Select(nodes, cfg); err == nil {
			t.Fatalf("Select(%#v) expected error", cfg)
		}
	}
}

func TestAddressAndIdentityHelpers(t *testing.T) {
	if !sameAddress("[2001:0db8::1]", "2001:db8::1") {
		t.Fatal("sameAddress() did not canonicalize IPv6")
	}
	if sameAddress("192.0.2.1", "192.0.2.2") {
		t.Fatal("sameAddress() accepted distinct addresses")
	}
	if canonicalAddress("not-ip") != "" {
		t.Fatal("canonicalAddress() accepted invalid input")
	}
	if parseNodeIP(t, "[2001:db8::1]") != netip.MustParseAddr("2001:db8::1") {
		t.Fatal("parseNodeIP() mismatch")
	}

	bindings := testBindings([]string{"a", "b", "c"})
	if err := validateBindingIdentities(bindings); err != nil {
		t.Fatalf("validateBindingIdentities() error = %v", err)
	}
	if !distinctMembers(bindings) {
		t.Fatal("distinctMembers() rejected valid bindings")
	}
	duplicate := cloneBindings(bindings)
	duplicate[2].NBSID = duplicate[1].NBSID
	if err := validateBindingIdentities(duplicate); err == nil {
		t.Fatal("validateBindingIdentities() accepted duplicate SID")
	}
	if distinctMembers(duplicate) {
		t.Fatal("distinctMembers() accepted duplicate SID")
	}

	members := expectedMembers(bindings, "nb")
	if !membershipMatches(members, expectedMembers(bindings, "nb")) {
		t.Fatal("membershipMatches() rejected exact membership")
	}
	extra := map[string]string{"extra": "192.0.2.99"}
	for key, value := range members {
		extra[key] = value
	}
	if membershipMatches(extra, expectedMembers(bindings, "nb")) {
		t.Fatal("membershipMatches() accepted unexpected member")
	}
}

func TestObserveGroupRejectsWrongCID(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	observation := f.pass.Observations[0]
	observation.NB.CID = "99999999-9999-4999-8999-999999999999"
	f.pass.Observations[0] = observation
	view := observeGroup(f.pass, []int{0}, "nb", testNBCID)
	if view.observed {
		t.Fatalf("observeGroup accepted mismatched CID: %#v", view)
	}
	if len(view.members) != 0 {
		t.Fatalf("unexpected membership view: %#v", view.members)
	}
}

type testStringMap map[string]string
