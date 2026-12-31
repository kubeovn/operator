package controller

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func createCommitMember(t *testing.T, w *writer) *unstructured.Unstructured {
	t.Helper()
	return createCommitMemberAt(t, w, 0)
}

func createCommitMemberAt(t *testing.T, w *writer, slot int) *unstructured.Unstructured {
	t.Helper()
	member := model.Member()
	member.SetName(model.SlotName(slot))
	member.Object["spec"] = map[string]any{
		"nodeName": w.State.Bindings[slot].Node, "installationRef": map[string]any{"uid": string(w.UID), "name": model.Name},
	}
	if err := w.Client.Create(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	w.Members[member.GetName()] = member
	return member
}

func TestNativeRejoinPublishesTopologyOnce(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	w.Bundle = contractBundle()
	w.State.Bindings = singleRestartPass(3).Bindings
	for slot := range w.State.Bindings {
		createCommitMemberAt(t, w, slot)
	}
	if result, err := commit(ctx, w.Pass); err != nil || !result.Done {
		t.Fatalf("initial commit: %+v, %v", result, err)
	}
	w.State.Bindings[1].NBSID = "new-nb-sid"
	w.State.Bindings[1].SBSID = "new-sb-sid"
	for _, changed := range []bool{true, false} {
		if result, err := commit(ctx, w.Pass); err != nil || result.Changed != changed || !result.Done {
			t.Fatalf("rejoin commit: %+v, %v", result, err)
		}
		if w.State.Applied.TopologyRevision != 2 || w.State.Applied.Revision != 2 {
			t.Fatalf("rejoin advanced revisions incorrectly: %+v", w.State.Applied)
		}
		for slot, b := range w.State.Applied.Bindings {
			member := model.Member()
			if err := w.Client.Get(ctx, client.ObjectKey{Name: model.SlotName(slot)}, member); err != nil {
				t.Fatal(err)
			}
			status := section(member.Object, "status")
			if status["topologyRevision"] != int64(2) || status["currentNode"] != b.Node || status["address"] != b.Address {
				t.Fatalf("unexpected placement after native rejoin: %v", status)
			}
		}
	}
}

func TestCommitPublishesMemberPlacementBeforeConvergence(t *testing.T) {
	ctx := t.Context()
	r, obj := writerFixture(t)
	w, err := r.open(ctx, obj)
	if err != nil {
		t.Fatal(err)
	}
	w.Bundle = contractBundle()
	w.State.Bindings = []model.Binding{{Node: "node-a", NodeUID: "uid-a", Address: "192.0.2.10", StoragePath: "/etc/origin/ovn"}}
	member := createCommitMember(t, w)
	member.Object["status"] = map[string]any{"phase": "Ready", "northbound": map[string]any{"role": "Leader"}}
	if err := w.Client.Status().Update(ctx, member); err != nil {
		t.Fatal(err)
	}
	for revision := int64(1); revision <= 2; revision++ {
		binding := w.State.Bindings[0]
		if result, err := commit(ctx, w.Pass); err != nil || !result.Done {
			t.Fatalf("commit: %+v, %v", result, err)
		}
		live := model.Member()
		if err := w.Client.Get(ctx, client.ObjectKeyFromObject(member), live); err != nil {
			t.Fatal(err)
		}
		s := section(live.Object, "status")
		if s["currentNode"] != binding.Node || s["currentNodeUid"] != string(binding.NodeUID) ||
			s["address"] != binding.Address || str(s, "storage", "path") != binding.StoragePath ||
			s["topologyRevision"] != revision || s["phase"] != "Ready" || str(s, "northbound", "role") != "Leader" {
			t.Fatalf("member status at commit %d: %v", revision, s)
		}
		w.State.Bindings[0] = model.Binding{Node: "node-b", NodeUID: "uid-b", Address: "192.0.2.11", StoragePath: "/etc/origin/ovn"}
	}
}

func TestCommitSurvivesLostStatusAndCountsTopologyOnce(t *testing.T) {
	ctx := t.Context()
	reconciler, obj := writerFixture(t)
	w, err := reconciler.open(ctx, obj)
	if err != nil {
		t.Fatal(err)
	}
	w.Bundle = contractBundle()
	w.Now = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	binding := model.Binding{Node: "node-a", NodeUID: "uid-a", Address: "192.0.2.10", NBCID: "nb", SBCID: "sb", NBSID: "n1", SBSID: "s1"}
	w.State.Bindings = []model.Binding{binding}
	createCommitMember(t, w)
	if result, err := commit(ctx, w.Pass); err != nil || !result.Done || !result.Changed {
		t.Fatalf("first commit: %+v %v", result, err)
	}

	// Reconstruct a fresh pass from the live Installation status checkpoint.
	next, err := reconciler.open(ctx, installationFor(t, reconciler.client))
	if err != nil {
		t.Fatal(err)
	}
	next.Bundle = w.Bundle
	if err := loadMembers(ctx, next.Pass); err != nil {
		t.Fatal(err)
	}
	projectSnapshot(next.Pass)
	if next.Status["appliedRevision"] != int64(1) || str(next.Status, "bootstrap", "phase") != "Completed" {
		t.Fatalf("status after handover: %v", next.Status)
	}
	if result, err := commit(ctx, next.Pass); err != nil || result.Changed {
		t.Fatalf("duplicate commit: %+v %v", result, err)
	}
	next.Config["controller"] = map[string]any{"replicas": int64(2)}
	if res, err := beginTransition(ctx, next.Pass); err != nil || !res.Done {
		t.Fatalf("configuration change started a version transition: %+v %v", res, err)
	}
	if _, err := commit(ctx, next.Pass); err != nil {
		t.Fatal(err)
	}
	if next.State.Applied.Revision != 2 || next.State.Applied.TopologyRevision != 1 {
		t.Fatal("configuration changed the topology revision")
	}
	if str(next.Status, "upgrade", "phase") != "Idle" || next.State.Upgrade["completed"] != nil {
		t.Fatalf("configuration changed upgrade history: %v", next.Status["upgrade"])
	}
	next.Bundle.Version = "v1.19.0"
	startUpgrade(next.Pass)
	if _, err := commit(ctx, next.Pass); err != nil {
		t.Fatal(err)
	}
	completed := str(next.Status, "upgrade", "completedTime")
	if completed == "" {
		t.Fatal("missing completion timestamp")
	}
	next.State.Bindings[0].Node = "node-b"
	next.State.Bindings[0].NodeUID = "uid-b"
	next.State.Bindings[0].Address = "192.0.2.11"
	next.Now = next.Now.Add(time.Hour)
	if _, err := commit(ctx, next.Pass); err != nil {
		t.Fatal(err)
	}
	if next.State.Applied.Revision != 4 || next.State.Applied.TopologyRevision != 2 || str(next.Status, "upgrade", "completedTime") != completed {
		t.Fatal("member replacement must not complete another release upgrade")
	}
	// A suffix change updates the snapshot once and preserves the completed upgrade.
	next.Bundle.Version = "v1.19.0-2"
	for _, changed := range []bool{true, false} {
		if result, err := commit(ctx, next.Pass); err != nil || !result.Done || result.Changed != changed {
			t.Fatalf("tag-only commit: %+v, %v", result, err)
		}
		if next.State.Applied.Revision != 5 || next.State.Applied.Bundle.Version != next.Bundle.Version || next.Status["currentVersion"] != next.Bundle.Version {
			t.Fatalf("tag-only snapshot: %+v", next.State.Applied)
		}
		if str(next.Status, "upgrade", "toVersion") != "v1.19.0" || str(next.Status, "upgrade", "completedTime") != completed {
			t.Fatalf("tag-only commit replaced upgrade history: %v", next.Status["upgrade"])
		}
	}
	assertNoJournalConfigMaps(t, reconciler.client)
}

func TestAvailabilityRequiresBothLeadersAndNodeDataplane(t *testing.T) {
	r, obj := writerFixture(t)
	w, err := r.open(t.Context(), obj)
	if err != nil {
		t.Fatal(err)
	}
	w.Bindings = []model.Binding{{Node: "a", Address: "192.0.2.1", StoragePath: "/etc/origin/ovn", NBCID: "nb", SBCID: "sb", NBSID: "n1", SBSID: "s1"}}
	w.State.Applied = &model.Snapshot{Bindings: w.Bindings}
	w.Pods[0] = &corev1.Pod{Spec: corev1.PodSpec{NodeName: "a"}, Status: corev1.PodStatus{PodIP: w.Bindings[0].Address}}
	w.Pods[0].UID = "pod-a"
	db := model.Observation{
		PodUID: w.Pods[0].UID, StoragePath: w.Bindings[0].StoragePath,
		NB: model.Database{Connected: true, CID: "nb", SID: "n1", Role: "leader"},
		SB: model.Database{Connected: true, CID: "sb", SID: "s1", Role: "leader"},
	}
	w.Observations[0] = db
	var workloads []any
	for _, name := range []string{"kube-ovn-controller", "ovs-ovn", "kube-ovn-cni"} {
		workloads = append(workloads, map[string]any{"name": name, "ready": int64(1), "desired": int64(1)})
	}
	w.Status["components"] = workloads
	check := func(available, degraded string) {
		t.Helper()
		report(w.Pass, model.Result{Done: true}, nil)
		conditions, _, err := unstructured.NestedSlice(w.Status, "conditions")
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]any{}
		for _, c := range conditions {
			v := c.(map[string]any)
			got[v["type"].(string)] = v["status"]
		}
		if got["Available"] != available || got["Degraded"] != degraded {
			t.Fatalf("conditions = %+v", got)
		}
	}
	check("True", "False")
	db.SB.Role = "candidate"
	w.Observations[0] = db
	check("False", "True")
	db.SB.Role = "leader"
	w.Observations[0] = db
	cni := workloads[2].(map[string]any)
	cni["desired"], cni["ready"] = int64(0), int64(0)
	check("False", "False")
}

func TestCoreAvailableChecksEveryOVSGroup(t *testing.T) {
	type workload struct {
		name           string
		desired, ready int64
	}
	tests := []struct {
		name string
		ovs  []workload
		want bool
	}{
		{
			name: "both OVS groups ready",
			ovs:  []workload{{"ovs-ovn", 2, 2}, {"ovs-ovn-dpdk", 2, 2}},
			want: true,
		},
		{
			name: "both OVS groups ready in reverse order",
			ovs:  []workload{{"ovs-ovn-dpdk", 2, 2}, {"ovs-ovn", 2, 2}},
			want: true,
		},
		{
			name: "first OVS group partially ready",
			ovs:  []workload{{"ovs-ovn", 2, 1}, {"ovs-ovn-dpdk", 2, 2}},
			want: false,
		},
		{
			name: "second OVS group partially ready",
			ovs:  []workload{{"ovs-ovn-dpdk", 2, 1}, {"ovs-ovn", 2, 2}},
			want: false,
		},
		{
			name: "zero-desired OVS group is ignored",
			ovs:  []workload{{"ovs-ovn", 0, 0}, {"ovs-ovn-dpdk", 2, 2}},
			want: true,
		},
		{
			name: "zero-desired OVS group is ignored in reverse order",
			ovs:  []workload{{"ovs-ovn-dpdk", 0, 0}, {"ovs-ovn", 2, 2}},
			want: true,
		},
		{
			name: "all OVS groups have zero desired replicas",
			ovs:  []workload{{"ovs-ovn", 0, 0}, {"ovs-ovn-dpdk", 0, 0}},
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			components := []any{
				map[string]any{"name": "kube-ovn-controller", "desired": int64(1), "ready": int64(1)},
				map[string]any{"name": "kube-ovn-cni", "desired": int64(1), "ready": int64(1)},
			}
			for _, ovs := range test.ovs {
				components = append(components, map[string]any{"name": ovs.name, "desired": ovs.desired, "ready": ovs.ready})
			}
			p := &model.Pass{Status: map[string]any{"components": components}}
			if got := coreAvailable(p); got != test.want {
				t.Fatalf("coreAvailable() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestUpgradeAttemptAfterDowngrade(t *testing.T) {
	p := statusOnlyPass()
	p.State.Applied.Bundle.Version = "v1.17.5"
	p.State.Applied.Revision = 1
	p.Bundle.Version = "v1.18.0"
	startUpgrade(p)
	first := str(p.Status, "upgrade", "attemptId")

	// A member replacement can finish while the release is paused.
	p.State.Applied.Revision++
	p.State.Applied.TopologyRevision++
	startUpgrade(p)
	if next := str(p.Status, "upgrade", "attemptId"); next == "" || next != first {
		t.Fatalf("a topology commit changed the active upgrade ID from %q to %q", first, next)
	}

	// The upgrade and a subsequent authorized downgrade both committed.
	p.State.Applied.Revision += 2
	p.State.Upgrade = map[string]any{"completed": map[string]any{"phase": "Completed", "attemptId": "downgrade", "toVersion": "v1.17.5"}}
	startUpgrade(p)
	if next := str(p.Status, "upgrade", "attemptId"); next == "" || next == first {
		t.Fatalf("a later upgrade reused attempt ID %q", first)
	}
}

func TestPausedUpgradeRetainsInstalledProfile(t *testing.T) {
	p := &model.Pass{Installation: model.Installation(), State: model.NewState("id"), Status: map[string]any{}, Paused: true, Managed: true}
	p.Installation.SetGeneration(5)
	p.Bundle = contractBundle()
	p.State.Applied = &model.Snapshot{Bundle: p.Bundle, Revision: 3, ConfigHash: "old"}
	p.Bundle.Version = "v1.99.0"
	projectSnapshot(p)
	pauseRelease(p)
	if str(p.Status, "upgrade", "phase") != "Paused" || p.Status["currentVersion"] != p.State.Applied.Bundle.Version || p.Status["appliedRevision"] != int64(3) {
		t.Fatalf("lost installed profile: %v", p.Status)
	}
}
