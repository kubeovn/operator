package health

import (
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func checkpointTestStatus() map[string]any {
	return map[string]any{
		"current": map[string]any{
			"digest": "current-digest",
			"move":   map[string]any{"slot": model.SlotName(0), "stage": "Preparing"},
		},
		"previous": map[string]any{
			"digest": "previous-digest",
			"move":   map[string]any{"slot": model.SlotName(0), "stage": "Preparing"},
		},
	}
}

func checkpointTestPutMemberStatus(t *testing.T, p *model.Pass, slot int, status map[string]any) *unstructured.Unstructured {
	t.Helper()
	name := model.SlotName(slot)
	live := model.Member()
	if err := p.Client.Get(t.Context(), client.ObjectKey{Name: name}, live); err != nil {
		t.Fatalf("read member %s: %v", name, err)
	}
	live.Object["status"] = status
	if err := p.Client.Status().Update(t.Context(), live); err != nil {
		t.Fatalf("update member %s status: %v", name, err)
	}
	live = checkTestReadMember(t, p, slot)
	p.Members[name] = live
	return live
}

func checkTestReadMember(t *testing.T, p *model.Pass, slot int) *unstructured.Unstructured {
	t.Helper()
	name := model.SlotName(slot)
	live := model.Member()
	if err := p.Client.Get(t.Context(), client.ObjectKey{Name: name}, live); err != nil {
		t.Fatalf("read member %s: %v", name, err)
	}
	return live
}

func checkpointTestMemberStatus(t *testing.T, p *model.Pass, slot int) map[string]any {
	t.Helper()
	return asMap(p.Members[model.SlotName(slot)].Object["status"])
}

func checkpointTestForceMemberWrite(t *testing.T, p *model.Pass, probe *dbProbe, slot int) {
	t.Helper()
	pod := p.Pods[slot]
	if pod == nil {
		t.Fatalf("slot %d pod is missing", slot)
	}
	sample := probe.samples[pod.UID]
	sample.NB.Role = "Candidate"
	probe.samples[pod.UID] = sample
	observe(t, p)
}

func TestObservePreservesActiveReplacementCheckpoint(t *testing.T) {
	p, probe, _ := centralFixture(3)
	observe(t, p)
	p.State.Move = map[string]any{"slot": model.SlotName(0)}
	p.Status["reconciliation"] = map[string]any{
		"moveRef": map[string]any{
			"name": model.SlotName(0), "uid": string(p.Members[model.SlotName(0)].GetUID()), "digest": "current-digest",
		},
	}
	status := map[string]any{
		"phase":                 "Replacing",
		"replacementCheckpoint": checkpointTestStatus(),
	}
	checkpointTestPutMemberStatus(t, p, 0, status)

	checkpointTestForceMemberWrite(t, p, probe, 0)
	got := checkpointTestMemberStatus(t, p, 0)
	if !reflect.DeepEqual(got["replacementCheckpoint"], checkpointTestStatus()) {
		t.Fatalf("active checkpoint was not preserved: %#v", got)
	}
	if got["phase"] == "Replacing" {
		t.Fatalf("health status was not refreshed: %#v", got)
	}
}

func TestHealthWriteUsesLatestMemberResourceVersionAndLiveCheckpoint(t *testing.T) {
	p, probe, _ := centralFixture(3)
	observe(t, p)
	p.State.Move = map[string]any{"slot": model.SlotName(0)}
	p.Status["reconciliation"] = map[string]any{
		"moveRef": map[string]any{"name": model.SlotName(0), "uid": string(p.Members[model.SlotName(0)].GetUID()), "digest": "current-digest"},
	}
	stale := p.Members[model.SlotName(0)].DeepCopy()
	staleRV := stale.GetResourceVersion()
	live := checkpointTestPutMemberStatus(t, p, 0, map[string]any{
		"phase":                 "Replacing",
		"replacementCheckpoint": checkpointTestStatus(),
	})
	liveRV := live.GetResourceVersion()
	if liveRV == staleRV {
		t.Fatal("test fixture did not advance member resourceVersion")
	}
	// Simulate a pass that loaded the Member before the checkpoint write.
	p.Members[model.SlotName(0)] = stale

	checkpointTestForceMemberWrite(t, p, probe, 0)
	got := checkpointTestMemberStatus(t, p, 0)
	if !reflect.DeepEqual(got["replacementCheckpoint"], checkpointTestStatus()) {
		t.Fatalf("health write lost live checkpoint: %#v", got)
	}
	if p.Members[model.SlotName(0)].GetResourceVersion() != checkTestReadMember(t, p, 0).GetResourceVersion() {
		t.Fatal("health write did not use the latest member resourceVersion")
	}
}

func TestHealthPrunesCheckpointOnlyAfterInstallationReleasesMoveRef(t *testing.T) {
	p, probe, _ := centralFixture(3)
	observe(t, p)
	p.State.Move = map[string]any{"slot": model.SlotName(0)}
	checkpointTestPutMemberStatus(t, p, 0, map[string]any{
		"phase":                 "Replacing",
		"replacementCheckpoint": checkpointTestStatus(),
	})
	checkpointTestForceMemberWrite(t, p, probe, 0)
	if _, ok := checkpointTestMemberStatus(t, p, 0)["replacementCheckpoint"]; !ok {
		t.Fatal("checkpoint was pruned while the move was active")
	}

	p.State.Move = map[string]any{}
	p.Installation.Object["status"] = map[string]any{
		"reconciliation": map[string]any{
			"moveRef": map[string]any{
				"name": model.SlotName(0), "uid": string(p.Members[model.SlotName(0)].GetUID()), "digest": "current-digest",
			},
		},
	}
	p.Status["reconciliation"] = map[string]any{"moveRef": nil}
	sample := probe.samples[p.Pods[0].UID]
	sample.NB.Role = "Follower"
	probe.samples[p.Pods[0].UID] = sample
	observe(t, p)
	if _, ok := checkpointTestMemberStatus(t, p, 0)["replacementCheckpoint"]; !ok {
		t.Fatal("checkpoint was pruned before Installation commit cleared moveRef")
	}

	p.Installation.Object["status"] = map[string]any{"reconciliation": map[string]any{"moveRef": nil}}
	sample = probe.samples[p.Pods[0].UID]
	sample.NB.Role = "Candidate"
	probe.samples[p.Pods[0].UID] = sample
	observe(t, p)
	if _, ok := checkpointTestMemberStatus(t, p, 0)["replacementCheckpoint"]; ok {
		t.Fatalf("obsolete checkpoint was not pruned: %#v", checkpointTestMemberStatus(t, p, 0))
	}
}

func TestReplacementCheckpointSurvivesPublishCommittedPlacement(t *testing.T) {
	p, probe, _ := centralFixture(3)
	target := prepareHealthyReplacement(t, p, probe)
	p.State.Move = map[string]any{"slot": model.SlotName(0)}
	p.Status["reconciliation"] = map[string]any{
		"moveRef": map[string]any{"name": model.SlotName(0), "uid": string(p.Members[model.SlotName(0)].GetUID()), "digest": "current-digest"},
	}
	checkpointTestPutMemberStatus(t, p, 0, map[string]any{"replacementCheckpoint": checkpointTestStatus()})
	p.State.Applied.Bindings[0] = target
	p.State.Applied.TopologyRevision++
	if err := PublishCommittedPlacement(t.Context(), p); err != nil {
		t.Fatalf("PublishCommittedPlacement() error = %v", err)
	}
	if !reflect.DeepEqual(checkpointTestMemberStatus(t, p, 0)["replacementCheckpoint"], checkpointTestStatus()) {
		t.Fatalf("placement publication lost checkpoint: %#v", checkpointTestMemberStatus(t, p, 0))
	}
	if p.Members[model.SlotName(0)].GetUID() != types.UID("member-ovn-central1") {
		t.Fatalf("unexpected member UID %q", p.Members[model.SlotName(0)].GetUID())
	}
}
