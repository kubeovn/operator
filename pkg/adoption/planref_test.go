package adoption

import (
	"reflect"
	"testing"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestSyncAdoptionStatusWithholdsPlanRefWhilePreTransferTargetIsUnsupported(t *testing.T) {
	p := &model.Pass{
		State:  model.NewState("installation-uid"),
		Status: map[string]any{},
		Paused: true,
	}
	state := adoptionState(p)
	state["planHash"] = "plan-hash"
	state["planRef"] = map[string]any{
		"namespace": "kube-system",
		"name":      "kube-ovn-operator-plan-123456789012",
		"uid":       "plan-uid",
	}
	originalPlanRef := deepCopyMap(nestedMap(state, "planRef"))

	setPhase(p, checkpointState{phase: phasePaused, reason: "UpgradePaused"})
	assertPlanRefProjected(t, p, originalPlanRef)

	setPhase(p, checkpointState{
		phase:   phasePreparingTarget,
		reason:  "UnsupportedReleaseProfile",
		message: "target release profile does not support the adopted source",
	})
	assertNoPlanRefProjected(t, p)
	assertPlanRecordPreserved(t, p, originalPlanRef)

	setPhase(p, checkpointState{phase: phasePaused, reason: "UpgradePaused"})
	assertPlanRefProjected(t, p, originalPlanRef)
	assertPlanRecordPreserved(t, p, originalPlanRef)

	state["reason"] = "UnsupportedReleaseProfile"
	markTransferStarted(p)
	syncAdoptionStatus(p)
	assertPlanRefProjected(t, p, originalPlanRef)

	delete(state, adoptionTransferStarted)
	state[adoptionNetworkWriteStarted] = true
	syncAdoptionStatus(p)
	assertPlanRefProjected(t, p, originalPlanRef)
	assertPlanRecordPreserved(t, p, originalPlanRef)
}

func assertPlanRefProjected(t *testing.T, p *model.Pass, want map[string]any) {
	t.Helper()
	status := mapOf(p.Status["adoption"])
	if got := nestedMap(status, "planRef"); !reflect.DeepEqual(got, want) {
		t.Fatalf("status.adoption.planRef = %#v, want %#v", got, want)
	}
}

func assertNoPlanRefProjected(t *testing.T, p *model.Pass) {
	t.Helper()
	status := mapOf(p.Status["adoption"])
	if got := nestedMap(status, "planRef"); len(got) != 0 {
		t.Fatalf("status.adoption.planRef = %#v, want omitted", got)
	}
}

func assertPlanRecordPreserved(t *testing.T, p *model.Pass, wantRef map[string]any) {
	t.Helper()
	state := adoptionState(p)
	if got := nestedMap(state, "planRef"); !reflect.DeepEqual(got, wantRef) {
		t.Fatalf("state.adoption.planRef = %#v, want %#v", got, wantRef)
	}
	if got := mapString(state, "planHash"); got != "plan-hash" {
		t.Fatalf("state.adoption.planHash = %q, want plan-hash", got)
	}
}
