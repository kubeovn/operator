package central

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestReplacementOfLeaderWaitsForElectionAfterStopping(t *testing.T) {
	f, _ := startReplacement(t)
	markAllHealthy(f, f.pass, 0)
	mustReconcile(t, f.pass)
	p := reloadSaved(f)
	result := mustReconcile(t, p)
	if !result.Changed || moveStage(t, p) != replacementStageStoppingSource || deploymentReplicas(liveCentralDeployment(t, p, 0)) != 0 {
		t.Fatalf("ready source leader did not scale down: %+v", result)
	}

	// A stale observation of the outgoing leader cannot authorize removal.
	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Changed || result.Reason != reasonReplacementPending || moveStage(t, p) != replacementStageStoppingSource || len(f.db.removed) != 0 {
		t.Fatalf("advanced before the retained voters elected a leader: %+v", result)
	}
	p = reloadSaved(f)
	markAllHealthy(f, p, 1)
	f.setSlotObservation(0, nil, nil)
	result = mustReconcile(t, p)
	if !result.Changed || moveStage(t, p) != replacementStageRemovingOldMember {
		t.Fatalf("did not resume after election: %+v", result)
	}
}

func TestReplacementCommitsTargetWhileControllerOwnsAppliedPublication(t *testing.T) {
	f, old := startReplacement(t)
	oldSource := old

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonReplacementPending {
		t.Fatalf("initiate result = %#v", result)
	}
	if stage := moveStage(t, f.pass); stage != replacementStagePreparing {
		t.Fatalf("stage = %q, want Preparing", stage)
	}

	p := reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("prepare result = %#v", result)
	}
	if stage := moveStage(t, p); stage != replacementStageStoppingSource {
		t.Fatalf("stage = %q, want StoppingSource", stage)
	}
	if got := deploymentReplicas(liveCentralDeployment(t, p, 0)); got != 0 {
		t.Fatalf("source replicas = %d, want 0", got)
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageRemovingOldMember {
		t.Fatalf("fence result = %#v stage=%q", result, moveStage(t, p))
	}
	if len(f.db.removed) != 0 {
		t.Fatalf("Raft member removed before stopping source: %#v", f.db.removed)
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("removal/join start result = %#v stage=%q", result, moveStage(t, p))
	}
	state := f.savedState()
	target := state.Bindings[0]
	assertTargetBinding(t, target, oldSource, "node-d", "192.0.2.99", "storage-node-d")
	for _, removed := range []removeCall{
		{Database: "nb", CID: oldSource.NBCID, SID: oldSource.NBSID},
		{Database: "sb", CID: oldSource.SBCID, SID: oldSource.SBSID},
	} {
		if !containsRemoveCall(f.db.removed, removed) {
			t.Fatalf("missing Raft removal %#v in %#v", removed, f.db.removed)
		}
	}
	assertRemoveEventsAreGuarded(t, f.writer.events)
	move := savedMove(t, state)
	if move.Northbound.NewServerID != target.NBSID || move.Southbound.NewServerID != target.SBSID {
		t.Fatalf("move IDs = %#v, want target IDs %s/%s", move, target.NBSID, target.SBSID)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), target, 1)

	p = reloadSaved(f)
	f.setSlotObservation(0, nil, nil)
	result = mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementPending {
		t.Fatalf("waiting for target observation result = %#v", result)
	}

	db := observedReplacementBindings(p)
	pod := testPod(0, db[0])
	partial := healthyObservation(0, db, pod, "Follower", 10)
	partial.Ready = false
	partial.NB.CaughtUp = false
	partial.SB.Connected = false
	f.setSlotObservation(0, pod, &partial)
	result = mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementPending {
		t.Fatalf("joining result = %#v", result)
	}
	if saved := f.savedState().Bindings[0]; saved.NBSID != "" || saved.SBSID != "" {
		t.Fatalf("accepted incomplete observation: %+v", saved)
	}
	p = recordReplacementIDs(f)
	f.setSlotObservation(0, pod, &partial)
	mustReconcile(t, p)
	progress := savedMove(t, f.savedState())
	if progress.Northbound.Phase != raftPhaseCatchingUp || progress.Southbound.Phase != raftPhaseJoining {
		t.Fatalf("join progress = %#v", progress)
	}

	p = reloadSaved(f)
	markAllHealthy(f, p, 1)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageVerifying {
		t.Fatalf("joined result = %#v stage=%q", result, moveStage(t, p))
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageUpdatingEndpoints {
		t.Fatalf("verify result = %#v stage=%q", result, moveStage(t, p))
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageCommitting {
		t.Fatalf("endpoint result = %#v stage=%q", result, moveStage(t, p))
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if !result.Done || !result.Changed || result.Reason != "CentralReplacementCommitted" {
		t.Fatalf("commit result = %#v", result)
	}
	final := f.savedState()
	if len(final.Move) != 0 || final.ActiveSlot != "" {
		t.Fatalf("move/active slot was not cleared: move=%#v active=%q", final.Move, final.ActiveSlot)
	}
	if final.Bindings[0].Node != "node-d" || final.Applied.Bindings[0].Node != "node-a" {
		t.Fatalf("working/applied bindings = %q/%q, want node-d/node-a", final.Bindings[0].Node, final.Applied.Bindings[0].Node)
	}
	removals := len(f.db.removed)

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if !result.Done || len(f.db.removed) != removals || len(p.State.Move) != 0 {
		t.Fatalf("post-commit publication wait = %#v removes=%d move=%#v", result, len(f.db.removed), p.State.Move)
	}
}

func TestReplacementResumesIndependentNorthboundAndSouthboundRemoval(t *testing.T) {
	f, oldSource := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	if moveStage(t, f.pass) != replacementStageRemovingOldMember {
		t.Fatalf("stage = %q, want RemovingOldMember", moveStage(t, f.pass))
	}

	p := reloadSaved(f)
	f.db.uponRemove = func(call removeCall) {
		if call.Database == "nb" {
			observation := p.Observations[2]
			observation.SB.Connected = false
			p.Observations[2] = observation
		}
	}
	result := mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementPending {
		t.Fatalf("partial removal result = %#v", result)
	}
	if len(f.db.removed) != 1 || f.db.removed[0].Database != "nb" {
		t.Fatalf("partial removals = %#v, want only NB", f.db.removed)
	}
	progress := savedMove(t, f.savedState())
	if progress.Northbound.Phase != raftPhaseRemoved || progress.Southbound.Phase != raftPhasePending {
		t.Fatalf("Raft progress = %#v", progress)
	}

	f.db.uponRemove = nil
	p = reloadSaved(f)
	observation := p.Observations[2]
	observation.SB.Connected = true
	p.Observations[2] = observation
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("resume result = %#v stage=%q", result, moveStage(t, p))
	}
	if len(f.db.removed) != 2 {
		t.Fatalf("removals = %#v, want NB once and SB once", f.db.removed)
	}
	want := []removeCall{
		{Database: "nb", CID: oldSource.NBCID, SID: oldSource.NBSID},
		{Database: "sb", CID: oldSource.SBCID, SID: oldSource.SBSID},
	}
	for i := range want {
		if f.db.removed[i] != want[i] {
			t.Fatalf("removal %d = %#v, want %#v", i, f.db.removed[i], want[i])
		}
	}
}

func TestReplacementReobservesSuccessfulWriteAfterLostSave(t *testing.T) {
	f, oldSource := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)

	p := reloadSaved(f)
	f.db.uponRemove = func(call removeCall) {
		if call.Database != "nb" {
			return
		}
		// The live group already reflects the kick while the journal write after
		// it fails before persistence.
		f.writer.failSave = true
		for slot := range p.Observations {
			observation := p.Observations[slot]
			delete(observation.NB.Members, strings.ToLower(oldSource.NBSID))
			p.Observations[slot] = observation
		}
	}
	if _, err := Reconcile(context.Background(), p); err == nil || !strings.Contains(err.Error(), "Save failed before persistence") {
		t.Fatalf("Reconcile() error = %v, want post-remove save failure", err)
	}
	if len(f.db.removed) != 1 || f.db.removed[0].Database != "nb" {
		t.Fatalf("removals = %#v, want one NB kick", f.db.removed)
	}
	journal := f.savedState()
	if stage := savedMove(t, journal).Northbound.Phase; stage != raftPhaseRemoving {
		t.Fatalf("persisted NB phase = %q, want Removing", stage)
	}

	f.db.uponRemove = nil
	p = reloadSaved(f)
	result := mustReconcile(t, p)
	if result.Done || moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("resume result = %#v stage=%q", result, moveStage(t, p))
	}
	if countRemoveCalls(f.db.removed, "nb") != 1 || countRemoveCalls(f.db.removed, "sb") != 1 {
		t.Fatalf("Raft kicks were replayed: %#v", f.db.removed)
	}
}

func TestReplacementRetargetsProvisionalVoterAndRetiresItsIDs(t *testing.T) {
	f, _ := driveToJoiningAndJoin(t)
	p := reloadSaved(f)
	if moveStage(t, p) != replacementStageVerifying {
		t.Fatalf("stage = %q, want Verifying", moveStage(t, p))
	}
	oldProvisional := p.State.Bindings[0]

	f.addNode("node-e", "192.0.2.100")
	f.updateMember(t, 0, "node-e")
	p = reloadSaved(f)
	result := mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("begin retarget result = %#v", result)
	}
	move := savedMove(t, f.savedState())
	if asStringValue(move.Retarget["targetNode"]) != "node-e" {
		t.Fatalf("retarget = %#v", move.Retarget)
	}
	if got := deploymentReplicas(liveCentralDeployment(t, p, 0)); got != 0 {
		t.Fatalf("superseded target replicas = %d, want 0", got)
	}

	removedBefore := len(f.db.removed)
	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("switch target result = %#v stage=%q", result, moveStage(t, p))
	}
	if len(f.db.removed) != removedBefore+2 {
		t.Fatalf("provisional removals = %#v", f.db.removed[removedBefore:])
	}
	for i, database := range []string{"nb", "sb"} {
		call := f.db.removed[removedBefore+i]
		wantSID := oldProvisional.NBSID
		if database == "sb" {
			wantSID = oldProvisional.SBSID
		}
		if call.Database != database || call.SID != wantSID {
			t.Fatalf("provisional removal %d = %#v, want %s %s", i, call, database, wantSID)
		}
	}
	final := f.savedState()
	target := final.Bindings[0]
	if target.Node != "node-e" || target.NodeUID != "uid-node-e" || target.Address != "192.0.2.100" || target.StorageID != "storage-node-e" {
		t.Fatalf("new target binding = %#v", target)
	}
	if target.NBSID == oldProvisional.NBSID || target.SBSID == oldProvisional.SBSID {
		t.Fatalf("new target reused retired provisional IDs: %#v", target)
	}
	move = savedMove(t, final)
	if !containsString(move.RetiredNBSIDs, oldProvisional.NBSID) || !containsString(move.RetiredSBSIDs, oldProvisional.SBSID) {
		t.Fatalf("retired IDs = %#v", move)
	}
	if len(move.Retarget) != 0 || move.TargetNode != "node-e" || move.TargetNodeUID != "uid-node-e" {
		t.Fatalf("move after switch = %#v", move)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), target, 1)
	assertRemoveEventsAreGuarded(t, f.writer.events)
}

func TestReplacementRetargetSkipsAlreadyRemovedProvisionalGroup(t *testing.T) {
	f, _ := driveToJoiningAndJoin(t)
	p := reloadSaved(f)
	oldProvisional := p.State.Bindings[0]
	f.addNode("node-e", "192.0.2.100")
	f.updateMember(t, 0, "node-e")
	p = reloadSaved(f)
	mustReconcile(t, p) // begin retarget and fence provisional D

	p = reloadSaved(f)
	f.db.uponRemove = func(call removeCall) {
		if call.Database == "nb" {
			observation := p.Observations[2]
			observation.SB.Connected = false
			p.Observations[2] = observation
		}
	}
	result := mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementPending {
		t.Fatalf("partial retarget result = %#v", result)
	}
	removalsAfterNB := len(f.db.removed)
	if countRemoveCalls(f.db.removed, "nb") != 2 || countRemoveCalls(f.db.removed, "sb") != 1 {
		// Initial source removal was one NB/SB pair; only provisional NB ran.
		t.Fatalf("partial retarget removals = %#v", f.db.removed)
	}

	f.db.uponRemove = nil
	p = reloadSaved(f)
	observation := p.Observations[2]
	observation.SB.Connected = true
	p.Observations[2] = observation
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("retarget resume result = %#v stage=%q", result, moveStage(t, p))
	}
	if len(f.db.removed) != removalsAfterNB+1 {
		t.Fatalf("provisional SB removal was replayed: %#v", f.db.removed)
	}
	last := f.db.removed[len(f.db.removed)-1]
	if last.Database != "sb" || last.SID != oldProvisional.SBSID {
		t.Fatalf("last removal = %#v, want provisional SB %s", last, oldProvisional.SBSID)
	}
}

func TestReplacementStopsOnRetainedVoterFailureOrIdentityDrift(t *testing.T) {
	f, _ := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	if moveStage(t, f.pass) != replacementStageRemovingOldMember {
		t.Fatalf("stage = %q", moveStage(t, f.pass))
	}

	p := reloadSaved(f)
	f.setSlotObservation(2, nil, nil)
	result := mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementPending || len(f.db.removed) != 0 {
		t.Fatalf("unavailable retained voter = %#v removes=%#v", result, f.db.removed)
	}

	p = reloadSaved(f)
	markAllHealthy(f, p, 1)
	observation := p.Observations[2]
	observation.NB.SID = "99999999-9999-4999-8999-999999999999"
	p.Observations[2] = observation
	result = mustReconcile(t, p)
	if result.Done || result.Reason != "RecoveryRequired" || len(f.db.removed) != 0 {
		t.Fatalf("identity drift = %#v removes=%#v", result, f.db.removed)
	}
}

func TestReplacementRejectsAmbiguousObservedShortIDAsRecoveryRequired(t *testing.T) {
	f, _ := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	p := reloadSaved(f)
	if moveStage(t, p) != replacementStageRemovingOldMember {
		t.Fatalf("stage = %q, want RemovingOldMember", moveStage(t, p))
	}

	// All fixture Northbound SIDs share the four-hex prefix "1000". A real
	// OVS status line can expose that ambiguous short ID for a peer, so the
	// removal path must stop for recovery instead of treating it as absent.
	binding := p.State.Bindings[1]
	observation := p.Observations[1]
	observation.NB.Members = map[string]string{"1000": binding.Address}
	p.Observations[1] = observation

	result := mustReconcile(t, p)
	if result.Reason != "RecoveryRequired" || len(f.db.removed) != 0 {
		t.Fatalf("ambiguous membership = %#v removes=%#v, want RecoveryRequired without removals", result, f.db.removed)
	}
	if moveStage(t, p) != replacementStageRemovingOldMember {
		t.Fatalf("stage after recovery = %q, want RemovingOldMember", moveStage(t, p))
	}
}

func TestReplacementMemberAuthorizationAndRecreatedUID(t *testing.T) {
	f, _ := startReplacement(t)
	result := mustReconcile(t, f.pass)
	if result.Reason != reasonReplacementPending {
		t.Fatalf("initiate result = %#v", result)
	}
	originalMove := savedMove(t, f.savedState())

	// Recreate the Member with the same installation reference. The move keeps
	// going after recording the new authorization identity.
	replaceMemberObject(t, f, 0, "node-d", testInstallationUID, types.UID("member-recreated"), 2)
	p := reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("recreated Member result = %#v", result)
	}
	move := savedMove(t, f.savedState())
	if move.MemberUID != "member-recreated" || move.Stage != replacementStageStoppingSource {
		t.Fatalf("move after Member recreation = %#v (original %s)", move, originalMove.MemberUID)
	}

	f = newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.addNode("node-d", "192.0.2.99")
	replaceMemberObject(t, f, 0, "node-d", "foreign-installation", types.UID("foreign-member"), 2)
	f.pass.Members = loadMembersFromClient(t, f.pass)
	result = mustReconcile(t, f.pass)
	if result.Done || result.Reason != "RecoveryRequired" {
		t.Fatalf("foreign Member result = %#v", result)
	}
	if len(f.pass.State.Move) != 0 || len(f.db.removed) != 0 {
		t.Fatalf("foreign Member accepted: move=%#v removals=%#v", f.pass.State.Move, f.db.removed)
	}
}

func TestReplacementAllowsDepartedSourceNodeAndRejectsChangedNodeUID(t *testing.T) {
	f, _ := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass) // StoppingSource: source Deployment scaled to zero
	p := reloadSaved(f)
	if err := f.client.Delete(context.Background(), f.nodes["node-a"]); err != nil {
		t.Fatalf("delete source Node: %v", err)
	}
	result := mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageRemovingOldMember {
		t.Fatalf("departed source result = %#v stage=%q", result, moveStage(t, p))
	}

	f, _ = startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	p = reloadSaved(f)
	if err := f.client.Delete(context.Background(), f.nodes["node-a"]); err != nil {
		t.Fatalf("delete source Node: %v", err)
	}
	recreated := testNode("node-a", "192.0.2.11")
	recreated.UID = types.UID("recreated-node-a")
	if err := f.client.Create(context.Background(), recreated); err != nil {
		t.Fatalf("create replacement source Node: %v", err)
	}
	f.nodes["node-a"] = recreated
	result = mustReconcile(t, p)
	if result.Done || result.Reason != "RecoveryRequired" || len(f.db.removed) != 0 {
		t.Fatalf("changed Node UID result = %#v removes=%#v", result, f.db.removed)
	}
}

func startReplacement(t *testing.T) (*fixture, model.Binding) {
	t.Helper()
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	old := f.pass.State.Applied.Bindings[0]
	f.addNode("node-d", "192.0.2.99")
	f.updateMember(t, 0, "node-d")
	return f, old
}

func observedReplacementBindings(p *model.Pass) []model.Binding {
	db := cloneBindings(p.State.Bindings)
	db[0].NBSID = "a0000000-0000-4000-8000-000000000004"
	db[0].SBSID = "b0000000-0000-4000-8000-000000000004"
	return db
}

func recordReplacementIDs(f *fixture) *model.Pass {
	f.t.Helper()
	db := observedReplacementBindings(f.pass)
	observeBindings(f, db, 1)
	mustReconcile(f.t, f.pass)
	p := reloadSaved(f)
	move := savedMove(f.t, p.State)
	if move.Northbound.NewServerID != db[0].NBSID || move.Southbound.NewServerID != db[0].SBSID ||
		p.State.Bindings[0].NBSID != db[0].NBSID || p.State.Bindings[0].SBSID != db[0].SBSID {
		f.t.Fatalf("missing replacement IDs in checkpoint: %+v", move)
	}
	return p
}

func driveToJoiningAndJoin(t *testing.T) (*fixture, model.Binding) {
	t.Helper()
	f, old := startReplacement(t)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass)
	reloadSaved(f)
	mustReconcile(t, f.pass) // RemovingOldMember -> JoiningNewMember
	p := reloadSaved(f)
	if moveStage(t, p) != replacementStageJoiningNewMember {
		t.Fatalf("stage = %q, want JoiningNewMember", moveStage(t, p))
	}
	p = recordReplacementIDs(f)
	markAllHealthy(f, p, 1)
	result := mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageVerifying {
		t.Fatalf("join result = %#v stage=%q", result, moveStage(t, p))
	}
	return f, old
}

func reloadSaved(f *fixture) *model.Pass {
	f.t.Helper()
	return f.reloadPass(f.savedState())
}

func moveStage(t *testing.T, p *model.Pass) string {
	t.Helper()
	move, err := loadMove(p)
	if err != nil {
		t.Fatalf("load move: %v", err)
	}
	return move.Stage
}

func savedMove(t *testing.T, state *model.State) moveState {
	t.Helper()
	p := &model.Pass{State: state}
	move, err := loadMove(p)
	if err != nil {
		t.Fatalf("load saved move: %v", err)
	}
	return move
}

func assertTargetBinding(t *testing.T, target, source model.Binding, node, address, storageID string) {
	t.Helper()
	if target.Node != node || target.NodeUID != types.UID("uid-"+node) || target.Address != address || target.StorageID != storageID {
		t.Fatalf("target placement = %#v", target)
	}
	if target.NBCID != source.NBCID || target.SBCID != source.SBCID {
		t.Fatalf("replacement changed group CIDs: %#v", target)
	}
	if target.NBSID != "" || target.SBSID != "" {
		t.Fatalf("replacement preallocated server IDs: %#v", target)
	}
}

func assertDeploymentBinding(t *testing.T, live *appsv1.Deployment, binding model.Binding, replicas int32) {
	t.Helper()
	if live == nil {
		t.Fatal("Central Deployment is missing")
	}
	if got := deploymentReplicas(live); got != replicas {
		t.Fatalf("replicas = %d, want %d", got, replicas)
	}
	if live.Spec.Template.Spec.NodeName != binding.Node {
		t.Fatalf("Deployment node = %q, want %q", live.Spec.Template.Spec.NodeName, binding.Node)
	}
	env := deploymentEnvironment(t, live)
	if env["OVN_STORAGE_ID"] != "" || env["OVN_NB_SID"] != "" || env["OVN_SB_SID"] != "" {
		t.Fatalf("unexpected managed environment: %#v", env)
	}
	for _, v := range live.Spec.Template.Spec.Volumes {
		if v.Name == "host-config-ovn" && v.HostPath != nil && v.HostPath.Path == binding.StoragePath {
			return
		}
	}
	t.Fatalf("missing OVN volume for %s", binding.StoragePath)
}

func assertRemoveEventsAreGuarded(t *testing.T, events []string) {
	t.Helper()
	for i, event := range events {
		if !strings.HasPrefix(event, "remove:") {
			continue
		}
		sawSave, sawCheck := false, false
		for j := i - 1; j >= 0; j-- {
			if strings.HasPrefix(events[j], "remove:") {
				break
			}
			if events[j] == "save" {
				sawSave = true
			}
			if events[j] == "check" {
				sawCheck = true
			}
		}
		if !sawSave || !sawCheck {
			t.Fatalf("remove %q was not preceded by Save and Check: %#v", event, events)
		}
	}
}

func containsRemoveCall(calls []removeCall, want removeCall) bool {
	for _, call := range calls {
		if call == want {
			return true
		}
	}
	return false
}

func countRemoveCalls(calls []removeCall, database string) int {
	count := 0
	for _, call := range calls {
		if call.Database == database {
			count++
		}
	}
	return count
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func replaceMemberObject(t *testing.T, f *fixture, slot int, node string, installationUID, uid types.UID, generation int64) {
	t.Helper()
	ctx := context.Background()
	name := model.SlotName(slot)
	live := model.Member()
	if err := f.client.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
		t.Fatalf("get Member %s: %v", name, err)
	}
	if err := f.client.Delete(ctx, live); err != nil {
		t.Fatalf("delete Member %s: %v", name, err)
	}
	member := testMember(slot, node, installationUID, uid, generation)
	if installationUID != testInstallationUID {
		member.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: model.APIVersion, Kind: "KubeOVNInstallation", Name: "other", UID: installationUID,
		}})
	}
	if err := f.client.Create(ctx, member); err != nil {
		t.Fatalf("create replacement Member %s: %v", name, err)
	}
	f.members[name] = member.DeepCopy()
	f.pass.Members[name] = member.DeepCopy()
}

func loadMembersFromClient(t *testing.T, p *model.Pass) map[string]*unstructured.Unstructured {
	t.Helper()
	members := map[string]*unstructured.Unstructured{}
	for slot := range p.State.Bindings {
		name := model.SlotName(slot)
		member := model.Member()
		if err := p.Client.Get(context.Background(), client.ObjectKey{Name: name}, member); err != nil {
			t.Fatalf("read Member %s: %v", name, err)
		}
		members[name] = member
	}
	return members
}
