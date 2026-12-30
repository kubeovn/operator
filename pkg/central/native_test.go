package central

import (
	"reflect"
	"testing"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestNativeIdentityChecks(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	p := f.pass
	actual := p.State.Bindings[1]
	b := actual
	b.Mode, b.NBSID, b.SBSID = "join", "", ""
	p.State.Bindings[1] = b
	initial := p.Observations[1]
	check := func(name string, change func(*model.Observation), wantReady, wantError bool) {
		t.Helper()
		o := initial
		change(&o)
		p.Observations[1] = o
		got, ready, err := learnNativeBinding(t.Context(), p, 1, b, moveState{})
		if ready != wantReady || (err != nil) != wantError {
			t.Fatalf("%s: ready=%v err=%v", name, ready, err)
		}
		if ready && (got.NBSID != actual.NBSID || got.SBSID != actual.SBSID) {
			t.Fatalf("unexpected IDs: %+v", got)
		}
	}
	check("healthy", func(*model.Observation) {}, true, false)
	check("partial sync", func(o *model.Observation) { o.SB.CaughtUp = false }, false, false)
	check("old Pod", func(o *model.Observation) { o.PodUID = "old" }, false, false)
	check("path not observed", func(o *model.Observation) { o.StoragePath = "" }, false, false)
	check("equivalent mount path", func(o *model.Observation) { o.StoragePath += "/" }, true, false)
	check("wrong mount path", func(o *model.Observation) { o.StoragePath = "/var/lib/other" }, false, true)
	check("wrong database model", func(o *model.Observation) { o.Standalone = true }, false, true)
	check("wrong group", func(o *model.Observation) { o.NB.CID = actual.SBCID }, false, true)
	check("wrong address", func(o *model.Observation) {
		o.NB.Members = map[string]string{actual.NBSID: "192.0.2.90"}
	}, false, true)
	p.Observations[1] = initial
	move := moveState{Northbound: raftChange{OldServerID: actual.NBSID}}
	if _, _, err := learnNativeBinding(t.Context(), p, 1, b, move); err == nil {
		t.Fatal("accepted retired voter")
	}
	b.NodeUID = "previous-node-uid"
	check("Node recreated with the same name", func(*model.Observation) {}, false, true)
}

func TestNativeRestartAllowsEmptyDirectoryAtBoundPath(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nodes      []string
		standalone bool
	}{
		{"cluster", []string{"node-a", "node-b", "node-c"}, false},
		{"single voter", []string{"node-a"}, false},
		{"standalone", []string{"node-a"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, tc.nodes, true)
			f.deleteDeployment(0)
			f.setSlotObservation(0, nil, nil)
			b := f.pass.State.Bindings[0]
			if tc.standalone {
				b.Standalone = true
				b.NBCID, b.NBSID, b.SBCID, b.SBSID = "", "", "", ""
				f.pass.State.Bindings[0], f.pass.State.Applied.Bindings[0] = b, b
			}
			f.db.hosts[b.Node] = model.Host{Clean: true, Idle: true}
			result := mustReconcile(t, f.pass)
			if !result.Changed || len(f.db.removed) != 0 || !reflect.DeepEqual(b, f.pass.State.Bindings[0]) {
				t.Fatalf("expected native restart without changing membership: %+v", result)
			}
			assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, 0), b, 1)
		})
	}
}

func TestStandaloneRecoveryRequiresOriginalNodeAndAddress(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*model.Binding)
	}{
		{"same name, different Node", func(b *model.Binding) { b.NodeUID = "previous-uid" }},
		{"different address", func(b *model.Binding) { b.Address = "192.0.2.42" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, []string{"node-a"}, true)
			f.deleteDeployment(0)
			f.setSlotObservation(0, nil, nil)
			b := &f.pass.State.Bindings[0]
			b.Standalone = true
			b.NBCID, b.NBSID, b.SBCID, b.SBSID = "", "", "", ""
			tc.change(b)
			f.pass.State.Applied.Bindings[0] = *b
			f.db.hosts[b.Node] = model.Host{Idle: true}
			result := mustReconcile(t, f.pass)
			if result.Reason != "RecoveryRequired" || liveCentralDeployment(t, f.pass, 0) != nil || len(f.writer.ensureCalls) != 0 {
				t.Fatalf("unexpected standalone recovery: %+v", result)
			}
		})
	}
}

func TestNativeRetargetWhileWaitingForServerIDs(t *testing.T) {
	f, _ := startReplacement(t)
	for range 4 {
		mustReconcile(t, f.pass)
		reloadSaved(f)
	}
	f.addNode("node-e", "192.0.2.100")
	f.updateMember(t, 0, "node-e")
	f.setSlotObservation(0, nil, nil)
	removed := len(f.db.removed)
	if result := mustReconcile(t, f.pass); result.Reason != reasonReplacementPending || len(f.db.removed) != removed {
		t.Fatalf("unsafe retarget: %+v", result)
	}
	p := recordReplacementIDs(f)
	mustReconcile(t, p)
	move := savedMove(t, f.savedState())
	if asStringValue(move.Retarget["targetNode"]) != "node-e" || asStringValue(move.Retarget["nbSid"]) != p.State.Bindings[0].NBSID {
		t.Fatalf("wrong provisional voter: %+v", move)
	}
}

func TestNativeJoinRetainsCatchUpFloor(t *testing.T) {
	f, _ := startReplacement(t)
	for range 4 {
		mustReconcile(t, f.pass)
		reloadSaved(f)
	}
	move := savedMove(t, f.savedState())
	if move.JoinNBIndex != 10 || move.JoinSBIndex != 10 {
		t.Fatalf("lost the retained voters' log positions before learning SIDs: NB=%d SB=%d", move.JoinNBIndex, move.JoinSBIndex)
	}
	p := recordReplacementIDs(f)
	o := p.Observations[0]
	o.SB.Index = 9
	p.Observations[0] = o
	if ok, recovery, _ := verifyReplacementCluster(p, move); ok || recovery {
		t.Fatal("a follower below the recorded SB log position must wait")
	}
}

func interruptedNativeJoin(t *testing.T) *fixture {
	t.Helper()
	f, source := startReplacement(t)
	for range 3 {
		mustReconcile(t, f.pass)
		reloadSaved(f)
	}
	f.db.hosts["node-d"] = model.Host{Clean: true, Idle: true}
	// Lose the reply to the join-intent save before the Deployment write.
	p := f.pass
	move := savedMove(t, p.State)
	move.Northbound.Phase, move.Southbound.Phase = raftPhaseRemoved, raftPhaseRemoved
	storeMove(p, move)
	f.setSlotObservation(0, nil, nil)
	for _, o := range p.Observations {
		delete(o.NB.Members, source.NBSID)
		delete(o.SB.Members, source.SBSID)
	}
	f.writer.loseSave = true
	if _, err := Reconcile(t.Context(), p); err == nil {
		t.Fatal("expected interrupted join")
	}
	p = reloadSaved(f)
	if moveStage(t, p) != replacementStageJoiningNewMember || deploymentReplicas(liveCentralDeployment(t, p, 0)) != 0 {
		t.Fatal("expected a recorded intent and a fenced Deployment")
	}
	f.writer.ensureCalls = nil
	return f
}

func TestNativeRetargetBeforeFirstDispatch(t *testing.T) {
	f := interruptedNativeJoin(t)
	p := f.pass
	f.addNode("node-e", "192.0.2.100")
	f.updateMember(t, 0, "node-e")
	r := mustReconcile(t, p)
	if !r.Changed || p.State.Bindings[0].Node != "node-e" || len(f.db.removed) != 0 {
		t.Fatalf("waiting on a superseded voter that never started: %+v", r)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), p.State.Bindings[0], 1)
}

func TestNativeJoinReplayChecksDestinationAndBothVoters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*fixture)
		want   string
	}{
		{"directory reused", func(f *fixture) {
			f.db.hosts["node-d"] = model.Host{Idle: true}
		}, "RecoveryRequired"},
		{"target path changed", func(f *fixture) {
			f.pass.State.Move["targetStoragePath"] = "/var/lib/other"
		}, "RecoveryRequired"},
		{"pending write", func(f *fixture) {
			f.pass.State.Pending = &model.Intent{Action: "update"}
		}, reasonReplacementPending},
		{"one peer reports only itself", func(f *fixture) {
			delete(f.pass.Observations[1].NB.Members, f.pass.State.Bindings[2].NBSID)
		}, reasonReplacementPending},
		{"unidentified extra voter", func(f *fixture) {
			f.pass.Observations[2].SB.Members["abcd"] = "192.0.2.99"
		}, reasonReplacementPending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := interruptedNativeJoin(t)
			f.addNode("node-e", "192.0.2.100")
			f.updateMember(t, 0, "node-e")
			tc.change(f)
			result := mustReconcile(t, f.pass)
			if result.Reason != tc.want || len(f.writer.ensureCalls) != 0 || len(f.db.removed) != 0 || f.pass.State.Bindings[0].Node != "node-d" {
				t.Fatalf("unsafe retarget with uncertain previous join: %+v", result)
			}
		})
	}
}

func TestNativeJoinReplayOnSameDestination(t *testing.T) {
	f := interruptedNativeJoin(t)
	f.db.hosts["node-d"] = model.Host{Idle: true, Clean: false}
	if r := mustReconcile(t, f.pass); r.Reason != "RecoveryRequired" || len(f.writer.ensureCalls) != 0 {
		t.Fatalf("dispatched a join in a nonempty directory: %+v", r)
	}
	f.db.hosts["node-d"] = model.Host{Idle: true, Clean: true}
	if r := mustReconcile(t, f.pass); !r.Changed || len(f.writer.ensureCalls) != 1 || len(f.db.removed) != 0 {
		t.Fatalf("failed to resume verified intent: %+v", r)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, 0), f.pass.State.Bindings[0], 1)
}

func TestNativeActivationWaitsForProcessExit(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		f, source := startReplacement(t)
		if cancel {
			for range 2 {
				mustReconcile(t, f.pass)
				reloadSaved(f)
			}
		} else {
			f.setDeploymentReplicas(0, 0)
		}
		f.setSlotObservation(0, nil, nil)
		f.updateMember(t, 0, source.Node)
		f.writer.ensureCalls = nil
		f.db.hosts[source.Node] = model.Host{Idle: false}
		r := mustReconcile(t, f.pass)
		if r.Reason != reasonUnavailable || len(f.writer.ensureCalls) != 0 || deploymentReplicas(liveCentralDeployment(t, f.pass, 0)) != 0 {
			t.Fatalf("cancel=%v: reactivated a voter while the old process was running: %+v", cancel, r)
		}
		f.db.hosts[source.Node] = model.Host{Idle: true}
		if r := mustReconcile(t, f.pass); !r.Changed || len(f.db.removed) != 0 {
			t.Fatalf("cancel=%v: failed to resume the original voter: %+v", cancel, r)
		}
		assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, 0), source, 1)
	}
}

func TestNativeBootstrapRechecksPlacementAndStorageBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*fixture)
	}{
		{"Node recreated", func(f *fixture) { f.pass.State.Bindings[0].NodeUID = "another-uid" }},
		{"address changed", func(f *fixture) { f.pass.State.Bindings[0].Address = "192.0.2.42" }},
		{"directory reused", func(f *fixture) {
			b := f.pass.State.Bindings[0]
			f.db.hosts[b.Node] = model.Host{Idle: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFreshFixture(t, []string{"node-a"}, 1)
			f.writer.loseSave = true
			if _, err := Reconcile(t.Context(), f.pass); err == nil {
				t.Fatal("expected an interrupted initial start")
			}
			p := reloadSaved(f)
			tc.change(f)
			if r := mustReconcile(t, p); r.Reason != "RecoveryRequired" || len(f.writer.ensureCalls) != 0 {
				t.Fatalf("unsafe initial start: %+v", r)
			}
		})
	}
}
