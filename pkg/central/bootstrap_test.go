package central

import (
	"context"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestBootstrapStandalonePersistsBindingBeforeStart(t *testing.T) {
	f := newFreshFixture(t, []string{"node-a"}, 1)

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonBootstrapPending {
		t.Fatalf("first bootstrap result = %#v", result)
	}
	state := f.savedState()
	if len(state.Bindings) != 1 {
		t.Fatalf("bindings = %#v", state.Bindings)
	}
	binding := state.Bindings[0]
	if !binding.Standalone || binding.HasRaftIDs() {
		t.Fatalf("expected a standalone binding without Raft IDs: %+v", binding)
	}
	if binding.Node != "node-a" || binding.StoragePath != defaultStoragePath || binding.Mode != "seed" {
		t.Fatalf("binding = %#v", binding)
	}
	if state.Bootstrap["startedCentral0"] != true {
		t.Fatalf("bootstrap state = %#v", state.Bootstrap)
	}

	deployment := liveCentralDeployment(t, f.pass, 0)
	if deploymentReplicas(deployment) != 1 {
		t.Fatalf("replicas = %d", deploymentReplicas(deployment))
	}
	env := deploymentEnvironment(t, deployment)
	if env["NODE_IPS"] != binding.Address || env["KUBE_OVN_OPERATOR"] != "" {
		t.Fatalf("unexpected standalone environment: %v", env)
	}
	assertFirstEffectAfterSave(t, f.writer.events)

	p := f.reloadPass(state)
	markAllHealthy(f, p, 0)
	result = mustReconcile(t, p)
	if !result.Done || !result.Changed || result.Reason != "CentralReady" {
		t.Fatalf("bootstrap completion result = %#v", result)
	}
	state = f.savedState()
	if state.Bootstrap["phase"] != "Completed" {
		t.Fatalf("bootstrap state = %#v", state.Bootstrap)
	}
	if p.Status["bootstrap"].(map[string]any)["phase"] != "Completed" {
		t.Fatalf("status = %#v", p.Status)
	}
}

func TestBootstrapThreeVotersStartsSeedBeforeJoiningMembers(t *testing.T) {
	f := newFreshFixture(t, []string{"node-c", "node-a", "node-b"}, 3)

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonBootstrapPending {
		t.Fatalf("seed result = %#v", result)
	}
	state := f.savedState()
	for _, b := range state.Bindings {
		if b.NBCID != "" || b.SBCID != "" || b.NBSID != "" || b.SBSID != "" {
			t.Fatalf("bootstrap preallocated Raft IDs: %+v", b)
		}
	}
	if len(f.writer.ensureCalls) != 1 || f.writer.ensureCalls[0].GetName() != model.CentralName(0) {
		t.Fatalf("initial ensure calls = %#v", f.writer.ensureCalls)
	}
	for slot, binding := range state.Bindings {
		wantMode := "join"
		if slot == 0 {
			wantMode = "seed"
		}
		if binding.Mode != wantMode {
			t.Fatalf("slot %d mode = %q, want %q", slot, binding.Mode, wantMode)
		}
		if slot > 0 && state.Bootstrap[fmt.Sprintf("startedCentral%d", slot)] == true {
			t.Fatalf("join slot %d started before seed: %#v", slot, binding)
		}
	}
	assertFirstEffectAfterSave(t, f.writer.events)

	p := f.reloadPass(state)
	db := observedBootstrapBindings(p)
	observeBindings(f, db[:1], 0)
	mustReconcile(t, p)
	p = reloadSaved(f)
	if p.State.Bindings[0].NBSID != db[0].NBSID || p.State.Bindings[0].SBSID != db[0].SBSID {
		t.Fatal("seed identities were not persisted before starting joiners")
	}
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || result.Reason != reasonBootstrapPending {
		t.Fatalf("join startup result = %#v", result)
	}
	started := f.savedState()
	for slot := 1; slot < 3; slot++ {
		if started.Bootstrap[fmt.Sprintf("startedCentral%d", slot)] != true {
			t.Fatalf("slot %d start intent was not recorded: %#v", slot, started.Bindings[slot])
		}
		b := started.Bindings[slot]
		if b.NBCID != testNBCID || b.SBCID != testSBCID || b.NBSID != "" || b.SBSID != "" {
			t.Fatalf("slot %d must start with only the seed CIDs: %+v", slot, b)
		}
		if liveCentralDeployment(t, p, slot) == nil {
			t.Fatalf("slot %d Deployment was not created", slot)
		}
	}

	f.reloadPass(started)
	observeBindings(f, observedBootstrapBindings(f.pass), 0)
	mustReconcile(t, f.pass)
	result = mustReconcile(t, reloadSaved(f))
	if err := validateBindingIdentities(f.savedState().Bindings); err != nil {
		t.Fatalf("observed identities: %v", err)
	}
	if !result.Done || !result.Changed || result.Reason != "CentralReady" {
		t.Fatalf("bootstrap completion result = %#v", result)
	}
	if completed := f.savedState(); completed.Bootstrap["phase"] != "Completed" {
		t.Fatalf("bootstrap state = %#v", completed.Bootstrap)
	}
}

func TestStandaloneLostStartIntentSaveDoesNotStartBeforeRetry(t *testing.T) {
	f := newFreshFixture(t, []string{"node-a"}, 1)
	f.writer.loseSave = true
	if _, err := Reconcile(context.Background(), f.pass); err == nil || !strings.Contains(err.Error(), "lost Save response") {
		t.Fatalf("Reconcile() error = %v, want lost Save response", err)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("Deployments started before start intent persisted: %#v", f.writer.ensureCalls)
	}
	first := f.savedState()
	if !model.Standalone(first.Bindings) || first.Bootstrap["startedCentral0"] != true || first.Bindings[0].StoragePath != defaultStoragePath {
		t.Fatalf("missing persisted standalone binding: %+v", first.Bindings)
	}

	p := f.reloadPass(first)
	result := mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("retry result = %#v", result)
	}
	second := f.savedState()
	if !model.Standalone(second.Bindings) || second.Bindings[0].HasRaftIDs() ||
		second.Bindings[0].StoragePath != first.Bindings[0].StoragePath {
		t.Fatalf("standalone binding changed after lost save: %+v", second.Bindings)
	}
	if len(f.writer.ensureCalls) != 1 || f.writer.ensureCalls[0].GetName() != model.CentralName(0) {
		t.Fatalf("retry ensure calls = %#v, want only the seed", f.writer.ensureCalls)
	}
	assertFirstEffectAfterSave(t, f.writer.events)
}

func TestBootstrapLostJoinSaveDoesNotStartThatDeployment(t *testing.T) {
	f := newFreshFixture(t, []string{"node-a", "node-b", "node-c"}, 3)
	mustReconcile(t, f.pass)
	state := f.savedState()

	p := f.reloadPass(state)
	observeBindings(f, observedBootstrapBindings(p)[:1], 0)
	mustReconcile(t, p)
	p = reloadSaved(f)
	if err := prepareJoinBindings(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	f.writer.ensureCalls = nil
	f.writer.loseSave = true

	if _, err := Reconcile(context.Background(), p); err == nil || !strings.Contains(err.Error(), "lost Save response") {
		t.Fatalf("Reconcile() error = %v, want lost Save response", err)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("joining Deployment started before its start intent persisted: %#v", f.writer.ensureCalls)
	}
	persisted := f.savedState()
	if persisted.Bootstrap["startedCentral1"] != true {
		t.Fatalf("join start intent was not saved: %#v", persisted.Bootstrap)
	}
	if liveCentralDeployment(t, p, 1) != nil || liveCentralDeployment(t, p, 2) != nil {
		t.Fatal("unexpected joining Deployment exists after lost save")
	}

	p = f.reloadPass(persisted)
	result := mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("retry result = %#v", result)
	}
	for slot := 1; slot < 3; slot++ {
		if liveCentralDeployment(t, p, slot) == nil {
			t.Fatalf("joining Deployment %d was not restored", slot)
		}
	}
}

func observedBootstrapBindings(p *model.Pass) []model.Binding {
	db := cloneBindings(p.State.Bindings)
	ids := testBindings([]string{"node-a", "node-b", "node-c"})
	for slot := range db {
		db[slot].NBCID, db[slot].SBCID = testNBCID, testSBCID
		db[slot].NBSID, db[slot].SBSID = ids[slot].NBSID, ids[slot].SBSID
	}
	return db
}

func markAllHealthy(f *fixture, p *model.Pass, leader int) {
	f.t.Helper()
	observeBindings(f, p.State.Bindings, leader)
}

func observeBindings(f *fixture, db []model.Binding, leader int) {
	f.t.Helper()
	for slot := range db {
		pod := testPod(slot, db[slot])
		role := "Follower"
		if slot == leader {
			role = "Leader"
		}
		observation := healthyObservation(slot, db, pod, role, 10)
		if db[slot].Standalone {
			observation.Standalone = true
			observation.NB = model.Database{Connected: true}
			observation.SB = model.Database{Connected: true}
		}
		f.setSlotObservation(slot, pod, &observation)
	}
}

func liveCentralDeployment(t *testing.T, p *model.Pass, slot int) *appsv1.Deployment {
	t.Helper()
	deployment, err := liveDeployment(context.Background(), p, slot)
	if err != nil {
		t.Fatalf("read Deployment %d: %v", slot, err)
	}
	return deployment
}

func deploymentEnvironment(t *testing.T, deployment *appsv1.Deployment) map[string]string {
	t.Helper()
	if deployment == nil || len(deployment.Spec.Template.Spec.Containers) == 0 {
		t.Fatalf("Deployment has no Central container: %#v", deployment)
	}
	env := map[string]string{}
	for _, item := range deployment.Spec.Template.Spec.Containers[0].Env {
		env[item.Name] = item.Value
	}
	return env
}

func assertFirstEffectAfterSave(t *testing.T, events []string) {
	t.Helper()
	firstEnsure := -1
	firstSave := -1
	for i, event := range events {
		if firstSave < 0 && event == "save" {
			firstSave = i
		}
		if firstEnsure < 0 && strings.HasPrefix(event, "ensure:") {
			firstEnsure = i
		}
	}
	if firstSave < 0 || firstEnsure < 0 || firstSave > firstEnsure {
		t.Fatalf("events = %#v, want a Save before the first Ensure", events)
	}
}
