package central

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestBootstrapSingleVoterPersistsIdentitiesBeforeStart(t *testing.T) {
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
	if err := validateBindingIdentities(state.Bindings); err != nil {
		t.Fatalf("bootstrap identities: %v", err)
	}
	if binding.Node != "node-a" || binding.StorageID != "storage-node-a" || binding.Mode != "seed" {
		t.Fatalf("binding = %#v", binding)
	}
	if state.Bootstrap["started-central-0"] != true {
		t.Fatalf("bootstrap state = %#v", state.Bootstrap)
	}

	deployment := liveCentralDeployment(t, f.pass, 0)
	if deploymentReplicas(deployment) != 1 {
		t.Fatalf("replicas = %d", deploymentReplicas(deployment))
	}
	env := deploymentEnvironment(t, deployment)
	for key, want := range map[string]string{
		"OVN_START_MODE": "seed",
		"OVN_STORAGE_ID": binding.StorageID,
		"OVN_NB_CID":     binding.NBCID,
		"OVN_NB_SID":     binding.NBSID,
		"OVN_SB_CID":     binding.SBCID,
		"OVN_SB_SID":     binding.SBSID,
	} {
		if env[key] != want {
			t.Fatalf("%s = %q, want %q", key, env[key], want)
		}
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
	if err := validateBindingIdentities(state.Bindings); err != nil {
		t.Fatalf("bootstrap identities: %v", err)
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
		if slot > 0 && binding.StorageID != "" {
			t.Fatalf("join slot %d started before seed: %#v", slot, binding)
		}
		if binding.NBCID != state.Bindings[0].NBCID || binding.SBCID != state.Bindings[0].SBCID {
			t.Fatalf("slot %d does not share the group CIDs", slot)
		}
	}
	assertFirstEffectAfterSave(t, f.writer.events)

	p := f.reloadPass(state)
	seedPod := testPod(0, p.State.Bindings[0])
	seedObservation := healthyObservation(0, p.State.Bindings, seedPod, "Leader", 10)
	f.setSlotObservation(0, seedPod, &seedObservation)

	result = mustReconcile(t, p)
	if result.Done || !result.Changed || result.Reason != reasonBootstrapPending {
		t.Fatalf("join startup result = %#v", result)
	}
	started := f.savedState()
	for slot := 1; slot < 3; slot++ {
		if started.Bindings[slot].StorageID == "" {
			t.Fatalf("slot %d storage identity was not recorded: %#v", slot, started.Bindings[slot])
		}
		if started.Bindings[slot].NBSID != state.Bindings[slot].NBSID || started.Bindings[slot].SBSID != state.Bindings[slot].SBSID {
			t.Fatalf("slot %d identifiers changed while starting", slot)
		}
		if liveCentralDeployment(t, p, slot) == nil {
			t.Fatalf("slot %d Deployment was not created", slot)
		}
	}

	f.reloadPass(started)
	markAllHealthy(f, f.pass, 0)
	result = mustReconcile(t, f.pass)
	if !result.Done || !result.Changed || result.Reason != "CentralReady" {
		t.Fatalf("bootstrap completion result = %#v", result)
	}
	if completed := f.savedState(); completed.Bootstrap["phase"] != "Completed" {
		t.Fatalf("bootstrap state = %#v", completed.Bootstrap)
	}
}

func TestBootstrapLostIdentitySaveDoesNotRegenerateOrStart(t *testing.T) {
	f := newFreshFixture(t, []string{"node-a", "node-b", "node-c"}, 3)
	f.writer.loseSave = true
	if _, err := Reconcile(context.Background(), f.pass); err == nil || !strings.Contains(err.Error(), "lost Save response") {
		t.Fatalf("Reconcile() error = %v, want lost Save response", err)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("Deployments started before identity journal persisted: %#v", f.writer.ensureCalls)
	}
	first := f.savedState()
	if err := validateBindingIdentities(first.Bindings); err != nil {
		t.Fatalf("persisted identities: %v", err)
	}

	p := f.reloadPass(first)
	f.writer.events = nil
	result := mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("retry result = %#v", result)
	}
	second := f.savedState()
	for slot := range first.Bindings {
		if first.Bindings[slot].NBCID != second.Bindings[slot].NBCID ||
			first.Bindings[slot].NBSID != second.Bindings[slot].NBSID ||
			first.Bindings[slot].SBCID != second.Bindings[slot].SBCID ||
			first.Bindings[slot].SBSID != second.Bindings[slot].SBSID {
			t.Fatalf("slot %d identities were regenerated after lost save", slot)
		}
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
	seedPod := testPod(0, p.State.Bindings[0])
	seedObservation := healthyObservation(0, p.State.Bindings, seedPod, "Leader", 10)
	f.setSlotObservation(0, seedPod, &seedObservation)
	f.writer.ensureCalls = nil
	f.writer.loseSave = true

	if _, err := Reconcile(context.Background(), p); err == nil || !strings.Contains(err.Error(), "lost Save response") {
		t.Fatalf("Reconcile() error = %v, want lost Save response", err)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("joining Deployment started before its start intent persisted: %#v", f.writer.ensureCalls)
	}
	persisted := f.savedState()
	if persisted.Bootstrap["started-central-1"] != true {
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

func markAllHealthy(f *fixture, p *model.Pass, leader int) {
	f.t.Helper()
	for slot := range p.State.Bindings {
		pod := testPod(slot, p.State.Bindings[slot])
		role := "Follower"
		if slot == leader {
			role = "Leader"
		}
		observation := healthyObservation(slot, p.State.Bindings, pod, role, 10)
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
