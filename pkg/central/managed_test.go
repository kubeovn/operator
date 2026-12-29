package central

import (
	"context"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestManagedSerialTemplateUpdatesKeepOneActiveSlot(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	for slot := 0; slot < 3; slot++ {
		mutateDeploymentImage(t, f, slot, "registry/drifted:v1")
	}

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonUpdatePending {
		t.Fatalf("result = %#v", result)
	}
	state := f.savedState()
	if state.ActiveSlot != model.SlotName(0) {
		t.Fatalf("active slot = %q, want %q", state.ActiveSlot, model.SlotName(0))
	}
	if got := containerImage(t, liveCentralDeployment(t, f.pass, 0)); got == "registry/drifted:v1" {
		t.Fatal("slot 0 template was not updated")
	}
	for slot := 1; slot < 3; slot++ {
		if got := containerImage(t, liveCentralDeployment(t, f.pass, slot)); got != "registry/drifted:v1" {
			t.Fatalf("slot %d was updated before slot 0 became ready: %q", slot, got)
		}
	}
	assertFirstEffectAfterSave(t, f.writer.events)

	f.writer.ensureCalls = nil
	p := f.reloadPass(state)
	f.setSlotObservation(0, nil, nil)
	result = mustReconcile(t, p)
	if result.Done || result.Reason != reasonUpdatePending {
		t.Fatalf("waiting result = %#v", result)
	}
	if got := f.savedState().ActiveSlot; got != model.SlotName(0) {
		t.Fatalf("active slot while waiting = %q, want central-0", got)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("Next slot started while central-0 was unready: %#v", f.writer.ensureCalls)
	}

	markAllHealthy(f, p, 0)
	markDeploymentReady(t, p, 0)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("completion result = %#v", result)
	}
	state = f.savedState()
	if state.ActiveSlot != "" {
		t.Fatalf("active slot was not cleared: %q", state.ActiveSlot)
	}

	p = f.reloadPass(state)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed {
		t.Fatalf("next slot result = %#v", result)
	}
	if got := f.savedState().ActiveSlot; got != model.SlotName(1) {
		t.Fatalf("next active slot = %q, want central-1", got)
	}
	if got := containerImage(t, liveCentralDeployment(t, p, 2)); got != "registry/drifted:v1" {
		t.Fatalf("slot 2 updated before slot 1 completed: %q", got)
	}
}

func TestManagedCompletedActiveSlotYieldsToFailedPeer(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.pass.Images["kubeovn"] = "mirror1.example/kube-ovn:v1.16.0"
	if result := mustReconcile(t, f.pass); !result.Changed || f.pass.State.ActiveSlot != model.SlotName(0) {
		t.Fatal(result)
	}
	p := reloadSaved(f)
	markAllHealthy(f, p, 0)
	markDeploymentReady(t, p, 0)
	f.setSlotObservation(2, nil, nil)
	p.Images["kubeovn"] = "mirror2.example/kube-ovn:v1.16.0"
	before := containerImage(t, liveCentralDeployment(t, p, 0))
	if result := mustReconcile(t, p); !result.Changed || f.savedState().ActiveSlot != "" {
		t.Fatalf("completed slot was not retired: %+v", result)
	}
	if result := mustReconcile(t, p); !result.Changed || f.savedState().ActiveSlot != model.SlotName(2) {
		t.Fatalf("failed slot was not repaired first: %+v", result)
	}
	if containerImage(t, liveCentralDeployment(t, p, 0)) != before || containerImage(t, liveCentralDeployment(t, p, 2)) != p.Images["kubeovn"] {
		t.Fatal("expected only failed slot to receive the new image")
	}
}

func TestManagedRolloutWaitsForBothRaftLeaders(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	mutateDeploymentImage(t, f, 1, "registry/previous:v1")
	for slot, observation := range f.pass.Observations {
		observation.SB.Role = "Follower"
		f.pass.Observations[slot] = observation
	}

	result := mustReconcile(t, f.pass)
	if result.Done || result.Changed || result.Reason != reasonUnavailable ||
		f.pass.State.ActiveSlot != "" || len(f.writer.ensureCalls) != 0 || f.writer.saveCount != 0 {
		t.Fatalf("started a rollout without a Southbound leader: %+v", result)
	}
	f.setHealthy(0)
	if result = mustReconcile(t, f.pass); !result.Changed || f.pass.State.ActiveSlot != model.SlotName(1) {
		t.Fatalf("did not resume after election: %+v", result)
	}
}

func TestManagedRolloutAdvancesPastReorderedEnvironment(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	first := liveCentralDeployment(t, f.pass, 0)
	container := &first.Spec.Template.Spec.Containers[0]
	i := slices.IndexFunc(container.Env, func(v corev1.EnvVar) bool { return v.Name == "OVN_CENTRAL_COMPONENT" })
	if i < 0 || i == len(container.Env)-1 {
		t.Fatal("expected a component variable before the existing Central environment")
	}
	component := container.Env[i]
	container.Env = append(slices.Delete(container.Env, i, i+1), component)
	if err := f.client.Update(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	mutateDeploymentImage(t, f, 1, "registry/previous:v1")
	mustReconcile(t, f.pass)
	if got := f.savedState().ActiveSlot; got != model.SlotName(1) {
		t.Fatalf("active slot = %q, want central-1 after a name-based environment merge", got)
	}
	desired, err := desiredDeployment(f.pass, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	first = liveCentralDeployment(t, f.pass, 0)
	env := first.Spec.Template.Spec.Containers[0].Env
	env[len(env)-1].Value = "wrong"
	if update, err := deploymentNeedsUpdate(f.pass, 0, desired, first); err != nil || !update {
		t.Fatalf("changed component value must trigger a repair: update=%t err=%v", update, err)
	}
}

func TestManagedOneUnhealthyMemberPreemptsTemplateUpdate(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	mutateDeploymentImage(t, f, 0, "registry/drifted:v1")
	f.setSlotObservation(2, nil, nil)

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != reasonUnavailable {
		t.Fatalf("result = %#v", result)
	}
	if len(f.writer.ensureCalls) != 0 || f.writer.saveCount != 0 {
		t.Fatalf("writes occurred while waiting for Kubernetes recovery: %#v saves=%d", f.writer.ensureCalls, f.writer.saveCount)
	}

	mutateDeploymentImage(t, f, 2, "registry/drifted:v1")
	result = mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonUpdatePending {
		t.Fatalf("repair result = %#v", result)
	}
	if got := containerImage(t, liveCentralDeployment(t, f.pass, 0)); got != "registry/drifted:v1" {
		t.Fatal("healthy template was changed while repairing the unhealthy member")
	}
	if got := containerImage(t, liveCentralDeployment(t, f.pass, 2)); got == "registry/drifted:v1" {
		t.Fatal("unhealthy member template was not repaired")
	}
	if got := f.savedState().ActiveSlot; got != model.SlotName(2) {
		t.Fatalf("active slot = %q, want central-2", got)
	}
}

func TestManagedMultipleUnhealthyMembersPreserveHealthyVoters(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	for slot := 0; slot < 3; slot++ {
		mutateDeploymentImage(t, f, slot, "registry/drifted:v1")
	}
	f.setSlotObservation(0, nil, nil)
	f.setSlotObservation(2, nil, nil)

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != reasonUnavailable {
		t.Fatalf("result = %#v", result)
	}
	if len(f.writer.ensureCalls) != 0 || f.writer.saveCount != 0 {
		t.Fatalf("unexpected writes: ensures=%#v saves=%d", f.writer.ensureCalls, f.writer.saveCount)
	}
}

func TestManagedMissingDeploymentRestoresOriginalStorageAndIdentities(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	original := f.pass.State.Bindings[1]
	f.db.hosts[original.Node] = model.Host{StorageID: original.StorageID, Idle: true}
	f.pass.State.Bindings[1].Mode = "join"
	f.pass.State.Applied.Bindings[1].Mode = "join"
	f.deleteDeployment(1)

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonUpdatePending {
		t.Fatalf("result = %#v", result)
	}
	saved := f.savedState()
	restored := saved.Bindings[1]
	if restored.Mode != "restart" || restored.Node != original.Node || restored.NodeUID != original.NodeUID ||
		restored.StorageID != original.StorageID || restored.NBSID != original.NBSID || restored.SBSID != original.SBSID {
		t.Fatalf("restored binding = %#v, want restart on %#v", restored, original)
	}
	deployment := liveCentralDeployment(t, f.pass, 1)
	if deployment == nil || deploymentReplicas(deployment) != 1 {
		t.Fatalf("restored Deployment = %#v", deployment)
	}
	assertDeploymentBinding(t, deployment, restored, 1)
	assertFirstEffectAfterSave(t, f.writer.events)
}

func TestManagedMissingDeploymentRejectsChangedStorage(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.deleteDeployment(1)
	f.db.hosts["node-b"] = model.Host{StorageID: "storage-other", Clean: true, Idle: true}

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != "RecoveryRequired" || result.Message == "" {
		t.Fatalf("result = %#v", result)
	}
	if len(f.writer.ensureCalls) != 0 {
		t.Fatalf("Deployment recreated despite storage mismatch: %#v", f.writer.ensureCalls)
	}
	if liveCentralDeployment(t, f.pass, 1) != nil {
		t.Fatal("Deployment exists after storage identity mismatch")
	}
}

func TestManagedMissingDeploymentWaitsForStorageProcessExit(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.deleteDeployment(1)
	f.db.hosts["node-b"] = model.Host{StorageID: "storage-node-b", Idle: false}

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != reasonUnavailable {
		t.Fatalf("result = %#v", result)
	}
	if len(f.writer.ensureCalls) != 0 || liveCentralDeployment(t, f.pass, 1) != nil {
		t.Fatal("Deployment recreated while storage was still busy")
	}
}

func TestManagedRestoresExternallyScaledDeployment(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.setDeploymentReplicas(1, 0)

	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonUpdatePending {
		t.Fatalf("result = %#v", result)
	}
	if got := deploymentReplicas(liveCentralDeployment(t, f.pass, 1)); got != 1 {
		t.Fatalf("replicas = %d, want 1", got)
	}
	if got := f.savedState().ActiveSlot; got != model.SlotName(1) {
		t.Fatalf("active slot = %q, want central-1", got)
	}
}

func TestManagedRejectsUnknownActiveSlotAndIdentityDrift(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.pass.State.ActiveSlot = "central-9"
	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != "RecoveryRequired" {
		t.Fatalf("unknown active slot result = %#v", result)
	}

	f = newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	observation := f.pass.Observations[1]
	observation.NB.SID = "99999999-9999-4999-8999-999999999999"
	f.pass.Observations[1] = observation
	result = mustReconcile(t, f.pass)
	if result.Done || result.Reason != "RecoveryRequired" {
		t.Fatalf("identity drift result = %#v", result)
	}
	if len(f.writer.ensureCalls) != 0 || f.writer.saveCount != 0 {
		t.Fatalf("unexpected writes after identity drift: ensures=%d saves=%d", len(f.writer.ensureCalls), f.writer.saveCount)
	}
}

func TestManagedSingleVoterRejectsReplacementBeforeChangingWorkload(t *testing.T) {
	f := newFixture(t, []string{"node-a"}, true)
	f.addNode("node-b", "192.0.2.99")
	f.updateMember(t, 0, "node-b")

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != "UnsupportedMemberReplacement" {
		t.Fatalf("result = %#v", result)
	}
	if len(f.pass.State.Move) != 0 || len(f.writer.ensureCalls) != 0 || f.writer.saveCount != 0 {
		t.Fatalf("single voter move started: move=%#v ensures=%d saves=%d", f.pass.State.Move, len(f.writer.ensureCalls), f.writer.saveCount)
	}
}

func TestManagedTargetChangeDuringActiveSlotStartsReplacement(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.addNode("node-d", "192.0.2.99")
	source := f.pass.State.Bindings[0]
	mutateDeploymentImage(t, f, 0, "registry/drifted:v1")
	result := mustReconcile(t, f.pass)
	if result.Done || !result.Changed || f.savedState().ActiveSlot != model.SlotName(0) {
		t.Fatalf("start active slot result = %#v", result)
	}
	pod := testPod(0, source)
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
	f.setSlotObservation(0, pod, nil)
	f.updateMember(t, 0, "node-d")
	f.writer.ensureCalls = nil
	f.writer.events = nil

	result = mustReconcile(t, f.pass)
	if result.Done || !result.Changed || result.Reason != reasonReplacementPending {
		t.Fatalf("target change result = %#v", result)
	}
	if stage := moveStage(t, f.pass); stage != replacementStagePreparing {
		t.Fatalf("stage = %q, want Preparing", stage)
	}
	if len(f.writer.ensureCalls) != 0 || len(f.db.removed) != 0 {
		t.Fatalf("replacement started disruptive writes: ensures=%d removes=%#v", len(f.writer.ensureCalls), f.db.removed)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, 0), source, 1)

	p := reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageStoppingSource {
		t.Fatalf("prepare result = %#v stage=%q", result, moveStage(t, p))
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), source, 0)
	if len(f.db.removed) != 0 {
		t.Fatalf("Raft members removed before source stopped: %#v", f.db.removed)
	}
	if got := f.savedState().Bindings[0].Node; got != source.Node {
		t.Fatalf("working binding changed before commit: %q", got)
	}
}

func TestManagedTargetChangeDuringActiveSlotKeepsSourceUntilTargetIsSafe(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.addNode("node-d", "192.0.2.99")
	f.db.hosts["node-d"] = model.Host{StorageID: "storage-node-d", Clean: false, Idle: true}
	source := f.pass.State.Bindings[0]
	mutateDeploymentImage(t, f, 0, "registry/drifted:v1")
	mustReconcile(t, f.pass)
	pod := testPod(0, source)
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
	f.setSlotObservation(0, pod, nil)
	f.updateMember(t, 0, "node-d")
	mustReconcile(t, f.pass)
	f.writer.ensureCalls = nil

	p := reloadSaved(f)
	result := mustReconcile(t, p)
	if result.Done || result.Reason != reasonReplacementBlocked {
		t.Fatalf("unsafe target result = %#v", result)
	}
	if stage := moveStage(t, p); stage != replacementStagePreparing {
		t.Fatalf("stage = %q, want Preparing", stage)
	}
	if len(f.writer.ensureCalls) != 0 || len(f.db.removed) != 0 {
		t.Fatalf("unsafe target caused disruptive writes: ensures=%d removes=%#v", len(f.writer.ensureCalls), f.db.removed)
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), source, 1)

	f.db.hosts["node-d"] = model.Host{StorageID: "storage-node-d", Clean: true, Idle: true}
	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || moveStage(t, p) != replacementStageStoppingSource {
		t.Fatalf("corrected target result = %#v stage=%q", result, moveStage(t, p))
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, p, 0), source, 0)
}

func TestManagedTargetChangeOnInactiveSlotWaitsForActiveSlot(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	f.addNode("node-d", "192.0.2.99")
	source := f.pass.State.Bindings[0]
	mutateDeploymentImage(t, f, 0, "registry/drifted:v1")
	mustReconcile(t, f.pass)
	pod := testPod(0, source)
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
	f.setSlotObservation(0, pod, nil)
	f.updateMember(t, 1, "node-d")

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != reasonUpdatePending {
		t.Fatalf("active slot wait result = %#v", result)
	}
	if len(f.pass.State.Move) != 0 || f.savedState().ActiveSlot != model.SlotName(0) {
		t.Fatalf("inactive slot preempted active slot: move=%#v active=%q", f.pass.State.Move, f.savedState().ActiveSlot)
	}

	p := reloadSaved(f)
	markAllHealthy(f, p, 1)
	markDeploymentReady(t, p, 0)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || f.savedState().ActiveSlot != "" {
		t.Fatalf("active slot completion result = %#v", result)
	}

	p = reloadSaved(f)
	result = mustReconcile(t, p)
	if result.Done || !result.Changed || result.Reason != reasonReplacementPending {
		t.Fatalf("queued replacement result = %#v", result)
	}
	if stage := moveStage(t, p); stage != replacementStagePreparing {
		t.Fatalf("stage = %q, want Preparing", stage)
	}
}

func TestManagedSingleVoterTargetChangeDuringActiveSlotIsRejected(t *testing.T) {
	f := newFixture(t, []string{"node-a"}, true)
	f.addNode("node-b", "192.0.2.99")
	source := f.pass.State.Bindings[0]
	mutateDeploymentImage(t, f, 0, "registry/drifted:v1")
	mustReconcile(t, f.pass)
	pod := testPod(0, source)
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
	f.setSlotObservation(0, pod, nil)
	f.updateMember(t, 0, "node-b")
	f.writer.ensureCalls = nil

	result := mustReconcile(t, f.pass)
	if result.Done || result.Reason != "UnsupportedMemberReplacement" {
		t.Fatalf("single voter target change result = %#v", result)
	}
	if len(f.pass.State.Move) != 0 || len(f.writer.ensureCalls) != 0 {
		t.Fatalf("single voter replacement wrote resources: move=%#v ensures=%d", f.pass.State.Move, len(f.writer.ensureCalls))
	}
	assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, 0), source, 1)
}

func markDeploymentReady(t *testing.T, p *model.Pass, slot int) {
	t.Helper()
	d := liveCentralDeployment(t, p, slot)
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if err := p.Client.Status().Update(t.Context(), d); err != nil {
		t.Fatal(err)
	}
}

func mutateDeploymentImage(t *testing.T, f *fixture, slot int, image string) {
	t.Helper()
	deployment := liveCentralDeployment(t, f.pass, slot)
	deployment.Spec.Template.Spec.Containers[0].Image = image
	if err := f.client.Update(context.Background(), deployment); err != nil {
		t.Fatalf("update Deployment %d image: %v", slot, err)
	}
}

func containerImage(t *testing.T, deployment *appsv1.Deployment) string {
	t.Helper()
	if deployment == nil || len(deployment.Spec.Template.Spec.Containers) == 0 {
		t.Fatalf("Deployment has no Central container: %#v", deployment)
	}
	return deployment.Spec.Template.Spec.Containers[0].Image
}
