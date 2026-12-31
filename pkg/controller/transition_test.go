package controller

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func TestReleaseAdmissionAndDesiredStatus(t *testing.T) {
	for _, tc := range []struct {
		version, upgradeFrom, reason string
		paused, resume               bool
	}{
		{"v1.17.10", "", "DowngradeNotSupported", false, false},
		{"v1.17.10-rc.2", "", "DowngradeNotSupported", true, false},
		{"v1.19.0", "", "UnsupportedReleaseProfile", false, false},
		{"v1.19.0", "v1.18.1", "UnsupportedReleaseProfile", true, true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			r.bundle = contractBundle()
			w := openPass(t, r, install)
			cfg, err := config.Resolve(w.Config)
			if err != nil {
				t.Fatal(err)
			}
			bindings := []model.Binding{{
				Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
				StoragePath: "/var/lib/ovn",
				NBCID:       "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid", Mode: "restart",
			}}
			w.State.Bindings = bindings
			w.State.Applied = &model.Snapshot{Revision: 2, Bundle: w.Bundle, Config: cfg, ConfigHash: hash(cfg), Bindings: bindings}
			if err := w.Save(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.paused {
				install = installationFor(t, r.client)
				section(install.Object, "spec")["upgrade"] = map[string]any{"paused": true}
				if err := r.client.Update(ctx, install); err != nil {
					t.Fatal(err)
				}
			}
			r.bundle.Version = tc.version
			r.bundle.UpgradeFrom = tc.upgradeFrom
			req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
			if _, err := r.Reconcile(ctx, req); err != nil {
				t.Fatal(err)
			}
			next := openPass(t, r, installationFor(t, r.client))
			if tc.resume {
				if str(next.Status, "upgrade", "phase") != "Paused" {
					t.Fatalf("expected staged upgrade before resume: %v", next.Status["upgrade"])
				}
				install = installationFor(t, r.client)
				section(install.Object, "spec")["upgrade"] = map[string]any{"paused": false}
				install.SetGeneration(install.GetGeneration() + 1)
				if err := r.client.Update(ctx, install); err != nil {
					t.Fatal(err)
				}
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatal(err)
				}
				next = openPass(t, r, installationFor(t, r.client))
				if str(next.Status, "upgrade", "phase") != "Idle" {
					t.Fatalf("unsupported target retained a pause after resume: %v", next.Status["upgrade"])
				}
			}
			if next.Status["currentVersion"] != "v1.18.0" || next.Status["desiredVersion"] != tc.version || next.State.Release != nil || next.State.Pending != nil || len(next.State.Inventory) > 0 {
				t.Fatalf("unexpected release result: %v", next.Status)
			}
			checkCondition(t, next.Status, "Degraded", "True", tc.reason)
			checkCondition(t, next.Status, "Upgradeable", "False", tc.reason)
			assertNoJournalConfigMaps(t, r.client)
		})
	}
}

func TestSameReleaseConfigurationSkipsVersionPin(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	w.Paused = true
	w.State.Applied = &model.Snapshot{Bundle: w.Bundle, ConfigHash: "old"}
	if result, err := beginTransition(ctx, w.Pass); err != nil || !result.Done || w.State.Release != nil || w.store.Exists {
		t.Fatalf("configuration change prepared version controls: %v %v", result, err)
	}
	if str(w.Status, "upgrade", "phase") != "" || w.State.Upgrade["versionPin"] != nil {
		t.Fatalf("configuration triggered an upgrade: %v", w.Status)
	}
}

func TestReleasePauseCompletesOnlySubmittedWork(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	w.State.Applied = &model.Snapshot{Bundle: w.Bundle, ConfigHash: "old", Config: map[string]any{"namespace": w.Namespace}}
	w.Bundle.Version = "v1.19.0"
	issued := w.Bundle
	w.State.Release = &issued
	w.State.ActiveSlot = "central-0"
	w.Paused = true
	w.Config["new"] = "deferred"
	w.Status["upgrade"] = map[string]any{"phase": "CentralUpgrade", "checkpoint": map[string]any{"target": "central-0"}}
	res, err := prepare(ctx, w.Pass)
	if err != nil || res.Reason != "UpgradePausePending" || str(w.Status, "upgrade", "reason") != "UpgradePausePending" || w.Config["new"] != nil {
		t.Fatalf("paused too early: %v %v %v", res, err, w.Status)
	}
	report(w.Pass, res, nil)
	checkCondition(t, w.Status, "Progressing", "True", "UpgradePausePending")
	checkCondition(t, w.Status, "ReconciliationPaused", "False", "UpgradePausePending")
	// A component without a Central change must still finish its accepted rollout.
	w.State.ActiveSlot = ""
	replicas := int32(1)
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "monitor", Namespace: w.Namespace, Generation: 1}, Spec: appsv1.DeploymentSpec{Replicas: &replicas}}
	d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "monitor", Image: "example.test/monitor:v1.19.0"}}
	if _, err := w.Ensure(ctx, d); err != nil {
		t.Fatal(err)
	}
	res, err = prepare(ctx, w.Pass)
	if err != nil || res.Reason != "UpgradePausePending" {
		t.Fatalf("unready submitted Deployment: %+v %v", res, err)
	}
	completeDeploymentRollout(t, r, d)
	res, err = prepare(ctx, w.Pass)
	if err != nil || res.Reason != "UpgradePaused" || str(w.Status, "upgrade", "phase") != "Paused" || str(w.Status, "upgrade", "checkpoint", "target") != "central-0" || w.State.Release == nil {
		t.Fatalf("pause lost its checkpoint: %v %v %v", res, err, w.Status)
	}
	report(w.Pass, res, nil)
	checkCondition(t, w.Status, "Progressing", "False", "UpgradePaused")
}

func completeDeploymentRollout(t *testing.T, r *Reconciler, d *appsv1.Deployment) {
	t.Helper()
	ctx := t.Context()
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(d), d); err != nil {
		t.Fatal(err)
	}
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if err := r.client.Status().Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: d.Name + "-rs", Namespace: d.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(d, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		},
		Spec: appsv1.ReplicaSetSpec{Template: d.Spec.Template},
	}
	if err := r.client.Create(ctx, rs); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: d.Name + "-pod", Namespace: d.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))},
		},
		Spec: rs.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	if err := r.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
}

func TestUnmanagedWaitsForSameVersionRollout(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	binding := statusOnlyPass().Bindings[0]
	r.db = &installedObservationDB{binding: binding}
	w.State.Bindings = []model.Binding{binding}
	w.State.Applied = &model.Snapshot{Revision: 1, Bundle: w.Bundle, Config: w.Config, Bindings: w.State.Bindings}
	createHealthyCentral(t, r, w, binding)
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-monitor", Namespace: w.Namespace, Generation: 1}}
	d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "monitor", Image: "example.test/kube-ovn:" + w.Bundle.Version}}
	if _, err := w.Ensure(ctx, d); err != nil {
		t.Fatal(err)
	}
	// A quiet retry before pausing must retain the accepted generation.
	if changed, err := w.Ensure(ctx, d); err != nil || changed {
		t.Fatalf("repeat Ensure: %v, %v", changed, err)
	}
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}
	install = installationFor(t, r.client)
	section(install.Object, "spec")["managementState"] = "Unmanaged"
	install.SetGeneration(install.GetGeneration() + 1)
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	checkPause := func(status, reason string) {
		t.Helper()
		if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
			t.Fatal(err)
		}
		next := openPass(t, r, installationFor(t, r.client))
		checkCondition(t, next.Status, "ReconciliationPaused", status, reason)
		if next.State.Release != nil || updating(next.Pass) || next.State.Inventory[model.Key("Deployment", d.Namespace, d.Name)].RolloutGeneration != 1 {
			t.Fatal("Unmanaged changed the recorded configuration rollout")
		}
	}
	checkPause("False", "ReconciliationPausePending")
	completeDeploymentRollout(t, r, d)
	checkPause("True", "ReconciliationPaused")
	// A later manual change is not a rollout submitted by the Operator.
	d.Generation++
	d.Spec.Template.Spec.Containers[0].Image = "example.test/manual:tag"
	if err := r.client.Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	checkPause("True", "ReconciliationPaused")
}

func TestUnmanagedVerifiesTransferredBindingsBeforeAdoptionCommit(t *testing.T) {
	for _, checkpoint := range []string{"VerifyingLayout", "RetiringSharedDeployment", "FinalVerification"} {
		t.Run(checkpoint, func(t *testing.T) {
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			binding := statusOnlyPass().Bindings[0]
			db := &installedObservationDB{binding: binding}
			w.DB, w.Managed = db, false
			w.State.Bindings = []model.Binding{binding}
			w.Bindings = w.State.Bindings
			w.State.ActiveSlot = model.SlotName(0)
			w.State.Adoption = map[string]any{"phase": "Verifying", "lastCheckpoint": checkpoint, "transferStarted": true}
			createHealthyCentral(t, r, w, binding)

			checkPause := func(status string) {
				t.Helper()
				res, err := observePaused(t.Context(), w.Pass)
				if err != nil {
					t.Fatal(err)
				}
				report(w.Pass, res, nil)
				checkCondition(t, w.Status, "ReconciliationPaused", status, "")
				if w.State.ActiveSlot != model.SlotName(0) || w.State.Applied != nil || str(w.State.Adoption, "lastCheckpoint") != checkpoint {
					t.Fatal("Unmanaged advanced the adoption checkpoint")
				}
			}
			db.binding.StoragePath = "/other/ovn"
			checkPause("False")
			db.binding = binding
			checkPause("True")
			checkPause("True")
		})
	}
}

func TestAdoptionPausesWaitForClientRollout(t *testing.T) {
	for _, mode := range []string{"Unmanaged", "UpgradePaused"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			r.bundle = contractBundle()
			binding := statusOnlyPass().Bindings[0]
			r.db = &installedObservationDB{binding: binding}
			w := openPass(t, r, install)
			w.State.Bindings = []model.Binding{binding}
			w.State.Adoption = map[string]any{
				"phase": "Verifying", "lastCheckpoint": "FinalVerification", "transferStarted": true,
				"detectedVersion": w.Bundle.Version, "targetVersion": w.Bundle.Version,
			}
			createHealthyCentral(t, r, w, binding)
			d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-monitor", Namespace: w.Namespace, Generation: 1}}
			d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "monitor", Image: "example.test/kube-ovn:" + w.Bundle.Version}}
			if _, err := w.Ensure(ctx, d); err != nil {
				t.Fatal(err)
			}
			install = installationFor(t, r.client)
			if mode == "Unmanaged" {
				section(install.Object, "spec")["managementState"] = mode
			} else {
				section(install.Object, "spec")["upgrade"] = map[string]any{"paused": true}
			}
			install.SetGeneration(install.GetGeneration() + 1)
			if err := r.client.Update(ctx, install); err != nil {
				t.Fatal(err)
			}

			checkPause := func(status, reason, phase, adoptionReason string) {
				t.Helper()
				if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
					t.Fatal(err)
				}
				next := openPass(t, r, installationFor(t, r.client))
				if next.State.Applied != nil || next.State.ActiveSlot != "" || str(next.State.Adoption, "lastCheckpoint") != "FinalVerification" {
					t.Fatal("pause advanced the adoption checkpoint")
				}
				if mode == "Unmanaged" {
					checkCondition(t, next.Status, "ReconciliationPaused", status, reason)
				} else if str(next.Status, "adoption", "phase") != phase || str(next.Status, "adoption", "reason") != adoptionReason {
					t.Fatalf("got adoption status %v, want %s %s", next.Status["adoption"], phase, adoptionReason)
				}
			}
			checkPause("False", "ReconciliationPausePending", "Verifying", "UpgradePausePending")
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(d), d); err != nil {
				t.Fatal(err)
			}
			d.Status.ObservedGeneration = d.Generation
			d.Status.Conditions = []appsv1.DeploymentCondition{{
				Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded",
			}}
			if err := r.client.Status().Update(ctx, d); err != nil {
				t.Fatal(err)
			}
			checkPause("False", "UpgradeFailed", "Verifying", "UpgradePausePending")
			completeDeploymentRollout(t, r, d)
			checkPause("True", "ReconciliationPaused", "Paused", "UpgradePaused")
		})
	}
}

func TestAdoptionPauseWaitsForFinalCentralRollout(t *testing.T) {
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	w.State.Adoption = map[string]any{"phase": "Verifying", "lastCheckpoint": "FinalVerification", "transferStarted": true}
	w.State.ActiveSlot = model.SlotName(0)
	target := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: model.CentralName(0), Namespace: w.Namespace, Generation: 1}}
	target.Spec.Template.Spec.Containers = []corev1.Container{{Name: "ovn-central", Image: "example.test/kube-ovn:v1.18.0"}}
	if _, err := w.Ensure(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	w.Paused = true
	res, err := pauseAdoption(t.Context(), w.Pass)
	if err != nil || res.Reason != "UpgradePausePending" || w.State.ActiveSlot != model.SlotName(0) || w.State.Adoption["phase"] == "Paused" {
		t.Fatalf("paused before the issued Central rollout was ready: %+v, %v", res, err)
	}
}

func TestPausedVersionUpgradeDefersConfig(t *testing.T) {
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	w.State.Applied = &model.Snapshot{Bundle: w.Bundle, Config: map[string]any{"namespace": w.Namespace}, ConfigHash: "applied"}
	w.Paused = true
	w.Bundle.Version = "v2.0.0"
	w.Config["monitor"] = map[string]any{"enabled": true}
	res, err := prepare(t.Context(), w.Pass)
	if err != nil || res.Reason != "UpgradePaused" || !strings.Contains(str(w.Status, "upgrade", "message"), "spec.config") || w.Config["monitor"] != nil || w.State.Release != nil || w.store.Exists {
		t.Fatalf("unsafe edit during pause: %+v %v", res, err)
	}
}

func TestWithdrawPausedVersionUpgrade(t *testing.T) {
	for _, phase := range []string{"Idle", "Completed"} {
		t.Run(phase, func(t *testing.T) {
			r, install := writerFixture(t)
			r.bundle = contractBundle()
			w := openPass(t, r, install)
			w.State.Applied = &model.Snapshot{Bundle: w.Bundle}
			w.Paused = true
			want := map[string]any{"phase": phase}
			if phase == "Completed" {
				// A tag-only rollout after the completed upgrade keeps the original history.
				want["fromVersion"], want["toVersion"] = "v1.17.5", w.Bundle.Version+"-rc.1"
				want["completedTime"] = "2026-01-02T03:04:05Z"
				want["attemptId"] = "previous"
				w.State.Upgrade["completed"] = want
			}
			projectSnapshot(w.Pass)
			w.Bundle.Version = "v1.19.0"
			res, err := prepare(t.Context(), w.Pass)
			if err != nil || res.Reason != "UpgradePaused" {
				t.Fatalf("stage paused upgrade: %+v %v", res, err)
			}
			u := section(w.Status, "upgrade")
			if u["fromVersion"] != r.bundle.Version || u["toVersion"] != w.Bundle.Version || u["attemptId"] != nil || u["completedTime"] != nil {
				t.Fatalf("paused target inherited another attempt: %v", u)
			}
			w.Bundle = r.bundle
			w.Installation.SetGeneration(w.Installation.GetGeneration() + 1)
			projectSnapshot(w.Pass)
			if !reflect.DeepEqual(w.Status["upgrade"], want) || w.ReleasePaused() {
				t.Fatalf("withdrawing target left a stale pause: %v", w.Status["upgrade"])
			}
		})
	}
}

func TestVersionUpgradeKeepsAttemptAcrossConfigurationChanges(t *testing.T) {
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	w.State.Applied = &model.Snapshot{Bundle: w.Bundle}
	w.Bundle.Version = "v1.19.0"
	startUpgrade(w.Pass)
	id := str(w.Status, "upgrade", "attemptId")
	w.Config["monitor"] = map[string]any{"enabled": true}
	w.Installation.SetGeneration(w.Installation.GetGeneration() + 1)
	startUpgrade(w.Pass)
	u := section(w.Status, "upgrade")
	if id == "" || u["attemptId"] != id || u["observedGeneration"] != w.Installation.GetGeneration() {
		t.Fatalf("configuration edit restarted the version upgrade or left stale progress: %v", u)
	}
}

func TestAdoptionTransferPrecedesNativeWrites(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	w.Legacy = true
	w.State.Bindings = []model.Binding{{Node: "host", NodeUID: "node-uid", Address: "192.0.2.1", Mode: "restart"}}
	w.Bindings = w.State.Bindings
	a := w.State.Adoption
	a["sourceHash"] = "hash"
	a["importedConfig"] = w.Config
	a["releaseName"], a["releaseNamespace"] = "network", "store"
	a["detectedVersion"] = w.Bundle.Version
	a["targetVersion"] = w.Bundle.Version
	a["configImport"] = map[string]any{"phase": "Succeeded"}
	w.Status["adoption"] = map[string]any{"detectedVersion": "untrusted"}
	for _, name := range []string{"ovn-central", "kube-ovn-controller"} {
		d := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: w.Namespace,
				Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
				Annotations: map[string]string{"meta.helm.sh/release-name": "network", "meta.helm.sh/release-namespace": "store"},
			},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"source": name}}}},
		}
		if err := r.client.Create(ctx, d); err != nil {
			t.Fatal(err)
		}
		w.State.Source[model.Key("Deployment", d.Namespace, d.Name)] = d.UID
		if name == "ovn-central" {
			shared, err := json.Marshal(d)
			if err != nil {
				t.Fatal(err)
			}
			w.State.SharedTemplate = shared
		}
	}
	if res, err := prepare(ctx, w.Pass); err != nil || !res.Done {
		t.Fatalf("trusted source not used: %v %v", res, err)
	}
	if res, err := beginTransition(ctx, w.Pass); err != nil || !res.Done || a["networkWriteStarted"] == true || w.State.Release != nil {
		t.Fatalf("premature takeover: %+v %v", res, err)
	}
	res, err := r.network(ctx, w.Pass)
	if err != nil || res.Done || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, "no stable deployed Helm release") ||
		a["metadataTransferDone"] == true || len(w.State.Inventory) != 0 {
		t.Fatalf("unverified Helm source was not blocked before transfer: %+v %v %v", res, err, a)
	}
	for _, name := range []string{"ovn-central", "kube-ovn-controller"} {
		var live appsv1.Deployment
		if err := r.client.Get(ctx, client.ObjectKey{Name: name, Namespace: w.Namespace}, &live); err != nil {
			t.Fatal(err)
		}
		if live.Labels["app.kubernetes.io/managed-by"] != "Helm" ||
			live.Annotations["meta.helm.sh/release-name"] != "network" ||
			live.Annotations["meta.helm.sh/release-namespace"] != "store" ||
			live.Spec.Template.Labels["source"] != name {
			t.Fatalf("blocked transfer changed Helm source %s: %+v", name, live)
		}
	}

	// Version protection alone does not waive source verification.
	a["networkWriteStarted"] = true
	res, err = r.network(ctx, w.Pass)
	if err != nil || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, "no stable deployed Helm release") || a["transferStarted"] == true {
		t.Fatalf("unverified source transferred after version protection: %+v %v", res, err)
	}
	// After takeover starts, resume metadata transfer from the verified inventory.
	a["transferStarted"] = true
	res, err = r.network(ctx, w.Pass)
	if err != nil || !res.Changed || a["metadataTransferDone"] != true || str(a, "lastCheckpoint") != "ApplyPending" || len(w.State.Inventory) != 0 {
		t.Fatalf("transfer order: %+v %v %v", res, err, a["lastCheckpoint"])
	}
	for _, name := range []string{"ovn-central", "kube-ovn-controller"} {
		var live appsv1.Deployment
		if err := r.client.Get(ctx, client.ObjectKey{Name: name, Namespace: w.Namespace}, &live); err != nil {
			t.Fatal(err)
		}
		if live.Labels["app.kubernetes.io/managed-by"] != "kube-ovn-operator" || live.Annotations["meta.helm.sh/release-name"] != "" || live.Spec.Template.Labels["source"] != name {
			t.Fatalf("first change did not preserve Helm template: %+v", live)
		}
	}
	w.Paused = true
	res, err = r.network(ctx, w.Pass)
	if err != nil || res.Reason != "UpgradePaused" || len(w.State.Inventory) != 0 {
		t.Fatalf("paused takeover started dependencies: %+v %v", res, err)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestTopologyIdentityAndQuorumDuringTransition(t *testing.T) {
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	b := model.Binding{Node: "a", NodeUID: "node-a", Address: "192.0.2.1", StoragePath: "/etc/origin/ovn", NBCID: "NB", SBCID: "SB", NBSID: "nb1", SBSID: "sb1"}
	w.State.Applied = &model.Snapshot{Bindings: []model.Binding{b}}
	w.Bindings = []model.Binding{b}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "pod-a"}, Spec: corev1.PodSpec{NodeName: "a"}, Status: corev1.PodStatus{PodIP: b.Address}}
	w.Pods[0] = pod
	obs := model.Observation{PodUID: pod.UID, StoragePath: b.StoragePath, NB: model.Database{Connected: true, CID: "nb", SID: "NB1", Role: "Leader"}, SB: model.Database{Connected: true, CID: "sb", SID: "SB1", Role: "leader"}}
	w.Observations[0] = obs
	if !databasesAvailable(w.Pass) || !topologyMatches(w.Pass) {
		t.Fatal("case-only database identity difference rejected")
	}
	for _, mutate := range []func(*model.Observation){
		func(o *model.Observation) { o.PodUID = "other" },
		func(o *model.Observation) { o.PodUID = "" },
		func(o *model.Observation) { o.StoragePath = "/other/ovn" },
		func(o *model.Observation) { o.SB.CID = "other" },
		func(o *model.Observation) { o.NB.SID = "other" },
	} {
		other := obs
		mutate(&other)
		w.Observations[0] = other
		if topologyMatches(w.Pass) || databasesAvailable(w.Pass) {
			t.Fatalf("foreign observation matched: %+v", other)
		}
	}
	obs.StoragePath = ""
	w.Observations[0] = obs
	if databasesAvailable(w.Pass) || topologyMatches(w.Pass) || topologyConflict(w.Pass) {
		t.Fatal("missing hostPath evidence should leave placement unverified")
	}
	obs.StoragePath = b.StoragePath + "/"
	w.Observations[0] = obs
	if !databasesAvailable(w.Pass) || !topologyMatches(w.Pass) || topologyConflict(w.Pass) {
		t.Fatal("a trailing slash changed hostPath verification")
	}
	w.Bindings[0].StoragePath = "/other/ovn"
	if topologyMatches(w.Pass) || !topologyConflict(w.Pass) {
		t.Fatal("working hostPath differs from the committed binding")
	}
	w.Bindings[0] = b
	w.Bindings[0].NodeUID = "changed"
	if topologyMatches(w.Pass) {
		t.Fatal("Node UID change ignored")
	}
	w.Bindings[0] = b
	pod.Spec.NodeName = "other"
	if topologyMatches(w.Pass) {
		t.Fatal("foreign Pod placement accepted")
	}
	pod.Spec.NodeName = "a"
	w.State.Move["slot"] = "central-0"
	w.Managed = false
	obs.SB.Connected = false
	w.Observations[0] = obs
	report(w.Pass, model.Result{Reason: "ReconciliationPaused"}, nil)
	checkCondition(t, w.Status, "CentralTopologyConsistent", "False", "TopologyTransition")
	checkCondition(t, w.Status, "Degraded", "True", "CentralQuorumLost")
	checkCondition(t, w.Status, "ReconciliationPaused", "False", "")
}

func stagedAdoptionActivation(t *testing.T) (*Reconciler, *bootstrapDB, *appsv1.Deployment) {
	t.Helper()
	ctx := t.Context()
	r, install := writerFixture(t)
	db := &bootstrapDB{}
	r.db = db
	r.bundle = contractBundle()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node", UID: "node-uid"},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.1"}},
			NodeInfo:  corev1.NodeSystemInfo{Architecture: "amd64"},
		},
	}
	if err := r.client.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	w := openPass(t, r, install)
	w.Legacy = true
	w.Config["central"] = map[string]any{"replicas": int64(1)}
	w.State.Bindings = []model.Binding{{
		Node: "node", NodeUID: "node-uid", Address: "192.0.2.1", Mode: "restart",
		StartupIPs: []string{"192.0.2.1"}, StoragePath: "/etc/origin/ovn", NBCID: "nb", NBSID: "n1", SBCID: "sb", SBSID: "s1",
	}}
	w.Bindings = w.State.Bindings
	w.State.Source[model.Key("Deployment", w.Namespace, "ovn-central")] = "source"
	w.State.Adoption = map[string]any{
		"sourceHash": "sourcehash", "importedConfig": w.Config, "configImport": map[string]any{"phase": "Succeeded"},
		"detectedVersion": w.Bundle.Version, "targetVersion": w.Bundle.Version,
		"transferStarted": true, "networkWriteStarted": true, "metadataTransferDone": true, "scaleWriteStarted": true,
		"currentMember": "central-0", "lastCheckpoint": "StartPending", "phase": "MigratingCentral", "sharedReplicasTarget": int64(0),
	}
	if res, err := prepare(ctx, w.Pass); err != nil || !res.Done {
		t.Fatalf("prepare: %+v %v", res, err)
	}
	if res, err := beginTransition(ctx, w.Pass); err != nil || !res.Done {
		t.Fatalf("begin: %+v %v", res, err)
	}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: model.CentralName(0)}, Spec: corev1.ServiceSpec{ClusterIP: "10.96.0.1"}}
	if err := r.client.Create(ctx, svc); err != nil {
		t.Fatal(err)
	}
	w.ServiceIPs = []string{svc.Spec.ClusterIP}
	d, err := render.Central(w.RenderInput, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Ensure(ctx, d); err != nil {
		t.Fatal(err)
	}
	return r, db, d
}

func TestPausedActivationRecoversWithoutRestaging(t *testing.T) {
	ctx := t.Context()
	r, db, _ := stagedAdoptionActivation(t)
	request := installationFor(t, r.client)
	section(request.Object, "spec")["upgrade"] = map[string]any{"paused": true}
	request.SetGeneration(2)
	if err := r.client.Update(ctx, request); err != nil {
		t.Fatal(err)
	}
	r.bundle.Version = "v1.19.0"
	updates := 0
	r.client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := c.Update(ctx, obj, opts...); err != nil {
				return err
			}
			if dep, ok := obj.(*appsv1.Deployment); ok {
				updates++
				if *dep.Spec.Replicas != 1 || dep.Labels["app.kubernetes.io/version"] != "v1.18.0" {
					t.Fatalf("changed recorded activation: replicas=%d labels=%v", *dep.Spec.Replicas, dep.Labels)
				}
				return context.DeadlineExceeded
			}
			return nil
		},
	})
	lost := openPass(t, r, request)
	if _, err := r.step(ctx, lost); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected lost activation response, got %v", err)
	}
	restarted := openPass(t, r, request)
	if restarted.State.Pending == nil {
		t.Fatal("activation intent lost")
	}
	result, err := r.step(ctx, restarted)
	if err != nil || result.Reason != "UpgradePausePending" || str(restarted.State.Adoption, "lastCheckpoint") != "VerifyingMember" || updates != 1 || db.inspections != 1 {
		t.Fatalf("repeated activation: %+v %v, updates=%d inspections=%d checkpoint=%v", result, err, updates, db.inspections, restarted.State.Adoption["lastCheckpoint"])
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestDeletionRequiresSettledIntentAndSuccessfulCleanup(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "lost-response", Namespace: w.Namespace}}
	if _, err := w.Ensure(ctx, o); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := r.client.Delete(ctx, install); err != nil {
		t.Fatal(err)
	}
	deleting := installationFor(t, r.client)
	saved := openPass(t, r, deleting)
	if saved.State.Pending == nil {
		t.Fatal("expected pending create")
	}
	if _, err := r.finish(ctx, saved, model.Result{Done: true, Reason: "CleanupBlocked"}, errors.New("blocked")); err == nil {
		t.Fatal("cleanup error lost")
	}
	if !reflect.DeepEqual(installationFor(t, r.client).GetFinalizers(), []string{model.Finalizer}) {
		t.Fatal("premature finalization")
	}
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	for _, target := range []client.Object{model.Installation(), &corev1.ConfigMap{}} {
		key := client.ObjectKey{Name: model.Name}
		if _, ok := target.(*corev1.ConfigMap); ok {
			key = client.ObjectKeyFromObject(o)
		}
		if err := r.client.Get(ctx, key, target); !apierrors.IsNotFound(err) {
			t.Fatalf("%T after cleanup: %v", target, err)
		}
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestUninstallConflictRetainsFinalizer(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: w.Namespace}}
	if err := r.client.Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	key := model.Key("ConfigMap", o.Namespace, o.Name)
	w.State.Inventory[key] = model.Entry{Kind: "ConfigMap", APIVersion: "v1", Name: o.Name, Namespace: o.Namespace, UID: o.UID}
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.client.Delete(ctx, install); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err == nil {
		t.Fatal("unowned target should block")
	}
	current := installationFor(t, r.client)
	reason, _, _ := unstructured.NestedString(current.Object, "status", "uninstall", "reason")
	if reason != "CleanupBlocked" || len(current.GetFinalizers()) == 0 {
		t.Fatalf("blocked uninstall: %v", current)
	}
	assertNoJournalConfigMaps(t, r.client)
}
