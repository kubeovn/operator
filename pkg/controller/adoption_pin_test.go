package controller

import (
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
)

func TestAdoptionRechecksRequestAfterPin(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	r.bundle.MinimumAdoptVersion = "v1.16.21"
	w := openPass(t, r, installationFor(t, r.client))
	if res, err := adoption.Prepare(ctx, w.Pass); err != nil || !res.Done {
		t.Fatalf("prepare adoption: %+v, %v", res, err)
	}
	w.State.Release = &w.Bundle
	w.State.Upgrade["versionPin"] = map[string]any{"node-a": "false"}
	if err := (pinWriter{w, w.Pass}).Save(ctx); err != nil {
		t.Fatal(err)
	}
	original := snapshotAdoptionSources(t, r, w.Namespace)
	sourceHash := str(w.State.Adoption, "sourceHash")
	// Withdraw the version change so that a valid takeover can proceed
	// without another OVS write. Ownership of the first pin must survive.
	r.bundle.Version = r.bundle.MinimumAdoptVersion
	r.bundle.UpgradeFrom = ""
	reconcileRequest := func(request map[string]any) *writer {
		t.Helper()
		install := installationFor(t, r.client)
		section(install.Object, "spec")["adoption"] = request
		install.SetGeneration(install.GetGeneration() + 1)
		if err := r.client.Update(ctx, install); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(install)}); err != nil {
			t.Fatal(err)
		}
		next := openPass(t, r, installationFor(t, r.client))
		if str(next.State.Upgrade, "versionPin", "node-a") != "false" || str(next.State.Adoption, "sourceHash") != sourceHash {
			t.Fatal("lost the original pin or Helm import")
		}
		return next
	}
	for _, request := range []map[string]any{
		{"mode": "Disabled"},
		{"mode": "Adopt", "releaseName": "other", "releaseNamespace": "store"},
	} {
		next := reconcileRequest(request)
		if str(next.Status, "adoption", "reason") != "RecoveryRequired" ||
			!strings.Contains(str(next.Status, "adoption", "message"), "restore Adopt for Helm release store/network") ||
			next.State.Adoption["transferStarted"] == true || next.State.Applied != nil || next.Status["bootstrap"] != nil {
			t.Fatalf("did not hold the original request: %v", next.Status["adoption"])
		}
		if !reflect.DeepEqual(original, snapshotAdoptionSources(t, r, w.Namespace)) {
			t.Fatal("changed Helm resources without a matching request")
		}
	}
	next := reconcileRequest(map[string]any{"mode": "Adopt", "releaseName": "network", "releaseNamespace": "store"})
	if next.State.Adoption["metadataTransferDone"] != true {
		t.Fatalf("restored request did not resume takeover: %v", next.Status["adoption"])
	}
}

func TestAdoptionPauseAfterPinFailureKeepsAuthorizedActivation(t *testing.T) {
	ctx := t.Context()
	r, _, staged := stagedAdoptionActivation(t)
	r.bundle.Version = "v1.19.0"
	w := openPass(t, r, installationFor(t, r.client))
	w.State.Adoption["targetVersion"] = r.bundle.Version
	w.Config["central"] = map[string]any{"replicas": int64(1)}
	w.Config["image"] = map[string]any{"registry": "unverified.example.test"}
	if res, err := prepare(ctx, w.Pass); err != nil || !res.Done {
		t.Fatalf("prepare next version: %+v, %v", res, err)
	}
	// The bootstrap database simulates Central but cannot execute OVS commands.
	if _, err := beginTransition(ctx, w.Pass); err == nil || !strings.Contains(err.Error(), "does not support OVS exec") {
		t.Fatalf("expected version protection to fail, got %v", err)
	}
	install := installationFor(t, r.client)
	section(install.Object, "spec")["upgrade"] = map[string]any{"paused": true}
	install.SetGeneration(install.GetGeneration() + 1)
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(install)}); err != nil {
		t.Fatal(err)
	}
	var live appsv1.Deployment
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(staged), &live); err != nil {
		t.Fatal(err)
	}
	if *live.Spec.Replicas != 1 || live.Spec.Template.Spec.Containers[0].Image != staged.Spec.Template.Spec.Containers[0].Image {
		t.Fatalf("unexpected paused activation: replicas=%d image=%s", *live.Spec.Replicas, live.Spec.Template.Spec.Containers[0].Image)
	}
	next := openPass(t, r, installationFor(t, r.client))
	if str(next.State.Adoption, "targetVersion") != r.bundle.Version || str(next.State.Adoption, "lastCheckpoint") != "VerifyingMember" ||
		str(next.Status, "adoption", "reason") != "UpgradePausePending" {
		t.Fatalf("lost target or activation checkpoint: %v", next.Status["adoption"])
	}
}
