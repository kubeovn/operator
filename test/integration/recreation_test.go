//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// TestInstallationRecreationStatusIsolation verifies that reconciliation state
// lives only in the current UID-bound Installation status and cannot be
// inherited by a same-name replacement.
func TestInstallationRecreationStatusIsolation(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()

	original := freshInstallation(model.Name, testConfig(testNamespace), nil)
	if err := env.admin.Create(ctx, original); err != nil {
		t.Fatalf("create original Installation: %v", err)
	}
	oldUID := original.GetUID()
	if oldUID == "" {
		t.Fatal("original Installation has no API-assigned UID")
	}

	oldLive := getTestInstallation(ctx, t, env.operator)
	oldStore := openTestJournal(ctx, t, env.operator, oldLive, testNamespace)
	if oldStore.Exists {
		t.Fatal("original Installation started with a reconciliation checkpoint")
	}
	if oldStore.State.InstallationUID != oldUID {
		t.Fatalf("original state UID = %q, want %q", oldStore.State.InstallationUID, oldUID)
	}
	oldStore.State.Inputs = map[string]any{"evidence": "original"}
	if err := oldStore.Save(ctx); err != nil {
		t.Fatalf("save original reconciliation state: %v", err)
	}
	oldLive = getTestInstallation(ctx, t, env.admin)
	record := requireReconciliationIdentity(t, oldLive, testNamespace)
	requireNoPending(t, record)
	if inputs, ok := record["inputs"].(map[string]any); !ok || inputs["evidence"] != "original" {
		t.Fatalf("original status.reconciliation.inputs = %#v", record["inputs"])
	}
	assertNoLegacyJournalConfigMaps(t, env.admin, testNamespace)

	env.warnings.reset()
	if err := env.admin.Delete(ctx, oldLive,
		client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatalf("authorized delete original Installation: %v", err)
	}
	requireNetworkWarning(t, env.warnings)
	if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := env.admin.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation())
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		t.Fatalf("wait for original Installation deletion: %v", err)
	}

	replacement := freshInstallation(model.Name, testConfig(testNamespace), nil)
	if err := env.admin.Create(ctx, replacement); err != nil {
		t.Fatalf("create replacement Installation: %v", err)
	}
	newUID := replacement.GetUID()
	if newUID == "" || newUID == oldUID {
		t.Fatalf("replacement UID = %q, want new non-empty UID distinct from %q", newUID, oldUID)
	}
	replacement = getTestInstallation(ctx, t, env.admin)
	if _, found, err := unstructured.NestedFieldNoCopy(replacement.Object, "status", "reconciliation"); err != nil || found {
		t.Fatalf("replacement inherited status.reconciliation: found=%v err=%v status=%#v", found, err, replacement.Object["status"])
	}

	newLive := getTestInstallation(ctx, t, env.operator)
	newStore := openTestJournal(ctx, t, env.operator, newLive, testNamespace)
	if newStore.Exists {
		t.Fatal("replacement Installation started with an existing reconciliation checkpoint")
	}
	if newStore.State.InstallationUID != newUID {
		t.Fatalf("replacement state UID = %q, want %q", newStore.State.InstallationUID, newUID)
	}
	if newStore.State.Applied != nil || len(newStore.State.Bindings) != 0 || len(newStore.State.Adoption) != 0 || len(newStore.State.Inventory) != 0 {
		t.Fatalf("replacement inherited old state: %#v", newStore.State)
	}

	oldStore.State.Inputs["evidence"] = "stale"
	if err := oldStore.Save(ctx); err == nil {
		t.Fatal("stale old-UID reconciliation store overwrote the replacement status")
	}
	replacement = getTestInstallation(ctx, t, env.admin)
	if replacement.GetUID() != newUID {
		t.Fatalf("replacement UID changed to %q", replacement.GetUID())
	}
	if _, found, err := unstructured.NestedFieldNoCopy(replacement.Object, "status", "reconciliation"); err != nil || found {
		t.Fatalf("stale old-UID save wrote replacement status: found=%v err=%v status=%#v", found, err, replacement.Object["status"])
	}

	newStore.State.Inputs = map[string]any{"evidence": "replacement"}
	if err := newStore.Save(ctx); err != nil {
		t.Fatalf("save replacement reconciliation state: %v", err)
	}
	newLive = getTestInstallation(ctx, t, env.admin)
	record = requireReconciliationIdentity(t, newLive, testNamespace)
	requireNoPending(t, record)
	if inputs, ok := record["inputs"].(map[string]any); !ok || inputs["evidence"] != "replacement" {
		t.Fatalf("replacement status.reconciliation.inputs = %#v", record["inputs"])
	}
	assertNoLegacyJournalConfigMaps(t, env.admin, testNamespace)

	if _, err := journal.Open(ctx, &model.Pass{
		RenderInput:  model.RenderInput{UID: oldUID, Namespace: testNamespace},
		Installation: newLive,
		Client:       env.operator,
	}); err == nil {
		t.Fatal("journal.Open accepted a pass bound to the old Installation UID")
	}
	reopened := openTestJournal(ctx, t, env.operator, newLive, testNamespace)
	if !reopened.Exists || reopened.State.InstallationUID != newUID ||
		reopened.State.Inputs["evidence"] != "replacement" {
		t.Fatalf("reopened replacement checkpoint = exists=%v uid=%q inputs=%#v",
			reopened.Exists, reopened.State.InstallationUID, reopened.State.Inputs)
	}
}
