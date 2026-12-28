//go:build integration

package integration

import (
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestInstallationAdmissionPolicy(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()

	t.Run("adopt config import requires the operator identity", func(t *testing.T) {
		for _, config := range []map[string]any{testConfig(testNamespace), {}} {
			obj := adoptInstallation()
			obj.Object["spec"].(map[string]any)["config"] = config
			err := env.admin.Create(ctx, obj, client.DryRunAll)
			requirePolicyDenied(t, err, policyInstallation, "ConfigImportRequired")
		}

		adopt := adoptInstallation()
		if err := env.admin.Create(ctx, adopt); err != nil {
			t.Fatalf("create Adopt Installation without config: %v", err)
		}
		if adopt.GetUID() == "" {
			t.Fatal("Adopt Installation has no API-assigned UID")
		}

		live := getTestInstallation(ctx, t, env.admin)
		config := testConfig(testNamespace)
		if err := unstructured.SetNestedMap(live.Object, config, "spec", "config"); err != nil {
			t.Fatal(err)
		}
		err := env.admin.Update(ctx, live.DeepCopy(), client.DryRunAll)
		requirePolicyDenied(t, err, policyInstallation, "ConfigImportRequired")

		configImport := map[string]any{
			"phase":        "Pending",
			"helmRevision": int64(2),
			"sourceHash":   strings.Repeat("a", 64),
			"configHash":   strings.Repeat("b", 64),
		}
		live = getTestInstallation(ctx, t, env.operator)
		store := openTestJournal(ctx, t, env.operator, live, testNamespace)
		store.State.Adoption = map[string]any{"configImport": configImport}
		if err := store.Save(ctx); err != nil {
			t.Fatalf("store pending adoption configImport: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		record := requireReconciliationIdentity(t, live, testNamespace)
		if !reflect.DeepEqual(record["adoption"], map[string]any{"configImport": configImport}) {
			t.Fatalf("pending status.reconciliation.adoption = %#v", record["adoption"])
		}

		if err := unstructured.SetNestedMap(live.Object, config, "spec", "config"); err != nil {
			t.Fatal(err)
		}
		generation := live.GetGeneration()
		if err := env.operator.Update(ctx, live); err != nil {
			t.Fatalf("Operator import of Adopt config was rejected: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		if live.GetGeneration() <= generation {
			t.Fatalf("Operator config import did not advance generation: before=%d after=%d", generation, live.GetGeneration())
		}
		gotNamespace, found, err := unstructured.NestedString(live.Object, "spec", "config", "namespace")
		if err != nil || !found || gotNamespace != testNamespace {
			t.Fatalf("imported config.namespace = %q found=%v err=%v", gotNamespace, found, err)
		}

		store = openTestJournal(ctx, t, env.operator, live, testNamespace)
		configImport["phase"] = "Succeeded"
		store.State.Adoption["configImport"] = configImport
		if err := store.Save(ctx); err != nil {
			t.Fatalf("store succeeded adoption configImport: %v", err)
		}
		live = getTestInstallation(ctx, t, env.operator)
		publicAdoption := map[string]any{
			"phase":        "Paused",
			"configImport": configImport,
		}
		if err := unstructured.SetNestedMap(live.Object, publicAdoption, "status", "adoption"); err != nil {
			t.Fatal(err)
		}
		if err := env.operator.Status().Update(ctx, live); err != nil {
			t.Fatalf("publish public adoption status: %v", err)
		}

		live = getTestInstallation(ctx, t, env.admin)
		record = requireReconciliationIdentity(t, live, testNamespace)
		if !reflect.DeepEqual(record["adoption"], map[string]any{"configImport": configImport}) {
			t.Fatalf("succeeded status.reconciliation.adoption = %#v", record["adoption"])
		}
		publicReadBack, found, err := unstructured.NestedMap(live.Object, "status", "adoption")
		if err != nil || !found || !reflect.DeepEqual(publicReadBack, publicAdoption) {
			t.Fatalf("status.adoption = %#v found=%v err=%v, want %#v", publicReadBack, found, err, publicAdoption)
		}

		env.warnings.reset()
		if err := env.admin.Delete(ctx, live,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("delete settled Adopt Installation: %v", err)
		}
		requireNetworkWarning(t, env.warnings)
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
			t.Fatalf("deleted Adopt Installation Get error = %v, want NotFound", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("failed Adopt diagnostic status preserves uninstall safeguards", func(t *testing.T) {
		failed := adoptInstallation()
		if err := env.admin.Create(ctx, failed); err != nil {
			t.Fatalf("create failed Adopt request: %v", err)
		}
		live := getTestInstallation(ctx, t, env.admin)
		if err := unstructured.SetNestedMap(live.Object, map[string]any{
			"phase":  "ImportFailed",
			"reason": "ConfigImportFailed",
		}, "status", "adoption"); err != nil {
			t.Fatal(err)
		}
		if err := env.operator.Status().Update(ctx, live); err != nil {
			t.Fatalf("record diagnostic failed Adopt status: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		if phase, _, _ := unstructured.NestedString(live.Object, "status", "adoption", "phase"); phase != "ImportFailed" {
			t.Fatalf("diagnostic adoption phase = %q, want ImportFailed", phase)
		}
		if reason, _, _ := unstructured.NestedString(live.Object, "status", "adoption", "reason"); reason != "ConfigImportFailed" {
			t.Fatalf("diagnostic adoption reason = %q, want ConfigImportFailed", reason)
		}
		if _, found, _ := unstructured.NestedFieldNoCopy(live.Object, "status", "reconciliation"); found || len(live.GetFinalizers()) != 0 {
			t.Fatalf("failed Adopt request is not read-only diagnostic state: finalizers=%v status=%#v", live.GetFinalizers(), live.Object["status"])
		}

		env.warnings.reset()
		err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll)
		requirePolicyDenied(t, err, policyInstallation, "ProtectedNetworkUninstall")
		requireNetworkWarning(t, env.warnings)

		env.warnings.reset()
		if err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized delete of diagnostic failed Adopt request was rejected: %v", err)
		}
		requireNetworkWarning(t, env.warnings)
		if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
			t.Fatal("dry-run authorized delete changed the diagnostic failed Adopt request")
		}

		live = getTestInstallation(ctx, t, env.operator)
		store := openTestJournal(ctx, t, env.operator, live, testNamespace)
		store.State.Pending = &model.Intent{
			Key:    "Deployment/" + testNamespace + "/ovn-central1",
			Action: "update",
		}
		if err := store.Save(ctx); err != nil {
			t.Fatalf("save pending intent with diagnostic status: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		requirePending(t, requireReconciliationIdentity(t, live, testNamespace))
		if phase, _, _ := unstructured.NestedString(live.Object, "status", "adoption", "phase"); phase != "ImportFailed" {
			t.Fatalf("pending status save lost diagnostic adoption phase: %q", phase)
		}

		env.warnings.reset()
		err = env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		requirePolicyDenied(t, err, policyInstallation, "PendingNetworkAction")
		requireNetworkWarning(t, env.warnings)
		if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
			t.Fatal("rejected pending deletion set deletionTimestamp")
		}

		live = getTestInstallation(ctx, t, env.operator)
		clearStore := openTestJournal(ctx, t, env.operator, live, testNamespace)
		clearStore.State.Pending = nil
		if err := clearStore.Save(ctx); err != nil {
			t.Fatalf("clear pending intent with diagnostic status: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		requireNoPending(t, requireReconciliationIdentity(t, live, testNamespace))
		env.warnings.reset()
		if err := env.admin.Delete(ctx, live,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("delete failed Adopt request after clearing pending: %v", err)
		}
		requireNetworkWarning(t, env.warnings)
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
			t.Fatalf("deleted failed Adopt request Get error = %v, want NotFound", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	installation := freshInstallation(model.Name, testConfig(testNamespace), []string{model.Finalizer})
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatalf("create fresh Installation: %v", err)
	}
	if installation.GetUID() == "" {
		t.Fatal("fresh Installation has no API-assigned UID")
	}

	t.Run("ordinary administration update is allowed", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.admin)
		if err := unstructured.SetNestedField(live.Object, int64(4), "spec", "config", "global", "logging", "level"); err != nil {
			t.Fatal(err)
		}
		generation := live.GetGeneration()
		if err := env.admin.Update(ctx, live); err != nil {
			t.Fatalf("ordinary administration update was rejected: %v", err)
		}
		if live.GetGeneration() <= generation {
			t.Fatalf("accepted update did not advance generation: before=%d after=%d", generation, live.GetGeneration())
		}
	})

	t.Run("protected uninstall options without operator", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.admin)
		deletes := []struct {
			name string
			opts []client.DeleteOption
		}{
			{name: "missing explicit options", opts: []client.DeleteOption{client.DryRunAll}},
			{name: "zero grace without propagation", opts: []client.DeleteOption{client.DryRunAll, client.GracePeriodSeconds(0)}},
			{name: "positive grace", opts: []client.DeleteOption{
				client.DryRunAll, client.GracePeriodSeconds(1), client.PropagationPolicy(metav1.DeletePropagationBackground),
			}},
			{name: "foreground propagation", opts: []client.DeleteOption{
				client.DryRunAll, client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationForeground),
			}},
			{name: "orphan propagation", opts: []client.DeleteOption{
				client.DryRunAll, client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationOrphan),
			}},
		}
		for _, tc := range deletes {
			t.Run(tc.name, func(t *testing.T) {
				env.warnings.reset()
				err := env.admin.Delete(ctx, live.DeepCopy(), tc.opts...)
				requirePolicyDenied(t, err, policyInstallation, "ProtectedNetworkUninstall")
				requireNetworkWarning(t, env.warnings)
			})
		}
		stillLive := getTestInstallation(ctx, t, env.admin)
		if stillLive.GetDeletionTimestamp() != nil {
			t.Fatal("rejected protected delete set deletionTimestamp")
		}
	})

	t.Run("unmanaged is denied while managed authorized delete is allowed", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.admin)
		if err := unstructured.SetNestedField(live.Object, "Unmanaged", "spec", "managementState"); err != nil {
			t.Fatal(err)
		}
		if err := env.admin.Update(ctx, live); err != nil {
			t.Fatalf("switch Installation to Unmanaged: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		env.warnings.reset()
		err := env.admin.Delete(ctx, live, client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		requirePolicyDenied(t, err, policyInstallation, "ManagementStateUnmanaged")
		requireNetworkWarning(t, env.warnings)

		live = getTestInstallation(ctx, t, env.admin)
		if err := unstructured.SetNestedField(live.Object, "Managed", "spec", "managementState"); err != nil {
			t.Fatal(err)
		}
		if err := env.admin.Update(ctx, live); err != nil {
			t.Fatalf("switch Installation back to Managed: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		env.warnings.reset()
		if err := env.admin.Delete(ctx, live, client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized zero-grace background delete dry-run was rejected: %v", err)
		}
		requireNetworkWarning(t, env.warnings)
		if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
			t.Fatal("dry-run delete set deletionTimestamp")
		}
	})
}

func TestPendingActionBlocksInstallationDeletion(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	installation := freshInstallation(model.Name, testConfig(testNamespace), []string{model.Finalizer})
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatalf("create Installation: %v", err)
	}

	t.Run("invalid or missing operator journal blocks uninstall", func(t *testing.T) {
		for _, tc := range []struct {
			name, reason string
			status       map[string]any
		}{
			{
				name:   "wrong reconciliation UID",
				reason: "InvalidOperatorJournal",
				status: map[string]any{"reconciliation": map[string]any{
					"installationUID": "wrong-uid",
					"namespace":       testNamespace,
				}},
			},
			{
				name:   "network evidence without reconciliation",
				reason: "InvalidOperatorJournal",
				status: map[string]any{"appliedRevision": int64(1)},
			},
			{
				name:   "wrong reconciliation UID with adoptionPending",
				reason: "PendingNetworkAction",
				status: map[string]any{"reconciliation": map[string]any{
					"installationUID": "wrong-uid",
					"namespace":       testNamespace,
					"adoptionPending": true,
				}},
			},
			{
				name:   "wrong reconciliation UID with pending action",
				reason: "PendingNetworkAction",
				status: map[string]any{"reconciliation": map[string]any{
					"installationUID": "wrong-uid",
					"namespace":       testNamespace,
					"pending": map[string]any{
						"key":    "Service/" + testNamespace + "/probe",
						"action": "update",
					},
				}},
			},
		} {
			live := getTestInstallation(ctx, t, env.operator)
			if err := unstructured.SetNestedMap(live.Object, tc.status, "status"); err != nil {
				t.Fatal(err)
			}
			if err := env.operator.Status().Update(ctx, live); err != nil {
				t.Fatalf("%s: set status: %v", tc.name, err)
			}
			live = getTestInstallation(ctx, t, env.admin)
			env.warnings.reset()
			err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
				client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
			requirePolicyDenied(t, err, policyInstallation, tc.reason)
			requireNetworkWarning(t, env.warnings)
			if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
				t.Fatalf("%s: rejected deletion set deletionTimestamp", tc.name)
			}
		}
		live := getTestInstallation(ctx, t, env.operator)
		if err := unstructured.SetNestedMap(live.Object, map[string]any{}, "status"); err != nil {
			t.Fatal(err)
		}
		if err := env.operator.Status().Update(ctx, live); err != nil {
			t.Fatalf("restore empty status: %v", err)
		}
	})

	live := getTestInstallation(ctx, t, env.operator)
	store := openTestJournal(ctx, t, env.operator, live, testNamespace)
	if store.Exists {
		t.Fatal("fresh Installation unexpectedly has a reconciliation checkpoint")
	}
	store.State.Inputs = map[string]any{"evidence": "original"}
	store.State.Pending = &model.Intent{
		Key:    "Deployment/" + testNamespace + "/ovn-central1",
		Action: "update",
	}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("save pending reconciliation state: %v", err)
	}

	live = getTestInstallation(ctx, t, env.admin)
	record := requireReconciliationIdentity(t, live, testNamespace)
	requirePending(t, record)
	pending, _, err := unstructured.NestedMap(record, "pending")
	if err != nil {
		t.Fatal(err)
	}
	if pending["key"] != "Deployment/"+testNamespace+"/ovn-central1" || pending["action"] != "update" {
		t.Fatalf("status.reconciliation.pending = %#v", pending)
	}

	env.warnings.reset()
	err = env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
		client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
	requirePolicyDenied(t, err, policyInstallation, "PendingNetworkAction")
	requireNetworkWarning(t, env.warnings)
	if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
		t.Fatal("rejected deletion set deletionTimestamp")
	}

	live = getTestInstallation(ctx, t, env.operator)
	clearStore := openTestJournal(ctx, t, env.operator, live, testNamespace)
	if clearStore.State.Pending == nil {
		t.Fatalf("opened reconciliation state lost pending intent: %#v", clearStore.State.Pending)
	}
	clearStore.State.Pending = nil
	if err := clearStore.Save(ctx); err != nil {
		t.Fatalf("clear pending reconciliation state: %v", err)
	}
	live = getTestInstallation(ctx, t, env.admin)
	record = requireReconciliationIdentity(t, live, testNamespace)
	requireNoPending(t, record)
	if inputs, ok := record["inputs"].(map[string]any); !ok || inputs["evidence"] != "original" {
		t.Fatalf("status.reconciliation.inputs = %#v, want preserved evidence", record["inputs"])
	}

	env.warnings.reset()
	if err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
		client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatalf("delete after clearing pending action failed: %v", err)
	}
	requireNetworkWarning(t, env.warnings)
	if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
		t.Fatal("dry-run delete set deletionTimestamp")
	}

	t.Run("derived adoptionPending blocks authorized delete until checkpoint settles", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.operator)
		store := openTestJournal(ctx, t, env.operator, live, testNamespace)
		store.State.Pending = nil
		store.State.Adoption = map[string]any{
			"lastCheckpoint":       "ScalePending",
			"sharedReplicasTarget": int64(2),
			"scaleWriteStarted":    true,
			"transferStarted":      true,
			"networkWriteStarted":  true,
		}
		if err := store.Save(ctx); err != nil {
			t.Fatalf("save unsettled adoption checkpoint: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		record := requireReconciliationIdentity(t, live, testNamespace)
		requireNoPending(t, record)
		if adoptionPending, found, err := unstructured.NestedBool(record, "adoptionPending"); err != nil || !found || !adoptionPending {
			t.Fatalf("status.reconciliation.adoptionPending = %v found=%v err=%v, want true", adoptionPending, found, err)
		}
		adoption, found, err := unstructured.NestedMap(record, "adoption")
		if err != nil || !found || adoption["lastCheckpoint"] != "ScalePending" ||
			adoption["sharedReplicasTarget"] != int64(2) || adoption["scaleWriteStarted"] != true ||
			adoption["transferStarted"] != true || adoption["networkWriteStarted"] != true {
			t.Fatalf("status.reconciliation.adoption = %#v found=%v err=%v", adoption, found, err)
		}

		env.warnings.reset()
		err = env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		requirePolicyDenied(t, err, policyInstallation, "PendingNetworkAction")
		requireNetworkWarning(t, env.warnings)
		if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
			t.Fatal("rejected adoptionPending deletion set deletionTimestamp")
		}

		live = getTestInstallation(ctx, t, env.operator)
		store = openTestJournal(ctx, t, env.operator, live, testNamespace)
		store.State.Adoption = map[string]any{
			"lastCheckpoint":       "ComponentsReady",
			"sharedReplicasTarget": int64(2),
			"transferStarted":      true,
			"networkWriteStarted":  true,
		}
		if err := store.Save(ctx); err != nil {
			t.Fatalf("save settled adoption checkpoint: %v", err)
		}
		live = getTestInstallation(ctx, t, env.admin)
		record = requireReconciliationIdentity(t, live, testNamespace)
		requireNoPending(t, record)
		if value, found, err := unstructured.NestedBool(record, "adoptionPending"); err != nil || found {
			t.Fatalf("settled status.reconciliation.adoptionPending = %v found=%v err=%v, want absent", value, found, err)
		}
		adoption, found, err = unstructured.NestedMap(record, "adoption")
		if err != nil || !found || adoption["lastCheckpoint"] != "ComponentsReady" {
			t.Fatalf("settled status.reconciliation.adoption = %#v found=%v err=%v", adoption, found, err)
		}
		if _, found := adoption["scaleWriteStarted"]; found {
			t.Fatalf("settled status.reconciliation.adoption retained scaleWriteStarted: %#v", adoption)
		}

		env.warnings.reset()
		if err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized delete after adoption checkpoint settled failed: %v", err)
		}
		requireNetworkWarning(t, env.warnings)
		if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
			t.Fatal("settled dry-run delete set deletionTimestamp")
		}
	})
}

func TestCollectionDeletionDeniedWithoutOperatorRunning(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	installation := freshInstallation(model.Name, testConfig(testNamespace), []string{model.Finalizer})
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatalf("create Installation: %v", err)
	}
	pods := &corev1.PodList{}
	if err := env.admin.List(ctx, pods, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list operator namespace Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("unexpected Pods in operator namespace without a running Operator: %#v", pods.Items)
	}

	// No Operator process is running: native admission rejects both collection
	// and ordinary named delete requests with the apiserver alone.
	t.Run("collection delete", func(t *testing.T) {
		env.warnings.reset()
		err := env.admin.DeleteAllOf(ctx, model.Installation(), client.DryRunAll)
		requirePolicyDenied(t, err, policyInstallation, "ProtectedNetworkUninstall")
		requireNetworkWarning(t, env.warnings)
	})
	t.Run("ordinary named delete", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.admin)
		env.warnings.reset()
		err := env.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll)
		requirePolicyDenied(t, err, policyInstallation, "ProtectedNetworkUninstall")
		requireNetworkWarning(t, env.warnings)
	})
	if current := getTestInstallation(ctx, t, env.admin); current.GetDeletionTimestamp() != nil {
		t.Fatal("rejected collection or ordinary delete set deletionTimestamp")
	}
}

func TestUnrelatedConfigMapWritesAllowed(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	for _, name := range []string{"unrelated-config", legacyRecordName} {
		t.Run(name, func(t *testing.T) {
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
				Data:       map[string]string{"purpose": "operator-state-removed"},
			}
			if err := env.admin.Create(ctx, configMap); err != nil {
				t.Fatalf("create ConfigMap %s: %v", name, err)
			}
			configMap.Data["updated"] = "true"
			if err := env.admin.Update(ctx, configMap); err != nil {
				t.Fatalf("update ConfigMap %s: %v", name, err)
			}

			env.warnings.reset()
			if err := env.admin.Delete(ctx, configMap.DeepCopy(), client.DryRunAll); err != nil {
				t.Fatalf("dry-run delete ConfigMap %s: %v", name, err)
			}
			if hasNetworkWarning(env.warnings) {
				t.Fatalf("ConfigMap delete emitted network warning: %v", env.warnings.snapshot())
			}
			live := &corev1.ConfigMap{}
			if err := env.admin.Get(ctx, client.ObjectKeyFromObject(configMap), live); err != nil {
				t.Fatalf("dry-run delete removed ConfigMap %s: %v", name, err)
			}
			if err := env.admin.Delete(ctx, live); err != nil {
				t.Fatalf("delete ConfigMap %s: %v", name, err)
			}
			if err := env.admin.Get(ctx, client.ObjectKeyFromObject(configMap), live); !apierrors.IsNotFound(err) {
				t.Fatalf("deleted ConfigMap %s Get error = %v, want NotFound", name, err)
			}
		})
	}
}

func TestMemberAdmissionPolicy(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	installation := freshInstallation(model.Name, testConfig(testNamespace), []string{model.Finalizer})
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatalf("create Installation: %v", err)
	}
	installationUID := installation.GetUID()

	member := testMember(model.SlotName(0), installationUID, "node-a")
	err := env.admin.Create(ctx, member, client.DryRunAll)
	requirePolicyDenied(t, err, policyMember, "MemberManagedByOperator")
	if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, model.Member()); !apierrors.IsNotFound(err) {
		t.Fatalf("rejected Member create persisted: %v", err)
	}

	orphan := testMember(model.SlotName(1), installationUID, "node-a")
	if err := env.operator.Create(ctx, orphan); err != nil {
		t.Fatalf("Operator create Central Member: %v", err)
	}

	if err := env.operator.Create(ctx, member); err != nil {
		t.Fatalf("Operator create Central Member: %v", err)
	}
	liveMember := model.Member()
	if err := env.admin.Get(ctx, client.ObjectKey{Name: member.GetName()}, liveMember); err != nil {
		t.Fatal(err)
	}
	if !metav1.IsControlledBy(liveMember, getTestInstallation(ctx, t, env.admin)) {
		t.Fatal("Operator-created Member is not controlled by the Installation")
	}

	t.Run("member ownership and UID must match the parent", func(t *testing.T) {
		wrongRef := testMember(model.SlotName(2), installationUID, "node-a")
		if err := unstructured.SetNestedField(wrongRef.Object, "stale-uid", "spec", "installationRef", "uid"); err != nil {
			t.Fatal(err)
		}
		err := env.operator.Create(ctx, wrongRef, client.DryRunAll)
		requirePolicyDenied(t, err, policyMember, "InvalidCentralMember")
	})

	t.Run("administrator may change only nodeName", func(t *testing.T) {
		if err := unstructured.SetNestedField(liveMember.Object, "node-b", "spec", "nodeName"); err != nil {
			t.Fatal(err)
		}
		if err := env.admin.Update(ctx, liveMember); err != nil {
			t.Fatalf("administrator nodeName-only Member update was rejected: %v", err)
		}
		liveMember = model.Member()
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, liveMember); err != nil {
			t.Fatal(err)
		}

		noOwner := liveMember.DeepCopy()
		noOwner.SetOwnerReferences(nil)
		err := env.admin.Update(ctx, noOwner, client.DryRunAll)
		requirePolicyDenied(t, err, policyMember, "InvalidCentralMember")

		extraFinalizer := liveMember.DeepCopy()
		extraFinalizer.SetFinalizers([]string{"example.test/hold"})
		err = env.admin.Update(ctx, extraFinalizer, client.DryRunAll)
		requirePolicyDenied(t, err, policyMember, "InvalidCentralMember")

		wrongRef := liveMember.DeepCopy()
		if err := unstructured.SetNestedField(wrongRef.Object, "foreign", "spec", "installationRef", "uid"); err != nil {
			t.Fatal(err)
		}
		err = env.admin.Update(ctx, wrongRef, client.DryRunAll)
		requireAPIRejected(t, err, "installationRef is immutable")
	})

	t.Run("only the operator may delete members", func(t *testing.T) {
		env.warnings.reset()
		err := env.admin.DeleteAllOf(ctx, model.Member(), client.DryRunAll)
		requirePolicyDenied(t, err, policyMemberDelete, "MemberProtected")

		env.warnings.reset()
		err = env.admin.Delete(ctx, liveMember.DeepCopy(), client.DryRunAll)
		requirePolicyDeniedAny(t, err, []string{policyMember, policyMemberDelete}, "MemberManagedByOperator")
		if hasNetworkWarning(env.warnings) {
			t.Fatalf("Member delete emitted network warning: %v", env.warnings.snapshot())
		}
		if err := env.operator.Delete(ctx, liveMember.DeepCopy(), client.DryRunAll); err != nil {
			t.Fatalf("Operator Member delete dry-run was rejected: %v", err)
		}
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, model.Member()); err != nil {
			t.Fatalf("dry-run Member delete removed object: %v", err)
		}
	})

	t.Run("member placement is frozen while the Installation is deleting", func(t *testing.T) {
		live := getTestInstallation(ctx, t, env.admin)
		env.warnings.reset()
		if err := env.admin.Delete(ctx, live,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized Installation delete: %v", err)
		}
		requireNetworkWarning(t, env.warnings)

		member := model.Member()
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, member); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(member.Object, "node-c", "spec", "nodeName"); err != nil {
			t.Fatal(err)
		}
		err := env.admin.Update(ctx, member, client.DryRunAll)
		requirePolicyDenied(t, err, policyMember, "")
	})

	t.Run("member deletion does not depend on parent parameters", func(t *testing.T) {
		if err := env.operator.Delete(ctx, liveMember); err != nil {
			t.Fatalf("Operator delete Member during uninstall: %v", err)
		}
		parent := getTestInstallation(ctx, t, env.operator)
		parent.SetFinalizers(nil)
		if err := env.operator.Update(ctx, parent); err != nil {
			t.Fatalf("clear test Installation finalizer: %v", err)
		}
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
			t.Fatalf("Installation after finalizer removal: %v", err)
		}

		liveOrphan := model.Member()
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(1)}, liveOrphan); err != nil {
			t.Fatal(err)
		}
		err := env.admin.Delete(ctx, liveOrphan.DeepCopy(), client.DryRunAll)
		requirePolicyDeniedAny(t, err, []string{policyMember, policyMemberDelete}, "MemberManagedByOperator")
		if err := env.operator.Delete(ctx, liveOrphan.DeepCopy(), client.DryRunAll); err != nil {
			t.Fatalf("Operator delete Member without parent dry-run: %v", err)
		}
		if err := env.operator.Delete(ctx, liveOrphan); err != nil {
			t.Fatalf("Operator delete Member without parent: %v", err)
		}
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(1)}, model.Member()); !apierrors.IsNotFound(err) {
			t.Fatalf("orphan Member delete Get error = %v, want NotFound", err)
		}
	})
}

func TestStatusAdmissionPolicy(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	installation := freshInstallation(model.Name, testConfig(testNamespace), nil)
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatalf("create Installation: %v", err)
	}

	live := getTestInstallation(ctx, t, env.operator)
	store := openTestJournal(ctx, t, env.operator, live, testNamespace)
	store.State.Inputs = map[string]any{"evidence": "status-test"}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Operator save reconciliation status: %v", err)
	}
	live = getTestInstallation(ctx, t, env.admin)
	record := requireReconciliationIdentity(t, live, testNamespace)
	requireNoPending(t, record)

	t.Run("slot and move reference schema constraints", func(t *testing.T) {
		for _, tc := range []struct{ slot, refName, reject string }{
			{"", "", ""},
			{"central-2", "central-2", ""},
			{"central-3", "", "reconciliation.activeSlot"},
			{"central-0", "central-3", "reconciliation.moveRef.name"},
		} {
			obj := live.DeepCopy()
			reconciliation := map[string]any{
				"installationUID": string(live.GetUID()),
				"namespace":       testNamespace,
				"activeSlot":      tc.slot,
			}
			if tc.refName != "" {
				reconciliation["moveRef"] = map[string]any{
					"name": tc.refName, "uid": "slot-uid", "digest": strings.Repeat("a", 64),
				}
			}
			if err := unstructured.SetNestedMap(obj.Object, reconciliation, "status", "reconciliation"); err != nil {
				t.Fatal(err)
			}
			err := env.operator.Status().Update(ctx, obj, client.DryRunAll)
			if tc.reject == "" {
				if err != nil {
					t.Fatalf("slot %q ref %q: %v", tc.slot, tc.refName, err)
				}
				continue
			}
			requireAPIRejected(t, err, tc.reject)
		}
	})

	t.Run("administrator cannot tamper Installation status", func(t *testing.T) {
		tampered := live.DeepCopy()
		if err := unstructured.SetNestedField(tampered.Object, "tampered", "status", "operatorVersion"); err != nil {
			t.Fatal(err)
		}
		err := env.admin.Status().Update(ctx, tampered, client.DryRunAll)
		requirePolicyDenied(t, err, policyStatus, "")
		current := getTestInstallation(ctx, t, env.admin)
		if got, _, _ := unstructured.NestedString(current.Object, "status", "operatorVersion"); got != "" {
			t.Fatalf("admin status tampering persisted operatorVersion %q", got)
		}
		if !reflect.DeepEqual(installationReconciliation(t, current), record) {
			t.Fatal("admin status tampering changed status.reconciliation")
		}
	})

	t.Run("spec update preserves status", func(t *testing.T) {
		current := getTestInstallation(ctx, t, env.admin)
		if err := unstructured.SetNestedField(current.Object, int64(4), "spec", "config", "global", "logging", "level"); err != nil {
			t.Fatal(err)
		}
		generation := current.GetGeneration()
		if err := env.admin.Update(ctx, current); err != nil {
			t.Fatalf("ordinary spec update was rejected: %v", err)
		}
		current = getTestInstallation(ctx, t, env.admin)
		if current.GetGeneration() <= generation {
			t.Fatalf("spec update did not advance generation: before=%d after=%d", generation, current.GetGeneration())
		}
		if !reflect.DeepEqual(installationReconciliation(t, current), record) {
			t.Fatal("spec update changed status.reconciliation")
		}
	})

	t.Run("Member status is protected as well", func(t *testing.T) {
		member := testMember(model.SlotName(0), live.GetUID(), "node-a")
		if err := env.operator.Create(ctx, member); err != nil {
			t.Fatalf("Operator create Member: %v", err)
		}
		liveMember := model.Member()
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, liveMember); err != nil {
			t.Fatal(err)
		}
		tampered := liveMember.DeepCopy()
		if err := unstructured.SetNestedField(tampered.Object, "Ready", "status", "phase"); err != nil {
			t.Fatal(err)
		}
		err := env.admin.Status().Update(ctx, tampered, client.DryRunAll)
		requirePolicyDenied(t, err, policyStatus, "")
		current := model.Member()
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, current); err != nil {
			t.Fatal(err)
		}
		if phase, _, _ := unstructured.NestedString(current.Object, "status", "phase"); phase != "" {
			t.Fatalf("admin Member status tampering persisted phase %q", phase)
		}

		if err := unstructured.SetNestedField(current.Object, "Pending", "status", "phase"); err != nil {
			t.Fatal(err)
		}
		if err := env.operator.Status().Update(ctx, current); err != nil {
			t.Fatalf("Operator Member status update was rejected: %v", err)
		}
		if err := env.admin.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, current); err != nil {
			t.Fatal(err)
		}
		if phase, _, _ := unstructured.NestedString(current.Object, "status", "phase"); phase != "Pending" {
			t.Fatalf("Operator Member status phase = %q, want Pending", phase)
		}
	})

	t.Run("operator status updates still succeed after rejected tampering", func(t *testing.T) {
		fresh := getTestInstallation(ctx, t, env.operator)
		next := openTestJournal(ctx, t, env.operator, fresh, testNamespace)
		if next.State.Inputs == nil {
			next.State.Inputs = map[string]any{}
		}
		next.State.Inputs["afterRejectedTamper"] = "allowed"
		if err := next.Save(ctx); err != nil {
			t.Fatalf("Operator status update after rejected tampering: %v", err)
		}
		fresh = getTestInstallation(ctx, t, env.admin)
		record = requireReconciliationIdentity(t, fresh, testNamespace)
		inputs, ok := record["inputs"].(map[string]any)
		if !ok || inputs["afterRejectedTamper"] != "allowed" {
			t.Fatalf("status.reconciliation.inputs = %#v", record["inputs"])
		}
	})
}
