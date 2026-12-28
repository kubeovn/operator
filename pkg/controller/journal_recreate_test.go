package controller

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	legacyRecordName         = "kube-ovn-operator-applied-config"
	legacyAdoptionPlanPrefix = "kube-ovn-operator-plan-"
	legacyAdoptionPlanLabel  = "operator.kubeovn.io/adoption-plan"
)

func reconciliationFor(t *testing.T, install *unstructured.Unstructured) map[string]any {
	t.Helper()
	raw, found, err := unstructured.NestedMap(install.Object, "status", "reconciliation")
	if err != nil {
		t.Fatalf("read Installation status.reconciliation: %v", err)
	}
	if !found {
		t.Fatalf("Installation status.reconciliation is missing: %#v", install.Object["status"])
	}
	return raw
}

func copyJSONMap(t *testing.T, source map[string]any) map[string]any {
	t.Helper()
	if source == nil {
		return nil
	}
	return runtime.DeepCopyJSON(source)
}

func assertNoJournalConfigMaps(t *testing.T, c client.Client) {
	t.Helper()
	configMaps := &corev1.ConfigMapList{}
	if err := c.List(t.Context(), configMaps); err != nil {
		t.Fatalf("list ConfigMaps: %v", err)
	}
	for _, configMap := range configMaps.Items {
		if strings.HasPrefix(configMap.Name, legacyRecordName) ||
			strings.HasPrefix(configMap.Name, legacyAdoptionPlanPrefix) ||
			configMap.Labels[legacyAdoptionPlanLabel] == "true" ||
			configMap.Data["plan.json"] != "" {
			t.Fatalf("operator state ConfigMap %s/%s exists", configMap.Namespace, configMap.Name)
		}
	}
}

func countJSONKey(value any, key string) int {
	switch typed := value.(type) {
	case map[string]any:
		count := 0
		for field, item := range typed {
			if field == key {
				count++
			}
			count += countJSONKey(item, key)
		}
		return count
	case []any:
		count := 0
		for _, item := range typed {
			count += countJSONKey(item, key)
		}
		return count
	default:
		return 0
	}
}

func assertPublicAdoptionWhitelist(t *testing.T, adoption map[string]any) {
	t.Helper()
	allowed := map[string]bool{
		"phase": true, "targetVersion": true, "sourceImageDigest": true, "targetImageDigest": true,
		"observedGeneration": true, "reason": true, "lastCheckpoint": true, "sharedReplicasTarget": true,
		"currentMember": true, "completedMembers": true, "detectedVersion": true, "driftSummary": true,
		"message": true, "configImport": true, "planHash": true,
	}
	for key := range adoption {
		if !allowed[key] {
			t.Fatalf("public status.adoption leaked %q: %#v", key, adoption[key])
		}
	}
	if configImport, ok := adoption["configImport"].(map[string]any); ok {
		allowedImport := map[string]bool{"phase": true, "helmRevision": true, "sourceHash": true, "configHash": true}
		for key := range configImport {
			if !allowedImport[key] {
				t.Fatalf("public status.adoption.configImport leaked %q: %#v", key, configImport[key])
			}
		}
	}
}

func TestRecreatedInstallationStartsWithFreshStatusState(t *testing.T) {
	ctx := t.Context()
	r, original := writerFixture(t)
	oldUID := original.GetUID()

	w := openPass(t, r, original)
	w.State.Inputs = map[string]any{"writer": "original"}
	w.State.Adoption["phase"] = "Paused"
	if err := w.Save(ctx); err != nil {
		t.Fatalf("save original status checkpoint: %v", err)
	}
	savedOriginal := installationFor(t, r.client)
	if got := reconciliationFor(t, savedOriginal)["installationUID"]; got != string(oldUID) {
		t.Fatalf("original checkpoint UID = %#v, want %q", got, oldUID)
	}
	assertNoJournalConfigMaps(t, r.client)

	if err := r.client.Delete(ctx, savedOriginal); err != nil {
		t.Fatalf("delete original Installation: %v", err)
	}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
		t.Fatalf("finish original uninstall: %v", err)
	}
	if err := r.client.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
		t.Fatalf("original Installation after uninstall: %v", err)
	}

	replacement := model.Installation()
	replacement.SetName(model.Name)
	replacement.Object["spec"] = map[string]any{"config": map[string]any{"namespace": "kube-system"}}
	if err := r.client.Create(ctx, replacement); err != nil {
		t.Fatalf("create replacement Installation: %v", err)
	}
	newUID := replacement.GetUID()
	if newUID == "" || newUID == oldUID {
		t.Fatalf("replacement UID = %q, want a new non-empty UID distinct from %q", newUID, oldUID)
	}

	next, err := r.open(ctx, replacement)
	if err != nil {
		t.Fatalf("open replacement after old Installation disappeared: %v", err)
	}
	if next.UID != newUID || next.State.InstallationUID != newUID || next.store.Exists {
		t.Fatalf("replacement pass = UID %q, state UID %q, exists=%t; want fresh state for %q",
			next.UID, next.State.InstallationUID, next.store.Exists, newUID)
	}
	if next.store.Namespace != "kube-system" {
		t.Fatalf("replacement namespace = %q, want kube-system", next.store.Namespace)
	}
	if next.State.Inputs != nil || next.State.Applied != nil || len(next.State.Adoption) != 0 || len(next.State.Inventory) != 0 {
		t.Fatalf("replacement inherited old state: %+v", next.State)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(replacement.Object, "status", "reconciliation"); found {
		t.Fatalf("replacement inherited old status checkpoint: %#v", replacement.Object["status"])
	}
	assertNoJournalConfigMaps(t, r.client)

	// A pass opened for the old UID must never overwrite the replacement.
	w.State.Inputs = map[string]any{"writer": "stale"}
	if err := w.Save(ctx); err == nil {
		t.Fatal("stale old-UID pass overwrote replacement Installation")
	}
	if current := installationFor(t, r.client); current.GetUID() != newUID {
		t.Fatalf("replacement UID changed to %q", current.GetUID())
	} else if _, found, _ := unstructured.NestedFieldNoCopy(current.Object, "status", "reconciliation"); found {
		t.Fatalf("stale save wrote replacement status: %#v", current.Object["status"])
	}

	next.State.Inputs = map[string]any{"writer": "replacement"}
	if err := next.Save(ctx); err != nil {
		t.Fatalf("save fresh replacement status checkpoint: %v", err)
	}
	current := installationFor(t, r.client)
	checkpoint := reconciliationFor(t, current)
	if checkpoint["installationUID"] != string(newUID) || checkpoint["namespace"] != "kube-system" {
		t.Fatalf("replacement checkpoint identity = %#v", checkpoint)
	}
	inputs, ok := checkpoint["inputs"].(map[string]any)
	if !ok || inputs["writer"] != "replacement" || inputs["writer"] == "original" {
		t.Fatalf("replacement checkpoint inputs = %#v", checkpoint["inputs"])
	}
	if _, ok := checkpoint["adoption"]; ok {
		t.Fatalf("replacement inherited original adoption: %#v", checkpoint["adoption"])
	}

	// The old pass still cannot replace the new checkpoint.
	w.State.Inputs = map[string]any{"writer": "stale-after"}
	if err := w.Save(ctx); err == nil {
		t.Fatal("stale old-UID pass overwrote replacement checkpoint")
	}
	current = installationFor(t, r.client)
	if inputs := reconciliationFor(t, current)["inputs"].(map[string]any); inputs["writer"] != "replacement" {
		t.Fatalf("replacement checkpoint overwritten: %#v", inputs)
	}

	reopened, err := r.open(ctx, current)
	if err != nil {
		t.Fatalf("restart after replacement checkpoint: %v", err)
	}
	if !reopened.store.Exists || reopened.State.InstallationUID != newUID || reopened.store.Namespace != "kube-system" {
		t.Fatalf("reopened replacement = exists %t, UID %q, namespace %q",
			reopened.store.Exists, reopened.State.InstallationUID, reopened.store.Namespace)
	}
	if inputs := reopened.State.Inputs; inputs["writer"] != "replacement" {
		t.Fatalf("reopened inputs = %#v", inputs)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestStatusCheckpointRejectsStaleResourceVersion(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	first := openPass(t, r, install)
	second := openPass(t, r, installationFor(t, r.client))
	firstBefore := installationFor(t, r.client)

	first.State.Inputs = map[string]any{"writer": "first"}
	if err := first.Save(ctx); err != nil {
		t.Fatalf("first Save() error = %v", err)
	}
	second.State.Inputs = map[string]any{"writer": "second"}
	if err := second.Save(ctx); !apierrors.IsConflict(err) {
		t.Fatalf("second Save() error = %v, want Conflict", err)
	}
	if second.Installation.GetResourceVersion() != firstBefore.GetResourceVersion() {
		t.Fatalf("failed Save() changed second pass resourceVersion %q -> %q",
			firstBefore.GetResourceVersion(), second.Installation.GetResourceVersion())
	}
	if second.store.Exists {
		t.Fatal("failed Save() marked a fresh store as existing")
	}
	if second.Status["reconciliation"] != nil {
		t.Fatalf("failed Save() populated pass reconciliation: %#v", second.Status["reconciliation"])
	}
	current := installationFor(t, r.client)
	if inputs := reconciliationFor(t, current)["inputs"].(map[string]any); inputs["writer"] != "first" {
		t.Fatalf("concurrent Save overwrote checkpoint: %#v", inputs)
	}
	if current.GetResourceVersion() == firstBefore.GetResourceVersion() {
		t.Fatal("successful Save() did not advance Installation resourceVersion")
	}

	recovered := openPass(t, r, current)
	if !recovered.store.Exists || recovered.State.Inputs["writer"] != "first" {
		t.Fatalf("recovered state = exists %t inputs %#v", recovered.store.Exists, recovered.State.Inputs)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestStatusCheckpointRestoresAdoptionNamespaceWithoutConfigMap(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	const importedNamespace = "kube-ovn"
	w := openPass(t, r, install)
	if w.store.Exists || w.store.Namespace != "kube-system" {
		t.Fatalf("fresh store = exists %t namespace %q", w.store.Exists, w.store.Namespace)
	}
	section(install.Object, "spec")["adoption"] = map[string]any{"mode": "Adopt"}
	w.Namespace = importedNamespace
	w.State.Inputs = map[string]any{"replicas": int64(1)}
	if err := w.Save(ctx); err != nil {
		t.Fatalf("first adoption save: %v", err)
	}
	if w.Namespace != importedNamespace || w.store.Namespace != importedNamespace {
		t.Fatalf("namespace after first save = pass %q store %q", w.Namespace, w.store.Namespace)
	}
	current := installationFor(t, r.client)
	if checkpoint := reconciliationFor(t, current); checkpoint["namespace"] != importedNamespace {
		t.Fatalf("checkpoint namespace = %#v, want %q", checkpoint["namespace"], importedNamespace)
	}

	restarted := openPass(t, r, current)
	if !restarted.store.Exists || restarted.store.Namespace != importedNamespace || restarted.Namespace != importedNamespace {
		t.Fatalf("restarted namespace = exists %t store %q pass %q",
			restarted.store.Exists, restarted.store.Namespace, restarted.Namespace)
	}
	if restarted.State.Inputs["replicas"] != int64(1) {
		t.Fatalf("restarted inputs = %#v", restarted.State.Inputs)
	}

	restarted.Namespace = "other-namespace"
	restarted.State.Inputs = map[string]any{"replicas": int64(3)}
	if err := restarted.Save(ctx); err == nil {
		t.Fatal("changed namespace after checkpoint creation was accepted")
	}
	after := installationFor(t, r.client)
	checkpoint := reconciliationFor(t, after)
	if checkpoint["namespace"] != importedNamespace ||
		checkpoint["inputs"].(map[string]any)["replicas"] != int64(1) {
		t.Fatalf("rejected namespace change rewrote checkpoint: %#v", checkpoint)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestStatusCheckpointPreservesPublicStatusAndRestarts(t *testing.T) {
	ctx := t.Context()
	r, _ := writerFixture(t)
	live := installationFor(t, r.client)
	live.Object["status"] = map[string]any{
		"currentVersion": "v1.18.0",
		"components": []any{
			map[string]any{"name": "kube-ovn-controller", "desired": int64(1), "ready": int64(1)},
		},
		"conditions": []any{
			map[string]any{"type": "Available", "status": "True", "reason": "AsExpected", "message": "ready"},
		},
	}
	if err := r.client.Status().Update(ctx, live); err != nil {
		t.Fatalf("seed public status: %v", err)
	}
	publicBefore := map[string]any{}
	live = installationFor(t, r.client)
	for _, key := range []string{"currentVersion", "components", "conditions"} {
		publicBefore[key] = copyJSONValue(t, live.Object["status"].(map[string]any)[key])
	}

	w := openPass(t, r, live)
	if w.store.Exists || w.store.Namespace != "kube-system" {
		t.Fatalf("fresh store = exists %t namespace %q", w.store.Exists, w.store.Namespace)
	}
	binding := model.Binding{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
		StorageID: "disk-a", StoragePath: "/var/lib/ovn",
		NBCID: "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid",
		StartupIPs: []string{"192.0.2.10"}, Mode: "seed",
	}
	w.State.Bindings = []model.Binding{binding}
	w.Bindings = w.State.Bindings
	w.State.Applied = &model.Snapshot{
		Revision: 2, TopologyRevision: 1,
		Config: map[string]any{"namespace": "kube-system", "workers": int64(3)}, ConfigHash: "config-hash",
		Bundle: contractBundle(), Bindings: w.State.Bindings,
	}
	managed, err := journal.Pack(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "operand", Namespace: "kube-system"},
		Data:       map[string]string{"key": "value"},
	})
	if err != nil {
		t.Fatal(err)
	}
	w.State.Inventory = map[string]model.Entry{
		"ConfigMap/kube-system/operand": {
			APIVersion: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "operand",
			UID: "operand-uid", Managed: managed, Retain: true,
		},
	}
	w.State.ActiveSlot = "central-0"
	w.State.Inputs = map[string]any{"large": int64(9007199254740993)}
	w.State.Upgrade["attemptId"] = "attempt-1"
	w.State.Progress["observed"] = int64(5)
	if err := w.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	assertNoJournalConfigMaps(t, r.client)

	current := installationFor(t, r.client)
	status := current.Object["status"].(map[string]any)
	for key, want := range publicBefore {
		if got := status[key]; !reflect.DeepEqual(got, want) {
			t.Fatalf("public status %s = %#v, want %#v", key, got, want)
		}
	}
	checkpoint := reconciliationFor(t, current)
	if w.Installation.GetResourceVersion() != current.GetResourceVersion() {
		t.Fatalf("pass Installation resourceVersion = %q, want %q",
			w.Installation.GetResourceVersion(), current.GetResourceVersion())
	}
	if synced, ok := w.Status["reconciliation"].(map[string]any); !ok || !reflect.DeepEqual(synced, checkpoint) {
		t.Fatalf("pass status reconciliation = %#v, want %#v", w.Status["reconciliation"], checkpoint)
	}
	if w.Status["currentVersion"] != "v1.18.0" {
		t.Fatalf("pass lost public status: %#v", w.Status)
	}
	for _, key := range []string{"state", "archive", "record", "move"} {
		if _, found := checkpoint[key]; found {
			t.Fatalf("checkpoint contains unexpected %q: %#v", key, checkpoint)
		}
	}
	if _, found := checkpoint["pending"]; found {
		t.Fatalf("checkpoint contains pending without intent: %#v", checkpoint["pending"])
	}
	if checkpoint["installationUID"] != string(current.GetUID()) || checkpoint["namespace"] != "kube-system" ||
		checkpoint["activeSlot"] != "central-0" {
		t.Fatalf("checkpoint identity = %#v", checkpoint)
	}
	if inputs := checkpoint["inputs"].(map[string]any); inputs["large"] != int64(9007199254740993) {
		t.Fatalf("checkpoint inputs = %#v", checkpoint["inputs"])
	}
	if progress := checkpoint["progress"].(map[string]any); progress["observed"] != int64(5) {
		t.Fatalf("checkpoint progress = %#v", checkpoint["progress"])
	}
	bindings, ok := checkpoint["bindings"].([]any)
	if !ok || len(bindings) != 1 {
		t.Fatalf("checkpoint bindings = %#v", checkpoint["bindings"])
	}
	wantBinding := map[string]any{
		"node": "node-a", "nodeUID": "node-a-uid", "address": "192.0.2.10",
		"storageID": "disk-a", "storagePath": "/var/lib/ovn",
		"nbCID": "nb-cid", "nbSID": "nb-sid", "sbCID": "sb-cid", "sbSID": "sb-sid",
		"startupIPs": []any{"192.0.2.10"}, "mode": "seed",
	}
	if !reflect.DeepEqual(bindings[0], wantBinding) {
		t.Fatalf("checkpoint binding = %#v, want %#v", bindings[0], wantBinding)
	}
	applied := checkpoint["applied"].(map[string]any)
	if applied["revision"] != int64(2) || applied["topologyRevision"] != int64(1) ||
		applied["configHash"] != "config-hash" || applied["bundle"] == nil || applied["bindings"] == nil {
		t.Fatalf("checkpoint applied = %#v", applied)
	}
	inventory := checkpoint["inventory"].(map[string]any)
	entry := inventory["ConfigMap/kube-system/operand"].(map[string]any)
	if entry["apiVersion"] != "v1" || entry["kind"] != "ConfigMap" || entry["uid"] != "operand-uid" || entry["retain"] != true {
		t.Fatalf("checkpoint inventory entry = %#v", entry)
	}
	packed, err := base64.StdEncoding.DecodeString(entry["managed"].(string))
	if err != nil {
		t.Fatalf("decode managed data: %v", err)
	}
	var rendered corev1.ConfigMap
	if err := journal.Unpack(packed, &rendered); err != nil || rendered.Name != "operand" || rendered.Data["key"] != "value" {
		t.Fatalf("unpack managed data: %v %#v", err, rendered)
	}

	// Restart from the status checkpoint only.
	restarted := openPass(t, r, current)
	if !restarted.store.Exists || restarted.store.Namespace != "kube-system" || restarted.Namespace != "kube-system" {
		t.Fatalf("restored store = exists %t namespace %q pass namespace %q",
			restarted.store.Exists, restarted.store.Namespace, restarted.Namespace)
	}
	if !reflect.DeepEqual(restarted.State.Bindings, []model.Binding{binding}) ||
		restarted.State.ActiveSlot != "central-0" ||
		restarted.State.Applied == nil || restarted.State.Applied.Revision != 2 ||
		restarted.State.Applied.TopologyRevision != 1 ||
		restarted.State.Applied.ConfigHash != "config-hash" ||
		restarted.State.Inputs["large"] != int64(9007199254740993) ||
		restarted.State.Inventory["ConfigMap/kube-system/operand"].UID != "operand-uid" ||
		restarted.State.Progress["observed"] != int64(5) {
		t.Fatalf("restored state = %#v", restarted.State)
	}
	// A no-op Save after restart must not rewrite status.
	before := installationFor(t, r.client).GetResourceVersion()
	if err := restarted.Save(ctx); err != nil {
		t.Fatalf("restart no-op Save() error = %v", err)
	}
	if after := installationFor(t, r.client).GetResourceVersion(); after != before {
		t.Fatalf("restart no-op Save() changed resourceVersion %q -> %q", before, after)
	}
}

func TestStatusCheckpointMissingEvidenceRequiresRecovery(t *testing.T) {
	cases := []struct {
		name   string
		status map[string]any
	}{
		{name: "applied revision", status: map[string]any{"appliedRevision": int64(1)}},
		{name: "current version", status: map[string]any{"currentVersion": "v1.18.0"}},
		{name: "bootstrap started", status: map[string]any{"bootstrap": map[string]any{"operandWriteStarted": true, "phase": "Applying"}}},
		{name: "adoption started", status: map[string]any{"adoption": map[string]any{"lastCheckpoint": "ApplyPending", "phase": "MigratingCentral"}}},
		{
			name: "adoption plan hash",
			status: map[string]any{
				"observedGeneration":      int64(1),
				"operatorVersion":         "v0.1.0",
				"desiredVersion":          "v1.18.0",
				"desiredTemplateRevision": "native-1",
				"conditions": []any{map[string]any{
					"type": "Progressing", "status": "False", "reason": "UnsupportedReleaseProfile", "message": "rejected",
				}},
				"adoption": map[string]any{"planHash": "plan-digest"},
			},
		},
		{name: "central observed", status: map[string]any{"central": map[string]any{"replicas": int64(1)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, _ := writerFixture(t)
			live := installationFor(t, r.client)
			live.Object["status"] = runtime.DeepCopyJSON(tc.status)
			if err := r.client.Status().Update(ctx, live); err != nil {
				t.Fatalf("seed populated status: %v", err)
			}
			before := installationFor(t, r.client)

			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
			if err == nil {
				t.Fatal("populated Installation without status.reconciliation was treated as fresh")
			}
			current := installationFor(t, r.client)
			if _, found, _ := unstructured.NestedFieldNoCopy(current.Object, "status", "reconciliation"); found {
				t.Fatalf("recovery created status.reconciliation: %#v", current.Object["status"])
			}
			currentStatus := current.Object["status"].(map[string]any)
			for key, value := range tc.status {
				if key == "conditions" || key == "bootstrap" {
					continue
				}
				if !reflect.DeepEqual(currentStatus[key], runtime.DeepCopyJSONValue(value)) {
					t.Fatalf("existing status %s = %#v, want preserved %#v", key, currentStatus[key], value)
				}
			}
			if tc.name == "bootstrap started" && str(currentStatus, "bootstrap", "phase") != "RecoveryRequired" {
				t.Fatalf("bootstrap recovery phase = %q, want RecoveryRequired", str(currentStatus, "bootstrap", "phase"))
			}
			checkCondition(t, currentStatus, "Degraded", "True", "RecoveryRequired")
			if !reflect.DeepEqual(current.GetFinalizers(), before.GetFinalizers()) {
				t.Fatal("recovery changed Installation finalizers")
			}
			if current.GetResourceVersion() == before.GetResourceVersion() {
				t.Fatal("recovery did not publish its status")
			}
			assertNoJournalConfigMaps(t, r.client)
		})
	}

	t.Run("deleting installation retains finalizer", func(t *testing.T) {
		ctx := t.Context()
		r, _ := writerFixture(t)
		live := installationFor(t, r.client)
		live.Object["status"] = map[string]any{"appliedRevision": int64(1)}
		if err := r.client.Status().Update(ctx, live); err != nil {
			t.Fatalf("seed populated status: %v", err)
		}
		if err := r.client.Delete(ctx, installationFor(t, r.client)); err != nil {
			t.Fatalf("mark Installation deleting: %v", err)
		}
		if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err == nil {
			t.Fatal("deleting Installation without status.reconciliation was treated as fresh")
		}
		current := installationFor(t, r.client)
		if !reflect.DeepEqual(current.GetFinalizers(), []string{model.Finalizer}) {
			t.Fatalf("recovery removed finalizer from populated deleting Installation: %v", current.GetFinalizers())
		}
		if _, found, _ := unstructured.NestedFieldNoCopy(current.Object, "status", "reconciliation"); found {
			t.Fatalf("deleting recovery created status.reconciliation: %#v", current.Object["status"])
		}
		assertNoJournalConfigMaps(t, r.client)
	})
}

func TestDiagnosticStatusSeedsFirstCheckpointWithoutDeadlock(t *testing.T) {
	ctx := t.Context()
	r, _ := writerFixture(t)
	r.bundle = contractBundle()
	live := installationFor(t, r.client)
	live.Object["status"] = map[string]any{
		"conditions": []any{map[string]any{
			"type": "Degraded", "status": "True", "reason": "InvalidConfiguration", "message": "missing spec.config",
		}},
	}
	if err := r.client.Status().Update(ctx, live); err != nil {
		t.Fatalf("seed diagnostic status: %v", err)
	}
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
		t.Fatalf("diagnostic-only Installation was rejected: %v", err)
	}
	current := installationFor(t, r.client)
	checkpoint := reconciliationFor(t, current)
	if checkpoint["installationUID"] != string(current.GetUID()) || checkpoint["namespace"] != "kube-system" {
		t.Fatalf("initial checkpoint identity = %#v", checkpoint)
	}
	checkCondition(t, current.Object["status"].(map[string]any), "Degraded", "True", "InsufficientCentralNodes")
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
		t.Fatalf("second pass after initial checkpoint: %v", err)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestDiagnosticStatusAllowsExplicitWithdrawal(t *testing.T) {
	cases := []struct {
		name   string
		status map[string]any
	}{
		{
			name: "rejected pre-transfer adoption",
			status: map[string]any{
				"observedGeneration":      int64(1),
				"operatorVersion":         "v0.1.0",
				"desiredVersion":          "v1.18.0",
				"desiredTemplateRevision": "native-1",
				"conditions": []any{map[string]any{
					"type": "Degraded", "status": "True", "reason": "UnsupportedReleaseProfile", "message": "rejected",
				}},
				"adoption": map[string]any{
					"phase": "PreparingTarget", "reason": "UnsupportedReleaseProfile",
					"configImport": map[string]any{
						"phase": "Succeeded", "helmRevision": int64(7), "sourceHash": "source-hash", "configHash": "config-hash",
					},
				},
			},
		},
		{
			name: "failed import",
			status: map[string]any{
				"observedGeneration":      int64(1),
				"operatorVersion":         "v0.1.0",
				"desiredVersion":          "v1.18.0",
				"desiredTemplateRevision": "native-1",
				"conditions": []any{map[string]any{
					"type": "Degraded", "status": "True", "reason": "ConfigImportFailed", "message": "release not found",
				}},
				"adoption": map[string]any{
					"phase": "ImportFailed", "reason": "ConfigImportFailed",
					"configImport": map[string]any{"phase": "Failed"},
				},
			},
		},
		{
			name: "invalid fresh bootstrap",
			status: map[string]any{
				"observedGeneration":      int64(1),
				"operatorVersion":         "v0.1.0",
				"desiredVersion":          "v1.18.0",
				"desiredTemplateRevision": "native-1",
				"conditions": []any{map[string]any{
					"type": "Degraded", "status": "True", "reason": "InvalidConfiguration", "message": "missing spec.config",
				}},
				"bootstrap": map[string]any{"phase": "Blocked", "reason": "InvalidConfiguration", "message": "missing spec.config"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, _ := writerFixture(t)
			live := installationFor(t, r.client)
			live.Object["status"] = runtime.DeepCopyJSON(tc.status)
			if err := r.client.Status().Update(ctx, live); err != nil {
				t.Fatalf("seed diagnostic status: %v", err)
			}
			if err := r.client.Delete(ctx, installationFor(t, r.client)); err != nil {
				t.Fatalf("mark Installation deleting: %v", err)
			}
			if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
				t.Fatalf("withdrawal failed: %v", err)
			}
			if err := r.client.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
				t.Fatalf("Installation after withdrawal: %v", err)
			}
			assertNoJournalConfigMaps(t, r.client)
		})
	}
}

func TestStatusCheckpointStaleUIDAndCorruptDataAreRejected(t *testing.T) {
	ctx := t.Context()

	t.Run("stale reconcile UID", func(t *testing.T) {
		r, live := writerFixture(t)
		saved := openPass(t, r, live)
		saved.State.Inputs = map[string]any{"writer": "live"}
		if err := saved.Save(ctx); err != nil {
			t.Fatalf("save checkpoint: %v", err)
		}
		before := installationFor(t, r.client)
		beforeCheckpoint := reconciliationFor(t, before)
		request := before.DeepCopy()
		request.SetUID("old-reconcile-uid")
		if _, err := r.open(ctx, request); !errors.Is(err, journal.ErrUIDMismatch) {
			t.Fatalf("open with stale reconcile UID error = %v, want ErrUIDMismatch", err)
		}
		after := installationFor(t, r.client)
		if !reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) ||
			after.GetResourceVersion() != before.GetResourceVersion() {
			t.Fatal("stale reconcile UID overwrote status checkpoint")
		}
	})

	t.Run("foreign checkpoint UID", func(t *testing.T) {
		r, live := writerFixture(t)
		live.Object["status"] = map[string]any{"reconciliation": map[string]any{
			"installationUID": "other-installation", "namespace": "kube-system",
			"inputs": map[string]any{"writer": "foreign"},
		}}
		if err := r.client.Status().Update(ctx, live); err != nil {
			t.Fatal(err)
		}
		before := installationFor(t, r.client)
		beforeCheckpoint := reconciliationFor(t, before)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
		if err == nil {
			t.Fatal("foreign checkpoint was accepted")
		}
		after := installationFor(t, r.client)
		if !reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) {
			t.Fatal("foreign checkpoint was rewritten")
		}
		checkCondition(t, after.Object["status"].(map[string]any), "Degraded", "True", "RecoveryRequired")
	})

	t.Run("malformed checkpoint", func(t *testing.T) {
		r, live := writerFixture(t)
		live.Object["status"] = map[string]any{"reconciliation": "not-an-object"}
		if err := r.client.Status().Update(ctx, live); err != nil {
			t.Fatal(err)
		}
		before := installationFor(t, r.client)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
		if err == nil {
			t.Fatal("malformed checkpoint was accepted")
		}
		after := installationFor(t, r.client)
		got, found, err := unstructured.NestedFieldNoCopy(after.Object, "status", "reconciliation")
		if err != nil || !found || !reflect.DeepEqual(got, before.Object["status"].(map[string]any)["reconciliation"]) {
			t.Fatalf("malformed checkpoint changed: %#v", got)
		}
		checkCondition(t, after.Object["status"].(map[string]any), "Degraded", "True", "RecoveryRequired")
	})

	t.Run("checkpoint missing installation UID", func(t *testing.T) {
		r, live := writerFixture(t)
		live.Object["status"] = map[string]any{"reconciliation": map[string]any{
			"namespace": "kube-system",
		}}
		if err := r.client.Status().Update(ctx, live); err != nil {
			t.Fatal(err)
		}
		before := installationFor(t, r.client)
		beforeCheckpoint := reconciliationFor(t, before)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
		if err == nil {
			t.Fatal("checkpoint without installationUID was accepted")
		}
		after := installationFor(t, r.client)
		if !reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) {
			t.Fatal("checkpoint without installationUID was rewritten")
		}
		checkCondition(t, after.Object["status"].(map[string]any), "Degraded", "True", "RecoveryRequired")
		assertNoJournalConfigMaps(t, r.client)
	})

	t.Run("live read error preserved", func(t *testing.T) {
		r, install := writerFixture(t)
		w := openPass(t, r, install)
		w.State.Inputs = map[string]any{"writer": "original"}
		if err := w.Save(ctx); err != nil {
			t.Fatalf("save initial checkpoint: %v", err)
		}
		base := r.client
		before := installationFor(t, base)
		beforeCheckpoint := reconciliationFor(t, before)
		readErr := errors.New("live Installation read failed")
		w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Name == model.Name {
					return readErr
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		w.State.Inputs = map[string]any{"writer": "changed"}
		if err := w.Save(ctx); !errors.Is(err, readErr) {
			t.Fatalf("Save() error = %v, want preserved %v", err, readErr)
		}
		after := installationFor(t, base)
		if after.GetResourceVersion() != before.GetResourceVersion() ||
			!reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) {
			t.Fatal("failed Save() changed the stored checkpoint")
		}
		if w.State.Inputs["writer"] != "original" {
			t.Fatalf("failed Save() did not roll back state: %#v", w.State.Inputs)
		}
	})
}

func copyJSONValue(t *testing.T, value any) any {
	t.Helper()
	if value == nil {
		return nil
	}
	return runtime.DeepCopyJSONValue(value)
}
