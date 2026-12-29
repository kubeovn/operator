package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// The external contract suite is a separate package. Use a qualified bundle
// for the in-package commit and recovery tests as well.
func contractBundle() model.Bundle {
	return model.Bundle{
		OperatorVersion: "v0.1.0", Version: "v1.18.0",
		Architectures: []string{"amd64"}, UpgradeFrom: []string{"v1.17.2"}, MinimumAdoptVersion: "v1.16.23",
	}
}

func openPass(t *testing.T, r *Reconciler, install *unstructured.Unstructured) *writer {
	t.Helper()
	w, err := r.open(t.Context(), install)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func installationFor(t *testing.T, c client.Client) *unstructured.Unstructured {
	t.Helper()
	obj := model.Installation()
	if err := c.Get(t.Context(), client.ObjectKey{Name: model.Name}, obj); err != nil {
		t.Fatal(err)
	}
	return obj
}

func checkCondition(t *testing.T, s map[string]any, kind, status, reason string) {
	t.Helper()
	items, _, err := unstructured.NestedSlice(s, "conditions")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range items {
		c := v.(map[string]any)
		if c["type"] == kind {
			if c["status"] != status || reason != "" && c["reason"] != reason {
				t.Fatalf("got %v, want %s %s %s", c, kind, status, reason)
			}
			return
		}
	}
	t.Fatalf("no %s in %v", kind, items)
}

func TestUnmanagedReportsMissingInitializedTLSSecret(t *testing.T) {
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	w.Managed = false
	w.State.TLSInitialized = true
	w.Status["tls"] = map[string]any{"effectiveEnabled": true}
	res, err := observePaused(t.Context(), w.Pass)
	if err != nil || res.Reason != "InvalidTLSConfiguration" || section(w.Status, "tls")["effectiveEnabled"] != false {
		t.Fatalf("paused TLS observation: result=%+v status=%v err=%v", res, w.Status["tls"], err)
	}
}

func TestUnmanagedResolvesOnlyRecordedWrite(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "lost-response", Namespace: w.Namespace}}
	if _, err := w.Ensure(ctx, o); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	install = installationFor(t, r.client)
	section(install.Object, "spec")["managementState"] = "Unmanaged"
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	statusUpdates := 0
	r.client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if subResourceName != "status" || obj.GetName() != model.Name {
				t.Fatalf("unexpected subresource update %s %T %s", subResourceName, obj, obj.GetName())
			}
			statusUpdates++
			return c.SubResource(subResourceName).Update(ctx, obj, opts...)
		},
	})
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if statusUpdates == 0 {
		t.Fatal("resolving the recorded write did not persist a checkpoint")
	}
	statusUpdates = 0
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	if next.State.Pending != nil || len(next.State.Inventory) != 1 || statusUpdates != 0 {
		t.Fatalf("pending %v, inventory %v, writes %d", next.State.Pending, next.State.Inventory, statusUpdates)
	}
	checkCondition(t, next.Status, "ReconciliationPaused", "True", "ReconciliationPaused")
	e := next.State.Inventory[model.Key("ConfigMap", o.Namespace, o.Name)]
	if e.UID == "" {
		t.Fatal("lost confirmed UID")
	}
	_, ensureErr := next.Ensure(ctx, o)
	_, deleteErr := next.Delete(ctx, e)
	for _, err := range []error{next.Save(ctx), next.begin(ctx, e, "update"), ensureErr, deleteErr} {
		if !errors.Is(err, errUnmanaged) {
			t.Fatalf("Unmanaged writer allowed dispatch: %v", err)
		}
	}
	if next.State.Pending != nil || statusUpdates != 0 {
		t.Fatal("Unmanaged created another intent")
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestResolveRequiresProof(t *testing.T) {
	for _, tc := range []struct{ action, change string }{
		{"update", "hash"},
		{"update", "owner"},
		{"create", "annotation"},
		{"update", "uid"},
		{"delete", "still-present"},
		{"update", "missing"},
		{"update", "invalid-intent"},
		{"unknown", "action"},
	} {
		t.Run(tc.action+"-"+tc.change, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "owned"}}
			if _, err := w.Ensure(ctx, o); err != nil {
				t.Fatal(err)
			}
			key := model.Key("ConfigMap", o.Namespace, o.Name)
			e := w.State.Inventory[key]
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
				t.Fatal(err)
			}
			if tc.action == "create" {
				e.UID = ""
				delete(w.State.Inventory, key)
			}
			if err := w.begin(ctx, e, tc.action); err != nil {
				t.Fatal(err)
			}
			switch tc.change {
			case "hash":
				o.Annotations[intentHash] = "wrong"
			case "annotation":
				delete(o.Annotations, managedUID)
			case "owner":
				o.OwnerReferences = []metav1.OwnerReference{model.Owner("other")}
			case "uid":
				w.State.Pending.UID = "another"
				w.State.Pending.Entry.UID = "another"
			case "invalid-intent":
				w.State.Pending.Hash = "corrupted"
			}
			if tc.change == "missing" {
				if err := r.client.Delete(ctx, o); err != nil {
					t.Fatal(err)
				}
			} else if err := r.client.Update(ctx, o); err != nil {
				t.Fatal(err)
			}
			if err := w.Save(ctx); err != nil {
				t.Fatal(err)
			}
			if err := w.resolve(ctx); err == nil {
				t.Fatal("unverified result accepted")
			}
			if w.State.Pending == nil || openPass(t, r, installationFor(t, r.client)).State.Pending == nil {
				t.Fatal("lost unresolved intent")
			}
		})
	}
}

func TestRejectedUpdateRecomputesAndNoopKeepsStatusVersion(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	desired := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "managed", Namespace: w.Namespace}, Data: map[string]string{"config": "old"}}
	if _, err := w.Ensure(ctx, desired); err != nil {
		t.Fatal(err)
	}
	w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			return apierrors.NewConflict(corev1.Resource("configmaps"), obj.GetName(), errors.New("changed"))
		},
	})
	desired.Data["config"] = "stale"
	if _, err := w.Ensure(ctx, desired); !apierrors.IsConflict(err) {
		t.Fatalf("expected explicit conflict: %v", err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	if next.State.Pending != nil {
		t.Fatal("definitely rejected update still pending")
	}
	desired.Data["config"] = "corrected"
	if changed, err := next.Ensure(ctx, desired); err != nil || !changed {
		t.Fatalf("retry: %v %v", changed, err)
	}
	before := installationFor(t, r.client)
	beforeCheckpoint := copyJSONMap(t, reconciliationFor(t, before))
	next = openPass(t, r, before.DeepCopy())
	if changed, err := next.Ensure(ctx, desired); err != nil || changed {
		t.Fatalf("no-op: %v %v", changed, err)
	}
	if err := next.Save(ctx); err != nil {
		t.Fatal(err)
	}
	after := installationFor(t, r.client)
	if before.GetResourceVersion() != after.GetResourceVersion() {
		t.Fatal("no-op updated checkpoint status")
	}
	if !reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) {
		t.Fatal("no-op changed status.reconciliation")
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestUnmanagedHoldsAmbiguousIntent(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	e := model.Entry{APIVersion: "v1", Kind: "ConfigMap", Namespace: w.Namespace, Name: "unknown"}
	if err := w.begin(ctx, e, "create"); err != nil {
		t.Fatal(err)
	}
	install = installationFor(t, r.client)
	section(install.Object, "spec")["managementState"] = "Unmanaged"
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	before := installationFor(t, r.client)
	beforeCheckpoint := copyJSONMap(t, reconciliationFor(t, before))
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); !apierrors.IsNotFound(err) {
		t.Fatalf("unknown create outcome: %v", err)
	}
	after := installationFor(t, r.client)
	if !reflect.DeepEqual(reconciliationFor(t, after), beforeCheckpoint) {
		t.Fatal("ambiguous result changed status.reconciliation")
	}
	next := openPass(t, r, after)
	checkCondition(t, next.Status, "Degraded", "True", "RecoveryRequired")
	checkCondition(t, next.Status, "ReconciliationPaused", "False", "")
	if next.State.Pending == nil {
		t.Fatal("ambiguous result cleared pending intent")
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestLostUpdateDeleteAndCASConflict(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "update", Namespace: w.Namespace}, Data: map[string]string{"value": "a"}}
	if _, err := w.Ensure(ctx, o); err != nil {
		t.Fatal(err)
	}
	key := model.Key("ConfigMap", o.Namespace, o.Name)
	w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, options ...client.UpdateOption) error {
			if err := c.Update(ctx, obj, options...); err != nil {
				return err
			}
			return context.DeadlineExceeded
		},
	})
	o.Data["value"] = "b"
	if _, err := w.Ensure(ctx, o); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	stale := openPass(t, r, installationFor(t, r.client))
	if err := next.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stale.resolve(ctx); !apierrors.IsConflict(err) || stale.State.Pending == nil {
		t.Fatalf("expected CAS conflict with pending intact: %v", err)
	}
	persisted := openPass(t, r, installationFor(t, r.client))
	if persisted.State.Pending != nil {
		t.Fatalf("stale conflict restored pending intent: %+v", persisted.State.Pending)
	}
	e := next.State.Inventory[key]
	var recovered corev1.ConfigMap
	if err := journal.Unpack(e.Managed, &recovered); err != nil || recovered.Data["value"] != "b" {
		t.Fatalf("lost update: %v %v", err, recovered.Data)
	}
	if err := next.begin(ctx, e, "delete"); err != nil {
		t.Fatal(err)
	}
	if err := r.client.Delete(ctx, o); err != nil {
		t.Fatal(err)
	}
	next = openPass(t, r, installationFor(t, r.client))
	if err := next.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	if next.State.Pending != nil || len(next.State.Inventory) > 0 {
		t.Fatal("absence did not settle deletion")
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestAdoptedSelectorPersistsAcrossRecreation(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	w.Legacy = true
	name := "kube-ovn-controller"
	key := model.Key("Deployment", w.Namespace, name)
	labels := map[string]string{"app": name}
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.Namespace},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}},
		},
	}
	if err := r.client.Create(ctx, d); err != nil {
		t.Fatal(err)
	}
	w.State.Source[key] = d.UID
	target := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.Namespace}}
	target.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"new": "selector"}}
	if _, err := w.Ensure(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := r.client.Delete(ctx, d); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Ensure(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(d), d); err != nil {
		t.Fatal(err)
	}
	if d.Spec.Selector.MatchLabels["app"] != name || d.Spec.Template.Labels["app"] != name {
		t.Fatal("source selector or label lost")
	}
}

func TestCommitAdoptionKeepsPrivateEvidence(t *testing.T) {
	ctx := t.Context()
	r, _ := writerFixture(t)
	r.bundle = contractBundle()
	install := installationFor(t, r.client)
	section(install.Object, "spec")["adoption"] = map[string]any{"mode": "Adopt", "releaseNamespace": "store", "releaseName": "network"}
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	w := openPass(t, r, install)
	planHash := strings.Repeat("d", 64)
	plan := map[string]any{
		"schemaVersion":     int64(1),
		"installationUID":   string(w.UID),
		"releaseName":       "network",
		"releaseNamespace":  "store",
		"helmRevision":      int64(2),
		"sourceHash":        "source-hash",
		"configHash":        "original-config-hash",
		"sourceVersion":     "v1.16.21",
		"targetVersion":     r.bundle.Version,
		"sourceImageDigest": "sha256:" + strings.Repeat("e", 64),
		"largeInteger":      int64(9007199254740993),
		"config":            map[string]any{"replicas": int64(1)},
	}
	originalPlan := copyJSONMap(t, plan)
	a := map[string]any{
		"releaseName": "network", "releaseNamespace": "store", "detectedVersion": "v1.18.0", "sourceImageDigest": "sha256:" + strings.Repeat("e", 64),
		"currentMember": "central-0", "lastCheckpoint": "FinalVerification", "sourceHash": "hash", "accountPullSecrets": map[string]any{"controller": true},
		"configImport": map[string]any{"phase": "Succeeded", "sourceHash": "hash", "configHash": "original", "helmRevision": int64(2), "private": "internal"},
		"planHash":     planHash, "plan": plan, "privateNote": "internal",
	}
	w.State.Adoption = a
	w.State.Bindings = []model.Binding{{Node: "node", Address: "192.0.2.3"}}
	createCommitMember(t, w)
	w.State.Source["source"] = types.UID("uid")
	w.State.SharedTemplate = []byte("source")
	w.Status["adoption"] = map[string]any{"sourceImageDigest": "stale", "phase": "Verifying", "driftSummary": "summary"}
	if _, err := commit(ctx, w.Pass); err != nil {
		t.Fatal(err)
	}
	a["configImport"].(map[string]any)["sourceHash"] = "changed"
	plan["releaseName"] = "mutated"
	plan["config"].(map[string]any)["replicas"] = int64(9)
	if str(w.State.LastAdoption, "configImport", "sourceHash") != "hash" || str(w.Status, "adoption", "sourceImageDigest") != "sha256:"+strings.Repeat("e", 64) || str(w.Status, "adoption", "driftSummary") != "summary" {
		t.Fatal("evidence overwritten or aliased")
	}
	if str(w.State.LastAdoption, "planHash") != planHash || !reflect.DeepEqual(w.State.LastAdoption["plan"], originalPlan) {
		t.Fatalf("LastAdoption lost or aliased historical plan: hash=%#v plan=%#v", w.State.LastAdoption["planHash"], w.State.LastAdoption["plan"])
	}
	if len(w.State.Source) != 0 || len(w.State.SharedTemplate) != 0 || len(w.State.Adoption) != 0 {
		t.Fatal("temporary migration state retained")
	}
	publicAdoption, ok := w.Status["adoption"].(map[string]any)
	if !ok {
		t.Fatalf("missing public adoption status: %#v", w.Status["adoption"])
	}
	assertPublicAdoptionWhitelist(t, publicAdoption)
	for _, k := range []string{"reason", "currentMember", "sourceHash", "accountPullSecrets", "releaseName", "releaseNamespace", "plan", "planRef", "privateNote"} {
		if section(w.Status, "adoption")[k] != nil {
			t.Fatalf("leaked %s", k)
		}
	}
	if str(w.Status, "adoption", "planHash") != planHash {
		t.Fatalf("status.adoption.planHash = %#v, want %q", str(w.Status, "adoption", "planHash"), planHash)
	}
	if str(w.Status, "adoption", "configImport", "private") != "" {
		t.Fatal("leaked nested evidence")
	}
	checkpoint := reconciliationFor(t, installationFor(t, r.client))
	lastAdoption, ok := checkpoint["lastAdoption"].(map[string]any)
	if str(checkpoint, "applied", "bundle", "version") != r.bundle.Version || lastAdoption["phase"] != "Adopted" || lastAdoption["lastCheckpoint"] != "Committed" {
		t.Fatalf("applied snapshot and final adoption history must be saved together: %#v", checkpoint)
	}
	if !ok || lastAdoption["planHash"] != planHash || !reflect.DeepEqual(lastAdoption["plan"], originalPlan) {
		t.Fatalf("checkpoint lastAdoption = %#v, want historical plan once", checkpoint["lastAdoption"])
	}
	activeAdoption, _ := checkpoint["adoption"].(map[string]any)
	if _, exists := activeAdoption["plan"]; exists {
		t.Fatalf("checkpoint kept duplicate active plan: %#v", activeAdoption)
	}
	if _, exists := activeAdoption["planHash"]; exists {
		t.Fatalf("checkpoint kept duplicate active planHash: %#v", activeAdoption)
	}
	if got := countJSONKey(checkpoint, "plan"); got != 1 {
		t.Fatalf("checkpoint contains %d structured plans, want 1", got)
	}
	if got := countJSONKey(checkpoint, "planRef"); got != 0 {
		t.Fatalf("checkpoint contains %d planRef fields, want 0", got)
	}

	next := openPass(t, r, installationFor(t, r.client))
	projectSnapshot(next.Pass)
	if !next.AccountPullSecrets["controller"] || str(next.Status, "adoption", "phase") != "Adopted" {
		t.Fatal("lost adoption on restart")
	}
	if str(next.Status, "adoption", "planHash") != planHash || !reflect.DeepEqual(next.State.LastAdoption["plan"], originalPlan) {
		t.Fatalf("restart lost historical plan or planHash: %#v", next.State.LastAdoption)
	}
	restartedAdoption, ok := next.Status["adoption"].(map[string]any)
	if !ok {
		t.Fatalf("restart missing public adoption status: %#v", next.Status["adoption"])
	}
	assertPublicAdoptionWhitelist(t, restartedAdoption)
	if _, exists := restartedAdoption["plan"]; exists {
		t.Fatal("restart exposed plan in public adoption status")
	}
	previous := next.Installation.GetResourceVersion()
	res, err := clearAdoption(ctx, next.Pass)
	if err != nil || !res.Changed || previous == next.Installation.GetResourceVersion() {
		t.Fatalf("failed reset: %+v %v", res, err)
	}
	if _, err := r.finish(ctx, next, res, nil); err != nil {
		t.Fatalf("status after reset: %v", err)
	}
	saved := installationFor(t, r.client)
	if str(saved.Object, "spec", "adoption", "mode") != "Disabled" || str(saved.Object, "status", "adoption", "phase") != "Adopted" {
		t.Fatal("commit not published")
	}
	if str(saved.Object, "status", "adoption", "planHash") != planHash {
		t.Fatalf("saved status.adoption.planHash = %#v, want %q", str(saved.Object, "status", "adoption", "planHash"), planHash)
	}
	savedAdoption := saved.Object["status"].(map[string]any)["adoption"].(map[string]any)
	assertPublicAdoptionWhitelist(t, savedAdoption)
	for _, key := range []string{"plan", "planRef"} {
		if _, exists := savedAdoption[key]; exists {
			t.Fatalf("saved public adoption status exposed %s: %#v", key, savedAdoption[key])
		}
	}
	savedCheckpoint := reconciliationFor(t, saved)
	savedLast, ok := savedCheckpoint["lastAdoption"].(map[string]any)
	if !ok || savedLast["planHash"] != planHash || !reflect.DeepEqual(savedLast["plan"], originalPlan) {
		t.Fatalf("saved lastAdoption = %#v, want historical plan", savedCheckpoint["lastAdoption"])
	}
	if active, ok := savedCheckpoint["adoption"].(map[string]any); ok {
		if _, exists := active["plan"]; exists {
			t.Fatalf("saved checkpoint duplicated active plan: %#v", active)
		}
	}
	if got := countJSONKey(saved.Object["status"], "plan"); got != 1 {
		t.Fatalf("saved status contains %d structured plans, want 1", got)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestClearAdoptionHonorsEditedRequest(t *testing.T) {
	for _, edit := range []map[string]any{
		{"mode": "Disabled", "releaseName": "network", "releaseNamespace": "store"},
		{"mode": "Adopt", "releaseName": "other", "releaseNamespace": "store"},
		{"mode": "Adopt", "releaseName": "network", "releaseNamespace": "other"},
	} {
		r, install := writerFixture(t)
		section(install.Object, "spec")["adoption"] = runtime.DeepCopyJSON(edit)
		w := openPass(t, r, install)
		w.State.LastAdoption = map[string]any{"releaseName": "network", "releaseNamespace": "store"}
		w.State.Adopted = true
		res, err := clearAdoption(t.Context(), w.Pass)
		msg := str(w.Status, "adoption", "message")
		if err != nil || res.Changed || !strings.Contains(msg, "store/network") || !strings.Contains(msg, "Ignoring") {
			t.Fatalf("edit %v: %+v, %v %s", edit, res, err, msg)
		}
	}
}
