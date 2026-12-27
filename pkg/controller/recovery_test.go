package controller

import (
	"context"
	"errors"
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
		OperatorVersion: "v0.1.0", Version: "v1.18.0", TemplateRevision: "native-1", ProfileID: "profile",
		Digests:       map[string]string{"kubeovn": "sha256:" + strings.Repeat("a", 64), "natGw": "sha256:" + strings.Repeat("b", 64), "dpdk": "sha256:" + strings.Repeat("c", 64)},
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
	journalUpdates := 0
	r.client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, options ...client.UpdateOption) error {
			if obj.GetName() != model.RecordName {
				t.Fatalf("unexpected update %T", obj)
			}
			journalUpdates++
			return c.Update(ctx, obj, options...)
		},
	})
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	for range 2 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	next := openPass(t, r, installationFor(t, r.client))
	if next.State.Pending != nil || len(next.State.Inventory) != 1 || journalUpdates != 1 {
		t.Fatalf("pending %v, inventory %v, writes %d", next.State.Pending, next.State.Inventory, journalUpdates)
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
	if next.State.Pending != nil || journalUpdates != 1 {
		t.Fatal("Unmanaged created another intent")
	}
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
			if w.State.Pending == nil || openPass(t, r, install).State.Pending == nil {
				t.Fatal("lost unresolved intent")
			}
		})
	}
}

func TestRejectedUpdateRecomputesAndNoopKeepsJournalVersion(t *testing.T) {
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
	next := openPass(t, r, install)
	if next.State.Pending != nil {
		t.Fatal("definitely rejected update still pending")
	}
	desired.Data["config"] = "corrected"
	if changed, err := next.Ensure(ctx, desired); err != nil || !changed {
		t.Fatalf("retry: %v %v", changed, err)
	}
	key := client.ObjectKey{Name: model.RecordName, Namespace: w.Namespace}
	before := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, key, before); err != nil {
		t.Fatal(err)
	}
	next = openPass(t, r, install)
	if changed, err := next.Ensure(ctx, desired); err != nil || changed {
		t.Fatalf("no-op: %v %v", changed, err)
	}
	if err := next.Save(ctx); err != nil {
		t.Fatal(err)
	}
	after := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, key, after); err != nil {
		t.Fatal(err)
	}
	if before.ResourceVersion != after.ResourceVersion {
		t.Fatal("no-op updated journal")
	}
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
	key := client.ObjectKey{Name: model.RecordName, Namespace: w.Namespace}
	record := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, key, record); err != nil {
		t.Fatal(err)
	}
	before := record.ResourceVersion
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); !apierrors.IsNotFound(err) {
		t.Fatalf("unknown create outcome: %v", err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	checkCondition(t, next.Status, "Degraded", "True", "RecoveryRequired")
	checkCondition(t, next.Status, "ReconciliationPaused", "False", "")
	if err := r.client.Get(ctx, key, record); err != nil {
		t.Fatal(err)
	}
	if next.State.Pending == nil || before != record.ResourceVersion {
		t.Fatal("ambiguous result changed journal")
	}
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
	next := openPass(t, r, install)
	stale := openPass(t, r, install)
	if err := next.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stale.resolve(ctx); !apierrors.IsConflict(err) || stale.State.Pending == nil {
		t.Fatalf("expected CAS conflict with pending intact: %v", err)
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
	next = openPass(t, r, install)
	if err := next.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	if next.State.Pending != nil || len(next.State.Inventory) > 0 {
		t.Fatal("absence did not settle deletion")
	}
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
	a := map[string]any{
		"releaseName": "network", "releaseNamespace": "store", "detectedVersion": "v1.18.0", "sourceImageDigest": r.bundle.Digests["kubeovn"],
		"currentMember": "central-0", "reason": "CommitPending", "sourceHash": "hash", "accountPullSecrets": map[string]any{"controller": true},
		"configImport": map[string]any{"phase": "Succeeded", "sourceHash": "hash", "configHash": "original", "helmRevision": int64(2), "private": "internal"},
		"planRef":      map[string]any{"name": "plan", "namespace": "store", "uid": "uid", "other": "private"},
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
	if str(w.State.LastAdoption, "configImport", "sourceHash") != "hash" || str(w.Status, "adoption", "sourceImageDigest") != r.bundle.Digests["kubeovn"] || str(w.Status, "adoption", "driftSummary") != "summary" {
		t.Fatal("evidence overwritten or aliased")
	}
	if len(w.State.Source) != 0 || len(w.State.SharedTemplate) != 0 || len(w.State.Adoption) != 0 {
		t.Fatal("temporary migration state retained")
	}
	for _, k := range []string{"reason", "currentMember", "sourceHash", "accountPullSecrets", "releaseName", "releaseNamespace"} {
		if section(w.Status, "adoption")[k] != nil {
			t.Fatalf("leaked %s", k)
		}
	}
	if str(w.Status, "adoption", "configImport", "private") != "" || str(w.Status, "adoption", "planRef", "other") != "" {
		t.Fatal("leaked nested evidence")
	}
	next := openPass(t, r, install)
	projectSnapshot(next.Pass)
	if !next.AccountPullSecrets["controller"] || str(next.Status, "adoption", "phase") != "Adopted" {
		t.Fatal("lost adoption on restart")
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
