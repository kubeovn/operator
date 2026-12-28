package controller

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func countResourceMutations(r *Reconciler) func() int {
	count := 0
	r.client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			count++
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			count++
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			count++
			return c.Delete(ctx, obj, opts...)
		},
	})
	return func() int { return count }
}

func committedFixture(t *testing.T) (*Reconciler, *corev1.ConfigMap, *corev1.ConfigMap) {
	t.Helper()
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	owned := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "kube-system",
			Name:            "committed-operand",
			OwnerReferences: []metav1.OwnerReference{model.Owner(install.GetUID())},
		},
		Data: map[string]string{"managed": "keep"},
	}
	if err := r.client.Create(ctx, owned); err != nil {
		t.Fatal(err)
	}
	liveOwned := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(owned), liveOwned); err != nil {
		t.Fatal(err)
	}
	w := openPass(t, r, install)
	bindings := []model.Binding{{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
		StorageID: "disk-a", StoragePath: "/var/lib/ovn",
		NBCID: "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid", Mode: "restart",
	}}
	w.State.Bindings = bindings
	w.Bindings = bindings
	w.State.Inputs = map[string]any{"namespace": "kube-system", "replicas": int64(2)}
	w.State.Inventory = map[string]model.Entry{
		model.Key("ConfigMap", "kube-system", "committed-operand"): {
			APIVersion: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "committed-operand",
			UID: liveOwned.GetUID(),
		},
	}
	w.State.Applied = &model.Snapshot{
		Revision: 2, TopologyRevision: 1,
		Config: map[string]any{"namespace": "kube-system", "replicas": int64(2)}, ConfigHash: "config-hash",
		Bundle: r.bundle, Bindings: bindings,
	}
	if err := w.Save(ctx); err != nil {
		t.Fatalf("seed committed checkpoint: %v", err)
	}
	live := installationFor(t, r.client)
	status := live.Object["status"].(map[string]any)
	status["appliedRevision"] = int64(2)
	status["appliedConfigHash"] = "config-hash"
	status["currentVersion"] = r.bundle.Version
	status["templateRevision"] = r.bundle.TemplateRevision
	status["imageDigest"] = r.bundle.Digests["kubeovn"]
	status["central"] = map[string]any{
		"layout": "PerMember", "mode": "Cluster", "replicas": int64(1),
		"topologyRevision": int64(1), "nodeIps": []any{"192.0.2.10"},
	}
	if err := r.client.Status().Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	return r, owned, liveOwned
}

func TestPartialLossOfCommittedAppliedRequiresRecoveryWithoutOverwrite(t *testing.T) {
	ctx := t.Context()
	r, owned, liveOwned := committedFixture(t)
	live := installationFor(t, r.client)
	status := live.Object["status"].(map[string]any)
	reconciliation, ok := status["reconciliation"].(map[string]any)
	if !ok {
		t.Fatalf("missing status.reconciliation: %#v", status)
	}
	if _, exists := reconciliation["applied"]; !exists {
		t.Fatalf("seed checkpoint has no applied snapshot: %#v", reconciliation)
	}
	delete(reconciliation, "applied")
	if err := r.client.Status().Update(ctx, live); err != nil {
		t.Fatalf("seed partial status loss: %v", err)
	}

	before := installationFor(t, r.client)
	oldUID := before.GetUID()
	beforeCheckpoint := copyJSONMap(t, reconciliationFor(t, before))
	if _, exists := beforeCheckpoint["applied"]; exists {
		t.Fatalf("partial loss still has applied: %#v", beforeCheckpoint)
	}
	for _, key := range []string{"bindings", "inventory", "inputs"} {
		if beforeCheckpoint[key] == nil {
			t.Fatalf("seed checkpoint lost durable %s: %#v", key, beforeCheckpoint)
		}
	}
	if beforeCheckpoint["installationUID"] != string(oldUID) {
		t.Fatalf("seed checkpoint UID = %#v, want %q", beforeCheckpoint["installationUID"], oldUID)
	}
	mutations := countResourceMutations(r)

	for pass := 1; pass <= 2; pass++ {
		_, _ = r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
		current := installationFor(t, r.client)
		currentStatus := current.Object["status"].(map[string]any)
		checkCondition(t, currentStatus, "Degraded", "True", "RecoveryRequired")
		if current.GetUID() != oldUID || currentStatus["appliedRevision"] != int64(2) {
			t.Fatalf("pass %d overwrote committed identity/evidence: UID=%q status=%#v", pass, current.GetUID(), currentStatus)
		}
		checkpoint := reconciliationFor(t, current)
		if checkpoint["installationUID"] != string(oldUID) {
			t.Fatalf("pass %d changed checkpoint UID to %#v", pass, checkpoint["installationUID"])
		}
		if !reflect.DeepEqual(checkpoint, beforeCheckpoint) {
			t.Fatalf("pass %d changed checkpoint after partial loss:\ngot  %#v\nwant %#v", pass, checkpoint, beforeCheckpoint)
		}
		if _, exists := checkpoint["cleanup"]; exists {
			t.Fatalf("pass %d created cleanup state: %#v", pass, checkpoint["cleanup"])
		}
		if mutations() != 0 {
			t.Fatalf("pass %d dispatched %d resource mutations after partial committed loss", pass, mutations())
		}
		afterOwned := &corev1.ConfigMap{}
		if err := r.client.Get(ctx, client.ObjectKeyFromObject(owned), afterOwned); err != nil {
			t.Fatalf("pass %d lost existing operand: %v", pass, err)
		}
		if afterOwned.GetUID() != liveOwned.GetUID() || afterOwned.GetResourceVersion() != liveOwned.GetResourceVersion() {
			t.Fatalf("pass %d mutated existing operand: %#v", pass, afterOwned)
		}
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestDeletingInstallationWithUnsettledAdoptionScaleRefusesCleanup(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	owned := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "kube-system",
			Name:            "unsettled-operand",
			OwnerReferences: []metav1.OwnerReference{model.Owner(install.GetUID())},
		},
		Data: map[string]string{"managed": "keep"},
	}
	if err := r.client.Create(ctx, owned); err != nil {
		t.Fatal(err)
	}
	liveOwned := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(owned), liveOwned); err != nil {
		t.Fatal(err)
	}
	w := openPass(t, r, install)
	w.State.Bindings = []model.Binding{{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
		StorageID: "disk-a", StoragePath: "/var/lib/ovn",
		NBCID: "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid", Mode: "restart",
	}}
	w.Bindings = w.State.Bindings
	w.State.Inventory = map[string]model.Entry{
		model.Key("ConfigMap", "kube-system", "unsettled-operand"): {
			APIVersion: "v1", Kind: "ConfigMap", Namespace: "kube-system", Name: "unsettled-operand",
			UID: liveOwned.GetUID(),
		},
	}
	w.State.Adoption = map[string]any{
		"releaseName": "network", "releaseNamespace": "store", "workloadNamespace": "kube-system",
		"phase": "MigratingCentral", "transferStarted": true, "networkWriteStarted": true,
		"lastCheckpoint": "ScalePending", "scaleWriteStarted": true, "sharedReplicasTarget": int64(2),
	}
	if err := w.Save(ctx); err != nil {
		t.Fatalf("seed unsettled adoption checkpoint: %v", err)
	}

	saved := installationFor(t, r.client)
	savedCheckpoint := reconciliationFor(t, saved)
	if savedCheckpoint["adoptionPending"] != true {
		t.Fatalf("status.reconciliation.adoptionPending = %#v, want true", savedCheckpoint["adoptionPending"])
	}
	if _, exists := savedCheckpoint["pending"]; exists {
		t.Fatalf("unsettled adoption used generic pending: %#v", savedCheckpoint["pending"])
	}
	adoption, ok := savedCheckpoint["adoption"].(map[string]any)
	if !ok || adoption["lastCheckpoint"] != "ScalePending" || adoption["scaleWriteStarted"] != true ||
		adoption["sharedReplicasTarget"] != int64(2) {
		t.Fatalf("unsettled adoption checkpoint = %#v", savedCheckpoint["adoption"])
	}
	if err := r.client.Delete(ctx, saved); err != nil {
		t.Fatalf("mark Installation deleting: %v", err)
	}
	before := installationFor(t, r.client)
	beforeCheckpoint := copyJSONMap(t, reconciliationFor(t, before))
	mutations := countResourceMutations(r)

	for pass := 1; pass <= 2; pass++ {
		_, _ = r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
		current := installationFor(t, r.client)
		if current.GetDeletionTimestamp() == nil || !reflect.DeepEqual(current.GetFinalizers(), []string{model.Finalizer}) {
			t.Fatalf("pass %d removed deletion guard/finalizer: deletion=%v finalizers=%v",
				pass, current.GetDeletionTimestamp(), current.GetFinalizers())
		}
		status := current.Object["status"].(map[string]any)
		checkCondition(t, status, "Degraded", "True", "RecoveryRequired")
		checkpoint := reconciliationFor(t, current)
		if !reflect.DeepEqual(checkpoint, beforeCheckpoint) {
			t.Fatalf("pass %d changed unsettled checkpoint:\ngot  %#v\nwant %#v", pass, checkpoint, beforeCheckpoint)
		}
		if checkpoint["adoptionPending"] != true {
			t.Fatalf("pass %d lost adoptionPending: %#v", pass, checkpoint["adoptionPending"])
		}
		if _, exists := checkpoint["cleanup"]; exists {
			t.Fatalf("pass %d persisted cleanup plan before adoption settled: %#v", pass, checkpoint["cleanup"])
		}
		if mutations() != 0 {
			t.Fatalf("pass %d issued %d cleanup/network mutations before adoption settled", pass, mutations())
		}
		afterOwned := &corev1.ConfigMap{}
		if err := r.client.Get(ctx, client.ObjectKeyFromObject(owned), afterOwned); err != nil {
			t.Fatalf("pass %d deleted operand before adoption settled: %v", pass, err)
		}
		if afterOwned.GetUID() != liveOwned.GetUID() || afterOwned.GetResourceVersion() != liveOwned.GetResourceVersion() {
			t.Fatalf("pass %d mutated operand before adoption settled: %#v", pass, afterOwned)
		}
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestCommittedTopologyLossRequiresRecoveryWithoutOverwrite(t *testing.T) {
	cases := []struct {
		name                    string
		deleting                bool
		dropApplied, dropActive bool
	}{
		{name: "deleting missing active bindings", deleting: true, dropActive: true},
		{name: "deleting missing applied bindings", deleting: true, dropApplied: true},
		{name: "deleting missing both bindings", deleting: true, dropApplied: true, dropActive: true},
		{name: "non-deleting missing applied bindings", dropApplied: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, owned, liveOwned := committedFixture(t)
			live := installationFor(t, r.client)
			status := live.Object["status"].(map[string]any)
			reconciliation := status["reconciliation"].(map[string]any)
			if tc.dropApplied {
				delete(reconciliation["applied"].(map[string]any), "bindings")
			}
			if tc.dropActive {
				delete(reconciliation, "bindings")
			}
			if err := r.client.Status().Update(ctx, live); err != nil {
				t.Fatalf("seed topology loss: %v", err)
			}
			if tc.deleting {
				if err := r.client.Delete(ctx, installationFor(t, r.client)); err != nil {
					t.Fatalf("mark Installation deleting: %v", err)
				}
			}
			before := installationFor(t, r.client)
			beforeStatus := before.Object["status"].(map[string]any)
			beforeCheckpoint := copyJSONMap(t, reconciliationFor(t, before))
			beforeCentral := copyJSONMap(t, beforeStatus["central"].(map[string]any))
			mutations := countResourceMutations(r)

			for pass := 1; pass <= 2; pass++ {
				_, _ = r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
				current := installationFor(t, r.client)
				if deleting := current.GetDeletionTimestamp() != nil; deleting != tc.deleting {
					t.Fatalf("pass %d deleting = %t, want %t", pass, deleting, tc.deleting)
				}
				if !reflect.DeepEqual(current.GetFinalizers(), []string{model.Finalizer}) {
					t.Fatalf("pass %d changed finalizers: %v", pass, current.GetFinalizers())
				}
				currentStatus := current.Object["status"].(map[string]any)
				checkCondition(t, currentStatus, "Degraded", "True", "RecoveryRequired")
				if currentStatus["appliedRevision"] != int64(2) || currentStatus["currentVersion"] != r.bundle.Version {
					t.Fatalf("pass %d overwrote committed status: %#v", pass, currentStatus)
				}
				if !reflect.DeepEqual(currentStatus["central"], beforeCentral) {
					t.Fatalf("pass %d overwrote central evidence: got %#v want %#v", pass, currentStatus["central"], beforeCentral)
				}
				checkpoint := reconciliationFor(t, current)
				if !reflect.DeepEqual(checkpoint, beforeCheckpoint) {
					t.Fatalf("pass %d changed checkpoint:\ngot  %#v\nwant %#v", pass, checkpoint, beforeCheckpoint)
				}
				if _, exists := checkpoint["cleanup"]; exists {
					t.Fatalf("pass %d persisted cleanup plan: %#v", pass, checkpoint["cleanup"])
				}
				if mutations() != 0 {
					t.Fatalf("pass %d issued %d cleanup/network mutations: %v", pass, mutations(), tc.name)
				}
				afterOwned := &corev1.ConfigMap{}
				if err := r.client.Get(ctx, client.ObjectKeyFromObject(owned), afterOwned); err != nil {
					t.Fatalf("pass %d lost existing operand: %v", pass, err)
				}
				if afterOwned.GetUID() != liveOwned.GetUID() || afterOwned.GetResourceVersion() != liveOwned.GetResourceVersion() {
					t.Fatalf("pass %d mutated existing operand: %#v", pass, afterOwned)
				}
			}
			assertNoJournalConfigMaps(t, r.client)
		})
	}
}

func TestInvalidCommittedTopologySupportedCounts(t *testing.T) {
	makeBindings := func(prefix string, count int) []model.Binding {
		out := make([]model.Binding, count)
		for i := range out {
			out[i] = model.Binding{Node: fmt.Sprintf("%s-%d", prefix, i)}
		}
		return out
	}
	cases := []struct {
		name             string
		applied, working []model.Binding
		invalid          bool
	}{
		{name: "fresh precommit without applied", working: makeBindings("active", 1)},
		{name: "single member replacement", applied: makeBindings("applied", 1), working: makeBindings("active", 1)},
		{name: "three member replacement", applied: makeBindings("applied", 3), working: makeBindings("active", 3)},
		{name: "two members", applied: makeBindings("applied", 2), working: makeBindings("active", 2), invalid: true},
		{name: "truncated working to one", applied: makeBindings("applied", 3), working: makeBindings("active", 1), invalid: true},
		{name: "truncated working to two", applied: makeBindings("applied", 3), working: makeBindings("active", 2), invalid: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := model.NewState("uid")
			if tc.applied != nil {
				state.Applied = &model.Snapshot{Bindings: tc.applied}
			}
			state.Bindings = tc.working
			if got := invalidCommittedTopology(state); got != tc.invalid {
				t.Fatalf("invalidCommittedTopology() = %t, want %t", got, tc.invalid)
			}
		})
	}
}
