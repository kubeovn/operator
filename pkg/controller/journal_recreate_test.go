package controller

import (
	"context"
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestRecreatedInstallationArchivesPreviousJournalByUID(t *testing.T) {
	ctx := t.Context()
	r, original := writerFixture(t)
	oldUID := original.GetUID()

	w := openPass(t, r, original)
	w.State.Adoption["phase"] = "Paused"
	if err := w.Save(ctx); err != nil {
		t.Fatalf("save original journal: %v", err)
	}
	before := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: model.RecordName}, before); err != nil {
		t.Fatalf("read original journal: %v", err)
	}
	if err := r.client.Delete(ctx, original); err != nil {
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

	active := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: model.RecordName}, active); !apierrors.IsNotFound(err) {
		t.Fatalf("stale active journal still blocks %q: %v", newUID, err)
	}
	archive := &corev1.ConfigMap{}
	archiveKey := client.ObjectKey{Namespace: w.Namespace, Name: journal.ArchiveName(oldUID)}
	if err := r.client.Get(ctx, archiveKey, archive); err != nil {
		t.Fatalf("read archived journal for %q: %v", oldUID, err)
	}
	if archive.Labels[journal.InstallationUIDLabel] != string(oldUID) {
		t.Fatalf("archived UID label = %q, want %q", archive.Labels[journal.InstallationUIDLabel], oldUID)
	}
	if archive.Immutable == nil || !*archive.Immutable || len(archive.OwnerReferences) != 0 {
		t.Fatalf("archived journal must be immutable and outside the Installation owner tree: %#v", archive)
	}
	if !reflect.DeepEqual(archive.Data, before.Data) || !reflect.DeepEqual(archive.BinaryData, before.BinaryData) {
		t.Fatalf("archived evidence differs from original record:\narchived=%#v/%#v\noriginal=%#v/%#v",
			archive.Data, archive.BinaryData, before.Data, before.BinaryData)
	}

	next.State.Inputs = map[string]any{"replicas": int64(1)}
	if err := next.Save(ctx); err != nil {
		t.Fatalf("save fresh replacement journal: %v", err)
	}
	current := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: model.RecordName}, current); err != nil {
		t.Fatalf("read replacement journal: %v", err)
	}
	if current.Labels[journal.InstallationUIDLabel] != string(newUID) {
		t.Fatalf("replacement active UID = %q, want %q", current.Labels[journal.InstallationUIDLabel], newUID)
	}
	reopened, err := r.open(ctx, replacement)
	if err != nil {
		t.Fatalf("restart after replacement journal creation: %v", err)
	}
	if !reopened.store.Exists || reopened.State.InstallationUID != newUID {
		t.Fatalf("reopened replacement = exists %t, state UID %q", reopened.store.Exists, reopened.State.InstallationUID)
	}
	if err := r.client.Get(ctx, archiveKey, archive); err != nil {
		t.Fatalf("archive lost after replacement journal save: %v", err)
	}
	if got := archive.Labels[journal.InstallationUIDLabel]; got != string(oldUID) {
		t.Fatalf("archive UID after replacement save = %q, want %q", got, oldUID)
	}
}

func TestAdoptionNamespaceSwitchArchivesStaleJournal(t *testing.T) {
	ctx := t.Context()
	r, current := writerFixture(t)
	const customNamespace = "kube-ovn"
	const earlierUID = types.UID("earlier-installation-uid")

	stale, err := journal.Open(ctx, r.client, customNamespace, earlierUID)
	if err != nil {
		t.Fatalf("open stale journal in adoption workload namespace: %v", err)
	}
	stale.State.Adoption["phase"] = "Paused"
	if err := stale.Save(ctx); err != nil {
		t.Fatalf("save stale journal in adoption workload namespace: %v", err)
	}

	w := openPass(t, r, current)
	w.Namespace = customNamespace
	w.State.Inputs = map[string]any{"replicas": int64(1)}
	if err := w.Save(ctx); err != nil {
		t.Fatalf("switch adoption namespace with stale journal: %v", err)
	}

	archiveKey := client.ObjectKey{Namespace: customNamespace, Name: journal.ArchiveName(earlierUID)}
	archive := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, archiveKey, archive); err != nil {
		t.Fatalf("read stale namespace archive: %v", err)
	}
	if archive.Labels[journal.InstallationUIDLabel] != string(earlierUID) {
		t.Fatalf("archived namespace UID = %q, want %q", archive.Labels[journal.InstallationUIDLabel], earlierUID)
	}
	active := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: customNamespace, Name: model.RecordName}, active); err != nil {
		t.Fatalf("read current namespace journal: %v", err)
	}
	if active.Labels[journal.InstallationUIDLabel] != string(current.GetUID()) {
		t.Fatalf("active namespace UID = %q, want %q", active.Labels[journal.InstallationUIDLabel], current.GetUID())
	}
}

func saveJournalForTest(t *testing.T, c client.Client, namespace string, uid types.UID, mutate func(*model.State)) {
	t.Helper()
	store, err := journal.Open(t.Context(), c, namespace, uid)
	if err != nil {
		t.Fatalf("open journal for %q: %v", uid, err)
	}
	if mutate != nil {
		mutate(store.State)
	}
	if err := store.Save(t.Context()); err != nil {
		t.Fatalf("save journal for %q: %v", uid, err)
	}
}

func assertActiveJournalUID(t *testing.T, c client.Client, namespace string, uid types.UID) *corev1.ConfigMap {
	t.Helper()
	active := &corev1.ConfigMap{}
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: model.RecordName}, active); err != nil {
		t.Fatalf("read active journal: %v", err)
	}
	if got := active.Labels[journal.InstallationUIDLabel]; got != string(uid) {
		t.Fatalf("active journal UID = %q, want %q", got, uid)
	}
	return active
}

func TestOpenJournalRequiresCleanLiveInstallation(t *testing.T) {
	ctx := t.Context()

	t.Run("stale reconcile UID", func(t *testing.T) {
		r, live := writerFixture(t)
		saveJournalForTest(t, r.client, "kube-system", live.GetUID(), nil)
		request := live.DeepCopy()
		request.SetUID("old-reconcile-uid")
		if _, err := r.open(ctx, request); err == nil {
			t.Fatal("open with stale reconcile UID succeeded")
		}
		assertActiveJournalUID(t, r.client, "kube-system", live.GetUID())
	})

	t.Run("unmanaged installation", func(t *testing.T) {
		r, live := writerFixture(t)
		saveJournalForTest(t, r.client, "kube-system", "previous-installation", nil)
		live.Object["spec"].(map[string]any)["managementState"] = "Unmanaged"
		if err := r.client.Update(ctx, live); err != nil {
			t.Fatalf("mark Installation Unmanaged: %v", err)
		}
		if _, err := r.open(ctx, live.DeepCopy()); err == nil {
			t.Fatal("open for Unmanaged Installation succeeded")
		}
		assertActiveJournalUID(t, r.client, "kube-system", "previous-installation")
	})

	t.Run("applied revision", func(t *testing.T) {
		r, live := writerFixture(t)
		saveJournalForTest(t, r.client, "kube-system", "previous-installation", nil)
		live.Object["status"] = map[string]any{"appliedRevision": int64(1)}
		if err := r.client.Status().Update(ctx, live); err != nil {
			t.Fatalf("set appliedRevision: %v", err)
		}
		if _, err := r.open(ctx, installationFor(t, r.client)); err == nil {
			t.Fatal("open for applied Installation succeeded")
		}
		assertActiveJournalUID(t, r.client, "kube-system", "previous-installation")
	})

	for name, status := range map[string]map[string]any{
		"bootstrap started": {"bootstrap": map[string]any{"operandWriteStarted": true}},
		"adoption started":  {"adoption": map[string]any{"lastCheckpoint": "ApplyPending"}},
	} {
		t.Run(name, func(t *testing.T) {
			r, live := writerFixture(t)
			saveJournalForTest(t, r.client, "kube-system", "previous-installation", nil)
			live.Object["status"] = status
			if err := r.client.Status().Update(ctx, live); err != nil {
				t.Fatalf("set status: %v", err)
			}
			if _, err := r.open(ctx, installationFor(t, r.client)); err == nil {
				t.Fatal("open for started Installation succeeded")
			}
			assertActiveJournalUID(t, r.client, "kube-system", "previous-installation")
		})
	}

	t.Run("deleting installation", func(t *testing.T) {
		r, live := writerFixture(t)
		saveJournalForTest(t, r.client, "kube-system", "previous-installation", nil)
		if err := r.client.Delete(ctx, live); err != nil {
			t.Fatalf("mark Installation deleting: %v", err)
		}
		deleting := installationFor(t, r.client)
		if deleting.GetDeletionTimestamp() == nil {
			t.Fatal("Installation is not marked deleting")
		}
		if _, err := r.open(ctx, deleting); err == nil {
			t.Fatal("open for deleting Installation succeeded")
		}
		assertActiveJournalUID(t, r.client, "kube-system", "previous-installation")
	})

	t.Run("pending old journal", func(t *testing.T) {
		r, live := writerFixture(t)
		saveJournalForTest(t, r.client, "kube-system", "previous-installation", func(state *model.State) {
			state.Pending = &model.Intent{Key: "Deployment/kube-system/ovn-central1", Action: "delete", RequestUID: "previous-installation"}
		})
		if _, err := r.open(ctx, live); err == nil {
			t.Fatal("open displaced a journal with a pending write")
		}
		assertActiveJournalUID(t, r.client, "kube-system", "previous-installation")
	})
}

func TestOpenJournalPreservesLiveReadError(t *testing.T) {
	r, live := writerFixture(t)
	saveJournalForTest(t, r.client, "kube-system", "previous-installation", nil)
	readErr := errors.New("live Installation read failed")
	base, ok := r.client.(client.WithWatch)
	if !ok {
		t.Fatal("fixture client does not support watches")
	}
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == model.Name {
				return readErr
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := openJournal(t.Context(), c, "kube-system", live.GetUID()); !errors.Is(err, readErr) {
		t.Fatalf("openJournal() error = %v; want wrapped %v", err, readErr)
	}
	assertActiveJournalUID(t, c, "kube-system", "previous-installation")
}
