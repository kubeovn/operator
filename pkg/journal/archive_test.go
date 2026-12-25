package journal

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestArchiveStalePreservesEvidenceAndReleasesActiveName(t *testing.T) {
	ctx := t.Context()
	state := model.NewState(testUID)
	state.Inputs = map[string]any{"replicas": int64(3)}
	state.Bootstrap["phase"] = "Applying"
	active := validRecord(t, testNamespace, testUID, state)
	active.Labels["example.com/keep"] = "label"
	active.Annotations = map[string]string{"example.com/keep": "annotation"}
	active.Data["unrelated"] = "keep"
	active.BinaryData = map[string][]byte{"binary": []byte("keep")}
	c := newFakeClient(t, active)

	archived, err := ArchiveStale(ctx, c, testNamespace, otherUID)
	if err != nil || !archived {
		t.Fatalf("ArchiveStale() = %t, %v; want true, nil", archived, err)
	}

	liveActive := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: model.RecordName}, liveActive); !apierrors.IsNotFound(err) {
		t.Fatalf("active record after archive: %v", err)
	}
	archive := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: testNamespace, Name: ArchiveName(testUID)}
	if err := c.Get(ctx, key, archive); err != nil {
		t.Fatalf("get archived journal: %v", err)
	}
	if archive.Immutable == nil || !*archive.Immutable {
		t.Fatalf("archived journal immutable = %v, want true", archive.Immutable)
	}
	if len(archive.OwnerReferences) != 0 {
		t.Fatalf("archived journal owner references = %#v, want none", archive.OwnerReferences)
	}
	if archive.Labels[InstallationUIDLabel] != string(testUID) || archive.Labels["example.com/keep"] != "label" {
		t.Fatalf("archived journal labels = %#v", archive.Labels)
	}
	if archive.Annotations["example.com/keep"] != "annotation" {
		t.Fatalf("archived journal annotations = %#v", archive.Annotations)
	}
	if !reflect.DeepEqual(archive.Data, active.Data) || !reflect.DeepEqual(archive.BinaryData, active.BinaryData) {
		t.Fatalf("archived evidence differs from active record:\ngot data=%#v binary=%#v\nwant data=%#v binary=%#v",
			archive.Data, archive.BinaryData, active.Data, active.BinaryData)
	}
	if err := unpackArchivedState(archive); err != nil {
		t.Fatalf("archived state is invalid: %v", err)
	}

	if namespace, err := Find(ctx, c, testUID); err != nil || namespace != "" {
		t.Fatalf("Find(oldUID) = %q, %v; want empty, nil", namespace, err)
	}
	store, err := Open(ctx, c, testNamespace, otherUID)
	if err != nil {
		t.Fatalf("Open(newUID) after archive error = %v", err)
	}
	if store.Exists || store.State.InstallationUID != otherUID {
		t.Fatalf("new store = %#v, want empty state for %q", store, otherUID)
	}
	store.State.Inputs = map[string]any{"replicas": int64(1)}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save(newUID) after archive error = %v", err)
	}
	newActive := getRecord(ctx, t, c)
	if newActive.Labels[InstallationUIDLabel] != string(otherUID) {
		t.Fatalf("new active UID label = %q, want %q", newActive.Labels[InstallationUIDLabel], otherUID)
	}
	verifyRecordState(t, newActive, otherUID, func(state *model.State) {
		if got, ok := state.Inputs["replicas"].(int64); !ok || got != 1 {
			t.Fatalf("new active replicas = %#v (%T), want int64(1)", got, got)
		}
	})
	if err := c.Get(ctx, key, archive); err != nil {
		t.Fatalf("archived journal disappeared after new active creation: %v", err)
	}
}

func TestArchiveStaleReusesMatchingArchiveAndHandlesReentry(t *testing.T) {
	ctx := t.Context()
	state := model.NewState(testUID)
	state.Inputs = map[string]any{"replicas": int64(3)}
	active := validRecord(t, testNamespace, testUID, state)
	archive := archivedRecord(active, testUID)
	c := newFakeClient(t, active, archive)

	archived, err := ArchiveStale(ctx, c, testNamespace, otherUID)
	if err != nil || !archived {
		t.Fatalf("ArchiveStale() with existing archive = %t, %v; want true, nil", archived, err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: model.RecordName}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("active record still exists after reentry: %v", err)
	}
	if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err != nil || archived {
		t.Fatalf("second ArchiveStale() = %t, %v; want false, nil", archived, err)
	}
	stored := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(archive), stored); err != nil {
		t.Fatalf("archive missing after second call: %v", err)
	}

	current := validRecord(t, testNamespace, otherUID, model.NewState(otherUID))
	if err := c.Create(ctx, current); err != nil {
		t.Fatalf("create current active record: %v", err)
	}
	if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err != nil || archived {
		t.Fatalf("ArchiveStale() for matching current UID = %t, %v; want false, nil", archived, err)
	}
	if got := getRecord(ctx, t, c); got.Labels[InstallationUIDLabel] != string(otherUID) {
		t.Fatalf("current active UID = %q, want %q", got.Labels[InstallationUIDLabel], otherUID)
	}
}

func TestArchiveStaleRejectsMalformedAndConflictingRecords(t *testing.T) {
	ctx := t.Context()
	state := model.NewState(testUID)
	state.Inputs = map[string]any{"replicas": int64(3)}

	t.Run("missing UID label", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, state)
		active.Labels = nil
		c := newFakeClient(t, active)
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); !errors.Is(err, ErrInvalidRecord) || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want false, ErrInvalidRecord", archived, err)
		}
		if got := getRecord(ctx, t, c); got.Labels != nil {
			t.Fatalf("malformed active record was replaced: %#v", got)
		}
	})

	t.Run("state UID mismatch", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, model.NewState(otherUID))
		c := newFakeClient(t, active)
		if archived, err := ArchiveStale(ctx, c, testNamespace, types.UID("third-uid")); !errors.Is(err, ErrUIDMismatch) || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want false, ErrUIDMismatch", archived, err)
		}
		if got := getRecord(ctx, t, c); got.Labels[InstallationUIDLabel] != string(testUID) {
			t.Fatalf("mismatched active record was changed: %#v", got)
		}
		if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: ArchiveName(testUID)}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
			t.Fatalf("mismatched record was archived: %v", err)
		}
	})

	t.Run("conflicting archive", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, state)
		conflictState := model.NewState(testUID)
		conflictState.Inputs = map[string]any{"replicas": int64(1)}
		conflict := archivedRecord(validRecord(t, testNamespace, testUID, conflictState), testUID)
		c := newFakeClient(t, active, conflict)
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); !errors.Is(err, ErrArchiveConflict) || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want false, ErrArchiveConflict", archived, err)
		}
		if got := getRecord(ctx, t, c); got.Data[StateKey] != active.Data[StateKey] {
			t.Fatal("conflicting archive caused active evidence to be removed or changed")
		}
		stored := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(conflict), stored); err != nil || stored.Data[StateKey] != conflict.Data[StateKey] {
			t.Fatalf("conflicting archive was overwritten: %#v, %v", stored, err)
		}
	})

	t.Run("mutable existing archive", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, state)
		archive := archivedRecord(active, testUID)
		archive.Immutable = nil
		c := newFakeClient(t, active, archive)
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); !errors.Is(err, ErrInvalidRecord) || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want false, ErrInvalidRecord", archived, err)
		}
		getRecord(ctx, t, c)
	})
}

func TestArchiveStaleRefusesProtectedActiveRecords(t *testing.T) {
	ctx := t.Context()
	assertRetained := func(t *testing.T, c client.Client, original *corev1.ConfigMap) {
		t.Helper()
		got := getRecord(ctx, t, c)
		if !reflect.DeepEqual(got, original) {
			t.Fatalf("protected active record changed:\ngot=%#v\nwant=%#v", got, original)
		}
		archive := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: ArchiveName(testUID)}, archive); !apierrors.IsNotFound(err) {
			t.Fatalf("protected active record was archived: %v", err)
		}
	}

	t.Run("owned", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, model.NewState(testUID))
		active.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "old-owner"}}
		c := newFakeClient(t, active)
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err == nil || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want refusal", archived, err)
		}
		assertRetained(t, c, active)
	})

	t.Run("terminating", func(t *testing.T) {
		active := validRecord(t, testNamespace, testUID, model.NewState(testUID))
		active.Finalizers = []string{"example.com/hold"}
		c := newFakeClient(t, active)
		if err := c.Delete(ctx, active); err != nil {
			t.Fatalf("mark active record terminating: %v", err)
		}
		live := getRecord(ctx, t, c)
		if live.DeletionTimestamp == nil {
			t.Fatal("active record has no deletion timestamp")
		}
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err == nil || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want refusal", archived, err)
		}
		assertRetained(t, c, live)
	})

	t.Run("pending write", func(t *testing.T) {
		state := model.NewState(testUID)
		state.Pending = &model.Intent{Key: "Deployment/kube-system/ovn-central1", Action: "delete", RequestUID: testUID}
		active := validRecord(t, testNamespace, testUID, state)
		c := newFakeClient(t, active)
		if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err == nil || archived {
			t.Fatalf("ArchiveStale() = %t, %v; want refusal", archived, err)
		}
		assertRetained(t, c, active)
	})
}

func TestArchiveStaleVerifiesCreatedArchive(t *testing.T) {
	ctx := t.Context()
	active := validRecord(t, testNamespace, testUID, model.NewState(testUID))
	base := newFakeClient(t, active)
	c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := cl.Create(ctx, obj, opts...); err != nil {
				return err
			}
			archive, ok := obj.(*corev1.ConfigMap)
			if ok {
				archive.Immutable = nil
			}
			return nil
		},
	})

	archived, err := ArchiveStale(ctx, c, testNamespace, otherUID)
	if !errors.Is(err, ErrInvalidRecord) || archived {
		t.Fatalf("ArchiveStale() = %t, %v; want false, ErrInvalidRecord", archived, err)
	}
	if got := getRecord(ctx, t, c); !reflect.DeepEqual(got, active) {
		t.Fatalf("active record changed after archive verification failed: %#v", got)
	}
}

func TestArchiveStaleUsesDeletePreconditions(t *testing.T) {
	ctx := t.Context()
	active := validRecord(t, testNamespace, testUID, model.NewState(testUID))
	base := newFakeClient(t, active)
	mutated := false
	c := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := cl.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if mutated {
				return nil
			}
			mutated = true
			live := &corev1.ConfigMap{}
			if err := cl.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: model.RecordName}, live); err != nil {
				return err
			}
			live.Annotations = map[string]string{"example.com/concurrent": "update"}
			return cl.Update(ctx, live)
		},
	})

	if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); !apierrors.IsConflict(err) || archived {
		t.Fatalf("ArchiveStale() = %t, %v; want false, Conflict", archived, err)
	}
	if got := getRecord(ctx, t, c); got.Annotations["example.com/concurrent"] != "update" {
		t.Fatalf("concurrent active update was lost: %#v", got.Annotations)
	}
	archive := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: ArchiveName(testUID)}, archive); err != nil {
		t.Fatalf("archive after conflicted delete missing: %v", err)
	}
	if archived, err := ArchiveStale(ctx, c, testNamespace, otherUID); err != nil || !archived {
		t.Fatalf("ArchiveStale() retry = %t, %v; want true, nil", archived, err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: model.RecordName}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("active record after retry: %v", err)
	}
}

func TestArchiveStaleValidatesInputs(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t)
	if archived, err := ArchiveStale(ctx, nil, testNamespace, testUID); err == nil || archived {
		t.Fatal("ArchiveStale() with nil client succeeded")
	}
	if archived, err := ArchiveStale(ctx, c, "", testUID); err == nil || archived {
		t.Fatal("ArchiveStale() with empty namespace succeeded")
	}
	if archived, err := ArchiveStale(ctx, c, testNamespace, ""); err == nil || archived {
		t.Fatal("ArchiveStale() with empty UID succeeded")
	}
}

func unpackArchivedState(record *corev1.ConfigMap) error {
	compressed, err := base64.StdEncoding.DecodeString(record.Data[StateKey])
	if err != nil {
		return err
	}
	var state model.State
	return Unpack(compressed, &state)
}
