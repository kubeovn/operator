package controller

import (
	"context"
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestIntentRecordsObservedIdentityBeforeDispatch(t *testing.T) {
	for _, action := range []string{"update", "delete"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			desired := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "observed-" + action},
				Data:       map[string]string{"value": "old"},
			}
			if _, err := w.Ensure(ctx, desired); err != nil {
				t.Fatal(err)
			}
			live := &corev1.ConfigMap{}
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
				t.Fatal(err)
			}
			key := model.Key("ConfigMap", desired.Namespace, desired.Name)
			switch action {
			case "update":
				w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						if obj.GetName() == desired.Name {
							return context.DeadlineExceeded
						}
						return c.Update(ctx, obj, opts...)
					},
				})
				desired.Data["value"] = "new"
				if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("interrupted update = %v", err)
				}
			case "delete":
				w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if obj.GetName() == desired.Name {
							return context.DeadlineExceeded
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
				if _, err := w.Delete(ctx, w.State.Inventory[key]); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("interrupted delete = %v", err)
				}
			}
			next := openPass(t, r, installationFor(t, r.client))
			pending := next.State.Pending
			if pending == nil || pending.Action != action {
				t.Fatalf("pending = %+v, want %s", pending, action)
			}
			if pending.UID != live.GetUID() || pending.Entry.UID != live.GetUID() ||
				pending.ResourceVersion == "" || pending.ResourceVersion != live.GetResourceVersion() {
				t.Fatalf("recorded identity UID %q RV %q, want UID %q RV %q",
					pending.UID, pending.ResourceVersion, live.GetUID(), live.GetResourceVersion())
			}
		})
	}
}

func TestResolveClearsUnissuedUpdateAndAppliesLatestTarget(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "unissued-update"},
		Data:       map[string]string{"value": "original"},
	}
	if _, err := w.Ensure(ctx, desired); err != nil {
		t.Fatal(err)
	}
	key := model.Key("ConfigMap", desired.Namespace, desired.Name)
	oldEntry := w.State.Inventory[key]
	live := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	observedRV := live.GetResourceVersion()
	w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() == desired.Name {
				return context.DeadlineExceeded
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	desired.Data["value"] = "stale"
	if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("interrupted update = %v", err)
	}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	if live.Data["value"] != "original" || live.GetResourceVersion() != observedRV {
		t.Fatalf("live changed without dispatch: %v RV %s", live.Data, live.GetResourceVersion())
	}

	recovered := openPass(t, r, installationFor(t, r.client))
	stale := openPass(t, r, installationFor(t, r.client))
	if err := recovered.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	if recovered.State.Pending != nil {
		t.Fatalf("unissued update remained pending: %+v", recovered.State.Pending)
	}
	if len(recovered.State.Inventory) != 1 || !reflect.DeepEqual(recovered.State.Inventory[key], oldEntry) {
		t.Fatalf("inventory changed while clearing intent: %+v", recovered.State.Inventory)
	}
	if err := stale.resolve(ctx); !apierrors.IsConflict(err) || stale.State.Pending == nil {
		t.Fatalf("concurrent clear did not preserve pending intent: err=%v pending=%+v", err, stale.State.Pending)
	}
	persisted := openPass(t, r, installationFor(t, r.client))
	if persisted.State.Pending != nil || !reflect.DeepEqual(persisted.State.Inventory[key], oldEntry) {
		t.Fatalf("status checkpoint CAS did not preserve prior inventory: pending=%+v inventory=%+v", persisted.State.Pending, persisted.State.Inventory)
	}

	desired.Data["value"] = "latest"
	if changed, err := persisted.Ensure(ctx, desired); err != nil || !changed {
		t.Fatalf("recompute latest target: changed=%t err=%v", changed, err)
	}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	if live.Data["value"] != "latest" {
		t.Fatalf("applied stale target: %v", live.Data)
	}
}

func TestResolveClearsUnissuedDeleteAndRecomputes(t *testing.T) {
	for _, keep := range []bool{true, false} {
		name := "delete"
		if keep {
			name = "keep"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			desired := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "unissued-delete-" + name},
				Data:       map[string]string{"value": "original"},
			}
			if _, err := w.Ensure(ctx, desired); err != nil {
				t.Fatal(err)
			}
			key := model.Key("ConfigMap", desired.Namespace, desired.Name)
			oldEntry := w.State.Inventory[key]
			live := &corev1.ConfigMap{}
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
				t.Fatal(err)
			}
			observedRV := live.GetResourceVersion()
			w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if obj.GetName() == desired.Name {
						return context.DeadlineExceeded
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			if _, err := w.Delete(ctx, oldEntry); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("interrupted delete = %v", err)
			}
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
				t.Fatal(err)
			}
			if live.GetResourceVersion() != observedRV {
				t.Fatalf("live changed without dispatch: RV %s", live.GetResourceVersion())
			}

			recovered := openPass(t, r, installationFor(t, r.client))
			if err := recovered.resolve(ctx); err != nil {
				t.Fatal(err)
			}
			if recovered.State.Pending != nil || len(recovered.State.Inventory) != 1 ||
				!reflect.DeepEqual(recovered.State.Inventory[key], oldEntry) {
				t.Fatalf("unissued delete recovery: pending=%+v inventory=%+v", recovered.State.Pending, recovered.State.Inventory)
			}
			persisted := openPass(t, r, installationFor(t, r.client))
			if persisted.State.Pending != nil || !reflect.DeepEqual(persisted.State.Inventory[key], oldEntry) {
				t.Fatalf("status checkpoint CAS did not preserve inventory: pending=%+v inventory=%+v", persisted.State.Pending, persisted.State.Inventory)
			}

			if keep {
				desired.Data["value"] = "latest"
				if changed, err := persisted.Ensure(ctx, desired); err != nil || !changed {
					t.Fatalf("reconcile latest desired keep: changed=%t err=%v", changed, err)
				}
				if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
					t.Fatalf("object deleted despite latest desired keep: %v", err)
				}
				if live.Data["value"] != "latest" {
					t.Fatalf("latest value = %q", live.Data["value"])
				}
				return
			}
			changed, err := persisted.Delete(ctx, persisted.State.Inventory[key])
			if err != nil || !changed || persisted.State.Pending != nil || len(persisted.State.Inventory) != 0 {
				t.Fatalf("recomputed delete: changed=%t err=%v pending=%+v inventory=%+v", changed, err, persisted.State.Pending, persisted.State.Inventory)
			}
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); !apierrors.IsNotFound(err) {
				t.Fatalf("object still present after recomputed delete: %v", err)
			}
		})
	}
}

func TestResolveRetainsIntentWhenLiveVersionChanged(t *testing.T) {
	for _, action := range []string{"update", "delete"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			desired := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "changed-rv-" + action},
				Data:       map[string]string{"value": "original"},
			}
			if _, err := w.Ensure(ctx, desired); err != nil {
				t.Fatal(err)
			}
			key := model.Key("ConfigMap", desired.Namespace, desired.Name)
			entry := w.State.Inventory[key]
			switch action {
			case "update":
				w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						if obj.GetName() == desired.Name {
							return context.DeadlineExceeded
						}
						return c.Update(ctx, obj, opts...)
					},
				})
				desired.Data["value"] = "planned"
				if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("interrupted update = %v", err)
				}
			case "delete":
				w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if obj.GetName() == desired.Name {
							return context.DeadlineExceeded
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
				if _, err := w.Delete(ctx, entry); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("interrupted delete = %v", err)
				}
			}
			live := &corev1.ConfigMap{}
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
				t.Fatal(err)
			}
			if live.Annotations == nil {
				live.Annotations = map[string]string{}
			}
			live.Annotations["external/change"] = "observed"
			if err := r.client.Update(ctx, live); err != nil {
				t.Fatal(err)
			}

			next := openPass(t, r, installationFor(t, r.client))
			if err := next.resolve(ctx); err == nil {
				t.Fatal("changed resourceVersion was accepted as unissued")
			}
			if next.State.Pending == nil {
				t.Fatal("changed resourceVersion cleared pending intent")
			}
			reopened := openPass(t, r, installationFor(t, r.client))
			if reopened.State.Pending == nil || reopened.State.Pending.Action != action {
				t.Fatalf("pending intent not retained: %+v", reopened.State.Pending)
			}
			if _, exists := reopened.State.Inventory[key]; !exists {
				t.Fatal("inventory lost while retaining pending intent")
			}
		})
	}
}

func TestResolveRetainsIntentWithoutUnambiguousProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*testing.T, *Reconciler, *writer, *corev1.ConfigMap, string)
	}{
		{name: "missing-resource-version", mutate: func(*testing.T, *Reconciler, *writer, *corev1.ConfigMap, string) {}},
		{
			name: "foreign-owner",
			mutate: func(t *testing.T, r *Reconciler, _ *writer, live *corev1.ConfigMap, _ string) {
				t.Helper()
				live.OwnerReferences = []metav1.OwnerReference{model.Owner(types.UID("foreign-installation"))}
				if err := r.client.Update(t.Context(), live); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "foreign-managed-uid-annotation",
			mutate: func(t *testing.T, r *Reconciler, _ *writer, live *corev1.ConfigMap, _ string) {
				t.Helper()
				live.Annotations[managedUID] = "foreign-installation"
				if err := r.client.Update(t.Context(), live); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "multiple-controller-owners",
			mutate: func(t *testing.T, r *Reconciler, _ *writer, live *corev1.ConfigMap, _ string) {
				t.Helper()
				other := model.Owner(types.UID("second-installation"))
				live.OwnerReferences = append(live.OwnerReferences, other)
				if err := r.client.Update(t.Context(), live); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "terminating",
			mutate: func(t *testing.T, r *Reconciler, _ *writer, live *corev1.ConfigMap, _ string) {
				t.Helper()
				live.Finalizers = []string{"test.alauda.io/hold"}
				if err := r.client.Update(t.Context(), live); err != nil {
					t.Fatal(err)
				}
				if err := r.client.Delete(t.Context(), live); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unmanaged",
			mutate: func(t *testing.T, r *Reconciler, _ *writer, _ *corev1.ConfigMap, _ string) {
				t.Helper()
				install := installationFor(t, r.client)
				section(install.Object, "spec")["managementState"] = "Unmanaged"
				if err := r.client.Update(t.Context(), install); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w := openPass(t, r, install)
			live := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "proof-" + tc.name},
				Data:       map[string]string{"value": "old"},
			}
			if _, err := w.Ensure(ctx, live); err != nil {
				t.Fatal(err)
			}
			key := model.Key("ConfigMap", live.Namespace, live.Name)
			entry := w.State.Inventory[key]
			if err := r.client.Get(ctx, client.ObjectKeyFromObject(live), live); err != nil {
				t.Fatal(err)
			}
			if tc.name != "unmanaged" {
				tc.mutate(t, r, w, live, key)
				if err := r.client.Get(ctx, client.ObjectKeyFromObject(live), live); err != nil {
					t.Fatal(err)
				}
			}
			entry.UID = live.GetUID()
			entry.Managed = mutateManagedValue(t, entry.Managed, "planned")
			resourceVersion := live.GetResourceVersion()
			if tc.name == "missing-resource-version" {
				resourceVersion = ""
			}
			candidate := openPass(t, r, installationFor(t, r.client))
			if err := candidate.beginObserved(ctx, entry, "update", resourceVersion); err != nil {
				t.Fatal(err)
			}
			if tc.name == "unmanaged" {
				tc.mutate(t, r, w, live, key)
			}
			next := openPass(t, r, installationFor(t, r.client))
			if err := next.resolve(ctx); err == nil {
				t.Fatal("unverified intent was cleared")
			}
			if next.State.Pending == nil {
				t.Fatal("unverified intent was not retained")
			}
			reopened := openPass(t, r, installationFor(t, r.client))
			if reopened.State.Pending == nil || reopened.State.Pending.ResourceVersion != resourceVersion {
				t.Fatalf("status checkpoint lost protected intent: %+v", reopened.State.Pending)
			}
			if entry, ok := reopened.State.Inventory[key]; !ok || entry.UID == "" {
				t.Fatal("inventory lost while protecting intent")
			}
		})
	}
}

func mutateManagedValue(t *testing.T, managed []byte, value string) []byte {
	t.Helper()
	var rendered corev1.ConfigMap
	if err := journal.Unpack(managed, &rendered); err != nil {
		t.Fatal(err)
	}
	if rendered.Data == nil {
		rendered.Data = map[string]string{}
	}
	rendered.Data["value"] = value
	next, err := journal.Pack(&rendered)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func TestResolveRetainsIntentWithWrongUID(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "wrong-uid"},
		Data:       map[string]string{"value": "old"},
	}
	if _, err := w.Ensure(ctx, desired); err != nil {
		t.Fatal(err)
	}
	live := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	key := model.Key("ConfigMap", desired.Namespace, desired.Name)
	w.State.Pending = &model.Intent{
		Entry: w.State.Inventory[key], Key: key, Action: "update",
		Hash: hash(w.State.Inventory[key].Managed), UID: "other-uid",
		RequestUID: w.UID, ResourceVersion: live.GetResourceVersion(), Generation: w.Installation.GetGeneration(),
	}
	w.State.Pending.Entry.UID = "other-uid"
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	if err := next.resolve(ctx); err == nil {
		t.Fatal("wrong UID was accepted as unissued")
	}
	if next.State.Pending == nil {
		t.Fatal("wrong UID cleared pending intent")
	}
	if reopened := openPass(t, r, installationFor(t, r.client)); reopened.State.Pending == nil {
		t.Fatal("wrong UID did not retain persisted pending intent")
	}
}

func TestResolveClearsAdoptedAndRetainedUnissuedUpdates(t *testing.T) {
	t.Run("adoption-transfer", func(t *testing.T) {
		ctx := t.Context()
		r, install := writerFixture(t)
		source := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "kube-system", Name: "adopted-source",
				Labels: map[string]string{"app.kubernetes.io/managed-by": "kube-ovn-operator"},
			},
			Data: map[string]string{"value": "helm"},
		}
		if err := r.client.Create(ctx, source); err != nil {
			t.Fatal(err)
		}
		w := openPass(t, r, install)
		key := model.Key("ConfigMap", source.Namespace, source.Name)
		w.State.Source[key] = source.GetUID()
		w.State.Adoption["metadataTransferDone"] = true
		if err := w.Save(ctx); err != nil {
			t.Fatal(err)
		}
		w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if obj.GetName() == source.Name {
					return context.DeadlineExceeded
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		desired := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: source.Namespace, Name: source.Name},
			Data:       map[string]string{"value": "stale"},
		}
		if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("interrupted adoption update = %v", err)
		}
		recovered := openPass(t, r, installationFor(t, r.client))
		if err := recovered.resolve(ctx); err != nil {
			t.Fatal(err)
		}
		if recovered.State.Pending != nil || len(recovered.State.Inventory) != 0 {
			t.Fatalf("adopted unissued update not cleared cleanly: pending=%+v inventory=%+v", recovered.State.Pending, recovered.State.Inventory)
		}
		desired.Data["value"] = "latest"
		if changed, err := recovered.Ensure(ctx, desired); err != nil || !changed {
			t.Fatalf("recompute adopted target: changed=%t err=%v", changed, err)
		}
		live := &corev1.ConfigMap{}
		if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
			t.Fatal(err)
		}
		if live.Data["value"] != "latest" || !installationOwns(live, w.UID) {
			t.Fatalf("adopted update not applied with ownership: data=%v owners=%v", live.Data, live.OwnerReferences)
		}
	})

	t.Run("retained", func(t *testing.T) {
		ctx := t.Context()
		r, install := writerFixture(t)
		source := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "retained-namespace"}}
		if err := r.client.Create(ctx, source); err != nil {
			t.Fatal(err)
		}
		w := openPass(t, r, install)
		key := model.Key("Namespace", "", source.Name)
		w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if obj.GetName() == source.Name {
					return context.DeadlineExceeded
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		desired := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: source.Name, Labels: map[string]string{"managed": "true"}}}
		if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("interrupted retained update = %v", err)
		}
		recovered := openPass(t, r, installationFor(t, r.client))
		pending := recovered.State.Pending
		if pending == nil || pending.Action != "update" || !pending.Entry.Retain {
			t.Fatalf("retained pending = %+v", pending)
		}
		if err := recovered.resolve(ctx); err != nil {
			t.Fatal(err)
		}
		if recovered.State.Pending != nil || len(recovered.State.Inventory) != 0 {
			t.Fatalf("retained intent not cleared: pending=%+v inventory=%+v", recovered.State.Pending, recovered.State.Inventory)
		}
		if changed, err := recovered.Ensure(ctx, desired); err != nil || !changed {
			t.Fatalf("recompute retained target: changed=%t err=%v", changed, err)
		}
		live := &corev1.Namespace{}
		if err := r.client.Get(ctx, client.ObjectKey{Name: source.Name}, live); err != nil {
			t.Fatal(err)
		}
		if live.Labels["managed"] != "true" || live.Annotations[managedUID] != string(w.UID) {
			t.Fatalf("retained target not applied: labels=%v annotations=%v", live.Labels, live.Annotations)
		}
		if entry, ok := recovered.State.Inventory[key]; !ok || !entry.Retain || entry.UID != live.GetUID() {
			t.Fatalf("retained inventory = %+v", recovered.State.Inventory[key])
		}
	})
}

func TestResolveRetainsAdoptionIntentWithoutTransferProof(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "unproven-adoption"},
		Data:       map[string]string{"value": "old"},
	}
	if err := r.client.Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	w := openPass(t, r, install)
	key := model.Key("ConfigMap", source.Namespace, source.Name)
	w.State.Source[key] = source.GetUID()
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}
	w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() == source.Name {
				return context.DeadlineExceeded
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: source.Namespace, Name: source.Name},
		Data:       map[string]string{"value": "new"},
	}
	if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("interrupted unproven adoption update = %v", err)
	}
	next := openPass(t, r, installationFor(t, r.client))
	if err := next.resolve(ctx); err == nil {
		t.Fatal("adoption intent without transfer proof was cleared")
	}
	if next.State.Pending == nil {
		t.Fatal("unproven adoption intent not retained")
	}
}
