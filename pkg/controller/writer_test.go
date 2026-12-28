package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func writerFixture(t *testing.T) (*Reconciler, *unstructured.Unstructured) {
	t.Helper()
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("installation-a")
	install.SetFinalizers([]string{model.Finalizer})
	install.SetGeneration(1)
	install.Object["spec"] = map[string]any{"config": map[string]any{"namespace": "kube-system"}}
	c := fake.NewClientBuilder().WithStatusSubresource(install, model.Member()).WithObjects(install).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			obj.SetUID(types.UID(obj.GetName() + "-uid"))
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if obj.GetName() == "lost-response" {
				return context.DeadlineExceeded
			}
			return nil
		},
	}).Build()
	return New(c, model.Bundle{}, nil), install
}

func TestWriterLossAndReentry(t *testing.T) {
	ctx := t.Context()
	r, installation := writerFixture(t)
	w, err := r.open(ctx, installation)
	if err != nil {
		t.Fatal(err)
	}
	desired := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "lost-response"}, Data: map[string]string{"managed": "a"}}
	if _, err := w.Ensure(ctx, desired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("create result = %v", err)
	}
	// Simulate leader handover. The new controller has only the status checkpoint and live operand.
	next, err := r.open(ctx, installationFor(t, r.client))
	if err != nil {
		t.Fatal(err)
	}
	if next.State.Pending == nil || next.State.Pending.Action != "create" {
		t.Fatal("write-ahead intent missing")
	}
	if err := next.resolve(ctx); err != nil {
		t.Fatal(err)
	}
	key := model.Key("ConfigMap", desired.Namespace, desired.Name)
	if next.State.Inventory[key].UID != "lost-response-uid" {
		t.Fatalf("inventory = %+v", next.State.Inventory)
	}
	changed, err := next.Ensure(ctx, desired)
	if err != nil || changed {
		t.Fatalf("no-op after recovery: changed=%t, err=%v", changed, err)
	}
	live := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	live.Data["external"] = "keep"
	if err := r.client.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	desired.Data["managed"] = "b"
	if changed, err := next.Ensure(ctx, desired); err != nil || !changed {
		t.Fatalf("update: changed=%t, err=%v", changed, err)
	}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	if live.Data["managed"] != "b" || live.Data["external"] != "keep" {
		t.Fatalf("data = %v", live.Data)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestWriterRechecksGenerationAndEntryPause(t *testing.T) {
	r, install := writerFixture(t)
	w, err := r.open(t.Context(), install)
	if err != nil {
		t.Fatal(err)
	}
	current := model.Installation()
	if err := r.client.Get(t.Context(), client.ObjectKeyFromObject(install), current); err != nil {
		t.Fatal(err)
	}
	section(current.Object, "spec")["managementState"] = "Unmanaged"
	current.SetGeneration(2)
	if err := r.client.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	if err := w.Check(t.Context()); err != nil {
		t.Fatalf("current pass is allowed to finish: %v", err)
	}
	next, err := r.open(t.Context(), current)
	if err != nil {
		t.Fatal(err)
	}
	if next.Managed {
		t.Fatal("next entry must observe Unmanaged")
	}
	section(current.Object, "spec")["upgrade"] = map[string]any{"paused": true}
	current.SetGeneration(3)
	if err := r.client.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	if err := w.Check(t.Context()); !errors.Is(err, errSuperseded) {
		t.Fatalf("paused release must stop dispatch: %v", err)
	}
}

func TestNoSecretsInInventory(t *testing.T) {
	r, install := writerFixture(t)
	w, err := r.open(t.Context(), install)
	if err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-tls", Namespace: "kube-system"}, Data: map[string][]byte{"key": []byte(strings.Repeat("secret", 20))}}
	if _, err := w.Ensure(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	entry := w.State.Inventory[model.Key("Secret", secret.Namespace, secret.Name)]
	if len(entry.Managed) > 0 || entry.UID == "" {
		t.Fatalf("invalid Secret inventory: managed bytes=%d UID=%s", len(entry.Managed), entry.UID)
	}
	liveSecret := &corev1.Secret{}
	if err := r.client.Get(t.Context(), client.ObjectKeyFromObject(secret), liveSecret); err != nil {
		t.Fatal(err)
	}
	live := installationFor(t, r.client)
	inventory, ok := reconciliationFor(t, live)["inventory"].(map[string]any)
	if !ok {
		t.Fatalf("status inventory = %#v", reconciliationFor(t, live)["inventory"])
	}
	persisted, ok := inventory[model.Key("Secret", secret.Namespace, secret.Name)].(map[string]any)
	if !ok || persisted["managed"] != nil || persisted["uid"] != string(liveSecret.UID) {
		t.Fatalf("persisted Secret inventory = %#v", persisted)
	}
}

func TestWriterResolvesMissingCreateFromLatestTarget(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w, err := r.open(ctx, install)
	if err != nil {
		t.Fatal(err)
	}
	name := "recreated"
	key := model.Key("ConfigMap", w.Namespace, name)
	w.State.Inventory[key] = model.Entry{
		APIVersion: "v1", Kind: "ConfigMap", Namespace: w.Namespace, Name: name, UID: "removed-uid",
	}
	if err := w.begin(ctx, model.Entry{APIVersion: "v1", Kind: "ConfigMap", Namespace: w.Namespace, Name: name}, "create"); err != nil {
		t.Fatal(err)
	}

	next, err := r.open(ctx, installationFor(t, r.client))
	if err != nil {
		t.Fatal(err)
	}
	if err := next.resolve(ctx); err != nil {
		t.Fatalf("resolve absent create: %v", err)
	}
	if next.State.Pending != nil || len(next.State.Inventory) != 0 {
		t.Fatalf("missing create was not cleared: pending=%v inventory=%v", next.State.Pending, next.State.Inventory)
	}
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: next.Namespace, Name: name},
		Data:       map[string]string{"target": "latest"},
	}
	if changed, err := next.Ensure(ctx, desired); err != nil || !changed {
		t.Fatalf("recompute create: changed=%t err=%v", changed, err)
	}
	live := &corev1.ConfigMap{}
	if err := r.client.Get(ctx, client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatal(err)
	}
	if live.Data["target"] != "latest" {
		t.Fatalf("created stale target: %v", live.Data)
	}
}

func TestWriterResolveMissingCreatePreservesAmbiguousReads(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	w, err := r.open(ctx, install)
	if err != nil {
		t.Fatal(err)
	}
	e := model.Entry{APIVersion: "v1", Kind: "ConfigMap", Namespace: w.Namespace, Name: "unreadable"}
	if err := w.begin(ctx, e, "create"); err != nil {
		t.Fatal(err)
	}
	next, err := r.open(ctx, installationFor(t, r.client))
	if err != nil {
		t.Fatal(err)
	}
	next.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == e.Name {
				return apierrors.NewInternalError(errors.New("temporary read failure"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if err := next.resolve(ctx); !apierrors.IsInternalError(err) {
		t.Fatalf("resolve unreadable create = %v", err)
	}
	if next.State.Pending == nil {
		t.Fatal("ambiguous read cleared pending create")
	}
}

func TestWriterClearsExplicitRejectionsAcrossActions(t *testing.T) {
	rejection := apierrors.NewTooManyRequests("throttled", 1)
	for _, action := range []string{"create", "update", "delete"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			r, install := writerFixture(t)
			w, err := r.open(ctx, install)
			if err != nil {
				t.Fatal(err)
			}
			name := "rejected-" + action
			desired := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: name},
				Data:       map[string]string{"version": "old"},
			}
			if action != "create" {
				if _, err := w.Ensure(ctx, desired); err != nil {
					t.Fatal(err)
				}
			}

			calls := 0
			rejectOnce := func() error {
				calls++
				if calls == 1 {
					return rejection
				}
				return nil
			}
			funcs := interceptor.Funcs{}
			switch action {
			case "create":
				funcs.Create = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if obj.GetName() == name {
						if err := rejectOnce(); err != nil {
							return err
						}
					}
					return c.Create(ctx, obj, opts...)
				}
			case "update":
				funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if obj.GetName() == name {
						if err := rejectOnce(); err != nil {
							return err
						}
					}
					return c.Update(ctx, obj, opts...)
				}
			case "delete":
				funcs.Delete = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if obj.GetName() == name {
						if err := rejectOnce(); err != nil {
							return err
						}
					}
					return c.Delete(ctx, obj, opts...)
				}
			}
			r.client = interceptor.NewClient(r.client.(client.WithWatch), funcs)
			next := openPass(t, r, installationFor(t, r.client))
			operate := func() error {
				switch action {
				case "create":
					_, err := next.Ensure(ctx, desired)
					return err
				case "update":
					desired.Data["version"] = "new"
					_, err := next.Ensure(ctx, desired)
					return err
				default:
					key := model.Key("ConfigMap", next.Namespace, name)
					_, err := next.Delete(ctx, next.State.Inventory[key])
					return err
				}
			}

			if err := operate(); !apierrors.IsTooManyRequests(err) {
				t.Fatalf("expected 429: %v", err)
			}
			if next.State.Pending != nil {
				t.Fatal("explicit rejection left pending intent")
			}
			if err := operate(); err != nil {
				t.Fatalf("retry %s: %v", action, err)
			}
			if calls != 2 || next.State.Pending != nil {
				t.Fatalf("retry did not occur: calls=%d pending=%v", calls, next.State.Pending)
			}
			if action == "delete" && len(next.State.Inventory) != 0 {
				t.Fatalf("delete did not clear inventory: %v", next.State.Inventory)
			}
		})
	}
}
