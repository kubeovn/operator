package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestScheduledReconcilerPreservesErrorAndSchedulesWarning(t *testing.T) {
	wantErr := errors.New("database unavailable")
	var delays []time.Duration
	r := &scheduledReconciler{
		next: reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{RequeueAfter: 7 * time.Second}, wantErr
		}),
		schedule: func(delay time.Duration) { delays = append(delays, delay) },
	}
	result, err := r.Reconcile(context.Background(), singletonRequest())
	if !errors.Is(err, wantErr) || !result.IsZero() {
		t.Fatalf("Reconcile() = %+v, %v", result, err)
	}
	if len(delays) != 1 || delays[0] != 7*time.Second {
		t.Fatalf("scheduled delays = %v", delays)
	}
}

func TestScheduledReconcilerDoesNotDuplicateSuccessRequeue(t *testing.T) {
	calls := 0
	r := &scheduledReconciler{
		next: reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{RequeueAfter: time.Second}, nil
		}),
		schedule: func(time.Duration) { calls++ },
	}
	if _, err := r.Reconcile(context.Background(), singletonRequest()); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("scheduled %d extra wake-ups", calls)
	}
}

func TestScheduledReconcilerIgnoresOtherKeys(t *testing.T) {
	calls := 0
	r := &scheduledReconciler{
		next: reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{RequeueAfter: time.Second}, errors.New("failed")
		}),
		schedule: func(time.Duration) { calls++ },
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{}); err == nil {
		t.Fatal("expected error")
	}
	if calls != 0 {
		t.Fatalf("scheduled %d wake-ups for a non-singleton key", calls)
	}
}

func TestWakeupSchedulerDeliversSingletonEvent(t *testing.T) {
	events := make(chan event.GenericEvent, 1)
	scheduler := newWakeupScheduler(events)
	defer scheduler.Close()

	scheduler.Schedule(10 * time.Millisecond)
	select {
	case got := <-events:
		gvk := got.Object.GetObjectKind().GroupVersionKind()
		want := schema.FromAPIVersionAndKind("operator.kubeovn.io/v1alpha1", "KubeOVNInstallation")
		if gvk != want {
			t.Fatalf("event GVK = %v, want %v", gvk, want)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduled wake-up was not delivered")
	}
}

func TestWakeupSchedulerReplacesOlderTimer(t *testing.T) {
	events := make(chan event.GenericEvent, 2)
	scheduler := newWakeupScheduler(events)
	defer scheduler.Close()

	scheduler.Schedule(150 * time.Millisecond)
	scheduler.Schedule(10 * time.Millisecond)
	select {
	case <-events:
	case <-time.After(time.Second):
		t.Fatal("replacement wake-up was not delivered")
	}
	select {
	case <-events:
		t.Fatal("replaced timer also fired")
	case <-time.After(180 * time.Millisecond):
	}
}

func TestWakeupSchedulerIgnoresNonPositiveDelay(t *testing.T) {
	events := make(chan event.GenericEvent, 1)
	scheduler := newWakeupScheduler(events)
	defer scheduler.Close()

	scheduler.Schedule(0)
	scheduler.Schedule(-time.Second)
	select {
	case <-events:
		t.Fatal("non-positive delay delivered an event")
	case <-time.After(20 * time.Millisecond):
	}
}

func TestWakeupSchedulerCloseSuppressesEvent(t *testing.T) {
	events := make(chan event.GenericEvent, 1)
	scheduler := newWakeupScheduler(events)
	scheduler.Schedule(10 * time.Millisecond)
	scheduler.Close()
	select {
	case <-events:
		t.Fatal("closed scheduler delivered an event")
	case <-time.After(40 * time.Millisecond):
	}
}
