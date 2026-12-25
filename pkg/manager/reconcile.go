package manager

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type scheduledReconciler struct {
	next     reconcile.Reconciler
	schedule func(time.Duration)
}

func (r *scheduledReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	result, err := r.next.Reconcile(ctx, req)
	// controller-runtime ignores RequeueAfter whenever Reconcile returns an
	// error. Keep the progress-warning wake-up on the same single-key queue.
	if err != nil && result.RequeueAfter > 0 && isSingletonRequest(req) {
		r.schedule(result.RequeueAfter)
		return reconcile.Result{}, err
	}
	return result, err
}

func isSingletonRequest(req reconcile.Request) bool {
	return req.Namespace == "" && req.Name == model.Name
}

type wakeupScheduler struct {
	events chan<- event.GenericEvent

	mu     sync.Mutex
	timer  *time.Timer
	seq    uint64
	closed bool
}

func newWakeupScheduler(events chan<- event.GenericEvent) *wakeupScheduler {
	return &wakeupScheduler{events: events}
}

func (s *wakeupScheduler) Schedule(delay time.Duration) {
	if delay <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.timer != nil {
		s.timer.Stop()
	}
	s.seq++
	seq := s.seq
	s.timer = time.AfterFunc(delay, func() {
		s.fire(seq)
	})
}

func (s *wakeupScheduler) fire(seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || seq != s.seq {
		return
	}
	s.timer = nil
	// A full channel already has a pending singleton wake-up; never block the
	// timer goroutine or deliver an event after Close.
	select {
	case s.events <- event.GenericEvent{Object: model.Installation()}:
	default:
	}
}

func (s *wakeupScheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.seq++
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

func singletonRequest() reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}
}
