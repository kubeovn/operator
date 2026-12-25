package controller

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// observeCommitted refreshes live health for the installed network without
// changing the requested target. This keeps status accurate when validation
// rejects a new release or configuration before normal reconciliation can
// observe dependencies and workloads.
func observeCommitted(ctx context.Context, w *writer, res *model.Result) {
	if ctx.Err() != nil || w == nil || w.Pass == nil {
		return
	}
	p := w.Pass
	snap := p.State.Applied
	if snap == nil || p.Installation == nil || p.Installation.GetDeletionTimestamp() != nil {
		return
	}
	if len(p.Observations) > 0 || len(snap.Bindings) == 0 || len(p.State.Bindings) != len(snap.Bindings) ||
		p.State.ActiveSlot != "" || len(p.State.Move) != 0 || topologyChanged(p.State.Bindings, snap.Bindings) {
		return
	}

	savedConfig, savedBundle, savedNamespace := p.Config, p.Bundle, p.Namespace
	savedServices := append([]string(nil), p.ServiceIPs...)
	if snap.Config == nil {
		p.Config = nil
	} else {
		p.Config = runtime.DeepCopyJSON(snap.Config)
	}
	p.Bundle = snap.Bundle
	if w.recordNamespace != "" {
		p.Namespace = w.recordNamespace
	}
	defer func() {
		p.Config, p.Bundle, p.Namespace = savedConfig, savedBundle, savedNamespace
		p.ServiceIPs = savedServices
	}()

	if _, err := observeRecorded(ctx, p); err != nil {
		detail := "installed network observation failed: " + err.Error()
		if strings.TrimSpace(res.Message) == "" {
			res.Message = detail
		} else {
			res.Message = strings.TrimSpace(res.Message + " " + detail)
		}
	}
}
