package controller

import (
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// projectVersionWarning projects the per-pass observation, or the persisted
// warning when this pass did not observe workloads, onto the active lifecycle
// status message. Other lifecycle text is retained and warning suffixes remain
// idempotent across rewrites.
func projectVersionWarning(p *model.Pass, fallback string) {
	if p == nil || p.Status == nil {
		return
	}
	target, other, _ := versionStatusTargets(p)
	warning := ""
	if p.MixedVersionWarning != nil {
		warning = strings.TrimSpace(*p.MixedVersionWarning)
	} else {
		warning = installationVersionWarning(p, target, other)
	}
	updateStatusMessage(p.Status, target, warning, true, fallback)
	updateStatusMessage(p.Status, other, warning, false, "")
}

func versionStatusTargets(p *model.Pass) (target, other string, adoptionActive bool) {
	if p != nil && p.State != nil && p.State.Applied == nil {
		adoptionActive = len(p.State.Adoption) > 0 ||
			(p.Status != nil && p.Status["adoption"] != nil) ||
			(p.Installation != nil && adopting(p))
	}
	if adoptionActive {
		return "adoption", "upgrade", true
	}
	return "upgrade", "adoption", false
}

func installationVersionWarning(p *model.Pass, fields ...string) string {
	if p == nil || p.Installation == nil {
		return ""
	}
	for _, field := range fields {
		message, found, err := unstructured.NestedString(p.Installation.Object, "status", field, "message")
		if err != nil || !found {
			continue
		}
		if _, warning := health.SplitMixedVersionWarning(message); warning != "" {
			return warning
		}
	}
	return ""
}

func updateStatusMessage(status map[string]any, field, warning string, keep bool, fallback string) {
	record, _ := status[field].(map[string]any)
	if record == nil {
		if !keep || warning == "" {
			return
		}
		record = map[string]any{}
		status[field] = record
	}
	message, _ := record["message"].(string)
	base, _ := health.SplitMixedVersionWarning(message)
	// Bootstrap and tag-only rollouts can mix images without an upgrade.
	// The first warning may precede the initial applied snapshot.
	if field == "upgrade" {
		switch record["phase"] {
		case nil, "Idle":
			record["phase"] = "Idle"
			base, fallback = "", ""
		case "Completed":
			fallback = ""
		}
	}
	if keep && warning != "" {
		if base == "" {
			base, _ = health.SplitMixedVersionWarning(fallback)
		}
		message = health.MergeMixedVersionWarning(base, warning)
	} else {
		message = base
	}
	if message == "" {
		delete(record, "message")
	} else {
		record["message"] = message
	}
	if len(record) == 0 {
		delete(status, field)
	}
}
