package controller

import (
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const controllerVersionWarning = "Mixed component versions are running: kubeovn=[v1.18.0, v1.19.0]. New OVN flow programming may be inconsistent until all components converge on one version."

func versionReportPass(adopting bool) *model.Pass {
	p := &model.Pass{
		Installation: model.Installation(), State: model.NewState("installation-uid"),
		Status: map[string]any{}, Managed: true,
		Now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	p.Installation.SetName(model.Name)
	p.Installation.SetGeneration(2)
	p.Installation.Object["spec"] = map[string]any{}
	if adopting {
		p.State.Adoption = map[string]any{"phase": "MigratingCentral"}
		p.Status["adoption"] = map[string]any{"phase": "MigratingCentral", "message": "Central conversion fault"}
	} else {
		p.State.Applied = &model.Snapshot{Revision: 1}
		p.Status["upgrade"] = map[string]any{"phase": "ApplyingComponents"}
	}
	return p
}

func TestReportProjectsObservedUpgradeVersionWarningWithCurrentFault(t *testing.T) {
	warning := controllerVersionWarning
	if _, got := health.SplitMixedVersionWarning(warning); got != warning {
		t.Fatalf("fixture warning did not parse: %q", got)
	}
	p := versionReportPass(false)
	p.MixedVersionWarning = ptr.To(warning)
	res := model.Result{Reason: "WaitingForWorkloads", Message: "Deployment monitor target Pods are not ready"}
	report(p, res, nil)

	message := str(p.Status, "upgrade", "message")
	if !strings.Contains(message, res.Message) || !strings.Contains(message, warning) ||
		strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("upgrade status message = %q", message)
	}
	conditions, _, err := unstructured.NestedSlice(p.Status, "conditions")
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range conditions {
		condition := item.(map[string]any)
		if condition["type"] == "Degraded" && strings.Contains(condition["message"].(string), "Mixed component versions are running:") {
			t.Fatalf("condition duplicated lifecycle warning: %+v", condition)
		}
	}

	// Re-projecting the same observation must neither duplicate the warning nor
	// discard the current fault.
	report(p, res, nil)
	message = str(p.Status, "upgrade", "message")
	if !strings.Contains(message, res.Message) || strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("repeated upgrade status message = %q", message)
	}
}

func TestTagRolloutDoesNotPersistProgressInUpgradeHistory(t *testing.T) {
	for _, phase := range []string{"Idle", "Completed"} {
		t.Run(phase, func(t *testing.T) {
			p := versionReportPass(false)
			history := map[string]any{"phase": phase}
			if phase == "Completed" {
				history["completedTime"] = p.Now.Format(time.RFC3339)
			}
			p.Status["upgrade"] = maps.Clone(history)
			warning := strings.Replace(controllerVersionWarning, "v1.19.0", "v1.18.0-1a", 1)
			res := model.Result{Reason: "WaitingForWorkloads", Message: "waiting for Central slot central-0 to become ready"}
			p.MixedVersionWarning = ptr.To(warning)
			report(p, res, nil)
			if got := str(p.Status, "upgrade", "message"); got != warning {
				t.Fatalf("mixed tags should only add the version warning: %q", got)
			}

			// A pass without a new observation must carry the warning forward.
			p.Installation.Object["status"] = p.Status
			p.Status = map[string]any{"upgrade": maps.Clone(history)}
			p.MixedVersionWarning = nil
			report(p, res, nil)
			if got := str(p.Status, "upgrade", "message"); got != warning {
				t.Fatalf("persisted warning = %q", got)
			}

			p.MixedVersionWarning = ptr.To("")
			report(p, model.Result{Done: true}, nil)
			if !reflect.DeepEqual(p.Status["upgrade"], history) {
				t.Fatalf("converged tag rollout changed upgrade history: %+v", p.Status["upgrade"])
			}
		})
	}
}

func TestIdleUpgradeClearsStaleRolloutMessage(t *testing.T) {
	p := versionReportPass(false)
	p.Status["upgrade"] = map[string]any{"phase": "Idle", "message": "waiting for Central"}
	p.MixedVersionWarning = ptr.To("")
	report(p, model.Result{Done: true}, nil)
	if got := str(p.Status, "upgrade", "message"); got != "" {
		t.Fatalf("stale rollout message = %q", got)
	}
}

func TestBootstrapVersionWarningClearsOnFirstCommit(t *testing.T) {
	p := versionReportPass(false)
	p.State.Applied = nil
	delete(p.Status, "upgrade")
	p.MixedVersionWarning = ptr.To(controllerVersionWarning)
	report(p, model.Result{Reason: "WaitingForWorkloads", Message: "waiting for Central"}, nil)
	if got := str(p.Status, "upgrade", "message"); got != controllerVersionWarning {
		t.Errorf("bootstrap warning = %q, want only the mixed-version warning", got)
	}

	p.State.Applied = &model.Snapshot{Revision: 1}
	projectSnapshot(p)
	p.MixedVersionWarning = ptr.To("")
	report(p, model.Result{Done: true}, nil)
	if got := p.Status["upgrade"]; !reflect.DeepEqual(got, map[string]any{"phase": "Idle"}) {
		t.Fatalf("first commit retained bootstrap progress: %+v", got)
	}
}

func TestReportProjectsVersionWarningToAdoptionAndClearsOnConvergence(t *testing.T) {
	p := versionReportPass(true)
	warning := controllerVersionWarning
	p.MixedVersionWarning = ptr.To(warning)
	p.Status["upgrade"] = map[string]any{"phase": "ApplyingComponents", "message": warning}
	res := model.Result{Reason: "WaitingForWorkloads", Message: "kube-ovn-cni target Pod is not ready"}
	report(p, res, nil)

	message := str(p.Status, "adoption", "message")
	if !strings.Contains(message, "Central conversion fault") || !strings.Contains(message, warning) ||
		strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("adoption status message = %q", message)
	}
	if message := str(p.Status, "upgrade", "message"); message != "" {
		t.Fatalf("inactive upgrade status retained warning %q", message)
	}

	// Convergence clears the observed warning while retaining the adoption
	// fault already written by the migration.
	p.Status["adoption"] = map[string]any{"phase": "MigratingCentral", "message": "Central conversion fault " + warning}
	p.MixedVersionWarning = ptr.To("")
	report(p, model.Result{Reason: "WaitingForWorkloads", Message: "kube-ovn-cni target Pod is not ready"}, nil)
	message = str(p.Status, "adoption", "message")
	if message != "Central conversion fault" {
		t.Fatalf("converged adoption message = %q", message)
	}
}

func TestMergeProgressLeavesVersionProjectionToReport(t *testing.T) {
	p := versionReportPass(false)
	warning := controllerVersionWarning
	p.MixedVersionWarning = ptr.To(warning)
	p.Status["upgrade"] = map[string]any{
		"phase": "CentralUpgrade", "attemptId": "attempt", "message": warning,
	}
	central := model.Result{Reason: "WaitingForCentral", Message: "Central rollout is pending"}
	ready := model.Result{Reason: "WaitingForWorkloads", Message: "Application rollout is pending"}
	result := mergeProgress(p, central, ready)
	if strings.Contains(result.Message, warning) {
		t.Fatalf("mergeProgress relayed version warning in result: %q", result.Message)
	}
	report(p, result, nil)

	message := str(p.Status, "upgrade", "message")
	if !strings.Contains(message, central.Message) || !strings.Contains(message, ready.Message) ||
		!strings.Contains(message, warning) || strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("merged upgrade message = %q, result=%+v", message, result)
	}
}

func TestReportWithoutObservationPreservesPersistedUpgradeWarning(t *testing.T) {
	p := versionReportPass(false)
	base := "Deployment rollout failed"
	p.Installation.Object["status"] = map[string]any{
		"upgrade": map[string]any{"phase": "ApplyingComponents", "message": base + " " + controllerVersionWarning},
	}
	p.Status["upgrade"] = map[string]any{"phase": "ApplyingComponents", "message": base}
	res := model.Result{Reason: "WaitingForWorkloads", Message: "Replacement Pod is pending"}
	report(p, res, nil)

	message := str(p.Status, "upgrade", "message")
	if message != base+" "+controllerVersionWarning ||
		strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("preserved upgrade status message = %q", message)
	}

	p.MixedVersionWarning = ptr.To("")
	report(p, res, nil)
	message = str(p.Status, "upgrade", "message")
	if message != base {
		t.Fatalf("converged upgrade status message = %q", message)
	}
}

func TestReportRetainsPersistedWarningWithoutObservationAcrossRewrite(t *testing.T) {
	p := versionReportPass(true)
	base := "Waiting for the next member"
	p.Installation.Object["status"] = map[string]any{
		"adoption": map[string]any{"phase": "MigratingCentral", "message": base + " " + controllerVersionWarning},
	}
	p.Status["adoption"] = map[string]any{"phase": "MigratingCentral", "message": base}
	res := model.Result{Reason: "UpdatingTarget", Message: "Re-evaluating adoption against the current target"}
	report(p, res, nil)

	message := str(p.Status, "adoption", "message")
	if message != base+" "+controllerVersionWarning ||
		strings.Count(message, "Mixed component versions are running:") != 1 {
		t.Fatalf("rewritten adoption status message = %q", message)
	}

	// A later pass that observes convergence clears the persisted warning while
	// preserving the unrelated fault text.
	p.Status["adoption"] = map[string]any{"phase": "MigratingCentral", "message": base + " " + controllerVersionWarning}
	p.MixedVersionWarning = ptr.To("")
	report(p, res, nil)
	message = str(p.Status, "adoption", "message")
	if message != base {
		t.Fatalf("converged adoption status message = %q", message)
	}
}
