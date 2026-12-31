//go:build integration

package integration

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

func TestManagedDowngrade(t *testing.T) {
	env := startTestEnvironment(t)
	ctx, c := t.Context(), env.admin
	createWorkflowObjects(ctx, t, c)
	simulator := newLifecycleSimulator(c)
	db := &raft.SimulatedVersionPins{
		DatabaseClient: newLifecycleDatabase(), Client: env.operator,
		ByNode: map[string]string{workflowNodeName: "false"},
	}
	request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	old, newer := workflowBundle(), workflowBundle()
	old.Version, old.UpgradeFrom = "v1.17.6", ""
	converge := func(bundle model.Bundle, revision int64) *unstructured.Unstructured {
		t.Helper()
		r := controller.New(env.operator, bundle, db)
		driveLifecycle(ctx, t, r, request, simulator, func(ctx context.Context) (bool, error) {
			return lifecycleRevisionReady(ctx, c, revision)
		}, bundle.Version)
		in := getWorkflowInstallation(ctx, c, t)
		requireSettledReconciliation(t, in, workflowNamespace, revision)
		if version, _, _ := unstructured.NestedString(in.Object, "status", "currentVersion"); version != bundle.Version {
			t.Fatalf("committed version = %q, want %q", version, bundle.Version)
		}
		if db.ByNode[workflowNodeName] != "false" {
			t.Fatal("OVS version protection not restored after commit")
		}
		return in
	}
	converge(old, 1)
	// Reject a missing or too-high minimum before changing any workloads.
	before := captureWorkflowResources(ctx, c, t)
	for _, minimum := range []string{"", "v1.17.7"} {
		target := newer
		target.UpgradeFrom = minimum
		if _, err := controller.New(env.operator, target, db).Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
		blocked := getWorkflowInstallation(ctx, c, t)
		lifecycleRequireCondition(t, blocked, "Degraded", "True", "UnsupportedReleaseProfile")
		lifecycleRequireCondition(t, blocked, "Upgradeable", "False", "UnsupportedReleaseProfile")
		if version, _, _ := unstructured.NestedString(blocked.Object, "status", "currentVersion"); version != old.Version {
			t.Fatalf("upgradeFrom=%q changed the committed version to %q", minimum, version)
		}
		assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)
	}
	// A later patch than the minimum must upgrade without an exact match.
	upgraded := converge(newer, 2)
	if minimum, _, _ := unstructured.NestedString(upgraded.Object, "status", "reconciliation", "applied", "bundle", "upgradeFrom"); minimum != newer.UpgradeFrom {
		t.Fatalf("applied upgradeFrom = %q, want %q", minimum, newer.UpgradeFrom)
	}
	completed, _, _ := unstructured.NestedMap(upgraded.Object, "status", "upgrade")
	originalConfig, _, _ := unstructured.NestedMap(upgraded.Object, "spec", "config")
	before = captureWorkflowResources(ctx, c, t)
	r := controller.New(env.operator, old, db)
	reconcileOnce := func() *unstructured.Unstructured {
		t.Helper()
		if _, err := r.Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
		return getWorkflowInstallation(ctx, c, t)
	}
	// Switching the Operator back after a committed upgrade requires opt-in.
	in := reconcileOnce()
	lifecycleRequireCondition(t, in, "Degraded", "True", "DowngradeNotSupported")
	lifecycleRequireCondition(t, in, "Upgradeable", "False", "DowngradeNotSupported")
	setPolicy := func(allow, paused bool) {
		t.Helper()
		policy := map[string]any{"allowDowngrade": allow, "paused": paused}
		if err := unstructured.SetNestedMap(in.Object, policy, "spec", "upgrade"); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(ctx, in); err != nil {
			t.Fatal(err)
		}
		in = reconcileOnce()
	}

	setPolicy(true, true)
	if phase, _, _ := unstructured.NestedString(in.Object, "status", "upgrade", "phase"); phase != "Paused" {
		t.Fatalf("authorized downgrade with pause set: phase = %q", phase)
	}
	setPolicy(false, false)
	lifecycleRequireCondition(t, in, "Degraded", "True", "DowngradeNotSupported")
	if history, _, _ := unstructured.NestedMap(in.Object, "status", "upgrade"); !reflect.DeepEqual(history, completed) {
		t.Fatalf("withdrawing approval lost the previous completion: %+v", history)
	}
	setPolicy(true, true)
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)
	if db.ByNode[workflowNodeName] != "false" || installationReconciliation(t, in)["release"] != nil {
		t.Fatal("blocked or paused downgrade started a version transition")
	}

	setPolicy(true, false)
	if db.ByNode[workflowNodeName] != "true" || installationReconciliation(t, in)["release"] == nil {
		t.Fatal("authorized downgrade skipped version protection or the release checkpoint")
	}
	// Pause an issued downgrade and then revoke permission while resuming.
	// The blocker must replace the pause without discarding the checkpoint.
	setPolicy(true, true)
	driveLifecycle(ctx, t, r, request, simulator, func(ctx context.Context) (bool, error) {
		in = getWorkflowInstallation(ctx, c, t)
		phase, _, err := unstructured.NestedString(in.Object, "status", "upgrade", "phase")
		return phase == "Paused", err
	}, "the issued downgrade to pause")
	held, _, _ := unstructured.NestedMap(in.Object, "status", "upgrade")
	before = captureWorkflowResources(ctx, c, t)
	setPolicy(false, false)
	lifecycleRequireCondition(t, in, "Degraded", "True", "DowngradeNotSupported")
	blocked, _, _ := unstructured.NestedMap(in.Object, "status", "upgrade")
	if blocked["phase"] != "Failed" || blocked["reason"] != "UpgradeFailed" || blocked["observedGeneration"] != in.GetGeneration() {
		t.Fatalf("revoked downgrade still reports stale progress: %+v", blocked)
	}
	if held["checkpoint"] == nil || !reflect.DeepEqual(blocked["checkpoint"], held["checkpoint"]) ||
		installationReconciliation(t, in)["release"] == nil || db.ByNode[workflowNodeName] != "true" {
		t.Fatal("revoked downgrade lost its checkpoint or OVS version protection")
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)

	// A new leader must resume the same downgrade and publish it exactly once.
	setPolicy(true, false)
	in = converge(old, 3)
	if allow, _, _ := unstructured.NestedBool(in.Object, "spec", "upgrade", "allowDowngrade"); !allow {
		t.Fatal("the Operator cleared the administrator's downgrade permission")
	}
	if config, _, _ := unstructured.NestedMap(in.Object, "spec", "config"); !reflect.DeepEqual(config, originalConfig) {
		t.Fatal("downgrade rewrote spec.config")
	}
	upgrade, _, _ := unstructured.NestedMap(in.Object, "status", "upgrade")
	if upgrade["phase"] != "Completed" || upgrade["fromVersion"] != newer.Version || upgrade["toVersion"] != old.Version ||
		upgrade["completedTime"] == nil || upgrade["attemptId"] != held["attemptId"] {
		t.Fatalf("downgrade completion = %+v", upgrade)
	}
	for _, name := range []string{"ovn-central1", "kube-ovn-controller"} {
		pod := lifecycleDeploymentPod(ctx, c, t, name)
		if image := pod.Spec.Containers[0].Image; !strings.HasSuffix(image, ":"+old.Version) {
			t.Fatalf("%s image = %s", name, image)
		}
	}
	before = captureWorkflowResources(ctx, c, t)
	setPolicy(false, false)
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)
	if after, _, _ := unstructured.NestedMap(in.Object, "status", "upgrade"); !reflect.DeepEqual(after, upgrade) {
		t.Fatalf("disabling downgrade after completion changed upgrade history: %+v", after)
	}

	// An unfinished forward rollout can still return to its committed version
	// with permission disabled, even if Central has already started the new image.
	if _, err := controller.New(env.operator, newer, db).Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	restarted := getWorkflowInstallation(ctx, c, t)
	if id, _, _ := unstructured.NestedString(restarted.Object, "status", "upgrade", "attemptId"); id == "" || id == completed["attemptId"] {
		t.Fatalf("second forward upgrade reused the previous attempt ID %q", id)
	}
	if err := simulator.advanceDeployments(ctx); err != nil {
		t.Fatal(err)
	}
	if image := lifecycleDeploymentPod(ctx, c, t, "ovn-central1").Spec.Containers[0].Image; !strings.HasSuffix(image, ":"+newer.Version) {
		t.Fatalf("expected a partially upgraded Central, got %s", image)
	}
	in = converge(old, 3)
	if image := lifecycleDeploymentPod(ctx, c, t, "ovn-central1").Spec.Containers[0].Image; !strings.HasSuffix(image, ":"+old.Version) {
		t.Fatalf("Central did not return to the committed version: %s", image)
	}
	if installationReconciliation(t, in)["release"] != nil {
		t.Fatal("withdrawing a partial upgrade left an active release")
	}
}
