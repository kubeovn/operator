package health

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestDeploymentClockResumesAndSupersedes(t *testing.T) {
	d, _, _ := deployment("monitor")
	d.Status.ReadyReplicas = 0
	p := newPass(d)
	start := p.Now
	check := func(after time.Duration, hung bool, progress time.Time) {
		t.Helper()
		got := evaluate(t, p, d)
		c := component(t, p, d.Name)
		if got.Done || got.After != after || (got.Reason == "RolloutHung") != hung || (c["hung"] == true) != hung || c["lastProgressTime"] != progress.Format(time.RFC3339) {
			t.Fatalf("at %s got %+v %v, want %s hung=%t progress=%s", p.Now, got, c, after, hung, progress)
		}
	}
	check(120*time.Second, false, start)
	previous := runtime.DeepCopyJSON(p.State.Progress)
	p.Now = start.Add(35 * time.Second)
	check(85*time.Second, false, start)
	if !reflect.DeepEqual(p.State.Progress, previous) {
		t.Fatal("a resync rewrote progress")
	}
	p.Managed = false
	p.Now = start.Add(time.Minute)
	check(0, false, start)
	// Reconstruct a new pass from only the journal after a long pause.
	next := newPass(d)
	next.State.Progress = runtime.DeepCopyJSON(p.State.Progress)
	next.Now = p.Now.Add(24 * time.Hour)
	p = next
	check(60*time.Second, false, start)
	p.Now = p.Now.Add(59 * time.Second)
	check(time.Second, false, start)
	d.Status.UpdatedReplicas = 0
	p.Client = fakeClient(d)
	start = p.Now
	check(120*time.Second, false, start)
	p.Now = p.Now.Add(time.Second)
	check(119*time.Second, false, start)
	p.Now = start.Add(120 * time.Second)
	check(0, true, start)
	p.Now = p.Now.Add(time.Hour)
	check(0, true, start)
	// A replacement Deployment with the same name starts a new clock.
	d.UID = "replacement"
	p.Client = fakeClient(d)
	check(120*time.Second, false, p.Now)
	p.Now = p.Now.Add(time.Minute)
	d.Spec.Template.Spec.Containers[0].Image = "new"
	p.Client = fakeClient(d)
	check(120*time.Second, false, p.Now)
	d, rs, pod := deployment("monitor")
	p.Client = fakeClient(d, rs, pod)
	if got := evaluate(t, p, d); !got.Done || got.After != 0 || len(p.State.Progress) != 0 {
		t.Fatal(got, p.State.Progress)
	}
}

func TestUpgradePauseExcludesOnlySuspendedWork(t *testing.T) {
	d, _, _ := deployment("monitor")
	p := newPass(d)
	p.Paused = true
	if got := evaluate(t, p, d); got.After != 120*time.Second {
		t.Fatal("fresh installation", got)
	}
	p.Now = p.Now.Add(30 * time.Second)
	p.State.Release = &model.Bundle{Version: "new"}
	if got := evaluate(t, p, d); got.After != 0 {
		t.Fatal(got)
	}
	p.Now = p.Now.Add(time.Hour)
	p.Paused = false
	if got := evaluate(t, p, d); got.After != 90*time.Second {
		t.Fatal(got)
	}
	asMap(p.Installation.Object["spec"])["rolloutProgressTimeoutSeconds"] = int64(600)
	if got := evaluate(t, p, d); got.After != 570*time.Second {
		t.Fatal(got)
	}
}

func TestEarliestWarningAndMigrationRepairWait(t *testing.T) {
	ds, objects := daemonSet("ovs-ovn", 1)
	d, _, _ := deployment("monitor")
	p := newPass(append(objects, d)...)
	p.State.Adoption = map[string]any{"phase": "MigratingCentral", "lastCheckpoint": "StartPending", "currentMember": "central-1", "sharedReplicasTarget": int64(1)}
	check := func(after time.Duration, reason string, includeDeployment bool) {
		t.Helper()
		targets := []client.Object{ds}
		if includeDeployment {
			targets = append(targets, d)
		}
		got := evaluate(t, p, targets...)
		if got.Reason != reason || got.After != after || got.Done != (reason == "" || reason == "CentralMigrationTimedOut" && !includeDeployment) {
			t.Fatalf("got %+v, want %q after %s", got, reason, after)
		}
	}
	check(120*time.Second, "", false)
	p.Now = p.Now.Add(20 * time.Second)
	check(100*time.Second, "WaitingForWorkloads", true)
	p.Now = p.Now.Add(100 * time.Second)
	check(20*time.Second, "CentralMigrationTimedOut", true)
	adoption := asMap(p.Status["adoption"])
	if adoption["reason"] != "CentralMigrationTimedOut" || adoption["currentMember"] != "central-1" ||
		adoption["sharedReplicasTarget"] != int64(1) || p.State.Adoption["reason"] != "CentralMigrationTimedOut" || p.State.Adoption["lastCheckpoint"] != "StartPending" {
		t.Fatal(adoption, p.State.Adoption)
	}
	p.State.Adoption["lastCheckpoint"] = "VerifyingMember"
	check(20*time.Second, "WaitingForWorkloads", true)
	if adoption["reason"] != nil || p.State.Adoption["reason"] != nil {
		t.Fatal(adoption)
	}
	p.Now = p.Now.Add(20 * time.Second)
	check(100*time.Second, "RolloutHung", true)
	p.State.Adoption["phase"] = "RecoveryRequired"
	check(0, "", false)
	p.Now = p.Now.Add(3 * time.Hour)
	p.State.Adoption["phase"] = "MigratingCentral"
	check(100*time.Second, "", false)
	p.Now = p.Now.Add(100 * time.Second)
	check(0, "CentralMigrationTimedOut", false)
	p.State.Adoption["phase"] = "Adopted"
	check(0, "", false)
	if len(p.State.Progress) != 0 || adoption["reason"] != nil {
		t.Fatal(adoption, p.State.Progress)
	}
}

type listFailure struct {
	client.Client
	err error
}

func (c listFailure) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return c.err
}

func TestRetryableReadPreservesNextWarning(t *testing.T) {
	d, _, _ := deployment("monitor")
	p := newPass(d)
	evaluate(t, p, d)
	p.Now = p.Now.Add(15 * time.Second)
	cause := errors.New("connection lost")
	p.Client = listFailure{p.Client, cause}
	got, err := Evaluate(t.Context(), p, []client.Object{d})
	if !errors.Is(err, cause) || got.After != 105*time.Second || p.Status["components"] != nil {
		t.Fatal(got, err, p.Status)
	}
}

func TestInvalidProgressInputsAreNotReset(t *testing.T) {
	d, _, _ := deployment("monitor")
	p := newPass(d)
	for _, invalid := range []any{int64(0), int64(3601), "120"} {
		asMap(p.Installation.Object["spec"])["rolloutProgressTimeoutSeconds"] = invalid
		if _, err := Evaluate(t.Context(), p, []client.Object{d}); err == nil {
			t.Fatalf("accepted %v", invalid)
		}
	}
	delete(asMap(p.Installation.Object["spec"]), "rolloutProgressTimeoutSeconds")
	if got := evaluate(t, p, d); got.After != 600*time.Second {
		t.Fatal(got)
	}
	asMap(p.State.Progress[rolloutProgressKey("Deployment", d.Name)])["lastActiveTime"] = "broken"
	if _, err := Evaluate(t.Context(), p, []client.Object{d}); err == nil {
		t.Fatal("silently reset a corrupt journal")
	}
}

func TestResumeWithReadOnlyUnmanagedJournal(t *testing.T) {
	d, _, _ := deployment("monitor")
	p := newPass(d)
	evaluate(t, p, d)
	previous := runtime.DeepCopyJSON(p.State.Progress)
	p.Now = p.Now.Add(25 * time.Second)
	p.Managed = false
	evaluate(t, p, d)
	p.Status["conditions"] = []any{map[string]any{"type": "ReconciliationPaused", "status": "True", "lastTransitionTime": p.Now.Format(time.RFC3339)}}
	p.Now = p.Now.Add(time.Hour)
	p.Managed = true
	p.State.Progress = previous
	if got := evaluate(t, p, d); got.After != 95*time.Second {
		t.Fatal(got)
	}
	delete(p.Status, "conditions")
	p.Now = p.Now.Add(5 * time.Second)
	if got := evaluate(t, p, d); got.After != 90*time.Second {
		t.Fatal(got)
	}
}
