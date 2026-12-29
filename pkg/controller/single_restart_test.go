package controller

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func singleRestartPass(voters int) *model.Pass {
	bindings := make([]model.Binding, voters)
	for i := range bindings {
		bindings[i] = model.Binding{
			Node:      fmt.Sprintf("node-%d", i),
			NodeUID:   types.UID(fmt.Sprintf("node-uid-%d", i)),
			Address:   fmt.Sprintf("192.0.2.%d", i+1),
			StorageID: fmt.Sprintf("disk-%d", i),
			NBCID:     "nb-cid",
			NBSID:     fmt.Sprintf("nb-sid-%d", i),
			SBCID:     "sb-cid",
			SBSID:     fmt.Sprintf("sb-sid-%d", i),
		}
	}
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("installation-restart")
	install.SetGeneration(4)
	p := &model.Pass{
		Installation: install,
		State:        model.NewState(install.GetUID()),
		Status:       map[string]any{},
		Observations: map[int]model.Observation{},
		Managed:      true,
		Now:          time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC),
	}
	p.State.Bindings = bindings
	p.State.Applied = &model.Snapshot{Bindings: append([]model.Binding(nil), bindings...)}
	p.Bindings = p.State.Bindings
	p.State.ActiveSlot = model.SlotName(0)
	for i := range bindings {
		p.Observations[i] = model.Observation{}
	}
	p.Status["upgrade"] = map[string]any{
		"phase":   "CentralUpgrade",
		"reason":  "CentralUpdatePending",
		"message": "waiting for Central slot central-0 to become ready",
		"checkpoint": map[string]any{
			"stage":  "CentralUpgrade",
			"step":   "CentralUpgrade",
			"state":  "Pending",
			"target": "central-0",
		},
	}
	return p
}

func singleRestartUpgrade(t *testing.T, p *model.Pass) map[string]any {
	t.Helper()
	upgrade, ok := p.Status["upgrade"].(map[string]any)
	if !ok {
		t.Fatalf("upgrade status = %#v", p.Status["upgrade"])
	}
	return upgrade
}

func checkSingleRestartConditions(t *testing.T, p *model.Pass, reason, progressing string) {
	t.Helper()
	checkCondition(t, p.Status, "Available", "False", "CentralQuorumLost")
	checkCondition(t, p.Status, "Degraded", "True", reason)
	checkCondition(t, p.Status, "Upgradeable", "False", reason)
	checkCondition(t, p.Status, "Progressing", progressing, reason)
}

func TestStandaloneRestartReportsDatabaseAvailability(t *testing.T) {
	p := singleRestartPass(1)
	b := &p.Bindings[0]
	b.Standalone = true
	b.NBCID, b.NBSID, b.SBCID, b.SBSID = "", "", "", ""
	p.State.Applied.Bindings[0] = *b
	report(p, model.Result{Reason: "CentralUpdatePending"}, nil)
	checkCondition(t, p.Status, "Available", "False", "CentralDatabaseUnavailable")
	checkCondition(t, p.Status, "Progressing", "True", "CentralDatabaseUnavailable")
	if u := singleRestartUpgrade(t, p); u["phase"] != "CentralUpgrade" {
		t.Fatalf("expected restart interrupted upgrade: %+v", u)
	}
	p.Pods = map[int]*corev1.Pod{0: {
		ObjectMeta: metav1.ObjectMeta{UID: "current"},
		Spec:       corev1.PodSpec{NodeName: b.Node},
		Status:     corev1.PodStatus{PodIP: b.Address},
	}}
	o := model.Observation{
		Standalone: true, PodUID: "current", StorageID: b.StorageID,
		Ready: true, Endpoints: true, Clients: true, Synced: true,
		NB: model.Database{Connected: true}, SB: model.Database{Connected: true},
	}
	p.Observations[0] = o
	if !databasesAvailable(p) || !topologyMatches(p) {
		t.Fatal("healthy standalone instance required Raft identity or leader")
	}
	p.Pods[0].Status.PodIP = "2001:db8::1"
	if databasesAvailable(p) || topologyMatches(p) || !topologyConflict(p) || plannedSingleRestart(p) {
		t.Fatal("accepted a standalone Pod without the bound host address")
	}
	p.Pods[0].Status.PodIPs = []corev1.PodIP{{IP: "2001:db8::1"}, {IP: b.Address}}
	if !databasesAvailable(p) || !topologyMatches(p) || topologyConflict(p) {
		t.Fatal("rejected a standalone Pod with the bound secondary address")
	}
	o.Standalone = false
	p.Observations[0] = o
	if databasesAvailable(p) || topologyMatches(p) || !topologyConflict(p) || plannedSingleRestart(p) {
		t.Fatal("database model changed during planned restart without reporting a conflict")
	}
}

func TestPlannedSingleRestartDuringNormalReconciliation(t *testing.T) {
	p := singleRestartPass(1)
	p.Status["upgrade"] = map[string]any{"phase": "Idle"}
	report(p, model.Result{Reason: "CentralUpdatePending"}, nil)
	checkSingleRestartConditions(t, p, "CentralQuorumLost", "True")
	if u := singleRestartUpgrade(t, p); u["phase"] != "Idle" {
		t.Fatalf("configuration change started an upgrade: %#v", u)
	}
}

func TestPlannedSingleVoterRestartKeepsUpgradeProgressing(t *testing.T) {
	tests := []struct {
		name   string
		result model.Result
	}{
		{
			name:   "health reports quorum loss",
			result: model.Result{Reason: "CentralQuorumLost", Message: "Central requires 1 voter; NB and SB have none"},
		},
		{
			name:   "waiting result infers quorum loss",
			result: model.Result{Reason: "CentralUpdatePending", Message: "waiting for Central slot central-0 to become ready"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := singleRestartPass(1)
			upgrade := singleRestartUpgrade(t, p)
			checkpoint := maps.Clone(upgrade["checkpoint"].(map[string]any))
			upgrade["reason"] = test.result.Reason
			report(p, test.result, nil)

			checkSingleRestartConditions(t, p, "CentralQuorumLost", "True")
			if upgrade["phase"] != "CentralUpgrade" || upgrade["reason"] != test.result.Reason {
				t.Fatalf("planned interruption marked upgrade failed: %#v", upgrade)
			}
			if !reflect.DeepEqual(upgrade["checkpoint"], checkpoint) {
				t.Fatalf("checkpoint = %#v, want %#v", upgrade["checkpoint"], checkpoint)
			}
		})
	}
}

func TestPlannedSingleVoterRestartStepErrorStillFailsUpgrade(t *testing.T) {
	tests := []struct {
		name   string
		result model.Result
	}{
		{
			name:   "reconcile failure",
			result: model.Result{Reason: "ReconcileFailed", Message: "reconciliation returned an error"},
		},
		{
			name:   "quorum loss",
			result: model.Result{Reason: "CentralQuorumLost", Message: "Central has no verified quorum"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := singleRestartPass(1)
			report(p, test.result, errors.New("write rejected"))

			checkSingleRestartConditions(t, p, test.result.Reason, "False")
			upgrade := singleRestartUpgrade(t, p)
			if upgrade["phase"] != "Failed" || upgrade["reason"] != "UpgradeFailed" {
				t.Fatalf("step error masked for planned interruption: %#v", upgrade)
			}
		})
	}
}

func TestPlannedSingleVoterRestartDoesNotMaskConfirmedFaults(t *testing.T) {
	tests := []struct {
		name              string
		result            model.Result
		wantPhase         string
		wantUpgradeReason string
	}{
		{
			name:              "image pull",
			result:            model.Result{Reason: "ErrImagePull", Message: "Central image cannot be pulled"},
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
		{
			name:              "progress deadline",
			result:            model.Result{Reason: "UpgradeFailed", Message: "Deployment exceeded its ProgressDeadlineExceeded limit"},
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
		{
			name:              "recovery required",
			result:            model.Result{Reason: "RecoveryRequired", Message: "recorded storage identity does not match"},
			wantPhase:         "ManualRecoveryRequired",
			wantUpgradeReason: "RecoveryRequired",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := singleRestartPass(1)
			report(p, test.result, nil)

			checkSingleRestartConditions(t, p, test.result.Reason, "False")
			upgrade := singleRestartUpgrade(t, p)
			if upgrade["phase"] != test.wantPhase || upgrade["reason"] != test.wantUpgradeReason {
				t.Fatalf("upgrade = %#v, want phase %s reason %s", upgrade, test.wantPhase, test.wantUpgradeReason)
			}
		})
	}
}

func TestPlannedRestartCorrectionIsScopedToActiveSingleVoterUpgrade(t *testing.T) {
	tests := []struct {
		name              string
		p                 func() *model.Pass
		wantPhase         string
		wantUpgradeReason string
	}{
		{
			name:              "three voters",
			p:                 func() *model.Pass { return singleRestartPass(3) },
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
		{
			name: "unmanaged",
			p: func() *model.Pass {
				p := singleRestartPass(1)
				p.Managed = false
				return p
			},
			wantPhase:         "CentralUpgrade",
			wantUpgradeReason: "CentralUpdatePending",
		},
		{
			name: "no recorded active slot",
			p: func() *model.Pass {
				p := singleRestartPass(1)
				p.State.ActiveSlot = ""
				return p
			},
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
		{
			name: "working binding differs from committed binding",
			p: func() *model.Pass {
				p := singleRestartPass(1)
				p.Bindings[0].Address = "192.0.2.99"
				return p
			},
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
		{
			name: "live storage identity conflicts with committed binding",
			p: func() *model.Pass {
				p := singleRestartPass(1)
				p.Pods = map[int]*corev1.Pod{0: {
					ObjectMeta: metav1.ObjectMeta{UID: "pod-a"},
					Spec:       corev1.PodSpec{NodeName: "node-0"},
				}}
				p.Observations[0] = model.Observation{PodUID: "pod-a", StorageID: "foreign-disk"}
				return p
			},
			wantPhase:         "Failed",
			wantUpgradeReason: "UpgradeFailed",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := test.p()
			report(p, model.Result{Reason: "CentralQuorumLost", Message: "Central has no verified quorum"}, nil)

			checkSingleRestartConditions(t, p, "CentralQuorumLost", "False")
			upgrade := singleRestartUpgrade(t, p)
			if upgrade["phase"] != test.wantPhase || upgrade["reason"] != test.wantUpgradeReason {
				t.Fatalf("upgrade = %#v, want phase %s reason %s", upgrade, test.wantPhase, test.wantUpgradeReason)
			}
		})
	}
}
