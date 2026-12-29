package controller

import (
	"fmt"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func TestPausedMoveKeepsIssuedCentralImage(t *testing.T) {
	for _, tc := range []struct {
		name                                            string
		issueUpgrade, correctRegistry, interruptUpgrade bool
	}{
		{name: "waiting for version protection", interruptUpgrade: true},
		{name: "new image already issued", issueUpgrade: true},
		{name: "same-version registry correction", correctRegistry: true},
		{name: "issued version superseded before next dispatch", issueUpgrade: true, interruptUpgrade: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, w := joiningCentralMember(t)
			if tc.issueUpgrade || tc.correctRegistry {
				w = openPass(t, r, installationFor(t, r.client))
				if tc.correctRegistry {
					w.Bundle = w.State.Applied.Bundle
					w.Config["image"] = map[string]any{"registry": "mirror.example.net"}
				} else {
					ovs := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "ovs-ovn", Namespace: w.Namespace}}
					if err := r.client.Create(ctx, ovs); err != nil {
						t.Fatal(err)
					}
				}
				if result, err := prepare(ctx, w.Pass); err != nil || !result.Done {
					t.Fatalf("prepare new template: %+v, %v", result, err)
				}
				if result, err := beginTransition(ctx, w.Pass); err != nil || !result.Done {
					t.Fatalf("begin transition: %+v, %v", result, err)
				}
				if err := loadServices(ctx, w.Pass); err != nil {
					t.Fatal(err)
				}
				if result, err := central.Reconcile(ctx, w.Pass); err != nil || !result.Changed {
					t.Fatalf("issue new join template: %+v, %v", result, err)
				}
			}
			want := w.Images["kubeovn"]
			if tc.interruptUpgrade {
				if tc.issueUpgrade {
					r.bundle.Version = "v1.18.1"
				}
				w = openPass(t, r, installationFor(t, r.client))
				if result, err := prepare(ctx, w.Pass); err != nil || !result.Done {
					t.Fatalf("prepare upgrade: %+v, %v", result, err)
				}
				// Simulate losing OVS access after recording the next target.
				w.DB = nil
				if _, err := beginTransition(ctx, w.Pass); err == nil || w.State.Release == nil || w.State.Release.Version != r.bundle.Version {
					t.Fatalf("expected interruption after recording %s, got %v", r.bundle.Version, err)
				}
			}
			key := client.ObjectKey{Name: model.CentralName(2), Namespace: w.Namespace}
			var before, after appsv1.Deployment
			if err := r.client.Get(ctx, key, &before); err != nil {
				t.Fatal(err)
			}
			if got := before.Spec.Template.Spec.Containers[0].Image; got != want {
				t.Fatalf("joining image before pause = %s, want %s", got, want)
			}
			install := installationFor(t, r.client)
			section(install.Object, "spec")["upgrade"] = map[string]any{"paused": true}
			install.SetGeneration(install.GetGeneration() + 1)
			if err := r.client.Update(ctx, install); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(install)}); err != nil {
				t.Fatal(err)
			}
			status := section(installationFor(t, r.client).Object, "status")
			checkCondition(t, status, "Degraded", "True", "CentralQuorumLost")
			if err := r.client.Get(ctx, key, &after); err != nil {
				t.Fatal(err)
			}
			if got := after.Spec.Template.Spec.Containers[0].Image; got != want || before.ResourceVersion != after.ResourceVersion {
				t.Fatalf("pause rewrote joining member: %s (%s) -> %s (%s)", want, before.ResourceVersion, got, after.ResourceVersion)
			}
		})
	}
}

func joiningCentralMember(t *testing.T) (*Reconciler, *writer) {
	t.Helper()
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	db, err := raft.New(&rest.Config{}, r.client)
	if err != nil {
		t.Fatal(err)
	}
	r.db = db
	w := openPass(t, r, install)
	w.Bundle.Version = r.bundle.UpgradeFrom[0]
	const slot = 2
	bindings := singleRestartPass(3).Bindings
	for i := range bindings {
		bindings[i].NBCID = "a0000000-0000-0000-0000-000000000000"
		bindings[i].SBCID = "b0000000-0000-0000-0000-000000000000"
		bindings[i].NBSID = fmt.Sprintf("c000000%d-0000-0000-0000-000000000000", i)
		bindings[i].SBSID = fmt.Sprintf("d000000%d-0000-0000-0000-000000000000", i)
	}
	source := bindings[slot]
	target := model.Binding{
		Node: "node-d", NodeUID: "node-d-uid", Address: "192.0.2.4", StorageID: "disk-d", StoragePath: "/etc/origin/ovn",
		NBCID: source.NBCID, SBCID: source.SBCID, Mode: "join", StartupIPs: []string{bindings[0].Address, bindings[1].Address, "192.0.2.4"},
	}
	w.State.Bindings = []model.Binding{bindings[0], bindings[1], target}
	w.Bindings = w.State.Bindings
	if result, err := prepare(ctx, w.Pass); err != nil || !result.Done {
		t.Fatalf("prepare installed version: %+v, %v", result, err)
	}
	w.State.Applied = &model.Snapshot{Revision: 1, TopologyRevision: 1, Bundle: w.Bundle, Config: w.Config, ConfigHash: hash(w.Config), Bindings: bindings}
	w.ServiceIPs = []string{"10.96.0.1", "10.96.0.2", "10.96.0.3"}
	for i, ip := range w.ServiceIPs {
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: model.CentralName(i), Namespace: w.Namespace}, Spec: corev1.ServiceSpec{ClusterIP: ip}}
		if err := r.client.Create(ctx, svc); err != nil {
			t.Fatal(err)
		}
	}
	if err := ensureMembers(ctx, w.Pass); err != nil {
		t.Fatal(err)
	}
	w.State.ActiveSlot = model.SlotName(slot)
	w.State.Move = map[string]any{
		"slot": w.State.ActiveSlot, "targetAddress": target.Address, "targetStorageId": target.StorageID, "targetStoragePath": target.StoragePath,
		"replacement": map[string]any{
			"stage": "JoiningNewMember", "memberUid": string(w.Members[w.State.ActiveSlot].GetUID()), "targetGeneration": int64(1),
			"sourceNode": source.Node, "targetNode": target.Node, "targetNodeUid": string(target.NodeUID),
			"northbound": map[string]any{"phase": "Joining", "oldServerID": source.NBSID},
			"southbound": map[string]any{"phase": "Joining", "oldServerID": source.SBSID},
		},
	}
	d, err := render.Central(w.RenderInput, slot, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Ensure(ctx, d); err != nil {
		t.Fatal(err)
	}
	return r, w
}

func TestPausedMovePublishesOnlyVerifiedPlacement(t *testing.T) {
	ctx := t.Context()
	r, w := joiningCentralMember(t)
	installed := *w.State.Applied
	w.Paused = true
	w.Bundle = r.bundle
	w.Config = map[string]any{"image": map[string]any{"registry": "deferred.example.net"}}
	pauseRelease(w.Pass)
	section(w.Status, "upgrade")["reason"] = "UpgradePausePending"
	target := &w.Bindings[2]
	target.NBSID = "c0000003-0000-0000-0000-000000000000"
	target.SBSID = "d0000003-0000-0000-0000-000000000000"
	w.State.Bindings = w.Bindings
	replacement := section(w.State.Move, "replacement")
	replacement["stage"] = "Committing"
	replacement["northbound"] = map[string]any{"phase": "Ready", "oldServerID": installed.Bindings[2].NBSID, "newServerID": target.NBSID}
	replacement["southbound"] = map[string]any{"phase": "Ready", "oldServerID": installed.Bindings[2].SBSID, "newServerID": target.SBSID}
	nb, sb := map[string]string{}, map[string]string{}
	for slot, b := range w.Bindings {
		nb[b.NBSID] = b.Address
		sb[b.SBSID] = b.Address
		uid := types.UID("pod-" + b.Node)
		w.Pods[slot] = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: string(uid), UID: uid},
			Spec:       corev1.PodSpec{NodeName: b.Node, HostNetwork: true},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: b.Address, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
		role := "Follower"
		if slot == 0 {
			role = "Leader"
		}
		w.Observations[slot] = model.Observation{
			NB:     model.Database{Role: role, CID: b.NBCID, SID: b.NBSID, Members: nb, Connected: true, CaughtUp: true, Index: 17},
			SB:     model.Database{Role: role, CID: b.SBCID, SID: b.SBSID, Members: sb, Connected: true, CaughtUp: true, Index: 17},
			PodUID: uid, StorageID: b.StorageID, Ready: true, Endpoints: true, Clients: true, Synced: true,
		}
	}
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := settleMove(ctx, w.Pass, model.Result{Reason: "UpgradePausePending"})
	if err != nil || !res.Changed || res.Done {
		t.Fatal(res, err)
	}
	report(w.Pass, res, nil)
	checkCondition(t, w.Status, "Degraded", "False", "")
	checkCondition(t, w.Status, "CentralTopologyConsistent", "True", "TopologyObserved")
	if str(w.Status, "upgrade", "reason") != "UpgradePausePending" || w.Status["currentVersion"] != installed.Bundle.Version || w.Status["appliedConfigHash"] != installed.ConfigHash {
		t.Fatalf("premature release publication: %+v", w.Status)
	}
	saved := openPass(t, r, installationFor(t, r.client)).State
	installed.Bindings = w.Bindings
	installed.TopologyRevision++
	installed.Revision++
	if len(saved.Move) != 0 || saved.ActiveSlot != "" || !reflect.DeepEqual(saved.Applied, &installed) {
		t.Fatalf("move did not commit just the topology: %+v", saved.Applied)
	}
	member := model.Member()
	if err := r.client.Get(ctx, client.ObjectKey{Name: model.SlotName(2)}, member); err != nil {
		t.Fatal(err)
	}
	status := section(member.Object, "status")
	if status["currentNode"] != target.Node || status["topologyRevision"] != installed.TopologyRevision {
		t.Fatalf("replacement status not published: %v", status)
	}
}
