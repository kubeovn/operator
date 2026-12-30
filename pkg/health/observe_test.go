package health

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type dbProbe struct {
	model.DatabaseClient
	samples map[types.UID]model.Observation
	service map[types.UID]string
	failure error
}

func (db *dbProbe) Observe(_ context.Context, pod *corev1.Pod, ip string) (model.Observation, error) {
	db.service[pod.UID] = ip
	return db.samples[pod.UID], db.failure
}

func centralFixture(n int) (*model.Pass, *dbProbe, []client.Object) {
	var objects, targets []client.Object
	var bindings []model.Binding
	probe := &dbProbe{samples: map[types.UID]model.Observation{}, service: map[types.UID]string{}}
	nbMembers, sbMembers := map[string]string{}, map[string]string{}
	for slot := range n {
		name := model.CentralName(slot)
		b := model.Binding{
			Node: fmt.Sprintf("host-%d", slot), NodeUID: types.UID(fmt.Sprintf("node-%d", slot)), Address: fmt.Sprintf("fd00::%d", slot+1),
			StoragePath: "/var/lib/ovn",
			NBCID:       "aaaaaaaa-0000-4000-8000-000000000000", SBCID: "bbbbbbbb-0000-4000-8000-000000000000",
			NBSID: fmt.Sprintf("000%d0000-0000-4000-8000-000000000001", slot), SBSID: fmt.Sprintf("111%d0000-0000-4000-8000-000000000002", slot),
		}
		bindings = append(bindings, b)
		d, rs, pod := deployment(name)
		pod.Spec.NodeName = b.Node
		ip := fmt.Sprintf("192.0.2.%d", slot+10)
		pod.Status.PodIP = b.Address
		pod.Status.PodIPs = []corev1.PodIP{{IP: b.Address}, {IP: ip}}
		pod.Labels[model.SlotLabel] = model.SlotName(slot)
		svc := &corev1.Service{ObjectMeta: metadata(name)}
		svc.Spec.ClusterIP = fmt.Sprintf("10.0.0.%d", slot+10)
		svc.Spec.Selector = map[string]string{model.SlotLabel: model.SlotName(slot)}
		svc.Spec.Ports = []corev1.ServicePort{{Port: 6641}, {Port: 6642}}
		slice := &discoveryv1.EndpointSlice{ObjectMeta: metadata(name + "-ep"), AddressType: discoveryv1.AddressTypeIPv4}
		slice.Labels = map[string]string{discoveryv1.LabelServiceName: name}
		slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{ip}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}, TargetRef: &corev1.ObjectReference{Kind: "Pod", UID: pod.UID}}}
		slice.Ports = []discoveryv1.EndpointPort{{Port: ptr.To(int32(6641))}, {Port: ptr.To(int32(6642))}}
		m := model.Member()
		m.SetName(model.SlotName(slot))
		m.SetUID(types.UID("member-" + name))
		m.SetGeneration(1)
		m.Object["spec"] = map[string]any{"nodeName": b.Node}
		objects = append(objects, d, rs, pod, svc, slice, m)
		targets = append(targets, d)
		nbMembers[b.NBSID], sbMembers[b.SBSID] = b.Address, b.Address
		sample := model.Observation{
			PodUID: pod.UID, StoragePath: b.StoragePath, Ready: true, Clients: true, Synced: true,
			NB: model.Database{CID: b.NBCID, SID: b.NBSID, Connected: true, CaughtUp: true, Role: "Follower", Members: nbMembers},
			SB: model.Database{CID: b.SBCID, SID: b.SBSID, Connected: true, CaughtUp: true, Role: "Follower", Members: sbMembers},
		}
		if slot == 0 {
			sample.NB.Role = "Leader"
		}
		if slot == n-1 {
			sample.SB.Role = "leader"
		}
		probe.samples[pod.UID] = sample
	}
	p := newPass(objects...)
	p.DB = probe
	p.State.Bindings = bindings
	p.Bindings = bindings
	p.State.Applied = &model.Snapshot{TopologyRevision: 4, Bindings: append([]model.Binding(nil), bindings...)}
	return p, probe, targets
}

func observe(t *testing.T, p *model.Pass) {
	t.Helper()
	if err := Observe(t.Context(), p); err != nil {
		t.Fatal(err)
	}
}

func memberStatus(p *model.Pass, slot int) map[string]any {
	return asMap(p.Members[model.SlotName(slot)].Object["status"])
}

func memberCondition(t *testing.T, p *model.Pass, slot int, conditionType string) map[string]any {
	t.Helper()
	for _, raw := range asSlice(memberStatus(p, slot)["conditions"]) {
		condition := asMap(raw)
		if condition["type"] == conditionType {
			return condition
		}
	}
	t.Fatalf("condition %s missing from %s status: %v", conditionType, model.SlotName(slot), memberStatus(p, slot))
	return nil
}

func TestUnverifiedCentralModeIsNotPublished(t *testing.T) {
	p, _, _ := centralFixture(1)
	p.State.Applied = nil
	p.Bindings[0].Standalone = true
	projectCentralStatus(p, p.Bindings)
	if mode := asMap(p.Status["central"])["mode"]; mode != nil {
		t.Fatalf("published a mode before the first database observation: %v", mode)
	}
}

func TestObserveStandaloneDatabases(t *testing.T) {
	p, probe, targets := centralFixture(1)
	b := &p.Bindings[0]
	b.Standalone = true
	b.NBCID, b.NBSID, b.SBCID, b.SBSID = "", "", "", ""
	p.State.Applied.Bindings[0] = *b
	for uid, sample := range probe.samples {
		sample.Standalone = true
		sample.NB, sample.SB = model.Database{Connected: true}, model.Database{Connected: true}
		probe.samples[uid] = sample
	}
	observe(t, p)
	if got := evaluate(t, p, targets...); !got.Done {
		t.Fatal(got)
	}
	c, m := asMap(p.Status["central"]), memberStatus(p, 0)
	if c["mode"] != "Standalone" || c["northboundHealthyMembers"] != int64(1) || c["southboundHealthyMembers"] != int64(1) ||
		c["northboundLeader"] != nil || c["southboundLeader"] != nil || m["northbound"] != nil || m["southbound"] != nil || m["phase"] != "Ready" {
		t.Fatalf("unexpected standalone status: %+v %+v", c, m)
	}
	uid := p.Pods[0].UID
	sample := probe.samples[uid]
	sample.SB.Connected, sample.Ready = false, false
	probe.samples[uid] = sample
	observe(t, p)
	c = asMap(p.Status["central"])
	if got := evaluate(t, p, targets...); got.Done || got.Reason == "CentralQuorumLost" ||
		c["northboundHealthyMembers"] != int64(1) || c["southboundHealthyMembers"] != int64(0) ||
		memberCondition(t, p, 0, "SouthboundReady")["status"] != "False" {
		t.Fatalf("unexpected SB failure status: %+v %+v", c, got)
	}
}

func TestObserveCentralAndReevaluate(t *testing.T) {
	p, probe, targets := centralFixture(3)
	observe(t, p)
	if got := evaluate(t, p, targets...); !got.Done {
		t.Fatal(got)
	}
	c := asMap(p.Status["central"])
	if c["northboundHealthyMembers"] != int64(3) || c["southboundHealthyMembers"] != int64(3) ||
		c["northboundLeader"] != "ovn-central1-pod" || c["southboundLeader"] != "ovn-central3-pod" ||
		c["topologyRevision"] != int64(4) || !reflect.DeepEqual(c["nodeIps"], []any{"fd00::1", "fd00::2", "fd00::3"}) {
		t.Fatal(c)
	}
	for i, b := range p.Bindings {
		m := memberStatus(p, i)
		if m["phase"] != "Ready" || m["currentNode"] != b.Node || asMap(m["workloadRef"])["name"] != model.CentralName(i) || asMap(m["northbound"])["serverID"] != b.NBSID || len(asSlice(m["conditions"])) != 4 {
			t.Fatal(m)
		}
		if ip := probe.service[p.Pods[i].UID]; ip != fmt.Sprintf("10.0.0.%d", i+10) {
			t.Fatal(ip)
		}
	}
	m := p.Members["central-0"]
	before := m.DeepCopy()
	p.Now = p.Now.Add(time.Minute)
	observe(t, p)
	if !reflect.DeepEqual(before, m) {
		t.Fatal("unchanged health rewrote the member")
	}
	uid := p.Pods[0].UID
	sample := probe.samples[uid]
	sample.NB.Role = "Candidate"
	probe.samples[uid] = sample
	observe(t, p)
	c = asMap(p.Status["central"])
	if c["northboundLeader"] != nil || c["northboundHealthyMembers"] != int64(2) || c["southboundLeader"] == nil {
		t.Fatal(c)
	}
	if got := evaluate(t, p, targets...); got.Reason != "CentralQuorumLost" {
		t.Fatal(got)
	}
	sample.NB.Role = "Leader"
	sample.SB.Role = "Leader"
	probe.samples[uid] = sample
	observe(t, p)
	if got := evaluate(t, p, targets...); got.Reason != "CentralQuorumLost" || asMap(p.Status["central"])["southboundLeader"] != nil {
		t.Fatal(got)
	}
	sample.SB.Role = "Follower"
	probe.samples[uid] = sample
	for _, slot := range []int{0, 1} {
		key := p.Pods[slot].UID
		o := probe.samples[key]
		o.SB.Connected = false
		probe.samples[key] = o
		observe(t, p)
		got := evaluate(t, p, targets...)
		if got.Done || (got.Reason == "CentralQuorumLost") != (slot == 1) {
			t.Fatal(got)
		}
	}
	for key, o := range probe.samples {
		o.SB.Connected = true
		probe.samples[key] = o
	}
	observe(t, p)
	if got := evaluate(t, p, targets...); !got.Done {
		t.Fatal(got)
	}
}

func TestCentralRequiresFreshIdentityAndClients(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*model.Observation)
	}{
		{"pod_uid", func(o *model.Observation) { o.PodUID = "old" }},
		{"local_db_not_ready", func(o *model.Observation) { o.Ready = false }},
		{"client", func(o *model.Observation) { o.Clients = false }},
		{"sync", func(o *model.Observation) { o.Synced = false }},
		{"catch_up", func(o *model.Observation) { o.NB.CaughtUp = false }},
		{"sid", func(o *model.Observation) { o.SB.SID = o.NB.SID }},
		{"cid", func(o *model.Observation) { o.NB.CID = o.SB.CID }},
		{"address", func(o *model.Observation) { o.NB.Members[o.NB.SID] = "fd00::5" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, db, targets := centralFixture(1)
			for uid, sample := range db.samples {
				tc.change(&sample)
				db.samples[uid] = sample
			}
			observe(t, p)
			if res := evaluate(t, p, targets...); res.Done || memberStatus(p, 0)["phase"] == "Ready" {
				t.Fatal(res, memberStatus(p, 0))
			}
		})
	}
}

func TestObserveCentralStoragePath(t *testing.T) {
	p, db, targets := centralFixture(3)
	observe(t, p)
	uid := p.Pods[1].UID
	for _, tc := range []struct {
		path, status, reason string
	}{
		{"/var/lib/other", "False", "StoragePathMismatch"},
		{"", "Unknown", "StorageNotObserved"},
		{"/var/lib/ovn/", "True", "StorageVerified"},
	} {
		sample := db.samples[uid]
		sample.StoragePath = tc.path
		db.samples[uid] = sample
		observe(t, p)
		condition := memberCondition(t, p, 1, "StorageReady")
		if condition["status"] != tc.status || condition["reason"] != tc.reason {
			t.Fatalf("path %q: unexpected storage condition %v", tc.path, condition)
		}
		ready := tc.status == "True"
		if result := evaluate(t, p, targets...); result.Done != ready || RaftGroupsConverged(p, p.Bindings) != ready {
			t.Fatalf("path %q: unexpected database health %+v", tc.path, result)
		}
	}
}

func TestLostDatabaseProbeAndMissingDeployment(t *testing.T) {
	p, db, targets := centralFixture(1)
	observe(t, p)
	db.failure = errors.New("cannot read status password=private")
	observe(t, p)
	m := memberStatus(p, 0)
	if p.Observations[0].Ready || m["northbound"] != nil || m["phase"] != "Unavailable" || strings.Contains(fmt.Sprint(m), "private") || !strings.Contains(fmt.Sprint(m), "cannot read status") {
		t.Fatal(m)
	}
	db.failure = nil
	if err := p.Client.Delete(t.Context(), targets[0]); err != nil {
		t.Fatal(err)
	}
	observe(t, p)
	if p.Pods[0] != nil || memberStatus(p, 0)["workloadRef"] != nil {
		t.Fatal(memberStatus(p, 0))
	}
	if res := evaluate(t, p, targets...); res.Reason != "CentralQuorumLost" || res.Done {
		t.Fatal(res)
	}
	p.State.Applied = nil
	observe(t, p)
	if res := evaluate(t, p, targets...); res.Done || res.Reason == "CentralQuorumLost" {
		t.Fatal(res)
	}
}

func TestEndpointRequiresOneReadyPodOnBothPorts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*discoveryv1.EndpointSlice)
	}{
		{"stale_uid", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].TargetRef.UID = "stale" }},
		{"wrong_address", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Addresses = []string{"192.0.2.33"} }},
		{"wrong_family", func(s *discoveryv1.EndpointSlice) { s.AddressType = discoveryv1.AddressTypeIPv6 }},
		{"missing_port", func(s *discoveryv1.EndpointSlice) { s.Ports = s.Ports[:1] }},
		{"unknown_ready", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Conditions.Ready = nil }},
		{"two_backends", func(s *discoveryv1.EndpointSlice) { s.Endpoints = append(s.Endpoints, s.Endpoints[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, targets := centralFixture(1)
			slice := &discoveryv1.EndpointSlice{}
			if err := p.Client.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "ovn-central1-ep"}, slice); err != nil {
				t.Fatal(err)
			}
			tc.change(slice)
			if err := p.Client.Update(t.Context(), slice); err != nil {
				t.Fatal(err)
			}
			observe(t, p)
			if res := evaluate(t, p, targets...); res.Done || p.Observations[0].Endpoints || !p.Observations[0].Ready {
				t.Fatal(res, p.Observations[0])
			}
		})
	}
}

func TestReplacementPreservesCommittedMember(t *testing.T) {
	p, _, _ := centralFixture(3)
	p.State.Move = map[string]any{"slot": "central-0", "replacement": map[string]any{
		"targetGeneration": int64(2), "sourceNode": "host-0", "targetNode": "host-3", "stage": "RemovingOldMember",
		"northbound": map[string]any{"phase": "Removed"}, "southbound": map[string]any{"phase": "Removing"},
	}}
	p.State.Bindings[0].Node = "host-3"
	p.State.Bindings[0].Address = "fd00::9"
	observe(t, p)
	m := memberStatus(p, 0)
	if m["currentNode"] != "host-0" || m["address"] != "fd00::1" || m["phase"] != "Replacing" || asMap(m["replacement"])["stage"] != "RemovingOldMember" {
		t.Fatal(m)
	}
	if c := asMap(p.Status["central"]); asSlice(c["nodeIps"])[0] != "fd00::1" || c["northboundHealthyMembers"] != int64(2) {
		t.Fatal(c)
	}
}

func prepareHealthyReplacement(t *testing.T, p *model.Pass, probe *dbProbe) model.Binding {
	t.Helper()
	observe(t, p)
	oldPod := p.Pods[0]
	if oldPod == nil {
		t.Fatal("source Pod was not observed")
	}
	target := p.State.Bindings[0]
	target.Node = "host-3"
	target.NodeUID = "node-3"
	target.Address = "fd00::9"
	target.NBSID = "00090000-0000-4000-8000-000000000001"
	target.SBSID = "11190000-0000-4000-8000-000000000002"

	rs := &appsv1.ReplicaSet{}
	if err := p.Client.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: model.CentralName(0) + "-rs"}, rs); err != nil {
		t.Fatal(err)
	}
	targetPod := readyPod("ovn-central1-target-pod", target.Node, rs.Spec.Template)
	targetPod.OwnerReferences = owner("ReplicaSet", rs)
	targetPod.Labels[model.SlotLabel] = model.SlotName(0)
	targetPod.Status.PodIP = target.Address
	targetPod.Status.PodIPs = []corev1.PodIP{{IP: target.Address}, {IP: "192.0.2.10"}}
	if err := p.Client.Delete(t.Context(), oldPod); err != nil {
		t.Fatal(err)
	}
	if err := p.Client.Create(t.Context(), targetPod); err != nil {
		t.Fatal(err)
	}
	slice := &discoveryv1.EndpointSlice{}
	if err := p.Client.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: model.CentralName(0) + "-ep"}, slice); err != nil {
		t.Fatal(err)
	}
	slice.Endpoints[0].Addresses = []string{"192.0.2.10"}
	slice.Endpoints[0].TargetRef.UID = targetPod.UID
	if err := p.Client.Update(t.Context(), slice); err != nil {
		t.Fatal(err)
	}
	member := p.Members[model.SlotName(0)].DeepCopy()
	member.Object["spec"] = map[string]any{"nodeName": target.Node}
	member.SetGeneration(2)
	if err := p.Client.Update(t.Context(), member); err != nil {
		t.Fatal(err)
	}
	p.Members[model.SlotName(0)] = member

	p.State.Bindings[0] = target
	p.Bindings[0] = target
	northbound := map[string]string{}
	southbound := map[string]string{}
	for _, binding := range p.State.Bindings {
		northbound[binding.NBSID] = binding.Address
		southbound[binding.SBSID] = binding.Address
	}
	delete(probe.samples, oldPod.UID)
	for slot := 1; slot < len(p.Pods); slot++ {
		sample := probe.samples[p.Pods[slot].UID]
		sample.NB.Members = mapsClone(northbound)
		sample.SB.Members = mapsClone(southbound)
		if slot == 1 {
			sample.NB.Role = "Leader"
		}
		if slot == 2 {
			sample.SB.Role = "Leader"
		}
		probe.samples[p.Pods[slot].UID] = sample
	}
	probe.samples[targetPod.UID] = model.Observation{
		PodUID: targetPod.UID, StoragePath: target.StoragePath,
		Ready: true, Clients: true, Synced: true,
		NB: model.Database{CID: target.NBCID, SID: target.NBSID, Connected: true, CaughtUp: true, Role: "Follower", Members: northbound},
		SB: model.Database{CID: target.SBCID, SID: target.SBSID, Connected: true, CaughtUp: true, Role: "Follower", Members: southbound},
	}
	return target
}

func mapsClone(source map[string]string) map[string]string {
	out := make(map[string]string, len(source))
	for key, value := range source {
		out[key] = value
	}
	return out
}

func TestReplacementCommitWindows(t *testing.T) {
	p, probe, targets := centralFixture(3)
	target := prepareHealthyReplacement(t, p, probe)
	p.State.Move = map[string]any{
		"slot": model.SlotName(0), "targetStoragePath": target.StoragePath,
		"replacement": map[string]any{
			"targetGeneration": int64(2), "sourceNode": "host-0", "targetNode": target.Node, "stage": "Verifying",
			"northbound": map[string]any{"phase": "Ready"}, "southbound": map[string]any{"phase": "Ready"},
		},
	}
	observe(t, p)
	status := memberStatus(p, 0)
	ready := memberCondition(t, p, 0, "Ready")
	if status["phase"] != "Replacing" || status["currentNode"] != "host-0" || status["address"] != "fd00::1" ||
		asMap(status["northbound"])["serverID"] != target.NBSID || ready["reason"] != "ReplacementInProgress" {
		t.Fatalf("active replacement status = %v", status)
	}
	if got := evaluate(t, p, targets...); got.Done || got.Reason != "WaitingForCentral" || got.After != 0 {
		t.Fatalf("active replacement evaluate = %+v", got)
	}

	p.State.Move = map[string]any{}
	observe(t, p)
	status = memberStatus(p, 0)
	ready = memberCondition(t, p, 0, "Ready")
	if status["phase"] != "Ready" || status["currentNode"] != "host-0" || status["address"] != "fd00::1" ||
		asMap(status["northbound"])["serverID"] != target.NBSID || ready["status"] != "True" {
		t.Fatalf("pending snapshot publication status = %v", status)
	}
	if p.State.Applied.Bindings[0].Node != "host-0" || p.State.Bindings[0].Node != target.Node {
		t.Fatalf("working/applied bindings = %q/%q", p.State.Bindings[0].Node, p.State.Applied.Bindings[0].Node)
	}
	if got := evaluate(t, p, targets...); !got.Done {
		t.Fatalf("pending snapshot publication evaluate = %+v", got)
	}

	// The replacement Pod must not count towards the old topology. Once
	// committed, both counts and placement must describe the same revision
	// without waiting for another Observe pass.
	central := asMap(p.Status["central"])
	if central["northboundHealthyMembers"] != int64(2) || central["southboundHealthyMembers"] != int64(2) {
		t.Fatalf("health before commit = %v", central)
	}
	p.State.Applied.Bindings[0] = target
	p.State.Applied.TopologyRevision++
	if err := PublishCommittedPlacement(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	central = asMap(p.Status["central"])
	if central["northboundHealthyMembers"] != int64(3) || central["southboundHealthyMembers"] != int64(3) ||
		central["topologyRevision"] != int64(5) || asSlice(central["nodeIps"])[0] != target.Address ||
		central["northboundLeader"] != p.Pods[1].Name || central["southboundLeader"] != p.Pods[2].Name {
		t.Fatalf("health at commit = %v", central)
	}
}

func TestPlacementPublicationRequiresEveryMember(t *testing.T) {
	p, _, _ := centralFixture(3)
	delete(p.Members, model.SlotName(1))
	if err := PublishCommittedPlacement(t.Context(), p); err == nil || !strings.Contains(err.Error(), model.SlotName(1)) {
		t.Fatalf("publish incomplete member inventory = %v", err)
	}
}

func TestPlacementPublicationRecoversAfterFailedMemberWrite(t *testing.T) {
	p, probe, _ := centralFixture(3)
	target := prepareHealthyReplacement(t, p, probe)
	observe(t, p)
	previous := p.Status["central"]
	p.State.Applied.Bindings[0] = target
	p.State.Applied.TopologyRevision++

	// The journal is committed but the second member disappears before its
	// status write. The error response must not mix two topology revisions.
	missing := p.Members[model.SlotName(1)]
	if err := p.Client.Delete(t.Context(), missing); err != nil {
		t.Fatal(err)
	}
	if err := PublishCommittedPlacement(t.Context(), p); !apierrors.IsNotFound(err) {
		t.Fatalf("expected missing member, got %v", err)
	}
	if !reflect.DeepEqual(p.Status["central"], previous) {
		t.Fatalf("published partial topology on error: %v", p.Status["central"])
	}

	// The next observation rebuilds placement from the committed bindings.
	missing.SetResourceVersion("")
	missing.SetUID("recreated")
	delete(missing.Object, "status")
	if err := p.Client.Create(t.Context(), missing); err != nil {
		t.Fatal(err)
	}
	observe(t, p)
	if central := asMap(p.Status["central"]); central["topologyRevision"] != int64(5) ||
		central["northboundHealthyMembers"] != int64(3) || central["southboundHealthyMembers"] != int64(3) {
		t.Fatalf("health after retry: %v", central)
	}
	for slot := range p.State.Applied.Bindings {
		if memberStatus(p, slot)["topologyRevision"] != int64(5) {
			t.Fatalf("slot %d did not recover the committed placement", slot)
		}
	}
}

func TestSharedSourceNeverBecomesDedicatedWorkloadRef(t *testing.T) {
	p, _, _ := centralFixture(1)
	p.State.Applied = nil
	p.State.Adoption["phase"] = "ApplyingComponents"
	d, rs, pod := deployment("ovn-central")
	pod.Spec.NodeName = p.Bindings[0].Node
	p.Client = fakeClient(d, rs, pod, p.Members["central-0"])
	observe(t, p)
	if p.Pods[0] == nil || memberStatus(p, 0)["workloadRef"] != nil {
		t.Fatal(memberStatus(p, 0))
	}
}

type readFailure struct {
	client.Client
	err error
}

func (c readFailure) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return c.err
}

func TestServiceReadFailurePropagates(t *testing.T) {
	p, _, _ := centralFixture(1)
	cause := errors.New("forbidden")
	p.Client = readFailure{p.Client, cause}
	if err := Observe(t.Context(), p); !errors.Is(err, cause) {
		t.Fatal(err)
	}
}

func TestRaftPeerPrefixesAndUnexpectedVoters(t *testing.T) {
	p, db, targets := centralFixture(3)
	for uid, sample := range db.samples {
		members := map[string]string{}
		for id, addr := range sample.NB.Members {
			if id != sample.NB.SID {
				id = id[:4]
			}
			members[id] = addr
		}
		sample.NB.Members = members
		db.samples[uid] = sample
	}
	observe(t, p)
	if res := evaluate(t, p, targets...); !res.Done {
		t.Fatal(res)
	}
	db.samples[p.Pods[0].UID].NB.Members["ffff"] = "fd00::99"
	observe(t, p)
	if res := evaluate(t, p, targets...); res.Done || !strings.Contains(res.Message, "voter sets") {
		t.Fatal(res)
	}
}
