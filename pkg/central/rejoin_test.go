package central

import (
	"reflect"
	"testing"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	rejoinedNB = "a1000000-0000-4000-8000-000000000004"
	rejoinedSB = "b2000000-0000-4000-8000-000000000004"
)

func TestManagedObservesNativeRejoin(t *testing.T) {
	for _, database := range []string{"nb", "sb", "both"} {
		t.Run(database, func(t *testing.T) {
			f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
			p := f.pass
			before := cloneBindings(p.State.Bindings)
			live := cloneBindings(before)
			if database != "sb" {
				live[0].NBSID = rejoinedNB
			}
			if database != "nb" {
				live[0].SBSID = rejoinedSB
			}
			observeBindings(f, live, 1)
			// OVSDB can abbreviate a remote server ID on the retained peers.
			for _, slot := range []int{1, 2} {
				if database != "sb" {
					members := p.Observations[slot].NB.Members
					delete(members, rejoinedNB)
					members[rejoinedNB[:4]] = live[0].Address
				}
			}
			for range 2 {
				result := mustReconcile(t, p)
				if !result.Done || !reflect.DeepEqual(p.State.Bindings, live) || !reflect.DeepEqual(p.Bindings, live) {
					t.Fatalf("native rejoin did not converge: %+v, bindings=%+v", result, p.State.Bindings)
				}
				if !reflect.DeepEqual(p.State.Applied.Bindings, before) || !topologyPendingPublication(p) ||
					len(f.writer.ensureCalls) != 0 || len(f.db.removed) != 0 || len(p.State.Move) != 0 {
					t.Fatal("native rejoin changed workloads, membership or the committed snapshot")
				}
			}
		})
	}
}

func TestManagedRetainsBindingsUntilNativeRejoinIsVerified(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*model.Pass, *model.Observation)
	}{
		{"superseded voter", func(p *model.Pass, _ *model.Observation) {
			b := p.State.Bindings[0]
			p.Observations[2].NB.Members[b.NBSID] = b.Address
		}},
		{"stale peer", func(p *model.Pass, _ *model.Observation) {
			delete(p.Observations[1].SB.Members, rejoinedSB)
		}},
		{"wrong CID", func(_ *model.Pass, o *model.Observation) { o.NB.CID = testSBCID }},
		{"wrong mount path", func(_ *model.Pass, o *model.Observation) { o.StoragePath = "/var/lib/other" }},
		{"old Pod", func(_ *model.Pass, o *model.Observation) { o.PodUID = "old" }},
		{"recreated Node", func(p *model.Pass, _ *model.Observation) { p.State.Bindings[0].NodeUID = "old" }},
		{"catching up", func(_ *model.Pass, o *model.Observation) { o.SB.CaughtUp = false }},
		{"two leaders", func(_ *model.Pass, o *model.Observation) { o.NB.Role = "Leader" }},
		{"no leader", func(p *model.Pass, _ *model.Observation) {
			peer := p.Observations[1]
			peer.SB.Role = "Follower"
			p.Observations[1] = peer
		}},
		{"two slots", func(p *model.Pass, _ *model.Observation) {
			peer := p.Observations[1]
			peer.NB.SID = "c3000000-0000-4000-8000-000000000005"
			p.Observations[1] = peer
			for _, observed := range p.Observations {
				delete(observed.NB.Members, p.State.Bindings[1].NBSID)
				observed.NB.Members[peer.NB.SID] = p.State.Bindings[1].Address
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
			p := f.pass
			live := cloneBindings(p.State.Bindings)
			live[0].NBSID, live[0].SBSID = rejoinedNB, rejoinedSB
			observeBindings(f, live, 1)
			o := p.Observations[0]
			tc.change(p, &o)
			p.Observations[0] = o
			before := cloneBindings(p.State.Bindings)
			if result := mustReconcile(t, p); result.Done || result.Message == "" || !reflect.DeepEqual(before, p.State.Bindings) ||
				len(f.writer.ensureCalls) != 0 || len(f.db.removed) != 0 {
				t.Fatalf("unverified rejoin: %+v, bindings=%+v", result, p.State.Bindings)
			}
		})
	}
}

func TestManagedRestoresStoppedWorkloadsWithoutQuorum(t *testing.T) {
	f := newFixture(t, []string{"node-a", "node-b", "node-c"}, true)
	for _, slot := range []int{0, 1} {
		f.setDeploymentReplicas(slot, 0)
		f.setSlotObservation(slot, nil, nil)
	}
	result := mustReconcile(t, f.pass)
	if !result.Changed || len(f.writer.ensureCalls) != 2 || len(f.db.removed) != 0 || topologyPendingPublication(f.pass) {
		t.Fatalf("unexpected workload recovery: %+v, writes=%v", result, f.writer.events)
	}
	for _, slot := range []int{0, 1} {
		assertDeploymentBinding(t, liveCentralDeployment(t, f.pass, slot), f.pass.State.Applied.Bindings[slot], 1)
	}
}
