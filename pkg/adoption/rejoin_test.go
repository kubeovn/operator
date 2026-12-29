package adoption

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func newRejoinFixture(t *testing.T) *adoptionFixture {
	t.Helper()
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 3)
	// The generic fixture uses symbolic IDs and a combined member table.
	// A native rejoin needs a separate, consistent voter set per database.
	for i := range f.bindings {
		b := &f.bindings[i]
		b.NBCID = "aaaaaaaa-0000-4000-8000-000000000001"
		b.SBCID = "bbbbbbbb-0000-4000-8000-000000000002"
		b.NBSID = fmt.Sprintf("1000000%d-0000-4000-8000-000000000001", i)
		b.SBSID = fmt.Sprintf("2000000%d-0000-4000-8000-000000000002", i)
	}
	f.observeHook = func(_ int, o *model.Observation) {
		o.NB.Members, o.SB.Members = map[string]string{}, map[string]string{}
		for _, b := range f.bindings {
			o.NB.Members[b.NBSID] = b.Address
			o.SB.Members[b.SBSID] = b.Address
		}
	}
	f.refresh()
	f.installJournal(checkpointApplyPending)
	if err := publishPreview(t.Context(), f.pass); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestBindSourcePodsNativeRejoin(t *testing.T) {
	for _, tc := range []struct {
		name       string
		started    bool
		foreignCID bool
		wantUpdate bool
	}{
		{name: "same node before member endpoints are ready", started: true, wantUpdate: true},
		{name: "before transfer"},
		{name: "different cluster after transfer", started: true, foreignCID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRejoinFixture(t)
			p := f.pass
			if tc.started {
				markTransferStarted(p)
			}
			planHash, sourceHash := adoptString(p, adoptionPlanHash), adoptString(p, "sourceHash")
			want := cloneBindings(p.State.Bindings)
			f.bindings[1].NBSID = "30000001-0000-4000-8000-000000000003"
			if tc.foreignCID {
				for i := range f.bindings {
					f.bindings[i].NBCID = "cccccccc-0000-4000-8000-000000000003"
				}
			}
			f.refresh()
			o := p.Observations[1]
			o.Clients, o.Endpoints, o.Synced = false, false, false
			p.Observations[1] = o
			res, err := BindSourcePods(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantUpdate {
				want[1].NBSID = f.bindings[1].NBSID
				if res.Done || res.Reason != "WaitingForMemberEndpoints" {
					t.Fatalf("expected to wait for member endpoints, got %+v", res)
				}
				f.refresh()
				if next, err := BindSourcePods(t.Context(), p); err != nil || !next.Done {
					t.Fatalf("binding after endpoints recovered: %+v, %v", next, err)
				}
			} else {
				if res.Done || transferStarted(p) != tc.started {
					t.Fatalf("unexpected transfer progress on unverified identity: %+v", res)
				}
				if next, err := Migrate(t.Context(), p); err != nil || next.Done || transferStarted(p) != tc.started {
					t.Fatalf("unexpected migration on unverified identity: %+v, %v", next, err)
				}
			}
			if !reflect.DeepEqual(p.State.Bindings, want) || !reflect.DeepEqual(p.Bindings, want) {
				t.Fatalf("unexpected bindings after %+v: journal=%+v pass=%+v", res, p.State.Bindings, p.Bindings)
			}
			if err := verifyFrozenPreview(p); err != nil {
				t.Fatal(err)
			}
			if adoptString(p, adoptionPlanHash) != planHash || adoptString(p, "sourceHash") != sourceHash {
				t.Fatal("rejoin changed the original adoption evidence")
			}
		})
	}
}

func TestMigrateNativeRejoinOnCompletedMember(t *testing.T) {
	f := newRejoinFixture(t)
	p := f.pass
	planHash, sourceHash := adoptString(p, adoptionPlanHash), adoptString(p, "sourceHash")
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointVerifyingLayout
	}, 60)
	want := cloneBindings(p.State.Bindings)
	f.bindings[1].SBSID = "40000001-0000-4000-8000-000000000004"
	want[1].SBSID = f.bindings[1].SBSID
	f.refresh()
	res, err := Migrate(t.Context(), p)
	if err != nil || res.Reason == "RecoveryRequired" || !reflect.DeepEqual(p.State.Bindings, want) ||
		!reflect.DeepEqual(p.Bindings, want) || len(completedMembers(p)) != 3 {
		t.Fatalf("completed member rejoin: %+v, %v, bindings=%+v, completed=%v", res, err, p.State.Bindings, completedMembers(p))
	}
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointCommitted
	}, 20)
	if err := verifyFrozenPreview(p); err != nil {
		t.Fatal(err)
	}
	if adoptString(p, adoptionPlanHash) != planHash || adoptString(p, "sourceHash") != sourceHash {
		t.Fatal("migration changed the original adoption evidence")
	}
}
