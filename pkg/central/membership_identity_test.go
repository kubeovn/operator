package central

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type realGroupFixture struct {
	database  string
	clusterID string
	sids      [3]string
	addresses [3]string
}

func realOVNGroupFixtures() []realGroupFixture {
	return []realGroupFixture{
		{
			database: "nb", clusterID: testNBCID,
			sids: [3]string{
				"38ab8de0-5d73-4cae-ab2d-6483d76de608",
				"03fc7bd1-1636-48d5-afa1-8d831cdca1dc",
				"a143cfb1-869f-429d-9f71-013aee998e3b",
			},
			addresses: [3]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"},
		},
		{
			database: "sb", clusterID: testSBCID,
			sids: [3]string{
				"65aa1ee3-63fa-40df-8117-50d104bb3000",
				"c8f16e95-46b5-4307-88e0-8ade0dc3d061",
				"50777ed1-1268-443b-afc8-5af890d51b11",
			},
			addresses: [3]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"},
		},
	}
}

func newRealGroupPass(t *testing.T, fixture realGroupFixture, observed ...int) *model.Pass {
	t.Helper()
	bindings := testBindings([]string{"node-a", "node-b", "node-c"})
	for slot := range bindings {
		bindings[slot].Address = fixture.addresses[slot]
		if fixture.database == "sb" {
			bindings[slot].SBCID = fixture.clusterID
			bindings[slot].SBSID = fixture.sids[slot]
		} else {
			bindings[slot].NBCID = fixture.clusterID
			bindings[slot].NBSID = fixture.sids[slot]
		}
	}
	pass := &model.Pass{
		State:        &model.State{Bindings: cloneBindings(bindings)},
		Observations: map[int]model.Observation{},
		Pods:         map[int]*corev1.Pod{},
	}
	for _, slot := range observed {
		pod := testPod(slot, bindings[slot])
		pass.Pods[slot] = pod
		members := realOVNMemberMap(fixture, slot)
		role := "Follower"
		if slot == 0 {
			role = "Leader"
		}
		db := model.Database{
			CID: fixture.clusterID, SID: fixture.sids[slot], Role: role,
			Connected: true, CaughtUp: true, Members: members, Index: 5,
		}
		observation := model.Observation{
			StoragePath: bindings[slot].StoragePath, PodUID: pod.UID,
			Ready: true, Endpoints: true, Clients: true, Synced: true,
		}
		if fixture.database == "sb" {
			observation.SB = db
		} else {
			observation.NB = db
		}
		pass.Observations[slot] = observation
	}
	return pass
}

func realOVNMemberMap(fixture realGroupFixture, local int) map[string]string {
	members := map[string]string{fixture.sids[local]: fixture.addresses[local]}
	for slot := range fixture.sids {
		if slot != local {
			members[fixture.sids[slot][:4]] = fixture.addresses[slot]
		}
	}
	return members
}

func TestObserveGroupResolvesRealOVNPeerShortIDs(t *testing.T) {
	for _, fixture := range realOVNGroupFixtures() {
		t.Run(fixture.database, func(t *testing.T) {
			pass := newRealGroupPass(t, fixture, 0, 1, 2)
			view := observeGroup(pass, []int{0, 1, 2}, fixture.database, fixture.clusterID)
			if view.membershipProblem != "" {
				t.Fatalf("unexpected membership problem: %s", view.membershipProblem)
			}
			if !view.healthy || view.leader != 0 {
				t.Fatalf("view = %#v, want healthy leader 0", view)
			}
			if len(view.members) != 3 {
				t.Fatalf("resolved membership = %#v, want three full identities", view.members)
			}
			for slot := range fixture.sids {
				if _, short := view.members[fixture.sids[slot][:4]]; short {
					t.Fatalf("resolved membership kept short alias %s: %#v", fixture.sids[slot][:4], view.members)
				}
				if got := view.members[fixture.sids[slot]]; got != fixture.addresses[slot] {
					t.Fatalf("member %s = %q, want %q", fixture.sids[slot], got, fixture.addresses[slot])
				}
			}
			if !membershipMatches(view.members, expectedMembers(pass.State.Bindings, fixture.database)) {
				t.Fatalf("resolved membership does not match bindings: %#v", view.members)
			}
		})
	}
}

func TestObserveGroupResolvesRetainedShortPeerForRemoval(t *testing.T) {
	fixture := realOVNGroupFixtures()[0]
	pass := newRealGroupPass(t, fixture, 0, 1)
	view := observeGroup(pass, []int{0, 1}, fixture.database, fixture.clusterID)
	if view.membershipProblem != "" {
		t.Fatalf("unexpected membership problem: %s", view.membershipProblem)
	}
	address, present, err := lookupMember(view.members, fixture.sids[2])
	if err != nil || !present || address != fixture.addresses[2] {
		t.Fatalf("lookup old member = address:%q present:%t err:%v from %#v", address, present, err, view.members)
	}
	observation := pass.Observations[0]
	delete(observation.NB.Members, fixture.sids[2][:4])
	pass.Observations[0] = observation
	observation = pass.Observations[1]
	delete(observation.NB.Members, fixture.sids[2][:4])
	pass.Observations[1] = observation
	view = observeGroup(pass, []int{0, 1}, fixture.database, fixture.clusterID)
	if _, present, err := lookupMember(view.members, fixture.sids[2]); err != nil || present {
		t.Fatalf("removed member lookup = present:%t err:%v from %#v", present, err, view.members)
	}
}

func TestObserveGroupFailsClosedOnAmbiguousOrUnboundIdentity(t *testing.T) {
	t.Run("ambiguous short prefix", func(t *testing.T) {
		fixture := realOVNGroupFixtures()[0]
		first := "abcd1111-1111-4111-8111-111111111111"
		second := "abcd2222-2222-4222-8222-222222222222"
		fixture.sids[0] = first
		fixture.sids[1] = second
		fixture.sids[2] = "ef019999-9999-4999-8999-999999999999"
		pass := newRealGroupPass(t, fixture, 0)
		view := observeGroup(pass, []int{0}, fixture.database, fixture.clusterID)
		if view.membershipProblem == "" || !strings.Contains(view.membershipProblem, "matches multiple") {
			t.Fatalf("membership problem = %q, want ambiguous prefix failure", view.membershipProblem)
		}
		if view.healthy || len(view.members) != 0 {
			t.Fatalf("ambiguous identity accepted: %#v", view)
		}
	})

	t.Run("peer address differs from binding", func(t *testing.T) {
		fixture := realOVNGroupFixtures()[0]
		pass := newRealGroupPass(t, fixture, 0)
		observation := pass.Observations[0]
		observation.NB.Members[fixture.sids[1][:4]] = "127.0.0.99"
		pass.Observations[0] = observation
		view := observeGroup(pass, []int{0}, fixture.database, fixture.clusterID)
		if view.membershipProblem == "" || !strings.Contains(view.membershipProblem, "does not match bound") {
			t.Fatalf("membership problem = %q, want bound-address failure", view.membershipProblem)
		}
		if view.healthy || len(view.members) != 0 {
			t.Fatalf("unbound peer address accepted: %#v", view)
		}
	})

	t.Run("wrong cluster ID", func(t *testing.T) {
		fixture := realOVNGroupFixtures()[0]
		pass := newRealGroupPass(t, fixture, 0)
		observation := pass.Observations[0]
		observation.NB.CID = "99999999-9999-4999-8999-999999999999"
		pass.Observations[0] = observation
		view := observeGroup(pass, []int{0}, fixture.database, fixture.clusterID)
		if view.membershipProblem == "" || view.observed || len(view.members) != 0 {
			t.Fatalf("wrong CID accepted: %#v", view)
		}
	})
}

func TestLookupMemberResolvesOnePrefixAndRejectsAmbiguity(t *testing.T) {
	first := "abcd1111-1111-4111-8111-111111111111"
	second := "abcd2222-2222-4222-8222-222222222222"
	fullMembers := map[string]string{
		first:  "192.0.2.1",
		second: "192.0.2.2",
	}
	if address, found, err := lookupMember(fullMembers, first); err != nil || !found || address != "192.0.2.1" {
		t.Fatalf("exact full lookup = %q/%t/%v", address, found, err)
	}
	if _, found, err := lookupMember(fullMembers, "abcd"); err == nil || found {
		t.Fatalf("ambiguous prefix lookup = found:%t err:%v", found, err)
	}
	shortMembers := map[string]string{
		"03fc": "127.0.0.2",
		"a143": "127.0.0.3",
	}
	if address, found, err := lookupMember(shortMembers, "03fc7bd1-1636-48d5-afa1-8d831cdca1dc"); err != nil || !found || address != "127.0.0.2" {
		t.Fatalf("short prefix lookup = %q/%t/%v", address, found, err)
	}
	sameAddress := map[string]string{
		first:  "192.0.2.1",
		second: "192.0.2.1",
	}
	if _, found, err := lookupMember(sameAddress, "abcd"); err == nil || found {
		t.Fatalf("ambiguous same-address lookup = found:%t err:%v", found, err)
	}
}

func TestResolveMembershipRejectsAmbiguousOrConflictingIdentities(t *testing.T) {
	first := "abcd1111-1111-4111-8111-111111111111"
	second := "abcd2222-2222-4222-8222-222222222222"

	t.Run("ambiguous observed prefix", func(t *testing.T) {
		known := map[string]string{first: "192.0.2.1", second: "192.0.2.2"}
		if _, err := resolveMembership(known, map[string]string{"abcd": "192.0.2.1"}); err == nil || !strings.Contains(err.Error(), "matches multiple") {
			t.Fatalf("resolveMembership() error = %v, want ambiguous prefix", err)
		}
	})

	t.Run("short prefix address differs from binding", func(t *testing.T) {
		known := map[string]string{first: "192.0.2.1"}
		if _, err := resolveMembership(known, map[string]string{"abcd": "192.0.2.9"}); err == nil || !strings.Contains(err.Error(), "does not match bound") {
			t.Fatalf("resolveMembership() error = %v, want bound address mismatch", err)
		}
	})

	t.Run("distinct identities share address", func(t *testing.T) {
		known := map[string]string{first: "192.0.2.1", second: "192.0.2.1"}
		if _, err := resolveMembership(known); err == nil || !strings.Contains(err.Error(), "share address") {
			t.Fatalf("resolveMembership() error = %v, want shared address conflict", err)
		}
	})

	t.Run("observed full and short identity merge", func(t *testing.T) {
		known := map[string]string{first: "192.0.2.1"}
		members, err := resolveMembership(known,
			map[string]string{first: "192.0.2.1", "abcd": "192.0.2.1"})
		if err != nil {
			t.Fatalf("resolveMembership() error = %v", err)
		}
		if len(members) != 1 || members[first] != "192.0.2.1" {
			t.Fatalf("resolveMembership() = %#v, want one full identity", members)
		}
	})

	t.Run("unresolved short identity shares bound address", func(t *testing.T) {
		known := map[string]string{first: "192.0.2.1"}
		if _, err := resolveMembership(known, map[string]string{"beef": "192.0.2.1"}); err == nil || !strings.Contains(err.Error(), "share address") {
			t.Fatalf("resolveMembership() error = %v, want shared address conflict", err)
		}
	})
}

func TestValidMemberIDAcceptsOnlyOVSUUIDPrefixes(t *testing.T) {
	for _, value := range []string{
		"abcd",
		"abcd1111-",
		"abcd1111-1111-4111-8111-111111111111",
	} {
		if !validMemberID(value) {
			t.Errorf("validMemberID(%q) = false, want true", value)
		}
	}
	for _, value := range []string{
		"abc",
		"abcd-1111",
		"abcd1111111141118111111111111111",
		"00000000-0000-0000-0000-000000000000",
	} {
		if validMemberID(value) {
			t.Errorf("validMemberID(%q) = true, want false", value)
		}
	}
}
