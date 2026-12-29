package central

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type groupView struct {
	healthy           bool
	leader            int
	index             int64
	members           map[string]string
	cid               string
	observed          bool
	membershipProblem string
}

func slotObservation(p *model.Pass, slot int) (model.Observation, bool) {
	observation, ok := p.Observations[slot]
	return observation, ok
}

func slotHealthy(p *model.Pass, slot int, binding model.Binding) bool {
	observation, ok := slotObservation(p, slot)
	if !ok || !observation.Ready || !observation.Endpoints || !observation.Clients || !observation.Synced {
		return false
	}
	if observation.StorageID == "" || binding.StorageID != "" && observation.StorageID != binding.StorageID {
		return false
	}
	if binding.Standalone {
		return observation.StandaloneHealthy(binding) && observation.PodUID != "" && podMatchesBinding(p, slot, binding)
	}
	if !databaseHealthy(observation.NB, binding.NBCID, binding.NBSID, binding.Address) ||
		!databaseHealthy(observation.SB, binding.SBCID, binding.SBSID, binding.Address) {
		return false
	}
	return podMatchesBinding(p, slot, binding)
}

func databaseHealthy(db model.Database, cid, sid, address string) bool {
	if !db.Connected || !db.CaughtUp || db.CID == "" || db.SID == "" {
		return false
	}
	if cid != "" && !sameUUID(cid, db.CID) {
		return false
	}
	if sid != "" && !sameUUID(sid, db.SID) {
		return false
	}
	if address != "" {
		mapped, ok, err := lookupMember(db.Members, db.SID)
		if err != nil || !ok || !sameAddress(mapped, address) {
			return false
		}
	}
	switch strings.ToLower(db.Role) {
	case "leader", "follower":
		return true
	default:
		return false
	}
}

func podMatchesBinding(p *model.Pass, slot int, binding model.Binding) bool {
	pod := p.Pods[slot]
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	if binding.Node != "" && pod.Spec.NodeName != binding.Node {
		return false
	}
	if binding.Address != "" && !binding.MatchesPodAddress(pod) {
		return false
	}
	observation, ok := slotObservation(p, slot)
	if ok && observation.PodUID != "" && observation.PodUID != pod.UID {
		return false
	}
	return podReady(pod)
}

func podReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func identityProblem(p *model.Pass, slot int, binding model.Binding) string {
	observation, ok := p.Observations[slot]
	if !ok {
		return ""
	}
	if observation.StorageID != "" {
		if binding.Standalone != observation.Standalone {
			return fmt.Sprintf("slot %d observed a different database storage model", slot)
		}
		if binding.StorageID == "" {
			return fmt.Sprintf("slot %d observed storage %s without a recorded binding", slot, observation.StorageID)
		}
		if !sameStorageID(observation.StorageID, binding.StorageID) {
			return fmt.Sprintf("slot %d observed storage %s, committed %s", slot, observation.StorageID, binding.StorageID)
		}
	}
	if problem := databaseIdentityProblem("Northbound", observation.NB, binding.NBCID, binding.NBSID, binding.Address); problem != "" {
		return fmt.Sprintf("slot %d %s", slot, problem)
	}
	if problem := databaseIdentityProblem("Southbound", observation.SB, binding.SBCID, binding.SBSID, binding.Address); problem != "" {
		return fmt.Sprintf("slot %d %s", slot, problem)
	}
	return ""
}

func databaseIdentityProblem(label string, db model.Database, cid, sid, address string) string {
	if db.CID != "" {
		if cid == "" {
			return fmt.Sprintf("%s reported unexpected cluster ID %s", label, db.CID)
		}
		if !sameUUID(cid, db.CID) {
			return fmt.Sprintf("%s cluster ID changed from %s to %s", label, cid, db.CID)
		}
	}
	if db.SID != "" {
		if sid == "" {
			return fmt.Sprintf("%s reported unexpected server ID %s", label, db.SID)
		}
		if !sameUUID(sid, db.SID) {
			return fmt.Sprintf("%s server ID changed from %s to %s", label, sid, db.SID)
		}
	}
	mapped, ok, err := lookupMember(db.Members, db.SID)
	if err != nil {
		return fmt.Sprintf("%s membership is ambiguous: %v", label, err)
	}
	if ok && address != "" && !sameAddress(mapped, address) {
		return fmt.Sprintf("%s server %s moved from %s to %s", label, db.SID, address, mapped)
	}
	return ""
}

func observeGroup(p *model.Pass, allowed []int, database, expectedCID string) groupView {
	view := groupView{leader: -1, cid: expectedCID}
	known, problem := expectedGroupMembers(p, allowed, database, expectedCID)
	if problem != "" {
		view.membershipProblem = problem
		return view
	}
	rawMembers := make([]map[string]string, 0, len(allowed))
	healthy := 0
	for _, slot := range allowed {
		observation, ok := p.Observations[slot]
		if !ok {
			continue
		}
		db := groupDatabase(observation, database)
		if !db.Connected || !db.CaughtUp || db.CID == "" || db.SID == "" {
			continue
		}
		if !sameUUID(expectedCID, db.CID) {
			view.membershipProblem = fmt.Sprintf("slot %d %s cluster ID %s differs from verified %s",
				slot, database, db.CID, expectedCID)
			continue
		}
		binding, err := workingBinding(p, slot)
		if err != nil {
			view.membershipProblem = err.Error()
			continue
		}
		bindingCID, bindingSID := databaseBindingIdentity(binding, database)
		if !validIdentity(bindingCID) || !sameUUID(bindingCID, expectedCID) {
			view.membershipProblem = fmt.Sprintf("slot %d %s binding cluster ID %q does not match verified %s",
				slot, database, bindingCID, expectedCID)
			continue
		}
		if !validIdentity(bindingSID) || !sameUUID(bindingSID, db.SID) {
			view.membershipProblem = fmt.Sprintf("slot %d %s server ID %s differs from bound %s",
				slot, database, db.SID, bindingSID)
			continue
		}
		mapped, found, err := lookupMember(db.Members, db.SID)
		if err != nil {
			view.membershipProblem = fmt.Sprintf("slot %d %s membership is ambiguous: %v", slot, database, err)
			continue
		}
		if !found || !sameAddress(mapped, binding.Address) {
			view.membershipProblem = fmt.Sprintf("slot %d %s server %s is not bound to address %s",
				slot, database, db.SID, binding.Address)
			continue
		}
		view.observed = true
		healthy++
		if view.index == 0 || db.Index > view.index {
			view.index = db.Index
		}
		if strings.EqualFold(db.Role, "Leader") && (view.leader < 0 || slot == view.leader) {
			if podMatchesBinding(p, slot, binding) {
				view.leader = slot
			}
		}
		rawMembers = append(rawMembers, db.Members)
	}
	if view.membershipProblem != "" {
		view.healthy = false
		return view
	}
	members, err := resolveMembership(known, rawMembers...)
	if err != nil {
		view.membershipProblem = fmt.Sprintf("%s membership: %v", database, err)
		view.healthy = false
		return view
	}
	view.members = members
	view.healthy = healthy == len(allowed) && view.leader >= 0
	return view
}

func databaseBindingIdentity(binding model.Binding, database string) (string, string) {
	if database == "sb" {
		return binding.SBCID, binding.SBSID
	}
	return binding.NBCID, binding.NBSID
}

func expectedGroupMembers(p *model.Pass, allowed []int, database, expectedCID string) (map[string]string, string) {
	if !validIdentity(expectedCID) {
		return nil, fmt.Sprintf("%s membership requires a verified cluster ID", database)
	}
	count := 0
	if p != nil && p.State != nil {
		count = len(p.State.Bindings)
	}
	if count == 0 && p != nil {
		count = len(p.Bindings)
	}
	if count == 0 {
		return nil, fmt.Sprintf("%s has no Central bindings", database)
	}
	known := make(map[string]string, count)
	for slot := range count {
		binding, err := workingBinding(p, slot)
		if err != nil {
			return nil, fmt.Sprintf("%s membership: %v", database, err)
		}
		bindingCID, bindingSID := databaseBindingIdentity(binding, database)
		if !validIdentity(bindingCID) || !sameUUID(bindingCID, expectedCID) {
			return nil, fmt.Sprintf("Central slot %d %s cluster ID %q does not match verified %s",
				slot, database, bindingCID, expectedCID)
		}
		// While preparing a native join, only the retained peers can supply
		// log positions. The excluded target has no server IDs yet.
		if binding.Mode == "join" && binding.NBSID == "" && binding.SBSID == "" && !slices.Contains(allowed, slot) {
			continue
		}
		if !validIdentity(bindingSID) {
			return nil, fmt.Sprintf("Central slot %d %s server ID %q is not a full UUID",
				slot, database, bindingSID)
		}
		address := canonicalAddress(binding.Address)
		if address == "" {
			return nil, fmt.Sprintf("Central slot %d has invalid Raft address %q", slot, binding.Address)
		}
		if existing, ok := known[bindingSID]; ok && existing != address {
			return nil, fmt.Sprintf("Central slot %d reuses %s server %s at a different address", slot, database, bindingSID)
		}
		known[bindingSID] = address
	}
	return known, ""
}

func groupDatabase(observation model.Observation, database string) model.Database {
	if database == "sb" {
		return observation.SB
	}
	return observation.NB
}

// replacementVoterHealth always requires both retained voters to be healthy.
func replacementVoterHealth(p *model.Pass, move *moveState) (bool, string, string) {
	if len(p.State.Bindings) != 3 {
		return false, "", "replacement requires a three-voter cluster"
	}
	for slot := range p.State.Bindings {
		if slot == move.Slot {
			continue
		}
		binding, err := workingBinding(p, slot)
		if err != nil {
			return false, err.Error(), ""
		}
		if problem := identityProblem(p, slot, binding); problem != "" {
			return false, problem, ""
		}
		if !slotHealthy(p, slot, binding) {
			return false, "", fmt.Sprintf("retained voter slot %d is not ready", slot)
		}
	}
	allowed := withoutSlot(len(p.State.Bindings), move.Slot)
	// The source may still lead either database until its Pod stops. From
	// StoppingSource on, only the remaining voters can prove leadership.
	if move.Stage == replacementStagePreparing && slotHealthy(p, move.Slot, p.State.Bindings[move.Slot]) {
		allowed = append(allowed, move.Slot)
	}
	for _, database := range []string{"nb", "sb"} {
		view := observeGroup(p, allowed, database, groupCID(p.State.Bindings, database))
		if view.membershipProblem != "" {
			return false, view.membershipProblem, ""
		}
		if view.leader < 0 {
			return false, "", fmt.Sprintf("waiting for a verified %s leader during %s", database, move.Stage)
		}
	}
	return true, "", ""
}

func withoutSlot(count, exclude int) []int {
	slots := make([]int, 0, count-1)
	for slot := range count {
		if slot != exclude {
			slots = append(slots, slot)
		}
	}
	return slots
}

func membershipMatches(members, expected map[string]string) bool {
	if len(expected) == 0 {
		return false
	}
	if len(members) == 0 {
		return false
	}
	for sid, address := range expected {
		mapped, ok, err := lookupMember(members, sid)
		if err != nil || !ok || !sameAddress(mapped, address) {
			return false
		}
	}
	return len(members) == len(expected)
}

func expectedMembers(bindings []model.Binding, database string) map[string]string {
	expected := make(map[string]string, len(bindings))
	for i := range bindings {
		sid := bindings[i].NBSID
		if database == "sb" {
			sid = bindings[i].SBSID
		}
		if sid != "" {
			expected[strings.ToLower(sid)] = canonicalAddress(bindings[i].Address)
		}
	}
	return expected
}

func distinctMembers(bindings []model.Binding) bool {
	if err := validateBindingIdentities(bindings); err != nil {
		return false
	}
	nodes := map[string]bool{}
	uids := map[string]bool{}
	addresses := map[string]bool{}
	for i := range bindings {
		address := canonicalAddress(bindings[i].Address)
		if address == "" || bindings[i].Node == "" || bindings[i].NodeUID == "" {
			return false
		}
		if nodes[bindings[i].Node] || uids[string(bindings[i].NodeUID)] || addresses[address] {
			return false
		}
		nodes[bindings[i].Node] = true
		uids[string(bindings[i].NodeUID)] = true
		addresses[address] = true
	}
	return true
}

func sameUUID(left, right string) bool {
	return strings.EqualFold(strings.TrimSpace(left), strings.TrimSpace(right))
}

func canonicalAddress(value string) string {
	value = strings.TrimSpace(value)
	value = strings.TrimPrefix(value, "[")
	value = strings.TrimSuffix(value, "]")
	address, err := netip.ParseAddr(value)
	if err != nil {
		return ""
	}
	return address.Unmap().String()
}

func sameAddress(left, right string) bool {
	a, b := canonicalAddress(left), canonicalAddress(right)
	return a != "" && a == b
}
