package central

import (
	"fmt"
	"slices"
	"strings"
)

type observedMember struct {
	id      string
	address string
}

// resolveMembership canonicalizes OVSDB's full local SIDs and short peer SIDs
// into one identity per member. A short ID is accepted only when it matches one
// known full identity, the reported address matches the bound address, and no
// other identity or address can claim the same member.
func resolveMembership(known map[string]string, sources ...map[string]string) (map[string]string, error) {
	fullIdentities := make(map[string]string, len(known))
	boundAddresses := make(map[string]string, len(known))
	for rawID, rawAddress := range known {
		sid := canonicalMemberID(rawID)
		if !validIdentity(sid) {
			return nil, fmt.Errorf("bound server ID %q is not a full UUID", rawID)
		}
		address := canonicalAddress(rawAddress)
		if address == "" {
			return nil, fmt.Errorf("bound server %s has invalid address %q", sid, rawAddress)
		}
		if existing, ok := fullIdentities[sid]; ok && existing != address {
			return nil, fmt.Errorf("bound server %s has conflicting addresses %s and %s", sid, existing, address)
		}
		if existingID, ok := boundAddresses[address]; ok && existingID != sid {
			return nil, fmt.Errorf("raft servers %s and %s share address %s", existingID, sid, address)
		}
		fullIdentities[sid] = address
		boundAddresses[address] = sid
	}

	entries := make([]observedMember, 0, len(sources)*3)
	for _, source := range sources {
		for rawID, rawAddress := range source {
			sid := canonicalMemberID(rawID)
			if !validMemberID(sid) {
				return nil, fmt.Errorf("invalid Raft server ID %q", rawID)
			}
			address := canonicalAddress(rawAddress)
			if address == "" {
				return nil, fmt.Errorf("raft server %s has invalid address %q", sid, rawAddress)
			}
			entries = append(entries, observedMember{id: sid, address: address})
			if validIdentity(sid) {
				if existing, ok := fullIdentities[sid]; ok && existing != address {
					return nil, fmt.Errorf("raft server %s reported at %s, bound to %s", sid, address, existing)
				}
				fullIdentities[sid] = address
			}
		}
	}
	slices.SortFunc(entries, func(left, right observedMember) int {
		if idOrder := strings.Compare(left.id, right.id); idOrder != 0 {
			return idOrder
		}
		return strings.Compare(left.address, right.address)
	})

	resolved := make(map[string]string, len(entries))
	for _, entry := range entries {
		if validIdentity(entry.id) {
			if existing, ok := resolved[entry.id]; ok && existing != entry.address {
				return nil, fmt.Errorf("raft server %s reported at %s and %s", entry.id, existing, entry.address)
			}
			resolved[entry.id] = entry.address
			continue
		}
		candidates := memberIDCandidates(fullIdentities, entry.id)
		switch len(candidates) {
		case 0:
			if existing, ok := resolved[entry.id]; ok && existing != entry.address {
				return nil, fmt.Errorf("raft server prefix %s reported at %s and %s", entry.id, existing, entry.address)
			}
			resolved[entry.id] = entry.address
		case 1:
			fullID := candidates[0]
			boundAddress := fullIdentities[fullID]
			if boundAddress != entry.address {
				return nil, fmt.Errorf("raft server prefix %s at %s does not match bound server %s at %s",
					entry.id, entry.address, fullID, boundAddress)
			}
			resolved[fullID] = entry.address
		default:
			return nil, fmt.Errorf("raft server prefix %s matches multiple full server IDs: %s",
				entry.id, strings.Join(candidates, ", "))
		}
	}
	for id, address := range resolved {
		if boundID, ok := boundAddresses[address]; ok && boundID != id {
			return nil, fmt.Errorf("raft servers %s and %s share address %s", boundID, id, address)
		}
	}
	if err := validateResolvedMembership(resolved); err != nil {
		return nil, err
	}
	return resolved, nil
}

func validateResolvedMembership(members map[string]string) error {
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for i, id := range ids {
		address := members[id]
		for _, otherID := range ids[i+1:] {
			if memberIDsOverlap(id, otherID) {
				return fmt.Errorf("raft server IDs %s and %s are ambiguous", id, otherID)
			}
			if otherAddress := members[otherID]; otherAddress == address {
				return fmt.Errorf("raft servers %s and %s share address %s", id, otherID, address)
			}
		}
	}
	return nil
}

func lookupMember(members map[string]string, sid string) (string, bool, error) {
	requested := canonicalMemberID(sid)
	if len(members) == 0 || !validMemberID(requested) {
		return "", false, nil
	}
	exact := make(map[string]struct{}, 2)
	candidates := make(map[string]string, 2)
	for rawID, rawAddress := range members {
		memberID := canonicalMemberID(rawID)
		if !validMemberID(memberID) || !memberIDsOverlap(memberID, requested) {
			continue
		}
		address := canonicalAddress(rawAddress)
		if address == "" {
			return "", false, fmt.Errorf("raft server %s has invalid address %q", memberID, rawAddress)
		}
		if memberID == requested {
			exact[address] = struct{}{}
			continue
		}
		candidates[memberID] = address
	}
	if len(exact) == 1 {
		for address := range exact {
			return address, true, nil
		}
	}
	if len(exact) > 1 {
		return "", false, fmt.Errorf("raft server %s maps to multiple addresses", sid)
	}
	switch len(candidates) {
	case 0:
		return "", false, nil
	case 1:
		for _, address := range candidates {
			return address, true, nil
		}
	default:
		ids := make([]string, 0, len(candidates))
		for id := range candidates {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		return "", false, fmt.Errorf("raft server %s matches multiple server IDs: %s", sid, strings.Join(ids, ", "))
	}
	return "", false, nil
}

func memberIDCandidates(fullIDs map[string]string, reported string) []string {
	reported = canonicalMemberID(reported)
	candidates := make([]string, 0, 2)
	for fullID := range fullIDs {
		if validIdentity(fullID) && memberIDsOverlap(fullID, reported) {
			candidates = append(candidates, fullID)
		}
	}
	slices.Sort(candidates)
	return candidates
}

func memberIDsOverlap(left, right string) bool {
	left = canonicalMemberID(left)
	right = canonicalMemberID(right)
	if !validMemberID(left) || !validMemberID(right) {
		return false
	}
	leftCompact := compactMemberID(left)
	rightCompact := compactMemberID(right)
	return leftCompact == rightCompact ||
		strings.HasPrefix(leftCompact, rightCompact) ||
		strings.HasPrefix(rightCompact, leftCompact)
}

func validMemberID(raw string) bool {
	id := canonicalMemberID(raw)
	if len(id) == len(uuidTemplate) {
		return validIdentity(id)
	}
	if len(id) < 4 || len(id) > len(uuidTemplate) {
		return false
	}
	for i := range len(id) {
		switch uuidTemplate[i] {
		case 'x':
			if !isLowerHex(id[i]) {
				return false
			}
		case '-':
			if id[i] != '-' {
				return false
			}
		}
	}
	return true
}

const uuidTemplate = "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"

func isLowerHex(char byte) bool {
	return char >= '0' && char <= '9' || char >= 'a' && char <= 'f'
}

func canonicalMemberID(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func compactMemberID(id string) string {
	return strings.ReplaceAll(id, "-", "")
}
