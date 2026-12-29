package central

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// learnNativeBinding is called only for an authorized first start on inspected
// empty storage. A later native rejoin uses the recorded cluster IDs.
func learnNativeBinding(ctx context.Context, p *model.Pass, slot int, b model.Binding, move moveState) (model.Binding, bool, error) {
	if b.NBSID != "" || b.SBSID != "" || b.StorageID == "" {
		return b, false, fmt.Errorf("slot %d has an incomplete first-start binding", slot)
	}
	seed := b.Mode == "seed" && slot == 0 && p.State.Applied == nil
	if seed && (b.NBCID != "" || b.SBCID != "") ||
		!seed && (b.Mode != "join" || !validIdentity(b.NBCID) || !validIdentity(b.SBCID)) {
		return b, false, fmt.Errorf("slot %d has invalid initial cluster IDs", slot)
	}
	o := p.Observations[slot]
	if !o.Ready || o.PodUID == "" || !podMatchesBinding(p, slot, b) {
		return b, false, nil
	}
	if !sameStorageID(o.StorageID, b.StorageID) {
		return b, false, fmt.Errorf("slot %d first-start storage changed", slot)
	}
	if seed {
		b.NBCID, b.SBCID = o.NB.CID, o.SB.CID
	}
	b.NBSID, b.SBSID = o.NB.SID, o.SB.SID
	if err := validateBindingIdentities([]model.Binding{b}); err != nil {
		return b, false, err
	}
	if problem := identityProblem(p, slot, b); problem != "" {
		return b, false, errors.New(problem)
	}
	used := identityUniverse(p.State.Bindings, move)
	if used[strings.ToLower(b.NBSID)] || used[strings.ToLower(b.SBSID)] {
		return b, false, fmt.Errorf("slot %d reused a Raft identity", slot)
	}
	if !databaseHealthy(o.NB, b.NBCID, b.NBSID, b.Address) ||
		!databaseHealthy(o.SB, b.SBCID, b.SBSID, b.Address) {
		return b, false, nil
	}
	if err := VerifyBindingNode(ctx, p, b); err != nil {
		return b, false, err
	}
	return b, true, nil
}

// RefreshRejoinedMember records a completed in-place rejoin by the official
// entrypoint. Keep the original binding for the normal identity checks until
// both Raft groups agree on all three voters. Only commit publishes it.
func RefreshRejoinedMember(ctx context.Context, p *model.Pass) error {
	bindings := p.State.Bindings
	if !p.Managed || len(bindings) != 3 || len(p.State.Move) != 0 ||
		p.State.Applied == nil && p.State.Adoption["transferStarted"] != true {
		return nil
	}
	for slot, b := range bindings {
		o := p.Observations[slot]
		if sameUUID(b.NBSID, o.NB.SID) && sameUUID(b.SBSID, o.SB.SID) {
			continue
		}
		if o.NB.SID == "" || o.SB.SID == "" || !distinctMembers(bindings) {
			return nil
		}
		used := identityUniverse(bindings, moveState{})
		if !sameUUID(b.NBSID, o.NB.SID) && used[strings.ToLower(o.NB.SID)] ||
			!sameUUID(b.SBSID, o.SB.SID) && used[strings.ToLower(o.SB.SID)] {
			return nil
		}
		// Propose one slot only. The other two must match their recorded
		// identities in both the local observations and every voter list.
		candidate := cloneBindings(bindings)
		candidate[slot].NBSID, candidate[slot].SBSID = o.NB.SID, o.SB.SID
		if validateBindingIdentities(candidate) != nil || !health.RaftGroupsConverged(p, candidate) {
			return nil
		}
		for _, binding := range candidate {
			if err := VerifyBindingNode(ctx, p, binding); err != nil {
				return err
			}
		}
		setBindings(p, candidate)
		return nil
	}
	return nil
}

// VerifyBindingNode checks the bound UID and address before a Central update.
func VerifyBindingNode(ctx context.Context, p *model.Pass, b model.Binding) error {
	node := &corev1.Node{}
	if err := p.Client.Get(ctx, client.ObjectKey{Name: b.Node}, node); err != nil {
		return fmt.Errorf("read bound Node %s: %w", b.Node, err)
	}
	if b.NodeUID == "" || node.UID != b.NodeUID {
		return fmt.Errorf("bound Node %s UID changed from %s to %s", b.Node, b.NodeUID, node.UID)
	}
	for _, a := range node.Status.Addresses {
		if a.Type == corev1.NodeInternalIP && sameAddress(a.Address, b.Address) {
			return nil
		}
	}
	return fmt.Errorf("bound Node %s no longer has InternalIP %s", b.Node, b.Address)
}

func validateBindingIdentities(bindings []model.Binding) error {
	if len(bindings) == 0 {
		return errors.New("central bindings are not selected")
	}
	if model.Standalone(bindings) {
		if bindings[0].HasRaftIDs() {
			return errors.New("standalone Central cannot have Raft identities")
		}
		return nil
	}
	nbCID, sbCID := "", ""
	nbSIDs := make(map[string]bool, len(bindings))
	sbSIDs := make(map[string]bool, len(bindings))
	allSIDs := make(map[string]bool, len(bindings)*2)
	for slot, binding := range bindings {
		fields := map[string]string{
			"Northbound cluster ID": binding.NBCID,
			"Northbound server ID":  binding.NBSID,
			"Southbound cluster ID": binding.SBCID,
			"Southbound server ID":  binding.SBSID,
		}
		for label, value := range fields {
			if !validIdentity(value) {
				return fmt.Errorf("central slot %d %s must be a non-zero UUID, got %q", slot, label, value)
			}
		}
		if nbCID == "" {
			nbCID = binding.NBCID
			sbCID = binding.SBCID
		}
		if !sameUUID(nbCID, binding.NBCID) {
			return fmt.Errorf("central slot %d Northbound cluster ID differs from slot 0", slot)
		}
		if !sameUUID(sbCID, binding.SBCID) {
			return fmt.Errorf("central slot %d Southbound cluster ID differs from slot 0", slot)
		}
		if sameUUID(binding.NBCID, binding.SBCID) {
			return errors.New("central Northbound and Southbound cluster IDs must be distinct")
		}
		if sameUUID(binding.NBSID, binding.SBSID) {
			return fmt.Errorf("central slot %d Northbound and Southbound server IDs must be distinct", slot)
		}
		nbKey := strings.ToLower(binding.NBSID)
		sbKey := strings.ToLower(binding.SBSID)
		if nbSIDs[nbKey] || sbSIDs[sbKey] || allSIDs[nbKey] || allSIDs[sbKey] {
			return fmt.Errorf("central slot %d reuses a server ID", slot)
		}
		nbSIDs[nbKey] = true
		sbSIDs[sbKey] = true
		allSIDs[nbKey] = true
		allSIDs[sbKey] = true
	}
	return nil
}

func identityUniverse(bindings []model.Binding, move moveState) map[string]bool {
	used := make(map[string]bool, len(bindings)*4+len(move.RetiredNBSIDs)+len(move.RetiredSBSIDs)+2)
	for _, binding := range bindings {
		for _, value := range []string{binding.NBCID, binding.NBSID, binding.SBCID, binding.SBSID} {
			if value != "" {
				used[strings.ToLower(value)] = true
			}
		}
	}
	for _, value := range move.RetiredNBSIDs {
		used[strings.ToLower(value)] = true
	}
	for _, value := range move.RetiredSBSIDs {
		used[strings.ToLower(value)] = true
	}
	if move.Northbound.OldServerID != "" {
		used[strings.ToLower(move.Northbound.OldServerID)] = true
	}
	if move.Southbound.OldServerID != "" {
		used[strings.ToLower(move.Southbound.OldServerID)] = true
	}
	return used
}

func validIdentity(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != 36 || value == "00000000-0000-0000-0000-000000000000" {
		return false
	}
	for i, char := range value {
		switch i {
		case 8, 13, 18, 23:
			if char != '-' {
				return false
			}
		default:
			if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
				return false
			}
		}
	}
	return true
}
