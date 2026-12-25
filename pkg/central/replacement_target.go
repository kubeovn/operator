package central

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type replacementTarget struct {
	Node        string
	NodeUID     string
	Address     string
	StorageID   string
	StoragePath string
}

func validateReplacementTarget(ctx context.Context, p *model.Pass, slot int, nodeName string) (replacementTarget, *model.Result, error) {
	node := &corev1.Node{}
	err := p.Client.Get(ctx, client.ObjectKey{Name: nodeName}, node)
	if apierrors.IsNotFound(err) {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("target Node %s is not registered", nodeName))
		return replacementTarget{}, &result, nil
	}
	if err != nil {
		return replacementTarget{}, nil, fmt.Errorf("read replacement Node %s: %w", nodeName, err)
	}
	if node.UID == "" {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("target Node %s has no UID", nodeName))
		return replacementTarget{}, &result, nil
	}
	if !nodeReady(node) || node.Spec.Unschedulable {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("target Node %s is not Ready and schedulable", nodeName))
		return replacementTarget{}, &result, nil
	}
	if message := architectureProblem(p, node); message != "" {
		result := pendingResult(reasonReplacementBlocked, message)
		return replacementTarget{}, &result, nil
	}
	selector, err := centralNodeSelector(p.Config)
	if err != nil {
		result := recoveryResult(err.Error())
		return replacementTarget{}, &result, nil
	}
	if !matchesSelector(node, selector) {
		result := pendingResult(reasonReplacementBlocked,
			fmt.Sprintf("target Node %s does not match config.central.nodeSelector", nodeName))
		return replacementTarget{}, &result, nil
	}
	address, ok := primaryInternalIP(node)
	if !ok {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("target Node %s has no primary InternalIP", nodeName))
		return replacementTarget{}, &result, nil
	}
	if occupied := bindingOccupies(p, slot, node.Name, node.UID, address); occupied != "" {
		result := pendingResult(reasonReplacementBlocked, occupied)
		return replacementTarget{}, &result, nil
	}
	path := p.State.Bindings[slot].StoragePath
	if path == "" {
		path, err = centralStoragePath(p.Config)
		if err != nil {
			result := recoveryResult(err.Error())
			return replacementTarget{}, &result, nil
		}
	}
	candidate := model.Binding{
		Node: node.Name, NodeUID: node.UID, Address: address, StoragePath: path, Mode: "join",
	}
	host, err := inspectBindingHost(ctx, p, candidate)
	if err != nil {
		return replacementTarget{}, nil, err
	}
	if host.StorageID == "" || !host.Clean || !host.Idle {
		result := pendingResult(reasonReplacementBlocked,
			fmt.Sprintf("storage on target Node %s must be clean, idle and have a stable identity", nodeName))
		return replacementTarget{}, &result, nil
	}
	return replacementTarget{
		Node: node.Name, NodeUID: string(node.UID), Address: address,
		StorageID: host.StorageID, StoragePath: path,
	}, nil, nil
}

func nodeReady(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func architectureProblem(p *model.Pass, node *corev1.Node) string {
	if len(p.Bundle.Architectures) == 0 {
		return ""
	}
	arch := node.Labels[corev1.LabelArchStable]
	for _, supported := range p.Bundle.Architectures {
		if arch == supported {
			return ""
		}
	}
	return fmt.Sprintf("target Node %s architecture %q is not in release profile %s", node.Name, arch, p.Bundle.ProfileID)
}

func bindingOccupies(p *model.Pass, exclude int, node string, nodeUID types.UID, address string) string {
	for slot := range p.State.Bindings {
		if slot == exclude {
			continue
		}
		binding := p.State.Bindings[slot]
		if binding.Node == node || binding.NodeUID == nodeUID || sameAddress(binding.Address, address) {
			return fmt.Sprintf("target Node %s is already occupied by Central slot %s", node, model.SlotName(slot))
		}
	}
	return ""
}

func reconcileRemovalTarget(ctx context.Context, p *model.Pass, move moveState, view memberView) (moveState, *model.Result, error) {
	if view.Node == move.SourceNode && noMembershipRemoval(move) {
		result, err := restoreSourceAndCancel(ctx, p, move, "member target returned to the committed Node")
		return move, &result, err
	}
	if move.TargetNode == view.Node && move.TargetAddress != "" && move.TargetStorageID != "" {
		return move, nil, nil
	}
	move.TargetNode = view.Node
	move.TargetGeneration = view.Generation
	move.TargetNodeUID = ""
	move.TargetAddress = ""
	move.TargetStorageID = ""
	move.TargetStoragePath = ""
	target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
	if err != nil {
		return move, nil, err
	}
	if blocked == nil {
		applyMoveTarget(&move, target, view.Generation)
	}
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return move, nil, err
	}
	// Once removal has started, finish settling the outgoing voters even when
	// the new destination is not eligible yet. Joining is blocked separately.
	return move, nil, nil
}

func removeOldRaftMember(ctx context.Context, p *model.Pass, move *moveState, database, cid string) (*model.Result, error) {
	change := &move.Northbound
	if database == "sb" {
		change = &move.Southbound
	}
	if change.Phase == raftPhaseRemoved {
		return nil, nil
	}
	allowed := withoutSlot(len(p.State.Bindings), move.Slot)
	if ok, recovery, message := replacementVoterHealth(p, move); recovery != "" {
		result := recoveryResult(recovery)
		return &result, nil
	} else if !ok {
		result := pendingResult(reasonReplacementPending, message)
		return &result, nil
	}
	if cidProblem := groupCIDProblem(p, allowed, database, cid); cidProblem != "" {
		result := recoveryResult(cidProblem)
		return &result, nil
	}
	view := observeGroup(p, allowed, database, cid)
	if view.membershipProblem != "" {
		result := recoveryResult(view.membershipProblem)
		return &result, nil
	}
	if len(view.members) == 0 {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("waiting for %s membership observation", database))
		return &result, nil
	}
	oldSID := change.OldServerID
	if !validIdentity(oldSID) {
		result := recoveryResult(fmt.Sprintf("recorded %s server ID is invalid", database))
		return &result, nil
	}
	if _, present, err := lookupMember(view.members, oldSID); err != nil {
		result := recoveryResult(err.Error())
		return &result, nil
	} else if !present {
		change.Phase = raftPhaseRemoved
		storeMove(p, *move)
		if err := p.Writer.Save(ctx); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if !view.healthy {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("retained voters cannot commit %s removal", database))
		return &result, nil
	}
	leader := p.Pods[view.leader]
	if leader == nil {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("waiting for %s leader Pod", database))
		return &result, nil
	}
	change.Phase = raftPhaseRemoving
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return nil, err
	}
	if result, err := refreshMoveAuthorization(ctx, p, move); err != nil {
		return nil, err
	} else if result != nil {
		return result, nil
	}
	if p.DB == nil {
		return nil, errors.New("database client is not configured")
	}
	if err := p.DB.Remove(ctx, leader, database, cid, oldSID); err != nil {
		return nil, fmt.Errorf("remove %s member %s: %w", database, oldSID, err)
	}
	change.Phase = raftPhaseRemoved
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	return nil, nil
}

func refreshMoveAuthorization(ctx context.Context, p *model.Pass, move *moveState) (*model.Result, error) {
	view, err := readMemberView(ctx, p, move.Slot)
	if err != nil {
		if errMemberAuthorizationError(err) || apierrors.IsNotFound(err) {
			result := recoveryResult(err.Error())
			return &result, nil
		}
		return nil, err
	}
	if view.Node == "" {
		result := recoveryResult(fmt.Sprintf("OVNCentralMember %s has an empty spec.nodeName", model.SlotName(move.Slot)))
		return &result, nil
	}
	if move.MemberUID != view.UID {
		move.MemberUID = view.UID
		storeMove(p, *move)
		if err := p.Writer.Save(ctx); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func errMemberAuthorizationError(err error) bool {
	return errors.Is(err, errMemberAuthorization)
}

func groupCIDProblem(p *model.Pass, allowed []int, database, expected string) string {
	if !validIdentity(expected) {
		return fmt.Sprintf("%s cluster ID is missing or invalid", database)
	}
	for _, slot := range allowed {
		observation, ok := p.Observations[slot]
		if !ok {
			continue
		}
		db := groupDatabase(observation, database)
		if db.CID != "" && !sameUUID(expected, db.CID) {
			return fmt.Sprintf("slot %d %s cluster ID %s differs from committed %s", slot, database, db.CID, expected)
		}
	}
	return ""
}

func beginJoiningTarget(ctx context.Context, p *model.Pass, move moveState, source model.Binding, view memberView) (model.Result, error) {
	if ok, recovery, message := replacementVoterHealth(p, &move); recovery != "" {
		return recoveryResult(recovery), nil
	} else if !ok {
		return pendingResult(reasonReplacementPending, message), nil
	}
	target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
	if err != nil {
		return model.Result{}, err
	}
	if blocked != nil {
		return *blocked, nil
	}
	applyMoveTarget(&move, target, view.Generation)
	used := identityUniverse(p.State.Bindings, move)
	nbSID, err := allocateReplacementSID(used)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	sbSID, err := allocateReplacementSID(used)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	binding := joinBinding(p, move.Slot, target, source, nbSID, sbSID)
	p.State.Bindings[move.Slot] = binding
	setBindings(p, p.State.Bindings)
	allowed := withoutSlot(len(p.State.Bindings), move.Slot)
	move.JoinNBIndex = observeGroup(p, allowed, "nb", source.NBCID).index
	move.JoinSBIndex = observeGroup(p, allowed, "sb", source.SBCID).index
	move.Northbound.Phase = raftPhaseJoining
	move.Northbound.NewServerID = nbSID
	move.Southbound.Phase = raftPhaseJoining
	move.Southbound.NewServerID = sbSID
	move.Stage = replacementStageJoiningNewMember
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 1); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending,
		fmt.Sprintf("starting %s replacement voter on %s", model.SlotName(move.Slot), target.Node)), nil
}

func joinBinding(p *model.Pass, slot int, target replacementTarget, source model.Binding, nbSID, sbSID string) model.Binding {
	addresses := bindingAddresses(p.State.Bindings)
	addresses[slot] = target.Address
	return model.Binding{
		Node: target.Node, NodeUID: types.UID(target.NodeUID), Address: target.Address,
		StorageID: target.StorageID, StoragePath: target.StoragePath,
		NBCID: source.NBCID, NBSID: nbSID, SBCID: source.SBCID, SBSID: sbSID,
		StartupIPs: addresses, Mode: "join",
	}
}

func replacementBindingProblem(p *model.Pass, move moveState, binding model.Binding) string {
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		return err.Error()
	}
	if binding.Node != move.TargetNode || binding.NodeUID != types.UID(move.TargetNodeUID) ||
		!sameAddress(binding.Address, move.TargetAddress) || !sameStorageID(binding.StorageID, move.TargetStorageID) {
		return "working replacement binding does not match the recorded target"
	}
	if !sameUUID(binding.NBCID, source.NBCID) || !sameUUID(binding.SBCID, source.SBCID) {
		return "replacement binding changed a committed cluster ID"
	}
	if !validIdentity(binding.NBSID) || !sameUUID(binding.NBSID, move.Northbound.NewServerID) ||
		!validIdentity(binding.SBSID) || !sameUUID(binding.SBSID, move.Southbound.NewServerID) {
		return "replacement binding does not match its preallocated server IDs"
	}
	if sameUUID(binding.NBSID, source.NBSID) || sameUUID(binding.SBSID, source.SBSID) {
		return "replacement binding reuses an outgoing server ID"
	}
	return ""
}

func observeJoin(p *model.Pass, move moveState, binding model.Binding) (moveState, *model.Result, error) {
	observation, ok := p.Observations[move.Slot]
	if !ok {
		result := pendingResult(reasonReplacementPending, "waiting for replacement Pod observation")
		return move, &result, nil
	}
	if problem := identityProblem(p, move.Slot, binding); problem != "" {
		result := recoveryResult(problem)
		return move, &result, nil
	}
	updateJoinGroupPhase(&move.Northbound, observation.NB, binding.NBSID, binding.Address)
	updateJoinGroupPhase(&move.Southbound, observation.SB, binding.SBSID, binding.Address)
	if !observation.Ready || !podMatchesBinding(p, move.Slot, binding) {
		if move.Northbound.Phase == raftPhaseReady {
			move.Northbound.Phase = raftPhaseCatchingUp
		}
		if move.Southbound.Phase == raftPhaseReady {
			move.Southbound.Phase = raftPhaseCatchingUp
		}
		return move, nil, nil
	}
	return move, nil, nil
}

func updateJoinGroupPhase(change *raftChange, db model.Database, sid, address string) {
	change.NewServerID = sid
	if db.SID == "" || !db.Connected {
		change.Phase = raftPhaseJoining
		return
	}
	if !db.CaughtUp {
		change.Phase = raftPhaseCatchingUp
		return
	}
	if len(db.Members) > 0 {
		mapped, found, err := lookupMember(db.Members, db.SID)
		if err != nil {
			change.Phase = raftPhaseUnknown
			return
		}
		if !found {
			change.Phase = raftPhaseCatchingUp
			return
		}
		if !sameAddress(mapped, address) {
			change.Phase = raftPhaseUnknown
			return
		}
	}
	change.Phase = raftPhaseReady
}

func verifyReplacementCluster(p *model.Pass, move moveState) (bool, bool, string) {
	bindings := cloneBindings(p.State.Bindings)
	if len(bindings) != 3 || !distinctMembers(bindings) {
		return false, true, "replacement cluster does not have three distinct verified voters"
	}
	for slot := range bindings {
		observation, ok := p.Observations[slot]
		if !ok {
			return false, false, fmt.Sprintf("waiting for slot %s observation", model.SlotName(slot))
		}
		if problem := identityProblem(p, slot, bindings[slot]); problem != "" {
			return false, true, problem
		}
		if !observation.Ready || !observation.Synced || !podMatchesBinding(p, slot, bindings[slot]) {
			return false, false, fmt.Sprintf("waiting for slot %s readiness and replication", model.SlotName(slot))
		}
		if !databaseHealthy(observation.NB, bindings[slot].NBCID, bindings[slot].NBSID, bindings[slot].Address) ||
			!databaseHealthy(observation.SB, bindings[slot].SBCID, bindings[slot].SBSID, bindings[slot].Address) {
			return false, false, fmt.Sprintf("waiting for slot %s database participation", model.SlotName(slot))
		}
	}
	if move.JoinNBIndex > 0 && p.Observations[move.Slot].NB.Index < move.JoinNBIndex {
		return false, false, "replacement Northbound voter has not reached the recorded commit index"
	}
	if move.JoinSBIndex > 0 && p.Observations[move.Slot].SB.Index < move.JoinSBIndex {
		return false, false, "replacement Southbound voter has not reached the recorded commit index"
	}
	slots := []int{0, 1, 2}
	for _, database := range []string{"nb", "sb"} {
		view := observeGroup(p, slots, database, groupCID(bindings, database))
		if view.membershipProblem != "" {
			return false, true, view.membershipProblem
		}
		if view.leader < 0 {
			return false, false, fmt.Sprintf("waiting for a %s leader among replacement voters", database)
		}
		if !membershipMatches(view.members, expectedMembers(bindings, database)) {
			return false, false, fmt.Sprintf("waiting for %s Raft membership to converge", database)
		}
	}
	return true, false, ""
}

func targetEndpointsReady(p *model.Pass, slot int, binding model.Binding) bool {
	observation, ok := p.Observations[slot]
	if !ok || !observation.Ready || !observation.Endpoints || !observation.Clients {
		return false
	}
	if !podMatchesBinding(p, slot, binding) || identityProblem(p, slot, binding) != "" {
		return false
	}
	return databaseHealthy(observation.NB, binding.NBCID, binding.NBSID, binding.Address) &&
		databaseHealthy(observation.SB, binding.SBCID, binding.SBSID, binding.Address)
}

func retargetJoinedMember(ctx context.Context, p *model.Pass, move *moveState, view memberView) (bool, *model.Result, error) {
	if view.Node == move.TargetNode && len(move.Retarget) == 0 {
		return false, nil, nil
	}
	if len(move.Retarget) == 0 {
		return beginRetarget(ctx, p, move, view)
	}
	return continueRetarget(ctx, p, move, view)
}

func beginRetarget(ctx context.Context, p *model.Pass, move *moveState, view memberView) (bool, *model.Result, error) {
	target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
	if err != nil || blocked != nil {
		return true, blocked, err
	}
	if ok, recovery, message := replacementVoterHealth(p, move); recovery != "" {
		result := recoveryResult(recovery)
		return true, &result, nil
	} else if !ok {
		result := pendingResult(reasonReplacementPending, message)
		return true, &result, nil
	}
	current, err := workingBinding(p, move.Slot)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	if current.Node != move.TargetNode || !validIdentity(current.NBSID) || !validIdentity(current.SBSID) {
		result := recoveryResult("superseded replacement target has no verified provisional identities")
		return true, &result, nil
	}
	move.Retarget = map[string]any{
		"targetNode": target.Node, "targetNodeUid": target.NodeUID,
		"targetAddress": target.Address, "targetStorageId": target.StorageID,
		"targetStoragePath": target.StoragePath, "targetGeneration": view.Generation,
		"nbPhase": raftPhasePending, "sbPhase": raftPhasePending,
		"nbSid": current.NBSID, "sbSid": current.SBSID,
	}
	move.Northbound.Phase = raftPhaseRemoving
	move.Northbound.NewServerID = current.NBSID
	move.Southbound.Phase = raftPhaseRemoving
	move.Southbound.NewServerID = current.SBSID
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return true, nil, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return true, nil, err
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 0); err != nil {
		return true, nil, err
	}
	result := changedResult(reasonReplacementPending,
		fmt.Sprintf("fencing superseded target %s before moving to %s", current.Node, view.Node))
	return true, &result, nil
}

func continueRetarget(ctx context.Context, p *model.Pass, move *moveState, view memberView) (bool, *model.Result, error) {
	retarget := cloneAnyMap(move.Retarget)
	if targetNode := asStringValue(retarget["targetNode"]); targetNode != view.Node {
		target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
		if err != nil || blocked != nil {
			return true, blocked, err
		}
		retarget["targetNode"] = target.Node
		retarget["targetNodeUid"] = target.NodeUID
		retarget["targetAddress"] = target.Address
		retarget["targetStorageId"] = target.StorageID
		retarget["targetStoragePath"] = target.StoragePath
		retarget["targetGeneration"] = view.Generation
		move.Retarget = retarget
		storeMove(p, *move)
		if err := p.Writer.Save(ctx); err != nil {
			return true, nil, err
		}
	}
	current, err := workingBinding(p, move.Slot)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	wrote, err := ensureSlotDeployment(ctx, p, move.Slot, 0)
	if err != nil {
		return true, nil, err
	}
	if wrote {
		result := changedResult(reasonReplacementPending, "fenced superseded replacement target")
		return true, &result, nil
	}
	host, err := inspectBindingHost(ctx, p, current)
	if err != nil {
		return true, nil, err
	}
	if !sameStorageID(host.StorageID, current.StorageID) {
		result := recoveryResult("superseded target storage identity changed")
		return true, &result, nil
	}
	if !host.Idle {
		result := pendingResult(reasonReplacementPending,
			fmt.Sprintf("waiting for superseded target %s process to exit", current.Node))
		return true, &result, nil
	}
	for _, database := range []string{"nb", "sb"} {
		result, err := removeProvisionalVoter(ctx, p, move, database)
		if err != nil || result != nil {
			return true, result, err
		}
	}
	if asStringValue(move.Retarget["nbPhase"]) != raftPhaseRemoved ||
		asStringValue(move.Retarget["sbPhase"]) != raftPhaseRemoved {
		storeMove(p, *move)
		if err := p.Writer.Save(ctx); err != nil {
			return true, nil, err
		}
		result := changedResult(reasonReplacementPending, "removing provisional replacement voter")
		return true, &result, nil
	}
	return switchRetargetDestination(ctx, p, move, view)
}

func removeProvisionalVoter(ctx context.Context, p *model.Pass, move *moveState, database string) (*model.Result, error) {
	phaseKey, sidKey := "nbPhase", "nbSid"
	if database == "sb" {
		phaseKey, sidKey = "sbPhase", "sbSid"
	}
	retarget := cloneAnyMap(move.Retarget)
	if asStringValue(retarget[phaseKey]) == raftPhaseRemoved {
		return nil, nil
	}
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		result := recoveryResult(err.Error())
		return &result, nil
	}
	cid := source.NBCID
	if database == "sb" {
		cid = source.SBCID
	}
	if ok, recovery, message := replacementVoterHealth(p, move); recovery != "" {
		result := recoveryResult(recovery)
		return &result, nil
	} else if !ok {
		result := pendingResult(reasonReplacementPending, message)
		return &result, nil
	}
	allowed := withoutSlot(len(p.State.Bindings), move.Slot)
	if cidProblem := groupCIDProblem(p, allowed, database, cid); cidProblem != "" {
		result := recoveryResult(cidProblem)
		return &result, nil
	}
	view := observeGroup(p, allowed, database, cid)
	if view.membershipProblem != "" {
		result := recoveryResult(view.membershipProblem)
		return &result, nil
	}
	if len(view.members) == 0 {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("waiting for %s membership observation", database))
		return &result, nil
	}
	sid := asStringValue(retarget[sidKey])
	if !validIdentity(sid) {
		result := recoveryResult(fmt.Sprintf("provisional %s server ID is invalid", database))
		return &result, nil
	}
	if _, present, err := lookupMember(view.members, sid); err != nil {
		result := recoveryResult(err.Error())
		return &result, nil
	} else if !present {
		retarget[phaseKey] = raftPhaseRemoved
		move.Retarget = retarget
		setMoveRetargetPhase(move, database, raftPhaseRemoved)
		storeMove(p, *move)
		if err := p.Writer.Save(ctx); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if !view.healthy {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("retained voters cannot remove provisional %s voter", database))
		return &result, nil
	}
	leader := p.Pods[view.leader]
	if leader == nil {
		result := pendingResult(reasonReplacementPending, fmt.Sprintf("waiting for %s leader Pod", database))
		return &result, nil
	}
	retarget[phaseKey] = raftPhaseRemoving
	move.Retarget = retarget
	setMoveRetargetPhase(move, database, raftPhaseRemoving)
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return nil, err
	}
	if result, err := refreshMoveAuthorization(ctx, p, move); err != nil || result != nil {
		return result, err
	}
	if p.DB == nil {
		return nil, errors.New("database client is not configured")
	}
	if err := p.DB.Remove(ctx, leader, database, cid, sid); err != nil {
		return nil, fmt.Errorf("remove provisional %s member %s: %w", database, sid, err)
	}
	retarget[phaseKey] = raftPhaseRemoved
	move.Retarget = retarget
	setMoveRetargetPhase(move, database, raftPhaseRemoved)
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	return nil, nil
}

func switchRetargetDestination(ctx context.Context, p *model.Pass, move *moveState, view memberView) (bool, *model.Result, error) {
	target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
	if err != nil || blocked != nil {
		return true, blocked, err
	}
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	current, err := workingBinding(p, move.Slot)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	move.RetiredNBSIDs = appendUniqueIdentity(move.RetiredNBSIDs, current.NBSID)
	move.RetiredSBSIDs = appendUniqueIdentity(move.RetiredSBSIDs, current.SBSID)
	used := identityUniverse(p.State.Bindings, *move)
	nbSID, err := allocateReplacementSID(used)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	sbSID, err := allocateReplacementSID(used)
	if err != nil {
		result := recoveryResult(err.Error())
		return true, &result, nil
	}
	binding := joinBinding(p, move.Slot, target, source, nbSID, sbSID)
	p.State.Bindings[move.Slot] = binding
	setBindings(p, p.State.Bindings)
	allowed := withoutSlot(len(p.State.Bindings), move.Slot)
	move.JoinNBIndex = observeGroup(p, allowed, "nb", source.NBCID).index
	move.JoinSBIndex = observeGroup(p, allowed, "sb", source.SBCID).index
	applyMoveTarget(move, target, view.Generation)
	move.Northbound.Phase = raftPhaseJoining
	move.Northbound.NewServerID = nbSID
	move.Southbound.Phase = raftPhaseJoining
	move.Southbound.NewServerID = sbSID
	move.Retarget = nil
	move.Stage = replacementStageJoiningNewMember
	storeMove(p, *move)
	if err := p.Writer.Save(ctx); err != nil {
		return true, nil, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return true, nil, err
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 1); err != nil {
		return true, nil, err
	}
	result := changedResult(reasonReplacementPending,
		fmt.Sprintf("starting replacement voter on latest target %s", target.Node))
	return true, &result, nil
}

func appendUniqueIdentity(values []string, value string) []string {
	if !validIdentity(value) {
		return values
	}
	for _, existing := range values {
		if sameUUID(existing, value) {
			return values
		}
	}
	return append(values, value)
}

func setMoveRetargetPhase(move *moveState, database, phase string) {
	change := &move.Northbound
	if database == "sb" {
		change = &move.Southbound
	}
	change.Phase = phase
	if sid := asStringValue(move.Retarget["nbSid"]); database != "sb" && sid != "" {
		change.NewServerID = sid
	}
	if sid := asStringValue(move.Retarget["sbSid"]); database == "sb" && sid != "" {
		change.NewServerID = sid
	}
}

func cloneAnyMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
