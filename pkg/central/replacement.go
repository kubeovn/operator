package central

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type raftChange struct {
	Phase       string
	OldServerID string
	NewServerID string
}

type moveState struct {
	Slot              int
	MemberUID         types.UID
	SourceNode        string
	TargetNode        string
	TargetNodeUID     string
	TargetGeneration  int64
	Stage             string
	Northbound        raftChange
	Southbound        raftChange
	TargetAddress     string
	TargetStorageID   string
	TargetStoragePath string
	JoinNBIndex       int64
	JoinSBIndex       int64
	Retarget          map[string]any
	RetiredNBSIDs     []string
	RetiredSBSIDs     []string
	RecoveryRequired  bool
	RecoveryMessage   string
}

type memberView struct {
	UID        types.UID
	Generation int64
	Node       string
}

var errMemberAuthorization = errors.New("central member is not authorized for this installation")

func initiateReplacement(ctx context.Context, p *model.Pass, slot int, desired string) (model.Result, error) {
	source, err := workingBinding(p, slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if len(p.State.Bindings) != 3 || !bindingHasIdentities(source) {
		return recoveryResult(fmt.Sprintf("Central slot %s has no committed three-voter identities", model.SlotName(slot))), nil
	}
	view, err := readMemberView(ctx, p, slot)
	if err != nil {
		if errors.Is(err, errMemberAuthorization) || apierrors.IsNotFound(err) {
			return recoveryResult(err.Error()), nil
		}
		return model.Result{}, err
	}
	if desired == "" {
		desired = view.Node
	}
	if desired == "" || desired == source.Node {
		return model.Result{Done: true}, nil
	}
	move := moveState{
		Slot:             slot,
		MemberUID:        view.UID,
		SourceNode:       source.Node,
		TargetNode:       desired,
		TargetGeneration: view.Generation,
		Stage:            replacementStagePreparing,
		Northbound:       raftChange{Phase: raftPhasePending, OldServerID: source.NBSID},
		Southbound:       raftChange{Phase: raftPhasePending, OldServerID: source.SBSID},
	}
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending,
		fmt.Sprintf("preparing to move %s from %s to %s", model.SlotName(slot), source.Node, desired)), nil
}

func reconcileReplacement(ctx context.Context, p *model.Pass) (model.Result, error) {
	move, err := loadMove(p)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if move.RecoveryRequired {
		return recoveryResult(move.RecoveryMessage), nil
	}
	view, err := readMemberView(ctx, p, move.Slot)
	if err != nil {
		if errors.Is(err, errMemberAuthorization) || apierrors.IsNotFound(err) {
			return recoveryResult(err.Error()), nil
		}
		return model.Result{}, err
	}
	if view.Node == "" {
		return recoveryResult(fmt.Sprintf("OVNCentralMember %s has an empty spec.nodeName", model.SlotName(move.Slot))), nil
	}
	memberChanged := false
	if move.MemberUID != view.UID {
		move.MemberUID = view.UID
		memberChanged = true
	}
	if len(move.Retarget) == 0 && view.Node == move.TargetNode && move.TargetGeneration != view.Generation {
		move.TargetGeneration = view.Generation
		memberChanged = true
	}
	if memberChanged {
		storeMove(p, move)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	switch move.Stage {
	case replacementStagePreparing:
		return reconcilePreparing(ctx, p, move, view)
	case replacementStageStoppingSource:
		return reconcileStoppingSource(ctx, p, move, view)
	case replacementStageRemovingOldMember:
		return reconcileRemovingOldMembers(ctx, p, move, view)
	case replacementStageJoiningNewMember:
		return reconcileJoiningNewMember(ctx, p, move, view)
	case replacementStageVerifying:
		return reconcileVerifyingReplacement(ctx, p, move, view)
	case replacementStageUpdatingEndpoints:
		return reconcileUpdatingEndpoints(ctx, p, move, view)
	case replacementStageCommitting:
		return reconcileCommittingReplacement(ctx, p, move, view)
	default:
		return recoveryResult(fmt.Sprintf("unknown replacement stage %q", move.Stage)), nil
	}
}

func reconcilePreparing(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	if view.Node == move.SourceNode {
		return cancelUndisruptedMove(ctx, p, "member target returned to the committed Node")
	}
	if view.Node != move.TargetNode {
		return cancelUndisruptedMove(ctx, p, "discarded superseded replacement target")
	}
	move.TargetGeneration = view.Generation
	if problem, err := verifySourceBinding(ctx, p, move.Slot); err != nil {
		return model.Result{}, err
	} else if problem != "" {
		return recoveryResult(problem), nil
	}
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
	move.Stage = replacementStageStoppingSource
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 0); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, "source workload fenced"), nil
}

func reconcileStoppingSource(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	if view.Node == move.SourceNode && noMembershipRemoval(move) {
		return restoreSourceAndCancel(ctx, p, move, "member target returned to the committed Node")
	}
	if view.Node != move.TargetNode {
		target, blocked, err := validateReplacementTarget(ctx, p, move.Slot, view.Node)
		if err != nil {
			return model.Result{}, err
		}
		if blocked != nil {
			return *blocked, nil
		}
		applyMoveTarget(&move, target, view.Generation)
		storeMove(p, move)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	if view.Node == move.TargetNode && move.TargetGeneration != view.Generation {
		move.TargetGeneration = view.Generation
		storeMove(p, move)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 0); err != nil {
		return model.Result{}, err
	}
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	stopped, result, err := sourceStopped(ctx, p, source)
	if err != nil {
		return model.Result{}, err
	}
	if result != nil {
		return *result, nil
	}
	if !stopped {
		return pendingResult(reasonReplacementPending,
			fmt.Sprintf("waiting for source process on %s to exit", source.Node)), nil
	}
	if ok, recovery, message := replacementVoterHealth(p, &move); recovery != "" {
		return recoveryResult(recovery), nil
	} else if !ok {
		return pendingResult(reasonReplacementPending, message), nil
	}
	move.Stage = replacementStageRemovingOldMember
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, "source process is fenced; removing old Raft members"), nil
}

func reconcileRemovingOldMembers(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	next, result, err := reconcileRemovalTarget(ctx, p, move, view)
	if err != nil || result != nil {
		return derefResult(result), err
	}
	move = next
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if result, err := removeOldRaftMember(ctx, p, &move, "nb", source.NBCID); err != nil || result != nil {
		return derefResult(result), err
	}
	if result, err := removeOldRaftMember(ctx, p, &move, "sb", source.SBCID); err != nil || result != nil {
		return derefResult(result), err
	}
	if move.Northbound.Phase != raftPhaseRemoved || move.Southbound.Phase != raftPhaseRemoved {
		storeMove(p, move)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return changedResult(reasonReplacementPending, "old Raft members are being removed"), nil
	}
	return beginJoiningTarget(ctx, p, move, source, view)
}

func reconcileJoiningNewMember(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	binding, err := workingBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	// A new target may have been requested while OVSDB was assigning IDs.
	// Learn the current voter before trying to retire it. Never start a
	// superseded Deployment to discover its identity.
	if bindingHasIdentities(binding) {
		if handled, result, err := retargetJoinedMember(ctx, p, &move, view); handled || err != nil {
			return derefResult(result), err
		}
	}
	if problem := replacementBindingProblem(p, move, binding); problem != "" {
		return recoveryResult(problem), nil
	}
	live, err := liveDeployment(ctx, p, move.Slot)
	if err != nil {
		return model.Result{}, err
	}
	if live == nil || deploymentReplicas(live) == 0 {
		if !bindingHasIdentities(binding) {
			if p.State.Pending != nil || p.Pods[move.Slot] != nil || live != nil && live.DeletionTimestamp != nil {
				return pendingResult(reasonReplacementPending, "waiting for the previous workload to settle"), nil
			}
			return resumeUnstartedJoin(ctx, p, move, binding, view)
		}
		if blocked := restartBlocker(ctx, p, binding); blocked != nil {
			return *blocked, nil
		}
	}
	if view.Node == move.TargetNode {
		changed, err := ensureSlotDeployment(ctx, p, move.Slot, 1)
		if err != nil {
			return model.Result{}, err
		}
		if changed {
			return changedResult(reasonReplacementPending, "starting replacement voter"), nil
		}
	}
	if !bindingHasIdentities(binding) {
		observed, ready, err := learnNativeBinding(ctx, p, move.Slot, binding, move)
		if err != nil {
			return recoveryResult(err.Error()), nil
		}
		if !ready {
			return pendingResult(reasonReplacementPending, "waiting for native replacement identities"), nil
		}
		p.State.Bindings[move.Slot] = observed
		setBindings(p, p.State.Bindings)
		move.Northbound.NewServerID = observed.NBSID
		move.Southbound.NewServerID = observed.SBSID
		storeMove(p, move)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return changedResult(reasonReplacementPending, "recorded replacement voter identities"), nil
	}
	next, result, err := observeJoin(p, move, binding)
	if err != nil {
		return model.Result{}, err
	}
	if result != nil {
		storeMove(p, next)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return *result, nil
	}
	if next.Northbound.Phase != raftPhaseReady || next.Southbound.Phase != raftPhaseReady {
		storeMove(p, next)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return pendingResult(reasonReplacementPending, "waiting for replacement voters to join"), nil
	}
	next.Stage = replacementStageVerifying
	storeMove(p, next)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, "replacement voters joined; verifying cluster"), nil
}

func reconcileVerifyingReplacement(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	if handled, result, err := retargetJoinedMember(ctx, p, &move, view); handled || err != nil {
		return derefResult(result), err
	}
	ok, recovery, message := verifyReplacementCluster(p, move)
	if recovery {
		return recoveryResult(message), nil
	}
	if !ok {
		return pendingResult(reasonReplacementPending, message), nil
	}
	move.Stage = replacementStageUpdatingEndpoints
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, "replacement voters verified; checking endpoints"), nil
}

func reconcileUpdatingEndpoints(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	if handled, result, err := retargetJoinedMember(ctx, p, &move, view); handled || err != nil {
		return derefResult(result), err
	}
	binding, err := workingBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if problem := identityProblem(p, move.Slot, binding); problem != "" {
		return recoveryResult(problem), nil
	}
	if !targetEndpointsReady(p, move.Slot, binding) {
		return pendingResult(reasonReplacementPending, "waiting for replacement Service endpoints and clients"), nil
	}
	move.Stage = replacementStageCommitting
	storeMove(p, move)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, "replacement endpoints verified"), nil
}

func reconcileCommittingReplacement(ctx context.Context, p *model.Pass, move moveState, view memberView) (model.Result, error) {
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	if handled, result, err := retargetJoinedMember(ctx, p, &move, view); handled || err != nil {
		return derefResult(result), err
	}
	if view.Node != move.TargetNode {
		return changedResult(reasonReplacementPending, "replacement target changed before commit"), nil
	}
	binding, err := workingBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if problem := replacementBindingProblem(p, move, binding); problem != "" {
		return recoveryResult(problem), nil
	}
	ok, recovery, message := verifyReplacementCluster(p, move)
	if recovery {
		return recoveryResult(message), nil
	}
	if !ok {
		return pendingResult(reasonReplacementPending, message), nil
	}
	if !targetEndpointsReady(p, move.Slot, binding) {
		return pendingResult(reasonReplacementPending, "replacement Service endpoints changed before commit"), nil
	}
	if p.ReleasePaused() {
		// The normal release commit is suspended. Persist the verified topology
		// together with clearing the move, leaving release and config untouched.
		snapshot := p.State.Applied
		snapshot.Bindings = cloneBindings(p.State.Bindings)
		snapshot.TopologyRevision++
		snapshot.Revision++
	}
	clearMove(p)
	setBindings(p, p.State.Bindings)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{
		Done: true, Changed: true, Reason: "CentralReplacementCommitted",
		Message: fmt.Sprintf("%s moved to %s", model.SlotName(move.Slot), binding.Node),
	}, nil
}

func cancelUndisruptedMove(ctx context.Context, p *model.Pass, message string) (model.Result, error) {
	clearMove(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, message), nil
}

func restoreSourceAndCancel(ctx context.Context, p *model.Pass, move moveState, message string) (model.Result, error) {
	source, err := committedBinding(p, move.Slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	live, err := liveDeployment(ctx, p, move.Slot)
	if err != nil {
		return model.Result{}, err
	}
	if live == nil || deploymentReplicas(live) == 0 {
		if blocked := restartBlocker(ctx, p, source); blocked != nil {
			return *blocked, nil
		}
	}
	p.State.Bindings[move.Slot] = source
	setBindings(p, p.State.Bindings)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	if _, err := ensureSlotDeployment(ctx, p, move.Slot, 1); err != nil {
		return model.Result{}, err
	}
	clearMove(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonReplacementPending, message), nil
}

func noMembershipRemoval(move moveState) bool {
	return move.Northbound.Phase == raftPhasePending && move.Southbound.Phase == raftPhasePending
}

func verifySourceBinding(ctx context.Context, p *model.Pass, slot int) (string, error) {
	source, err := committedBinding(p, slot)
	if err != nil {
		return "", err
	}
	if !bindingHasIdentities(source) {
		return fmt.Sprintf("source slot %s has incomplete database identities", model.SlotName(slot)), nil
	}
	node := &corev1.Node{}
	err = p.Client.Get(ctx, client.ObjectKey{Name: source.Node}, node)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("read source Node %s: %w", source.Node, err)
	}
	if err == nil && node.UID != source.NodeUID {
		return fmt.Sprintf("source Node %s UID changed; verify placement before moving", source.Node), nil
	}
	if problem := identityProblem(p, slot, source); problem != "" {
		return problem, nil
	}
	return "", nil
}

func sourceStopped(ctx context.Context, p *model.Pass, source model.Binding) (bool, *model.Result, error) {
	node := &corev1.Node{}
	err := p.Client.Get(ctx, client.ObjectKey{Name: source.Node}, node)
	if apierrors.IsNotFound(err) {
		return true, nil, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("read source Node %s: %w", source.Node, err)
	}
	if node.UID != source.NodeUID {
		result := recoveryResult(fmt.Sprintf("source Node %s UID changed while fencing", source.Node))
		return false, &result, nil
	}
	host, err := inspectBindingHost(ctx, p, source)
	if err != nil {
		return false, nil, err
	}
	if !sameStorageID(host.StorageID, source.StorageID) {
		result := recoveryResult(fmt.Sprintf("source storage on %s no longer matches committed disk", source.Node))
		return false, &result, nil
	}
	if !host.Idle {
		return false, nil, nil
	}
	return true, nil, nil
}

func readMemberView(ctx context.Context, p *model.Pass, slot int) (memberView, error) {
	name := model.SlotName(slot)
	object := model.Member()
	if p.Client != nil {
		if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, object); err != nil {
			return memberView{}, err
		}
	} else if member := p.Members[name]; member != nil {
		object = member.DeepCopy()
	} else {
		return memberView{}, fmt.Errorf("%s: %w", name, errMemberAuthorization)
	}
	if err := authorizeMember(p, object); err != nil {
		return memberView{}, err
	}
	node, found, err := unstructured.NestedString(object.Object, "spec", "nodeName")
	if err != nil {
		return memberView{}, fmt.Errorf("read %s spec.nodeName: %w", name, err)
	}
	if !found {
		node = ""
	}
	generation := object.GetGeneration()
	if generation < 1 {
		generation = 1
	}
	return memberView{UID: object.GetUID(), Generation: generation, Node: strings.TrimSpace(node)}, nil
}

func authorizeMember(p *model.Pass, object *unstructured.Unstructured) error {
	if p.Installation != nil && p.Installation.GetUID() != "" {
		if !metav1.IsControlledBy(object, p.Installation) {
			return fmt.Errorf("%s: %w", object.GetName(), errMemberAuthorization)
		}
	}
	ref, found, err := unstructured.NestedString(object.Object, "spec", "installationRef", "uid")
	if err != nil {
		return fmt.Errorf("read %s spec.installationRef.uid: %w", object.GetName(), err)
	}
	if found && ref != "" && ref != string(p.UID) {
		return fmt.Errorf("%s: %w", object.GetName(), errMemberAuthorization)
	}
	return nil
}

func applyMoveTarget(move *moveState, target replacementTarget, generation int64) {
	move.TargetNode = target.Node
	move.TargetNodeUID = target.NodeUID
	move.TargetAddress = target.Address
	move.TargetStorageID = target.StorageID
	move.TargetStoragePath = target.StoragePath
	move.TargetGeneration = generation
}

func loadMove(p *model.Pass) (moveState, error) {
	slotName, _ := p.State.Move["slot"].(string)
	slot, ok := slotIndex(slotName)
	if !ok {
		return moveState{}, fmt.Errorf("invalid replacement slot %q", slotName)
	}
	replacement, ok := asMap(p.State.Move["replacement"])
	if !ok {
		return moveState{}, errors.New("replacement journal is missing its status record")
	}
	generation, ok := intValue(replacement["targetGeneration"])
	if !ok || generation < 1 {
		return moveState{}, errors.New("replacement target generation is invalid")
	}
	move := moveState{
		Slot:              slot,
		MemberUID:         types.UID(asStringValue(replacement["memberUid"])),
		SourceNode:        asStringValue(replacement["sourceNode"]),
		TargetNode:        asStringValue(replacement["targetNode"]),
		TargetNodeUID:     asStringValue(replacement["targetNodeUid"]),
		TargetGeneration:  generation,
		Stage:             asStringValue(replacement["stage"]),
		TargetAddress:     asStringValue(p.State.Move["targetAddress"]),
		TargetStorageID:   asStringValue(p.State.Move["targetStorageId"]),
		TargetStoragePath: asStringValue(p.State.Move["targetStoragePath"]),
		RetiredNBSIDs:     asStringSlice(p.State.Move["retiredNorthboundSids"]),
		RetiredSBSIDs:     asStringSlice(p.State.Move["retiredSouthboundSids"]),
	}
	if move.SourceNode == "" || move.TargetNode == "" || move.Stage == "" {
		return moveState{}, errors.New("replacement journal is incomplete")
	}
	nb, ok := asMap(replacement["northbound"])
	if !ok {
		return moveState{}, errors.New("replacement Northbound progress is missing")
	}
	sb, ok := asMap(replacement["southbound"])
	if !ok {
		return moveState{}, errors.New("replacement Southbound progress is missing")
	}
	move.Northbound = loadRaftChange(nb)
	move.Southbound = loadRaftChange(sb)
	if move.Northbound.Phase == "" || move.Southbound.Phase == "" {
		return moveState{}, errors.New("replacement Raft phase is missing")
	}
	move.JoinNBIndex, _ = intValue(p.State.Move["joinNorthboundIndex"])
	move.JoinSBIndex, _ = intValue(p.State.Move["joinSouthboundIndex"])
	if raw, ok := asMap(p.State.Move["retarget"]); ok {
		move.Retarget = cloneAnyMap(raw)
	}
	move.RecoveryRequired, _ = p.State.Move["recoveryRequired"].(bool)
	move.RecoveryMessage = asStringValue(p.State.Move["recoveryMessage"])
	return move, nil
}

func storeMove(p *model.Pass, move moveState) {
	replacement := map[string]any{
		"sourceNode":       move.SourceNode,
		"targetNode":       move.TargetNode,
		"targetGeneration": move.TargetGeneration,
		"stage":            move.Stage,
		"northbound":       raftChangeMap(move.Northbound),
		"southbound":       raftChangeMap(move.Southbound),
	}
	if move.MemberUID != "" {
		replacement["memberUid"] = string(move.MemberUID)
	}
	if move.TargetNodeUID != "" {
		replacement["targetNodeUid"] = move.TargetNodeUID
	}
	p.State.Move = map[string]any{
		"slot":                model.SlotName(move.Slot),
		"replacement":         replacement,
		"targetAddress":       move.TargetAddress,
		"targetStorageId":     move.TargetStorageID,
		"targetStoragePath":   move.TargetStoragePath,
		"joinNorthboundIndex": move.JoinNBIndex,
		"joinSouthboundIndex": move.JoinSBIndex,
	}
	if len(move.Retarget) > 0 {
		p.State.Move["retarget"] = cloneAnyMap(move.Retarget)
	}
	if len(move.RetiredNBSIDs) > 0 {
		p.State.Move["retiredNorthboundSids"] = append([]string(nil), move.RetiredNBSIDs...)
	}
	if len(move.RetiredSBSIDs) > 0 {
		p.State.Move["retiredSouthboundSids"] = append([]string(nil), move.RetiredSBSIDs...)
	}
	if move.RecoveryRequired {
		p.State.Move["recoveryRequired"] = true
		p.State.Move["recoveryMessage"] = move.RecoveryMessage
	}
	p.State.ActiveSlot = model.SlotName(move.Slot)
}

func clearMove(p *model.Pass) {
	p.State.Move = map[string]any{}
	p.State.ActiveSlot = ""
}

func loadRaftChange(raw map[string]any) raftChange {
	return raftChange{
		Phase:       asStringValue(raw["phase"]),
		OldServerID: asStringValue(raw["oldServerID"]),
		NewServerID: asStringValue(raw["newServerID"]),
	}
}

func raftChangeMap(change raftChange) map[string]any {
	out := map[string]any{"phase": change.Phase}
	if change.OldServerID != "" {
		out["oldServerID"] = change.OldServerID
	}
	if change.NewServerID != "" {
		out["newServerID"] = change.NewServerID
	}
	return out
}

func asMap(value any) (map[string]any, bool) {
	switch typed := value.(type) {
	case map[string]any:
		return typed, true
	default:
		return nil, false
	}
}

func asStringValue(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

func asStringSlice(value any) []string {
	switch typed := value.(type) {
	case []string:
		return append([]string(nil), typed...)
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if text, ok := item.(string); ok && strings.TrimSpace(text) != "" {
				out = append(out, strings.TrimSpace(text))
			}
		}
		return out
	default:
		return nil
	}
}

func derefResult(result *model.Result) model.Result {
	if result == nil {
		return model.Result{}
	}
	return *result
}
