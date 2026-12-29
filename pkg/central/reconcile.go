package central

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	reasonBootstrapPending   = "CentralBootstrapPending"
	reasonUpdatePending      = "CentralUpdatePending"
	reasonUnavailable        = "CentralMemberUnavailable"
	reasonReplacementPending = "CentralReplacementPending"
	reasonReplacementBlocked = "CentralReplacementBlocked"
)

// Reconcile advances Central bootstrap, serial template updates and explicit
// member replacement. Root reconciliation observes resources before calling and
// publishes the resulting status after this function returns.
func Reconcile(ctx context.Context, p *model.Pass) (model.Result, error) {
	if p == nil {
		return model.Result{}, errors.New("central reconcile: nil pass")
	}
	if p.State == nil {
		p.State = model.NewState(p.UID)
	}
	ensureStateMaps(p.State)
	if !p.Managed {
		return pendingResult("ReconciliationPaused", "Central reconciliation is paused"), nil
	}
	if adoptionInProgress(p) {
		return model.Result{Done: true}, nil
	}
	bindings, err := loadBindings(p)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if err := validateBindings(bindings); err != nil {
		return recoveryResult(err.Error()), nil
	}
	if len(p.State.Move) > 0 {
		return reconcileReplacement(ctx, p)
	}
	if p.State.Applied == nil {
		return reconcileBootstrap(ctx, p)
	}
	if err := RefreshRejoinedMember(ctx, p); err != nil {
		return recoveryResult(err.Error()), nil
	}
	return ReconcileBoundDeployments(ctx, p)
}

func ensureStateMaps(state *model.State) {
	if state.Inventory == nil {
		state.Inventory = map[string]model.Entry{}
	}
	if state.Source == nil {
		state.Source = map[string]types.UID{}
	}
	if state.Bootstrap == nil {
		state.Bootstrap = map[string]any{}
	}
	if state.Adoption == nil {
		state.Adoption = map[string]any{}
	}
	if state.Upgrade == nil {
		state.Upgrade = map[string]any{}
	}
	if state.Move == nil {
		state.Move = map[string]any{}
	}
	if state.Progress == nil {
		state.Progress = map[string]any{}
	}
	if state.Overrides == nil {
		state.Overrides = map[string]any{}
	}
}

func adoptionInProgress(p *model.Pass) bool {
	if p.State.Applied != nil || p.State.Adopted {
		return false
	}
	if len(p.State.Adoption) > 0 {
		return true
	}
	mode, _, _ := unstructured.NestedString(p.Installation.Object, "spec", "adoption", "mode")
	return mode == "Adopt"
}

func validateBindings(bindings []model.Binding) error {
	if len(bindings) != 1 && len(bindings) != 3 {
		return fmt.Errorf("central requires one or three instances, got %d", len(bindings))
	}
	nodes := map[string]bool{}
	uids := map[string]bool{}
	addresses := map[string]bool{}
	for i, binding := range bindings {
		if binding.Standalone && (len(bindings) != 1 || binding.HasRaftIDs()) {
			return errors.New("standalone Central requires one binding without Raft identities")
		}
		if binding.Node == "" || binding.NodeUID == "" {
			return fmt.Errorf("central slot %d is missing its Node identity", i)
		}
		if canonicalAddress(binding.Address) == "" {
			return fmt.Errorf("central slot %d has invalid address %q", i, binding.Address)
		}
		if nodes[binding.Node] || uids[string(binding.NodeUID)] {
			return errors.New("central slots must bind distinct nodes")
		}
		if addresses[canonicalAddress(binding.Address)] {
			return errors.New("central slots must use distinct addresses")
		}
		nodes[binding.Node] = true
		uids[string(binding.NodeUID)] = true
		addresses[canonicalAddress(binding.Address)] = true
	}
	return nil
}

func reconcileBootstrap(ctx context.Context, p *model.Pass) (model.Result, error) {
	seed, err := reconcileBootstrapSlot(ctx, p, 0)
	if err != nil || !seed.Done {
		return seed, err
	}
	if len(p.State.Bindings) == 1 {
		return completeBootstrap(ctx, p)
	}
	if err := prepareJoinBindings(ctx, p); err != nil {
		return model.Result{}, err
	}
	// Both joiners can start once the seed has published its cluster IDs.
	result := model.Result{Done: true}
	for slot := 1; slot < len(p.State.Bindings); slot++ {
		r, err := reconcileBootstrapSlot(ctx, p, slot)
		if err != nil || r.Reason == "RecoveryRequired" {
			return r, err
		}
		if r.Changed || !r.Done && result.Done {
			result = r
		}
	}
	if !result.Done {
		return result, nil
	}
	return completeBootstrap(ctx, p)
}

func reconcileBootstrapSlot(ctx context.Context, p *model.Pass, slot int) (model.Result, error) {
	binding := p.State.Bindings[slot]
	live, err := liveDeployment(ctx, p, slot)
	if err != nil {
		return model.Result{}, err
	}
	if live == nil || deploymentReplicas(live) == 0 {
		// Only the first dispatch needs clean storage. A saved start intent
		// can precede the Deployment write.
		key := model.Key("Deployment", p.Namespace, model.CentralName(slot))
		_, dispatched := p.State.Inventory[key]
		if live != nil || dispatched || binding.NBSID != "" || binding.SBSID != "" || p.State.Bootstrap["phase"] == "Completed" {
			if blocked := restartBlocker(ctx, p, binding); blocked != nil {
				return *blocked, nil
			}
		} else {
			storageID, err := checkFreshStorage(ctx, p, binding)
			if err != nil {
				return recoveryResult(err.Error()), nil
			}
			startedKey := fmt.Sprintf("startedCentral%d", slot)
			if p.State.Bootstrap[startedKey] == true && binding.StorageID == "" {
				return recoveryResult("missing recorded storage identity for " + model.SlotName(slot)), nil
			}
			if p.State.Bootstrap[startedKey] != true {
				binding.StorageID = storageID
				p.State.Bindings[slot] = binding
				p.State.Bootstrap[startedKey] = true
				setBindings(p, p.State.Bindings)
				if err := p.Writer.Save(ctx); err != nil {
					return model.Result{}, err
				}
			}
		}
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
	}
	changed, err := ensureSlotDeployment(ctx, p, slot, 1)
	if err != nil {
		return model.Result{}, err
	}
	if changed {
		return changedResult(reasonBootstrapPending, "starting "+model.SlotName(slot)), nil
	}
	updated, err := recordObservedIdentities(ctx, p, slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if updated {
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return changedResult(reasonBootstrapPending, "recorded database identities for "+model.SlotName(slot)), nil
	}
	if !binding.Standalone && !bindingHasIdentities(binding) || !slotHealthy(p, slot, binding) {
		return pendingResult(reasonBootstrapPending, "waiting for "+model.SlotName(slot)+" to become ready"), nil
	}
	return model.Result{Done: true}, nil
}

func prepareJoinBindings(ctx context.Context, p *model.Pass) error {
	seed := p.State.Bindings[0]
	changed := false
	for slot := 1; slot < len(p.State.Bindings); slot++ {
		binding := &p.State.Bindings[slot]
		if binding.NBCID != "" && !sameUUID(binding.NBCID, seed.NBCID) {
			return fmt.Errorf("central slot %d has conflicting Northbound cluster ID", slot)
		}
		if binding.SBCID != "" && !sameUUID(binding.SBCID, seed.SBCID) {
			return fmt.Errorf("central slot %d has conflicting Southbound cluster ID", slot)
		}
		if binding.NBCID == "" {
			binding.NBCID = seed.NBCID
			changed = true
		}
		if binding.SBCID == "" {
			binding.SBCID = seed.SBCID
			changed = true
		}
		if binding.Mode == "" || binding.Mode == "seed" {
			binding.Mode = "join"
			changed = true
		}
		if len(binding.StartupIPs) == 0 {
			binding.StartupIPs = bindingAddresses(p.State.Bindings)
			changed = true
		}
	}
	if changed {
		setBindings(p, p.State.Bindings)
		if err := p.Writer.Save(ctx); err != nil {
			return err
		}
	}
	return nil
}

func checkFreshStorage(ctx context.Context, p *model.Pass, binding model.Binding) (string, error) {
	if err := VerifyBindingNode(ctx, p, binding); err != nil {
		return "", err
	}
	host, err := inspectBindingHost(ctx, p, binding)
	if err != nil {
		return "", err
	}
	if host.StorageID == "" || binding.StorageID != "" && !sameStorageID(host.StorageID, binding.StorageID) {
		return "", fmt.Errorf("storage identity on Node %s is unavailable or changed before first Central start", binding.Node)
	}
	if !host.Idle || !host.Clean {
		return "", fmt.Errorf("fresh Central storage on Node %s must be clean and idle", binding.Node)
	}
	return host.StorageID, nil
}

// Initial identities are learned from the running databases after the first dispatch.
func recordObservedIdentities(ctx context.Context, p *model.Pass, slot int) (bool, error) {
	binding, err := workingBinding(p, slot)
	if err != nil {
		return false, err
	}
	if !binding.Standalone && !bindingHasIdentities(binding) {
		if p.State.Applied != nil || p.State.Bootstrap[fmt.Sprintf("startedCentral%d", slot)] != true {
			return false, fmt.Errorf("slot %d has no first-start authorization", slot)
		}
		observed, ready, err := learnNativeBinding(ctx, p, slot, binding, moveState{})
		if err != nil || !ready {
			return false, err
		}
		p.State.Bindings[slot] = observed
		setBindings(p, p.State.Bindings)
		return true, nil
	}
	if problem := identityProblem(p, slot, binding); problem != "" {
		return false, fmt.Errorf("%s", problem)
	}
	return false, nil
}

func completeBootstrap(ctx context.Context, p *model.Pass) (model.Result, error) {
	bindings := p.State.Bindings
	if !allHealthy(p, bindings) {
		return pendingResult(reasonBootstrapPending, "waiting for all Central members to become ready"), nil
	}
	if !distinctMembers(bindings) {
		return recoveryResult("Central voters do not have distinct identities and Raft addresses"), nil
	}
	if len(bindings) == 3 {
		slots := []int{0, 1, 2}
		for _, database := range []string{"nb", "sb"} {
			view := observeGroup(p, slots, database, groupCID(bindings, database))
			if view.membershipProblem != "" {
				return recoveryResult(view.membershipProblem), nil
			}
			if !membershipMatches(view.members, expectedMembers(bindings, database)) {
				return pendingResult(reasonBootstrapPending, "waiting for Central Raft membership to converge"), nil
			}
		}
	}
	p.State.Bootstrap["phase"] = "Completed"
	setBootstrapStatus(p, "Completed")
	setBindings(p, bindings)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true, Changed: true, Reason: "CentralReady", Message: "Central databases are ready"}, nil
}

// ReconcileBoundDeployments rolls out Central on the recorded bindings. During
// final adoption verification there is no applied topology to replace yet.
func ReconcileBoundDeployments(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := checkCommittedIdentities(p); err != nil {
		return recoveryResult(err.Error()), nil
	}
	if p.State.ActiveSlot != "" {
		slot, ok := slotIndex(p.State.ActiveSlot)
		if !ok || slot >= len(p.State.Bindings) {
			return recoveryResult(fmt.Sprintf("unknown active Central slot %q", p.State.ActiveSlot)), nil
		}
		if p.State.Applied != nil {
			if result, moved, err := reconcileMemberMove(ctx, p, slot); err != nil || moved {
				return result, err
			}
		}
		return reconcileActiveSlot(ctx, p, slot)
	}
	if p.State.Applied == nil || topologyPendingPublication(p) {
		return reconcileHealthyOrRecover(ctx, p)
	}
	for slot := range p.State.Bindings {
		if result, moved, err := reconcileMemberMove(ctx, p, slot); err != nil || moved {
			return result, err
		}
	}
	return reconcileHealthyOrRecover(ctx, p)
}

func reconcileMemberMove(ctx context.Context, p *model.Pass, slot int) (model.Result, bool, error) {
	desired, err := desiredMemberNode(p, slot)
	if err != nil {
		return recoveryResult(err.Error()), true, nil
	}
	if desired == p.State.Bindings[slot].Node {
		return model.Result{}, false, nil
	}
	if len(p.State.Bindings) != 3 {
		return model.Result{Reason: "UnsupportedMemberReplacement", Message: "single-replica Central member replacement is not supported"}, true, nil
	}
	result, err := initiateReplacement(ctx, p, slot, desired)
	return result, true, err
}

func checkCommittedIdentities(p *model.Pass) error {
	if err := validateBindingIdentities(p.State.Bindings); err != nil {
		return err
	}
	for slot := range p.State.Bindings {
		binding, err := workingBinding(p, slot)
		if err != nil {
			return err
		}
		if problem := identityProblem(p, slot, binding); problem != "" {
			return fmt.Errorf("%s", problem)
		}
	}
	return nil
}

func reconcileActiveSlot(ctx context.Context, p *model.Pass, slot int) (model.Result, error) {
	live, err := liveDeployment(ctx, p, slot)
	if err != nil {
		return model.Result{}, err
	}
	if live == nil || deploymentReplicas(live) == 0 {
		return recoverMissingDeployments(ctx, p, []int{slot})
	}
	binding, err := workingBinding(p, slot)
	if err != nil {
		return recoveryResult(err.Error()), nil
	}
	if err := VerifyBindingNode(ctx, p, binding); err != nil {
		return recoveryResult(err.Error()), nil
	}
	// The previous Pod may still report healthy before the Deployment
	// controller observes the new template.
	ready := live.Status.ObservedGeneration >= live.Generation && live.Status.UpdatedReplicas >= 1 &&
		live.Status.AvailableReplicas >= 1 && slotHealthy(p, slot, binding)
	// If a peer failed while this slot recovered, retire the completed step
	// first so the next pass can apply any correction to the failed peer.
	if !ready || allHealthy(p, p.State.Bindings) {
		changed, err := ensureSlotDeployment(ctx, p, slot, 1)
		if err != nil {
			return model.Result{}, err
		}
		if changed {
			return changedResult(reasonUpdatePending, fmt.Sprintf("updating Central slot %s", model.SlotName(slot))), nil
		}
	}
	if !ready {
		return pendingResult(reasonUpdatePending, fmt.Sprintf("waiting for Central slot %s to become ready", model.SlotName(slot))), nil
	}
	if problem := identityProblem(p, slot, binding); problem != "" {
		return recoveryResult(problem), nil
	}
	p.State.ActiveSlot = ""
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return changedResult(reasonUpdatePending, fmt.Sprintf("Central slot %s updated", model.SlotName(slot))), nil
}

func reconcileHealthyOrRecover(ctx context.Context, p *model.Pass) (model.Result, error) {
	missing := make([]int, 0, len(p.Bindings))
	unhealthy := make([]int, 0, len(p.Bindings))
	for slot := range p.State.Bindings {
		live, err := liveDeployment(ctx, p, slot)
		if err != nil {
			return model.Result{}, err
		}
		// A scaled-down Deployment with no Pod needs the same in-place
		// restart as a missing Deployment, even when quorum is unavailable.
		if live == nil || deploymentReplicas(live) == 0 && p.Pods[slot] == nil {
			missing = append(missing, slot)
			continue
		}
		binding, err := workingBinding(p, slot)
		if err != nil {
			return recoveryResult(err.Error()), nil
		}
		if !slotHealthy(p, slot, binding) {
			unhealthy = append(unhealthy, slot)
		}
	}
	if len(missing) > 0 {
		return recoverMissingDeployments(ctx, p, missing)
	}
	switch len(unhealthy) {
	case 0:
		return reconcileTemplateUpdates(ctx, p)
	case 1:
		return reconcileOneUnhealthy(ctx, p, unhealthy[0])
	default:
		return pendingResult(reasonUnavailable, "multiple Central members are unavailable; preserving healthy voters"), nil
	}
}

func reconcileOneUnhealthy(ctx context.Context, p *model.Pass, slot int) (model.Result, error) {
	desired, err := desiredDeployment(p, slot, 1)
	if err != nil {
		return model.Result{}, err
	}
	live, err := liveDeployment(ctx, p, slot)
	if err != nil {
		return model.Result{}, err
	}
	differs, err := deploymentNeedsUpdate(p, slot, desired, live)
	if err != nil {
		return model.Result{}, err
	}
	if differs {
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
		p.State.ActiveSlot = model.SlotName(slot)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return reconcileActiveSlot(ctx, p, slot)
	}
	return pendingResult(reasonUnavailable, fmt.Sprintf("waiting for Kubernetes to recover Central slot %s", model.SlotName(slot))), nil
}

func reconcileTemplateUpdates(ctx context.Context, p *model.Pass) (model.Result, error) {
	differences, err := templateSlots(ctx, p)
	if err != nil {
		return model.Result{}, err
	}
	if len(differences) == 0 {
		p.State.ActiveSlot = ""
		return model.Result{Done: true}, nil
	}
	// Healthy local voters can still disagree on membership or leadership.
	// Gate only a new disruption so an unavailable slot can still be repaired.
	if len(p.State.Bindings) == 3 && !health.RaftGroupsConverged(p, p.State.Bindings) {
		return pendingResult(reasonUnavailable, "waiting for both Central Raft groups to confirm the expected voters and a leader before rollout"), nil
	}
	slot := differences[0]
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	p.State.ActiveSlot = model.SlotName(slot)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return reconcileActiveSlot(ctx, p, slot)
}

func recoverMissingDeployments(ctx context.Context, p *model.Pass, slots []int) (model.Result, error) {
	changed := false
	for _, slot := range slots {
		binding, err := workingBinding(p, slot)
		if err != nil {
			return recoveryResult(err.Error()), nil
		}
		if blocked := restartBlocker(ctx, p, binding); blocked != nil {
			return *blocked, nil
		}
		if binding.Mode != "restart" {
			p.State.Bindings[slot].Mode = "restart"
			setBindings(p, p.State.Bindings)
			if err := p.Writer.Save(ctx); err != nil {
				return model.Result{}, err
			}
			changed = true
		}
	}
	for _, slot := range slots {
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
		wrote, err := ensureSlotDeployment(ctx, p, slot, 1)
		if err != nil {
			return model.Result{}, err
		}
		changed = changed || wrote
	}
	if changed {
		return changedResult(reasonUpdatePending, "restored missing Central workloads on committed storage"), nil
	}
	return pendingResult(reasonUpdatePending, "waiting for restored Central workloads"), nil
}

func restartBlocker(ctx context.Context, p *model.Pass, b model.Binding) *model.Result {
	ready, err := CheckRestart(ctx, p, b)
	if err != nil {
		result := recoveryResult(err.Error())
		return &result
	}
	if !ready {
		result := pendingResult(reasonUnavailable, "waiting for the Central process to exit on "+b.Node)
		return &result
	}
	return nil
}

// CheckRestart verifies placement and waits for the previous process to exit.
// The native entrypoint owns database startup and recovery on the bound disk.
func CheckRestart(ctx context.Context, p *model.Pass, b model.Binding) (bool, error) {
	if b.StorageID == "" || b.Standalone && b.HasRaftIDs() || !b.Standalone && !bindingHasIdentities(b) {
		return false, fmt.Errorf("incomplete Central storage or database identity on Node %s", b.Node)
	}
	if err := VerifyBindingNode(ctx, p, b); err != nil {
		return false, err
	}
	host, err := inspectBindingHost(ctx, p, b)
	if err != nil {
		return false, err
	}
	if !sameStorageID(host.StorageID, b.StorageID) {
		return false, fmt.Errorf("storage identity changed on Central Node %s", b.Node)
	}
	return host.Idle, nil
}

// ErrHostInspection distinguishes an unavailable observation from an identity mismatch.
var ErrHostInspection = errors.New("cannot inspect storage")

func inspectBindingHost(ctx context.Context, p *model.Pass, binding model.Binding) (model.Host, error) {
	if p.DB == nil {
		return model.Host{}, errors.New("database inspector is not configured")
	}
	host, err := p.DB.Inspect(ctx, p.Namespace, binding)
	if err != nil {
		return model.Host{}, fmt.Errorf("%w on Node %s: %w", ErrHostInspection, binding.Node, err)
	}
	return host, nil
}

func sameStorageID(left, right string) bool {
	if left == "" || right == "" {
		return left == right
	}
	return strings.TrimSpace(left) == strings.TrimSpace(right)
}

func allHealthy(p *model.Pass, bindings []model.Binding) bool {
	if len(bindings) == 0 {
		return false
	}
	for slot := range bindings {
		if !slotHealthy(p, slot, bindings[slot]) {
			return false
		}
	}
	return true
}

func bindingHasIdentities(binding model.Binding) bool {
	return binding.NBCID != "" && binding.NBSID != "" && binding.SBCID != "" && binding.SBSID != ""
}

func bindingAddresses(bindings []model.Binding) []string {
	addresses := make([]string, len(bindings))
	for i := range bindings {
		addresses[i] = bindings[i].Address
	}
	return addresses
}

func groupCID(bindings []model.Binding, database string) string {
	if database == "sb" {
		return bindings[0].SBCID
	}
	return bindings[0].NBCID
}

func slotIndex(name string) (int, bool) {
	for slot := range 3 {
		if model.SlotName(slot) == name {
			return slot, true
		}
	}
	return 0, false
}

func setBootstrapStatus(p *model.Pass, phase string) {
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	bootstrap, _ := p.Status["bootstrap"].(map[string]any)
	if bootstrap == nil {
		bootstrap = map[string]any{}
		p.Status["bootstrap"] = bootstrap
	}
	bootstrap["phase"] = phase
}
