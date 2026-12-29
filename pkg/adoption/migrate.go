package adoption

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

var renderCentral = render.Central

var (
	errProcessRunning = errors.New("waiting for the previous Central database processes to exit")
	errOVSRollout     = errors.New("waiting for host inspection during the OVS rollout")
)

const (
	helmReleaseNameAnnotation      = "meta.helm.sh/release-name"
	helmReleaseNamespaceAnnotation = "meta.helm.sh/release-namespace"
	managedByLabel                 = "app.kubernetes.io/managed-by"
)

// Migrate advances the restartable Helm-to-PerMember conversion. Every stage
// verifies live state and persists its intent before an external write.
func Migrate(ctx context.Context, p *model.Pass) (result model.Result, err error) {
	defer func() {
		if errors.Is(err, errProcessRunning) {
			result, err = waitResult("WaitingForProcessExit", err.Error()), nil
		}
		if errors.Is(err, errOVSRollout) {
			result, err = waitResult("WaitingForHostInspection", err.Error()), nil
		}
		synchronizeRecoveryResult(p, &result)
	}()
	if !hasImportEvidence(p) {
		return recoveryFailure(p, errors.New("adoption migration has no verified Helm import")), nil
	}
	if !configImportSucceeded(p) {
		return recoveryFailure(p, errors.New("adoption migration requires configImport.phase=Succeeded")), nil
	}
	if err := prepareMigrationPass(p); err != nil {
		return recoveryFailure(p, err), nil
	}
	if err := central.RefreshRejoinedMember(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	}
	if res, err := recordObservedBindings(ctx, p); err != nil {
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	checkpoint := currentCheckpoint(p)
	if checkpoint == checkpointCommitted {
		return model.Result{Done: true}, nil
	}
	if updated, message := reconcileTargetState(p); updated {
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return model.Result{Changed: true, Reason: "UpdatingTarget", Message: message}, nil
	}
	if checkpoint == "" {
		if p.Paused {
			return pauseAtBoundary(ctx, p)
		}
		return beginApply(ctx, p)
	}
	if p.Paused && checkpoint == checkpointVersionPinning {
		return pauseAtBoundary(ctx, p)
	}
	if p.Paused && checkpoint == checkpointApplyPending && !transferStarted(p) {
		return pauseAtBoundary(ctx, p)
	}
	switch checkpoint {
	case checkpointApplyPending:
		return applyPending(ctx, p)
	case checkpointComponentsReady:
		return componentsReady(ctx, p)
	case checkpointScalePending:
		return scalePending(ctx, p)
	case checkpointDeparturePending:
		return departurePending(ctx, p)
	case checkpointStartPending:
		return startPending(ctx, p)
	case checkpointVerifyingMember:
		return verifyingMember(ctx, p)
	case checkpointVerifyingLayout:
		return verifyingLayout(ctx, p)
	case checkpointRetiringShared:
		return retiringShared(ctx, p)
	case checkpointFinalVerification:
		return finalVerification(ctx, p)
	case checkpointVersionPinning:
		return beginApply(ctx, p)
	default:
		return recoveryFailure(p, fmt.Errorf("unknown adoption checkpoint %q", checkpoint)), nil
	}
}

func configImportSucceeded(p *model.Pass) bool {
	return mapString(nestedMap(adoptionState(p), adoptionConfigImport), "phase") == "Succeeded"
}

func reconcileTargetState(p *model.Pass) (bool, string) {
	state := adoptionState(p)
	changed := false
	if p.Bundle.Version != "" && mapString(state, "targetVersion") != p.Bundle.Version {
		state["targetVersion"] = p.Bundle.Version
		changed = true
	}
	if digest := p.Bundle.Digests["kubeovn"]; digest != "" && mapString(state, "targetImageDigest") != digest {
		state["targetImageDigest"] = digest
		changed = true
	}
	if changed {
		state["message"] = fmt.Sprintf("Re-evaluating adoption against target %s", p.Bundle.Version)
		syncAdoptionStatus(p)
		return true, state["message"].(string)
	}
	return false, ""
}

func prepareMigrationPass(p *model.Pass) error {
	if p.State == nil || p.Writer == nil || p.Client == nil {
		return errors.New("adoption migration pass is incomplete")
	}
	if p.Namespace == "" {
		p.Namespace = adoptString(p, "workloadNamespace")
	}
	if p.Namespace == "" {
		return errors.New("adoption migration has no workload namespace")
	}
	if len(p.State.Bindings) == 0 {
		return errors.New("adoption migration has no recorded Central bindings")
	}
	if p.Config == nil {
		p.Config = deepCopyMap(nestedMap(adoptionState(p), adoptionImportedConfig))
	}
	p.Bindings = cloneBindings(p.State.Bindings)
	if len(p.ServiceIPs) != len(p.Bindings) || slices.Contains(p.ServiceIPs, "") {
		p.ServiceIPs = serviceAddresses(p)
	}
	for i := range p.ServiceIPs {
		if p.ServiceIPs[i] == "" {
			p.ServiceIPs[i] = mapString(serviceIPMap(p), model.SlotName(i))
		}
	}
	p.Legacy = true
	if len(p.AccountPullSecrets) == 0 {
		p.AccountPullSecrets = accountPullSecrets(p)
	}
	syncAdoptionStatus(p)
	return nil
}

func recordObservedBindings(ctx context.Context, p *model.Pass) (model.Result, error) {
	changed := false
	bindings := cloneBindings(p.State.Bindings)
	addresses := bindingAddresses(bindings)
	completed := completedMembers(p)
	for i := range bindings {
		slot := model.SlotName(i)
		if containsString(completed, slot) {
			continue
		}
		observation, ok := p.Observations[i]
		if !ok {
			continue
		}
		slotChanged, err := recordBindingIdentity(&bindings[i], observation, slot, addresses)
		if err != nil {
			return model.Result{Reason: "RecoveryRequired", Message: err.Error()}, nil
		}
		changed = changed || slotChanged
	}
	if !changed {
		return model.Result{Done: true}, nil
	}
	p.State.Bindings = bindings
	p.Bindings = cloneBindings(bindings)
	syncAdoptionStatus(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true, Changed: true}, nil
}

func recordBindingIdentity(binding *model.Binding, observation model.Observation, slot string, addresses []string) (bool, error) {
	if observation.StorageID != "" && observation.Standalone != binding.Standalone {
		return false, fmt.Errorf("%s database storage model changed during adoption", slot)
	}
	changed := false
	fill := func(target *string, observed, field string, foldsCase bool) error {
		if observed == "" {
			return nil
		}
		if *target == "" {
			*target = observed
			changed = true
			return nil
		}
		matches := *target == observed
		if foldsCase {
			matches = strings.EqualFold(*target, observed)
		}
		if !matches {
			return fmt.Errorf("%s %s changed from %q to %q", slot, field, *target, observed)
		}
		return nil
	}
	for _, item := range []struct {
		target    *string
		observed  string
		field     string
		foldsCase bool
	}{
		{&binding.NBCID, observation.NB.CID, "Northbound cluster ID", true},
		{&binding.NBSID, observation.NB.SID, "Northbound server ID", true},
		{&binding.SBCID, observation.SB.CID, "Southbound cluster ID", true},
		{&binding.SBSID, observation.SB.SID, "Southbound server ID", true},
		{&binding.StorageID, observation.StorageID, "storage ID", false},
	} {
		if err := fill(item.target, item.observed, item.field, item.foldsCase); err != nil {
			return false, err
		}
	}
	if len(binding.StartupIPs) == 0 {
		binding.StartupIPs = slices.Clone(addresses)
		changed = true
	} else if len(addresses) > 0 && !sameAddressList(binding.StartupIPs, addresses) {
		return false, fmt.Errorf("%s startup addresses changed", slot)
	}
	return changed, nil
}

func bindingAddresses(bindings []model.Binding) []string {
	out := make([]string, len(bindings))
	for i := range bindings {
		out[i] = bindings[i].Address
	}
	return out
}

func serviceAddresses(p *model.Pass) []string {
	out := make([]string, len(p.State.Bindings))
	for i := range p.State.Bindings {
		if address := mapString(serviceIPMap(p), model.SlotName(i)); address != "" {
			out[i] = address
		}
	}
	return out
}

func beginApply(ctx context.Context, p *model.Pass) (model.Result, error) {
	setPhase(p, checkpointState{
		phase:      phaseApplyingComponents,
		checkpoint: checkpointApplyPending,
		reason:     "ApplyingComponents",
		message:    "Transferring verified Helm resources",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return applyPending(ctx, p)
}

func applyPending(ctx context.Context, p *model.Pass) (model.Result, error) {
	if !transferStarted(p) {
		if err := verifySourceBeforeTransfer(ctx, p); err != nil {
			return recoveryFailure(p, err), nil
		}
		shared, found, err := sourceDeployment(ctx, p)
		if err != nil {
			return recoveryFailure(p, err), nil
		}
		if !found {
			return recoveryFailure(p, errors.New("shared ovn-central Deployment is missing before transfer")), nil
		}
		if err := verifySharedTemplate(p, shared); err != nil {
			return recoveryFailure(p, err), nil
		}
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
		before := deepCopyMap(adoptionState(p))
		markTransferStarted(p)
		syncAdoptionStatus(p)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		if err := p.Writer.Check(ctx); err != nil {
			p.State.Adoption = before
			syncAdoptionStatus(p)
			if saveErr := p.Writer.Save(ctx); saveErr != nil {
				return model.Result{}, errors.Join(err, saveErr)
			}
			return model.Result{}, err
		}
	}
	if res, err := transferSourceMetadata(ctx, p); err != nil || !res.Done {
		return res, err
	}
	for i := range p.State.Bindings {
		_, _, err := ensureCentralDeployment(ctx, p, i, 0)
		if err != nil {
			if needsRecovery(err) {
				return recoveryFailure(p, err), nil
			}
			return model.Result{}, err
		}
	}
	if err := recordZeroReplicaDeployments(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	}
	syncAdoptionStatus(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if res, err := verifyMemberServices(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if res, err := verifyPreparation(ctx, p); err != nil || !res.Done {
		return res, err
	}
	// checkpointComponentsReady is retained for journal compatibility. It records
	// that non-Central resources were applied and source Central state was verified,
	// not that client workloads are ready; layout verification gates retirement.
	setPhase(p, checkpointState{
		phase:      phaseApplyingComponents,
		checkpoint: checkpointComponentsReady,
		reason:     "ComponentsApplied",
		message:    "Applied non-Central resources and verified the source Central databases before the first reduction",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if p.Paused {
		return pauseAtBoundary(ctx, p)
	}
	return model.Result{Changed: true}, nil
}

func componentsReady(ctx context.Context, p *model.Pass) (model.Result, error) {
	if p.Paused {
		return pauseAtBoundary(ctx, p)
	}
	if res, err := ensureStagedDeploymentCounts(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	if res, err := verifyPreparation(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if res, err := ensureStagedDeployments(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	remaining := len(p.State.Bindings) - len(completedMembers(p))
	if remaining <= 0 {
		delete(adoptionState(p), adoptionScaleWriteStarted)
		setPhase(p, checkpointState{phase: phaseVerifying, checkpoint: checkpointVerifyingLayout})
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return model.Result{Changed: true}, nil
	}
	target := remaining - 1
	if target < 0 || target > 2 {
		return recoveryFailure(p, fmt.Errorf("invalid shared target %d for %d remaining members", target, remaining)), nil
	}
	adoptionState(p)[adoptionSharedReplicasTarget] = int64(target)
	delete(adoptionState(p), adoptionScaleWriteStarted)
	delete(adoptionState(p), "currentMember")
	delete(adoptionState(p), adoptionCurrentPodUID)
	setPhase(p, checkpointState{
		phase:      phaseMigratingCentral,
		checkpoint: checkpointScalePending,
		reason:     "ScalingSharedCentral",
		message:    fmt.Sprintf("Recording absolute shared replica target %d", target),
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	res, err := patchSharedReplicas(ctx, p, target)
	if err != nil {
		return model.Result{}, err
	}
	if res.Done {
		return model.Result{Changed: true}, nil
	}
	return res, nil
}

func scalePending(ctx context.Context, p *model.Pass) (model.Result, error) {
	targetValue, ok := mapInt64(adoptionState(p), adoptionSharedReplicasTarget)
	if !ok || targetValue < 0 || targetValue > 2 {
		return recoveryFailure(p, errors.New("ScalePending has no valid absolute shared replica target")), nil
	}
	target := int(targetValue)
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if !found {
		return recoveryFailure(p, errors.New("shared ovn-central disappeared during scale")), nil
	}
	current, err := sharedReplicas(shared)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if current < target {
		return recoveryFailure(p, fmt.Errorf("shared ovn-central is below recorded target: %d < %d", current, target)), nil
	}
	if p.Paused && !scaleWriteStarted(p) && current != target {
		return pauseAtBoundary(ctx, p)
	}
	if res, err := ensureStagedDeploymentCounts(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	if current > target {
		if res, err := patchSharedReplicas(ctx, p, target); err != nil || !res.Done {
			return res, err
		}
	}
	return observeDeparture(ctx, p, shared, target)
}

func observeDeparture(ctx context.Context, p *model.Pass, shared *appsv1.Deployment, target int) (model.Result, error) {
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return model.Result{}, err
	}
	knownNodes := make(map[string]bool, len(p.State.Bindings))
	for _, binding := range p.State.Bindings {
		knownNodes[binding.Node] = true
	}
	active := map[string]corev1.Pod{}
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil {
			return waitResult("WaitingForDeparture", fmt.Sprintf("source Pod %s is still terminating", pod.Name)), nil
		}
		if pod.Spec.NodeName == "" {
			return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod %s is not bound to a Node", pod.Name)), nil
		}
		if !knownNodes[pod.Spec.NodeName] {
			return recoveryResult(fmt.Errorf("source Pod %s is scheduled on unexpected Node %s", pod.Name, pod.Spec.NodeName)), nil
		}
		if _, exists := active[pod.Spec.NodeName]; exists {
			return recoveryResult(fmt.Errorf("multiple source Pods occupy Node %s", pod.Spec.NodeName)), nil
		}
		active[pod.Spec.NodeName] = *pod
	}
	if len(active) != target {
		return waitResult("WaitingForDeparture", fmt.Sprintf("shared ovn-central has %d active Pods, want %d", len(active), target)), nil
	}
	completed := completedMembers(p)
	missing := make([]int, 0, 1)
	for i, binding := range p.State.Bindings {
		slot := model.SlotName(i)
		_, present := active[binding.Node]
		if containsString(completed, slot) {
			if present {
				return recoveryResult(fmt.Errorf("source Pod still occupies completed slot %s", slot)), nil
			}
			continue
		}
		if present {
			if active[binding.Node].Labels[model.SlotLabel] != slot {
				return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod on %s is not bound to %s", binding.Node, slot)), nil
			}
			continue
		}
		missing = append(missing, i)
	}
	if len(missing) != 1 {
		return waitResult("WaitingForDeparture", fmt.Sprintf("%d member slots are vacant, want exactly one", len(missing))), nil
	}
	index := missing[0]
	slot := model.SlotName(index)
	oldUID := mapString(sourcePodUIDMap(p), slot)
	if oldUID == "" {
		oldUID = mapString(originalSourcePodUIDMap(p), slot)
	}
	if oldUID == "" {
		oldUID = mapString(adoptionState(p), adoptionCurrentPodUID)
	}
	adoptionState(p)[adoptionSharedReplicasTarget] = int64(target)
	adoptionState(p)["currentMember"] = slot
	adoptionState(p)[adoptionCurrentPodUID] = oldUID
	setPhase(p, checkpointState{
		phase:      phaseMigratingCentral,
		checkpoint: checkpointDeparturePending,
		reason:     "MemberVacated",
		message:    fmt.Sprintf("%s is the verified vacant slot; waiting for the old process and disk", slot),
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Changed: true}, nil
}

func patchSharedReplicas(ctx context.Context, p *model.Pass, target int) (model.Result, error) {
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if !found {
		return recoveryFailure(p, errors.New("shared ovn-central disappeared before replica update")), nil
	}
	replicas, err := sharedReplicas(shared)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if replicas == target {
		return model.Result{Done: true}, nil
	}
	remaining := len(p.State.Bindings) - len(completedMembers(p))
	if replicas != remaining || target != remaining-1 {
		return recoveryFailure(p, fmt.Errorf("unexpected shared replica transition %d -> %d with %d remaining members", replicas, target, remaining)), nil
	}
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	state := adoptionState(p)
	previousTransfer := mapBool(state, adoptionTransferStarted)
	previousNetwork := mapBool(state, adoptionNetworkWriteStarted)
	markScaleWriteStarted(p)
	syncAdoptionStatus(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if err := p.Writer.Check(ctx); err != nil {
		delete(state, adoptionScaleWriteStarted)
		if !previousTransfer {
			delete(state, adoptionTransferStarted)
		}
		if !previousNetwork {
			delete(state, adoptionNetworkWriteStarted)
		}
		if saveErr := p.Writer.Save(ctx); saveErr != nil {
			return model.Result{}, errors.Join(err, saveErr)
		}
		return model.Result{}, err
	}
	base := shared.DeepCopy()
	// target is constrained to 0..2 by the checkpoint transition checks.
	shared.Spec.Replicas = pointer(int32(target)) //nolint:gosec
	if err := p.Client.Patch(ctx, shared, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return model.Result{}, fmt.Errorf("patch shared ovn-central replicas to %d: %w", target, err)
	}
	markTransferStarted(p)
	syncAdoptionStatus(p)
	return model.Result{Changed: true}, nil
}

func departurePending(ctx context.Context, p *model.Pass) (model.Result, error) {
	slot := adoptString(p, "currentMember")
	index := slotIndex(p, slot)
	if index < 0 {
		return recoveryFailure(p, errors.New("DeparturePending has no released Central slot")), nil
	}
	if res, err := ensureStagedDeploymentCounts(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if !found {
		return recoveryFailure(p, errors.New("shared ovn-central disappeared while a Central slot was departing")), nil
	}
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return model.Result{}, err
	}
	present := false
	for i := range pods {
		if pods[i].DeletionTimestamp == nil && pods[i].Spec.NodeName == p.State.Bindings[index].Node {
			present = true
			break
		}
	}
	if present {
		return waitResult("WaitingForDeparture", fmt.Sprintf("source Pod still occupies %s", slot)), nil
	}
	if err := checkDedicatedRestart(ctx, p, index); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	}
	uid, err := dedicatedDeploymentUID(ctx, p, index)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	adoptionState(p)[adoptionCurrentDeploymentUID] = string(uid)
	setPhase(p, checkpointState{
		phase:      phaseMigratingCentral,
		checkpoint: checkpointStartPending,
		reason:     "StartingDedicatedCentral",
		message:    fmt.Sprintf("Starting %s on the vacated host with original storage", slot),
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Changed: true}, nil
}

func startPending(ctx context.Context, p *model.Pass) (model.Result, error) {
	slot := adoptString(p, "currentMember")
	index := slotIndex(p, slot)
	if index < 0 {
		return recoveryFailure(p, errors.New("StartPending has no current Central member")), nil
	}
	if res, err := ensureStagedDeploymentCounts(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	replicas, err := dedicatedReplicaCount(ctx, p, index)
	if err != nil && !apierrors.IsNotFound(err) {
		return model.Result{}, err
	}
	if replicas > 1 {
		return recoveryFailure(p, fmt.Errorf("dedicated %s has %d replicas before verification", model.CentralName(index), replicas)), nil
	}
	live, changed, err := ensureCentralDeployment(ctx, p, index, 1)
	if err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	}
	if live == nil || live.UID == "" {
		return recoveryFailure(p, fmt.Errorf("dedicated Deployment %s has no recorded UID", model.CentralName(index))), nil
	}
	dedicatedUIDMap(p)[slot] = string(live.UID)
	markTransferStarted(p)
	setPhase(p, checkpointState{
		phase:      phaseMigratingCentral,
		checkpoint: checkpointVerifyingMember,
		reason:     "VerifyingDedicatedCentral",
		message:    fmt.Sprintf("Verifying %s after in-place restart", slot),
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	_ = changed
	return model.Result{Changed: true}, nil
}

func verifyingMember(ctx context.Context, p *model.Pass) (model.Result, error) {
	slot := adoptString(p, "currentMember")
	index := slotIndex(p, slot)
	if index < 0 {
		return recoveryFailure(p, errors.New("VerifyingMember has no current Central member")), nil
	}
	if res, err := ensureCurrentDeployment(ctx, p, index, 1); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	if res, err := verifyMigrationSet(ctx, p, index); err != nil || !res.Done {
		if p.Paused && err == nil {
			res.Reason = "UpgradePausePending"
		}
		return res, err
	}
	addCompletedMember(p, slot)
	if uid := inventoryUID(p, "Deployment", p.Namespace, model.CentralName(index)); uid != "" {
		dedicatedUIDMap(p)[slot] = string(uid)
	}
	delete(adoptionState(p), adoptionScaleWriteStarted)
	delete(adoptionState(p), "currentMember")
	delete(adoptionState(p), adoptionCurrentPodUID)
	delete(adoptionState(p), adoptionCurrentDeploymentUID)
	next := checkpointComponentsReady
	nextPhase := phaseMigratingCentral
	if len(completedMembers(p)) == len(p.State.Bindings) {
		next = checkpointVerifyingLayout
		nextPhase = phaseVerifying
	}
	setPhase(p, checkpointState{
		phase:      nextPhase,
		checkpoint: next,
		reason:     "MemberTransferred",
		message:    fmt.Sprintf("%s verified on its original host", slot),
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if p.Paused && next == checkpointComponentsReady {
		return pauseAtBoundary(ctx, p)
	}
	return model.Result{Changed: true}, nil
}

func verifyingLayout(ctx context.Context, p *model.Pass) (model.Result, error) {
	if p.Paused {
		return pauseAtBoundary(ctx, p)
	}
	if res, err := verifyLayout(ctx, p); err != nil || !res.Done {
		return res, err
	}
	setPhase(p, checkpointState{
		phase:      phaseVerifying,
		checkpoint: checkpointRetiringShared,
		reason:     "RetiringSharedDeployment",
		message:    "All dedicated Central members are verified; retiring the empty shared Deployment",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Changed: true}, nil
}

func retiringShared(ctx context.Context, p *model.Pass) (model.Result, error) {
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryFailure(p, err), nil
	}
	if found && p.Paused {
		return pauseAtBoundary(ctx, p)
	}
	if res, err := verifyLayout(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if found {
		empty, err := sharedIsEmpty(ctx, p, shared)
		if err != nil {
			return recoveryFailure(p, err), nil
		}
		if !empty {
			return waitResult("WaitingForSourceRetirement", "waiting for shared ovn-central to drain"), nil
		}
		recorded, err := recordSharedDescendants(ctx, p, shared)
		if err != nil {
			return recoveryFailure(p, err), nil
		}
		if recorded {
			syncAdoptionStatus(p)
			if err := p.Writer.Save(ctx); err != nil {
				return model.Result{}, err
			}
		}
		if err := attachInstallationOwner(ctx, p, shared); err != nil {
			if needsRecovery(err) {
				return recoveryFailure(p, err), nil
			}
			return model.Result{}, err
		}
		entry := model.Entry{
			APIVersion: "apps/v1",
			Kind:       "Deployment",
			Namespace:  p.Namespace,
			Name:       sharedDeploymentName,
			UID:        shared.UID,
		}
		if _, err := p.Writer.Delete(ctx, entry); err != nil {
			return model.Result{}, fmt.Errorf("delete empty shared ovn-central: %w", err)
		}
	}
	if gone, err := sourceDescendantsGone(ctx, p); err != nil {
		return model.Result{}, err
	} else if !gone {
		return waitResult("WaitingForSourceRetirement", "waiting for shared ovn-central ReplicaSets and Pods to disappear"), nil
	}
	setPhase(p, checkpointState{
		phase:      phaseVerifying,
		checkpoint: checkpointFinalVerification,
		reason:     "FinalVerification",
		message:    "Shared ovn-central deployment retired; verifying final layout",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Changed: true}, nil
}

func finalVerification(ctx context.Context, p *model.Pass) (model.Result, error) {
	if p.Paused {
		return pauseAtBoundary(ctx, p)
	}
	if _, found, err := sourceDeployment(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	} else if found {
		return waitResult("WaitingForSourceRetirement", "shared ovn-central Deployment is still present"), nil
	}
	if res, err := verifyLayout(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if gone, err := sourceDescendantsGone(ctx, p); err != nil {
		return model.Result{}, err
	} else if !gone {
		return waitResult("WaitingForSourceRetirement", "shared ovn-central descendants are still present"), nil
	}
	if res, err := verifyLatestTarget(ctx, p); err != nil {
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	completed := completedMembers(p)
	if len(completed) != len(p.State.Bindings) {
		return recoveryFailure(p, fmt.Errorf("only %d of %d Central members are committed", len(completed), len(p.State.Bindings))), nil
	}
	adoptionState(p)[adoptionSharedReplicasTarget] = int64(0)
	delete(adoptionState(p), "currentMember")
	delete(adoptionState(p), adoptionCurrentPodUID)
	delete(adoptionState(p), adoptionCurrentDeploymentUID)
	setPhase(p, checkpointState{
		phase:      phaseVerifying,
		checkpoint: checkpointCommitted,
		reason:     "CommitPending",
		message:    "All Central members are verified; committing the adopted installation",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true}, nil
}

func pauseAtBoundary(ctx context.Context, p *model.Pass) (model.Result, error) {
	setPhase(p, checkpointState{
		phase:   phasePaused,
		reason:  "UpgradePaused",
		message: "Adoption holds at a verified safe checkpoint while spec.upgrade.paused is true",
	})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{
		Reason:  "UpgradePaused",
		Message: "Adoption holds at a verified safe checkpoint while spec.upgrade.paused is true",
	}, nil
}

func waitResult(reason, message string) model.Result {
	return model.Result{Reason: reason, Message: message, After: 2 * time.Second}
}

func ensureStagedDeployments(ctx context.Context, p *model.Pass) (model.Result, error) {
	for slot := range p.State.Bindings {
		replicas := int32(0)
		if containsString(completedMembers(p), model.SlotName(slot)) {
			replicas = 1
		}
		_, changed, err := ensureCentralDeployment(ctx, p, slot, replicas)
		if err != nil {
			return model.Result{}, err
		}
		if changed {
			return model.Result{
				Changed: true,
				Reason:  "UpdatingDedicatedCentral",
				Message: fmt.Sprintf("updated dedicated %s to %d replicas", model.CentralName(slot), replicas),
				After:   time.Millisecond,
			}, nil
		}
	}
	return model.Result{Done: true}, nil
}

func ensureCurrentDeployment(ctx context.Context, p *model.Pass, slot int, replicas int32) (model.Result, error) {
	_, changed, err := ensureCentralDeployment(ctx, p, slot, replicas)
	if err != nil {
		return model.Result{}, err
	}
	if changed {
		return model.Result{
			Changed: true,
			Reason:  "UpdatingDedicatedCentral",
			Message: fmt.Sprintf("updated current dedicated %s to %d replicas", model.CentralName(slot), replicas),
			After:   time.Millisecond,
		}, nil
	}
	return model.Result{Done: true}, nil
}

// ensureStagedDeploymentCounts repairs missing Deployments and absolute
// replica counts without changing the Pod template of an already running
// member. Template convergence is performed separately, one member at a time,
// after the existing members have passed health and database checks.
func ensureStagedDeploymentCounts(ctx context.Context, p *model.Pass) (model.Result, error) {
	for slot := range p.State.Bindings {
		desired := int32(0)
		if containsString(completedMembers(p), model.SlotName(slot)) {
			desired = 1
		}
		live, found, _, err := loadCentralDeployment(ctx, p, slot)
		if err != nil {
			return model.Result{}, err
		}
		if !found {
			_, changed, err := ensureCentralDeployment(ctx, p, slot, desired)
			if err != nil {
				return model.Result{}, err
			}
			if changed {
				return model.Result{
					Changed: true,
					Reason:  "UpdatingDedicatedCentral",
					Message: fmt.Sprintf("recreated dedicated %s at %d replicas", model.CentralName(slot), desired),
					After:   time.Millisecond,
				}, nil
			}
			continue
		}
		uid := live.UID
		if uid == "" {
			uid = inventoryUID(p, "Deployment", p.Namespace, live.Name)
		}
		if uid == "" {
			return model.Result{}, fmt.Errorf("dedicated Deployment %s has no UID", live.Name)
		}
		dedicatedUIDMap(p)[model.SlotName(slot)] = string(uid)
		if deploymentReplicaCount(live) == desired {
			continue
		}
		if desired == 1 && deploymentReplicaCount(live) == 0 {
			if err := checkDedicatedRestart(ctx, p, slot); err != nil {
				return model.Result{}, err
			}
		}
		update := live.DeepCopy()
		update.Spec.Replicas = pointer(desired)
		changed, err := p.Writer.Ensure(ctx, update)
		if err != nil {
			return model.Result{}, err
		}
		if changed {
			return model.Result{
				Changed: true,
				Reason:  "UpdatingDedicatedCentral",
				Message: fmt.Sprintf("corrected dedicated %s to %d replicas", model.CentralName(slot), desired),
				After:   time.Millisecond,
			}, nil
		}
	}
	return model.Result{Done: true}, nil
}

func loadCentralDeployment(ctx context.Context, p *model.Pass, slot int) (*appsv1.Deployment, bool, string, error) {
	if slot < 0 || slot >= len(p.State.Bindings) {
		return nil, false, "", fmt.Errorf("invalid Central slot %d", slot)
	}
	name := model.CentralName(slot)
	key := model.Key("Deployment", p.Namespace, name)
	live := &appsv1.Deployment{}
	err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, live)
	found := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, false, "", err
	}
	recorded := mapString(dedicatedUIDMap(p), model.SlotName(slot))
	if recorded == "" {
		recorded = string(inventoryUID(p, "Deployment", p.Namespace, name))
	}
	if found {
		if live.DeletionTimestamp != nil {
			return nil, false, "", recoveryRequiredError{fmt.Errorf("dedicated Deployment %s is terminating", name)}
		}
		if !installationControllerOwner(live.OwnerReferences, p.UID) {
			return nil, false, "", recoveryRequiredError{fmt.Errorf("dedicated Deployment %s has foreign ownership", name)}
		}
		if recorded != "" && recorded != string(live.UID) && !transferStarted(p) {
			return nil, false, "", recoveryRequiredError{fmt.Errorf("dedicated Deployment %s UID changed before transfer", name)}
		}
		if recorded != "" && recorded != string(live.UID) {
			// A previous create or update response may have been lost. The live
			// object is controlled by this Installation, so reconcile it and
			// record the replacement UID below.
			delete(p.State.Inventory, key)
		}
	} else {
		delete(p.State.Inventory, key)
	}
	return live, found, recorded, nil
}

func ensureCentralDeployment(ctx context.Context, p *model.Pass, slot int, replicas int32) (*appsv1.Deployment, bool, error) {
	live, found, recorded, err := loadCentralDeployment(ctx, p, slot)
	if err != nil {
		return nil, false, err
	}
	name := model.CentralName(slot)
	if replicas == 1 && (!found || deploymentReplicaCount(live) == 0) {
		if err := checkDedicatedRestart(ctx, p, slot); err != nil {
			return nil, false, err
		}
	}

	input := p.RenderInput
	input.Config = p.Config
	input.Namespace = p.Namespace
	input.UID = p.UID
	input.Bundle = p.Bundle
	input.Bindings = cloneBindings(p.State.Bindings)
	if len(p.ServiceIPs) == len(p.State.Bindings) {
		input.ServiceIPs = slices.Clone(p.ServiceIPs)
	} else {
		input.ServiceIPs = serviceAddresses(p)
	}
	input.Legacy = true
	if len(p.AccountPullSecrets) == 0 {
		p.AccountPullSecrets = accountPullSecrets(p)
	}
	input.AccountPullSecrets = copyBoolMap(p.AccountPullSecrets)
	desired, err := renderCentral(input, slot, replicas)
	if err != nil {
		return nil, false, fmt.Errorf("render dedicated %s: %w", name, err)
	}
	if desired == nil || desired.Name != name || desired.Namespace != p.Namespace {
		return nil, false, fmt.Errorf("render dedicated %s returned an invalid Deployment", name)
	}
	changed, err := p.Writer.Ensure(ctx, desired)
	if err != nil {
		return nil, false, err
	}
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, live); err != nil {
		return nil, false, fmt.Errorf("read dedicated Deployment %s after reconcile: %w", name, err)
	}
	if !installationControllerOwner(live.OwnerReferences, p.UID) {
		return nil, false, recoveryRequiredError{fmt.Errorf("dedicated Deployment %s is not controlled by this Installation", name)}
	}
	uid := live.UID
	if uid == "" && !found {
		uid = inventoryUID(p, "Deployment", p.Namespace, name)
	}
	if uid == "" {
		uid = inventoryUID(p, "Deployment", p.Namespace, name)
	}
	if uid == "" {
		return nil, false, fmt.Errorf("dedicated Deployment %s has no UID after reconcile", name)
	}
	if recorded != "" && recorded != string(uid) && !transferStarted(p) {
		return nil, false, recoveryRequiredError{fmt.Errorf("dedicated Deployment %s UID changed from %s to %s", name, recorded, uid)}
	}
	dedicatedUIDMap(p)[model.SlotName(slot)] = string(uid)
	return live, changed, nil
}

func dedicatedDeploymentUID(ctx context.Context, p *model.Pass, slot int) (types.UID, error) {
	deployment := &appsv1.Deployment{}
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(slot)}, deployment); err != nil {
		return "", err
	}
	if deployment.DeletionTimestamp != nil {
		return "", fmt.Errorf("dedicated %s is terminating", deployment.Name)
	}
	if !installationControllerOwner(deployment.OwnerReferences, p.UID) {
		return "", fmt.Errorf("dedicated %s is not controlled by this Installation", deployment.Name)
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 0 {
		return "", fmt.Errorf("dedicated %s must remain at zero before its transfer", deployment.Name)
	}
	slotName := model.SlotName(slot)
	recorded := mapString(dedicatedUIDMap(p), slotName)
	if recorded != "" && recorded != string(deployment.UID) && !transferStarted(p) {
		return "", fmt.Errorf("dedicated %s UID changed from %s to %s", deployment.Name, recorded, deployment.UID)
	}
	dedicatedUIDMap(p)[slotName] = string(deployment.UID)
	return deployment.UID, nil
}

func dedicatedReplicaCount(ctx context.Context, p *model.Pass, slot int) (int32, error) {
	deployment := &appsv1.Deployment{}
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(slot)}, deployment); err != nil {
		return 0, err
	}
	return deploymentReplicaCount(deployment), nil
}

func deploymentReplicaCount(deployment *appsv1.Deployment) int32 {
	if deployment == nil || deployment.Spec.Replicas == nil {
		return 1
	}
	return *deployment.Spec.Replicas
}

func recordZeroReplicaDeployments(ctx context.Context, p *model.Pass) error {
	for i := range p.State.Bindings {
		name := model.CentralName(i)
		deployment := &appsv1.Deployment{}
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, deployment); err != nil {
			return fmt.Errorf("read dedicated Deployment %s: %w", name, err)
		}
		if !installationControllerOwner(deployment.OwnerReferences, p.UID) {
			return fmt.Errorf("dedicated Deployment %s is not controlled by this Installation", name)
		}
		if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 0 {
			return fmt.Errorf("dedicated Deployment %s is not staged at zero", name)
		}
		slot := model.SlotName(i)
		if recorded := mapString(dedicatedUIDMap(p), slot); recorded != "" && recorded != string(deployment.UID) && !transferStarted(p) {
			return fmt.Errorf("dedicated Deployment %s UID changed", name)
		}
		if deployment.UID == "" {
			return fmt.Errorf("dedicated Deployment %s has no UID", name)
		}
		dedicatedUIDMap(p)[slot] = string(deployment.UID)
	}
	return nil
}

func inventoryUID(p *model.Pass, kind, namespace, name string) types.UID {
	return p.State.Inventory[model.Key(kind, namespace, name)].UID
}

func checkDedicatedRestart(ctx context.Context, p *model.Pass, slot int) error {
	ready, err := central.CheckRestart(ctx, p, p.State.Bindings[slot])
	// The old Helm OVS Pod may lack the read-only storage mount while its
	// replacement is starting. Keep the vacant slot until inspection succeeds.
	if errors.Is(err, central.ErrHostInspection) {
		var ovs appsv1.DaemonSet
		key := client.ObjectKey{Namespace: p.Namespace, Name: "ovs-ovn"}
		if getErr := p.Client.Get(ctx, key, &ovs); getErr != nil && !apierrors.IsNotFound(getErr) {
			return fmt.Errorf("checking OVS rollout after %w: %w", err, getErr)
		}
		if ovs.Spec.UpdateStrategy.Type == appsv1.RollingUpdateDaemonSetStrategyType && !daemonSetReady(&ovs) {
			return fmt.Errorf("%w: %w", errOVSRollout, err)
		}
	}
	if err != nil {
		return recoveryRequiredError{err}
	}
	if !ready {
		return fmt.Errorf("%s: %w", model.SlotName(slot), errProcessRunning)
	}
	return nil
}

func transferSourceMetadata(ctx context.Context, p *model.Pass) (model.Result, error) {
	if mapBool(adoptionState(p), adoptionMetadataTransferDone) {
		return model.Result{Done: true}, nil
	}
	keys := make([]string, 0, len(p.State.Source))
	for key := range p.State.Source {
		kind, _, _, err := splitSourceKey(key)
		if err != nil {
			return recoveryFailure(p, err), nil
		}
		if retainedSourceKind(kind) {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	transferred := metadataTransferredObjects(p)
	for _, key := range transferred {
		if !slices.Contains(keys, key) {
			return recoveryFailure(p, fmt.Errorf("recorded metadata transfer for %s is not in the verified source inventory", key)), nil
		}
	}
	if pending := adoptString(p, adoptionPendingMetadataObject); pending != "" {
		if !slices.Contains(keys, pending) {
			return recoveryFailure(p, fmt.Errorf("pending metadata transfer for %s is not in the verified source inventory", pending)), nil
		}
		keys = append([]string{pending}, slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return key == pending })...)
	}
	for _, key := range keys {
		updated, base, err := metadataPatchNeeded(ctx, p, key)
		if err != nil {
			return recoveryFailure(p, err), nil
		}
		if updated == nil {
			if adoptString(p, adoptionPendingMetadataObject) == key {
				delete(adoptionState(p), adoptionPendingMetadataObject)
				recordMetadataTransferredObject(p, key)
				syncAdoptionStatus(p)
				if err := p.Writer.Save(ctx); err != nil {
					return model.Result{}, err
				}
			}
			continue
		}
		adoptionState(p)[adoptionPendingMetadataObject] = key
		markTransferStarted(p)
		syncAdoptionStatus(p)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
		if err := patchMetadata(ctx, p.Client, updated, base); err != nil {
			return model.Result{}, fmt.Errorf("transfer metadata on %s: %w", key, err)
		}
		delete(adoptionState(p), adoptionPendingMetadataObject)
		recordMetadataTransferredObject(p, key)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	delete(adoptionState(p), adoptionPendingMetadataObject)
	adoptionState(p)[adoptionMetadataTransferDone] = true
	markTransferStarted(p)
	syncAdoptionStatus(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true}, nil
}

func metadataTransferredObjects(p *model.Pass) []string {
	return stringList(adoptionState(p)[adoptionMetadataTransferred])
}

func recordMetadataTransferredObject(p *model.Pass, key string) {
	if slices.Contains(metadataTransferredObjects(p), key) {
		return
	}
	objects := append(metadataTransferredObjects(p), key)
	values := make([]any, len(objects))
	for i, object := range objects {
		values[i] = object
	}
	adoptionState(p)[adoptionMetadataTransferred] = values
}

func retainedSourceKind(kind string) bool {
	return kind == "CustomResourceDefinition" || kind == "Namespace" || kind == "PriorityClass"
}

func metadataPatchNeeded(
	ctx context.Context,
	p *model.Pass,
	key string,
) (*unstructured.Unstructured, *unstructured.Unstructured, error) {
	kind, namespace, name, err := splitSourceKey(key)
	if err != nil {
		return nil, nil, err
	}
	apiVersion := sourceAPIVersion(kind)
	if apiVersion == "" {
		return nil, nil, fmt.Errorf("source resource %s has unsupported kind %q", key, kind)
	}
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(schema.FromAPIVersionAndKind(apiVersion, kind))
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, live); err != nil {
		return nil, nil, fmt.Errorf("read source resource %s: %w", key, err)
	}
	expected := p.State.Source[key]
	if live.GetDeletionTimestamp() != nil {
		return nil, nil, fmt.Errorf("source resource %s is terminating", key)
	}
	if expected == "" || live.GetUID() != expected {
		return nil, nil, fmt.Errorf("source resource %s UID %q does not match verified inventory %q", key, live.GetUID(), expected)
	}
	if entry, ok := p.State.Inventory[key]; ok && entry.UID != "" && entry.UID != expected {
		return nil, nil, fmt.Errorf("source resource %s inventory UID %q does not match verified source %q", key, entry.UID, expected)
	}
	if controller := metav1.GetControllerOf(live); controller != nil {
		return nil, nil, fmt.Errorf("source resource %s has unexpected controller owner %s/%s during metadata handover", key, controller.Kind, controller.Name)
	}
	ownership := inspectSourceOwnership(live, adoptString(p, "releaseName"), adoptString(p, "releaseNamespace"))
	transferred := slices.Contains(metadataTransferredObjects(p), key)
	pending := adoptString(p, adoptionPendingMetadataObject) == key
	switch {
	case ownership.operator && (transferred || pending):
		return nil, nil, nil
	case ownership.operator:
		return nil, nil, fmt.Errorf("source resource %s has operator ownership without a recorded transfer", key)
	case ownership.helm && transferred:
		return nil, nil, fmt.Errorf("source resource %s Helm ownership was restored after transfer", key)
	case !ownership.helm:
		return nil, nil, fmt.Errorf("source resource %s ownership changed during metadata handover", key)
	}
	base := live.DeepCopy()
	changed := false
	annotations := map[string]string{}
	annotationsChanged := false
	for name, value := range live.GetAnnotations() {
		if name == helmReleaseNameAnnotation || name == helmReleaseNamespaceAnnotation {
			changed = true
			annotationsChanged = true
			continue
		}
		annotations[name] = value
	}
	labels := live.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	if labels[managedByLabel] != adoptionManagedBy {
		labels[managedByLabel] = adoptionManagedBy
		changed = true
	}
	if !changed {
		return nil, nil, nil
	}
	if annotationsChanged {
		live.SetAnnotations(annotations)
	}
	live.SetLabels(labels)
	return live, base, nil
}

func patchMetadata(ctx context.Context, c client.Client, live, base *unstructured.Unstructured) error {
	if live == nil || base == nil {
		return errors.New("metadata patch requires live and base objects")
	}
	return c.Patch(ctx, live, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func attachInstallationOwner(ctx context.Context, p *model.Pass, deployment *appsv1.Deployment) error {
	if deployment == nil || deployment.UID == "" {
		return recoveryRequiredError{errors.New("shared ovn-central has no UID before ownership transfer")}
	}
	if deployment.DeletionTimestamp != nil {
		return recoveryRequiredError{fmt.Errorf("shared ovn-central %s is terminating", deployment.Name)}
	}
	expected := sourceSharedUID(p)
	if expected != "" && string(deployment.UID) != expected {
		return recoveryRequiredError{fmt.Errorf("shared ovn-central UID changed from %s to %s before ownership transfer", expected, deployment.UID)}
	}
	refs := make([]metav1.OwnerReference, 0, len(deployment.OwnerReferences)+1)
	found := false
	for _, ref := range deployment.OwnerReferences {
		if ref.Controller != nil && *ref.Controller {
			if ref.UID != p.UID || ref.APIVersion != model.APIVersion || ref.Kind != "KubeOVNInstallation" || ref.Name != model.Name {
				return recoveryRequiredError{fmt.Errorf("shared ovn-central has unexpected controller owner %s/%s (%s)", ref.Kind, ref.Name, ref.UID)}
			}
			refs = append(refs, ref)
			found = true
			continue
		}
		if ref.UID == p.UID {
			// Replace a stale non-controller entry with the canonical owner
			// below instead of creating duplicate Installation references.
			continue
		}
		refs = append(refs, ref)
	}
	if !found {
		refs = append(refs, model.Owner(p.UID))
	}
	if len(refs) == len(deployment.OwnerReferences) && found {
		return nil
	}
	base := deployment.DeepCopy()
	deployment.OwnerReferences = refs
	if err := p.Client.Patch(ctx, deployment, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("attach Installation ownership to shared ovn-central: %w", err)
	}
	return nil
}

func sharedIsEmpty(ctx context.Context, p *model.Pass, shared *appsv1.Deployment) (bool, error) {
	replicas, err := sharedReplicas(shared)
	if err != nil {
		return false, err
	}
	if replicas != 0 || shared.Status.Replicas != 0 || shared.Status.ReadyReplicas != 0 || shared.Status.AvailableReplicas != 0 {
		return false, nil
	}
	if shared.Generation != 0 && shared.Status.ObservedGeneration < shared.Generation {
		return false, nil
	}
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return false, err
	}
	if len(pods) != 0 {
		return false, nil
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := p.Client.List(ctx, replicaSets, client.InNamespace(p.Namespace)); err != nil {
		return false, err
	}
	for i := range replicaSets.Items {
		replicaSet := &replicaSets.Items[i]
		owner := controllerReference(replicaSet.OwnerReferences)
		if owner == nil || owner.Kind != "Deployment" || owner.Name != shared.Name ||
			owner.UID != "" && owner.UID != shared.UID {
			continue
		}
		if replicaSet.Spec.Replicas != nil && *replicaSet.Spec.Replicas > 0 ||
			replicaSet.Status.Replicas != 0 || replicaSet.Status.ReadyReplicas != 0 || replicaSet.Status.AvailableReplicas != 0 {
			return false, nil
		}
	}
	return true, nil
}

func recordSharedDescendants(ctx context.Context, p *model.Pass, shared *appsv1.Deployment) (bool, error) {
	if shared == nil || shared.UID == "" {
		return false, nil
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := p.Client.List(ctx, replicaSets, client.InNamespace(p.Namespace)); err != nil {
		return false, err
	}
	state := adoptionState(p)
	uids := stringList(state[adoptionSharedReplicaSetUIDs])
	names := stringList(state[adoptionSharedReplicaSetNames])
	changed := false
	for i := range replicaSets.Items {
		replicaSet := &replicaSets.Items[i]
		owner := controllerReference(replicaSet.OwnerReferences)
		if owner == nil || owner.Kind != "Deployment" || owner.UID != shared.UID || owner.Name != shared.Name {
			continue
		}
		if replicaSet.UID != "" && !slices.Contains(uids, string(replicaSet.UID)) {
			uids = append(uids, string(replicaSet.UID))
			changed = true
		}
		if replicaSet.Name != "" && !slices.Contains(names, replicaSet.Name) {
			names = append(names, replicaSet.Name)
			changed = true
		}
	}
	if changed {
		state[adoptionSharedReplicaSetUIDs] = uids
		state[adoptionSharedReplicaSetNames] = names
	}
	return changed, nil
}

func sourceDescendantsGone(ctx context.Context, p *model.Pass) (bool, error) {
	sharedUID := sourceSharedUID(p)
	state := adoptionState(p)
	sourceUIDs := map[string]bool{}
	sourceNames := map[string]bool{}
	for _, uid := range stringList(state[adoptionSharedReplicaSetUIDs]) {
		if uid != "" {
			sourceUIDs[uid] = true
		}
	}
	for _, name := range stringList(state[adoptionSharedReplicaSetNames]) {
		if name != "" {
			sourceNames[name] = true
		}
	}

	replicaSets := &appsv1.ReplicaSetList{}
	if err := p.Client.List(ctx, replicaSets, client.InNamespace(p.Namespace)); err != nil {
		return false, err
	}
	liveReplicaSets := make(map[string]*appsv1.ReplicaSet, len(replicaSets.Items))
	for i := range replicaSets.Items {
		replicaSet := &replicaSets.Items[i]
		liveReplicaSets[replicaSet.Name] = replicaSet
		if replicaSet.UID != "" && sourceUIDs[string(replicaSet.UID)] || sourceNames[replicaSet.Name] {
			return false, nil
		}
		owner := controllerReference(replicaSet.OwnerReferences)
		if owner == nil || owner.Kind != "Deployment" || owner.Name != sharedDeploymentName {
			continue
		}
		if sharedUID != "" && owner.UID != "" && string(owner.UID) != sharedUID {
			continue
		}
		if sharedUID != "" && owner.UID == "" && !sourceNames[replicaSet.Name] {
			continue
		}
		return false, nil
	}
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, client.InNamespace(p.Namespace)); err != nil {
		return false, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := controllerReference(pod.OwnerReferences)
		if owner == nil {
			continue
		}
		if owner.Kind == "Deployment" {
			if owner.Name == sharedDeploymentName && (sharedUID == "" || owner.UID == "" || string(owner.UID) == sharedUID) {
				return false, nil
			}
			continue
		}
		if owner.Kind != "ReplicaSet" {
			continue
		}
		if owner.UID != "" && sourceUIDs[string(owner.UID)] || sourceNames[owner.Name] {
			return false, nil
		}
		if replicaSet := liveReplicaSets[owner.Name]; replicaSet != nil {
			if owner.UID != "" && replicaSet.UID != owner.UID {
				continue
			}
			deployment := controllerReference(replicaSet.OwnerReferences)
			if deployment != nil && deployment.Kind == "Deployment" && deployment.Name == sharedDeploymentName &&
				(sharedUID == "" || deployment.UID == "" || string(deployment.UID) == sharedUID) {
				return false, nil
			}
			continue
		}
		if likelySharedReplicaSetName(owner.Name) {
			return false, nil
		}
	}
	return true, nil
}

func likelySharedReplicaSetName(name string) bool {
	if !strings.HasPrefix(name, sharedDeploymentName+"-") {
		return false
	}
	for i := range 3 {
		if strings.HasPrefix(name, model.CentralName(i)+"-") {
			return false
		}
	}
	return true
}

func sourceSharedUID(p *model.Pass) string {
	if p == nil || p.State == nil {
		return ""
	}
	if uid := p.State.Source[model.Key("Deployment", p.Namespace, sharedDeploymentName)]; uid != "" {
		return string(uid)
	}
	return adoptString(p, "sharedUID")
}

func verifyLatestTarget(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	live := model.Installation()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
		return model.Result{}, err
	}
	if live.GetUID() != p.UID || live.GetDeletionTimestamp() != nil {
		return model.Result{
			Reason:  "ReconciliationSuperseded",
			Message: "Installation changed before adoption commit",
			After:   time.Millisecond,
		}, nil
	}
	if p.Installation != nil && live.GetGeneration() != p.Installation.GetGeneration() {
		return model.Result{
			Reason:  "UpdatingTarget",
			Message: "Installation generation changed during final adoption verification",
			Changed: true,
		}, nil
	}
	liveConfig, found, err := unstructured.NestedMap(live.Object, "spec", "config")
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return model.Result{Reason: "ConfigImportRequired", Message: "spec.config is absent before adoption commit", After: time.Millisecond}, nil
	}
	resolved, err := resolveConfig(deepCopyMap(liveConfig))
	if err != nil {
		return model.Result{}, fmt.Errorf("resolve live configuration before adoption commit: %w", err)
	}
	liveHash, err := canonicalHash(resolved)
	if err != nil {
		return model.Result{}, err
	}
	passHash, err := canonicalHash(p.Config)
	if err != nil {
		return model.Result{}, err
	}
	if liveHash != passHash {
		return model.Result{Reason: "UpdatingTarget", Message: "spec.config changed during final adoption verification", Changed: true}, nil
	}
	if adoptString(p, "targetVersion") != p.Bundle.Version || adoptString(p, "targetImageDigest") != p.Bundle.Digests["kubeovn"] {
		return model.Result{Reason: "UpdatingTarget", Message: "component bundle changed during final adoption verification", Changed: true}, nil
	}
	return model.Result{Done: true}, nil
}

func pointer[T any](value T) *T {
	return &value
}
