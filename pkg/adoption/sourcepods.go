package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// BindSourcePods connects verified legacy Central Pods to their stable member
// Services by adding only the slot label. It never changes the shared Pod
// template, selects a departing Pod or edits EndpointSlices.
func BindSourcePods(ctx context.Context, p *model.Pass) (result model.Result, err error) {
	defer func() { synchronizeRecoveryResult(p, &result) }()
	if !hasImportEvidence(p) {
		return model.Result{Done: true}, nil
	}
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryResult(err), nil
	}
	if !found {
		if retiredCheckpoint(currentCheckpoint(p)) {
			return model.Result{Done: true}, nil
		}
		return recoveryResult(errors.New("shared ovn-central Deployment is missing during adoption")), nil
	}
	if err := verifySharedTemplate(p, shared); err != nil {
		return recoveryResult(err), nil
	}
	if err := central.RefreshRejoinedMember(ctx, p); err != nil {
		return recoveryResult(err), nil
	}
	expected, err := sharedReplicas(shared)
	if err != nil {
		return recoveryResult(err), nil
	}
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return model.Result{}, err
	}
	if len(pods) < expected {
		return model.Result{
			Reason:  "WaitingForSource",
			Message: fmt.Sprintf("shared ovn-central has %d of %d Pods", len(pods), expected),
			After:   2 * time.Second,
		}, nil
	}

	byNode := make(map[string]model.Binding, len(p.State.Bindings))
	for _, binding := range p.State.Bindings {
		byNode[binding.Node] = binding
	}
	pending, err := bindSourcePodSet(ctx, p, shared.GetUID(), pods, byNode, expected)
	if err != nil {
		return model.Result{}, err
	}
	if pending != nil {
		return *pending, nil
	}
	return model.Result{Done: true}, nil
}

func bindSourcePodSet(
	ctx context.Context,
	p *model.Pass,
	sharedUID types.UID,
	pods []corev1.Pod,
	byNode map[string]model.Binding,
	expected int,
) (*model.Result, error) {
	matches := map[string][]corev1.Pod{}
	for i := range pods {
		pod := &pods[i]
		node := pod.Spec.NodeName
		if node == "" {
			return &model.Result{
				Reason:  "WaitingForSourceBinding",
				Message: fmt.Sprintf("source Pod %s/%s is not bound to a Node", pod.Namespace, pod.Name),
				After:   2 * time.Second,
			}, nil
		}
		if _, ok := byNode[node]; !ok {
			return recoveryPointer(fmt.Errorf("source Pod %s/%s is scheduled on unexpected Node %q", pod.Namespace, pod.Name, node)), nil
		}
		matches[node] = append(matches[node], *pod)
	}

	bound := 0
	for node, candidates := range matches {
		active, err := selectSourcePod(candidates)
		if err != nil {
			return recoveryPointer(err), nil
		}
		if active == nil {
			continue
		}
		binding := byNode[node]
		index, ok := slotForBinding(p.State.Bindings, binding)
		if !ok {
			return recoveryPointer(fmt.Errorf("source Pod %s has no matching Central binding", active.Name)), nil
		}
		slot := model.SlotName(index)
		if wait, err := verifySourcePod(ctx, p, index, binding, active); err != nil {
			return recoveryPointer(err), nil
		} else if wait != nil {
			return wait, nil
		}
		if slices.Contains(completedMembers(p), slot) {
			return recoveryPointer(fmt.Errorf("source Pod %s remains on completed slot %s", active.Name, slot)), nil
		}
		wait, err := ensureSourcePodBinding(ctx, p, sharedUID, slot, binding, active)
		if err != nil {
			return nil, err
		}
		if wait != nil {
			return wait, nil
		}
		if wait := verifySourcePodEndpoint(p, slot, active); wait != nil {
			return wait, nil
		}
		bound++
	}
	if bound < expected {
		return &model.Result{
			Reason:  "WaitingForSource",
			Message: fmt.Sprintf("only %d of %d shared ovn-central Pods are bound to slots", bound, expected),
			After:   2 * time.Second,
		}, nil
	}
	return nil, nil
}

func ensureSourcePodBinding(
	ctx context.Context,
	p *model.Pass,
	sharedUID types.UID,
	slot string,
	binding model.Binding,
	pod *corev1.Pod,
) (*model.Result, error) {
	uids := sourcePodUIDMap(p)
	previous := mapString(uids, slot)
	if previous != "" && previous != string(pod.UID) {
		wait, err := verifySourceReplacement(p, slot, binding, pod)
		if err != nil || wait != nil {
			return wait, err
		}
		pod = pod.DeepCopy()
		// Re-check ownership after accepting an equivalent replacement.
		if !podOwnedByDeployment(ctx, p.Client, pod, sharedUID) {
			return recoveryPointer(fmt.Errorf("source Pod %s has an unexpected controller", pod.Name)), nil
		}
	}
	labelChanged := pod.Labels[model.SlotLabel] != slot
	if pod.Labels[model.SlotLabel] != "" && pod.Labels[model.SlotLabel] != slot {
		return recoveryPointer(fmt.Errorf("source Pod %s already has slot label %q", pod.Name, pod.Labels[model.SlotLabel])), nil
	}
	uidChanged := previous != string(pod.UID)
	if !labelChanged && !uidChanged && adoptString(p, adoptionPendingPodPatch) == "" {
		return nil, nil
	}
	if p.Paused && !transferStarted(p) {
		return &model.Result{Reason: "UpgradePaused", Message: "Source Pod binding is paused before transfer"}, nil
	}
	before := deepCopyMap(adoptionState(p))
	uids[slot] = string(pod.UID)
	markTransferStarted(p)
	adoptionState(p)[adoptionPendingPodPatch] = slot
	setPhase(p, checkpointState{phase: phaseApplyingComponents, reason: "BindingSourcePods", message: slot})
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	if labelChanged {
		if err := p.Writer.Check(ctx); err != nil {
			p.State.Adoption = before
			syncAdoptionStatus(p)
			if saveErr := p.Writer.Save(ctx); saveErr != nil {
				return nil, errors.Join(err, saveErr)
			}
			return nil, err
		}
		base := pod.DeepCopy()
		next := pod.DeepCopy()
		if next.Labels == nil {
			next.Labels = map[string]string{}
		}
		next.Labels[model.SlotLabel] = slot
		if err := p.Client.Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return nil, fmt.Errorf("label source Pod %s/%s for %s: %w", pod.Namespace, pod.Name, slot, err)
		}
		updateObservedPod(p, slot, next)
	}
	delete(adoptionState(p), adoptionPendingPodPatch)
	if err := p.Writer.Save(ctx); err != nil {
		return nil, err
	}
	return nil, nil
}

func verifySourcePodEndpoint(p *model.Pass, slot string, pod *corev1.Pod) *model.Result {
	index := slotIndex(p, slot)
	if index < 0 {
		return &model.Result{Reason: "RecoveryRequired", Message: fmt.Sprintf("unknown source slot %s", slot)}
	}
	observation, ok := p.Observations[index]
	if !ok || observation.PodUID == "" || observation.PodUID != pod.UID {
		return &model.Result{
			Reason:  "WaitingForCentralObservation",
			Message: fmt.Sprintf("waiting for member Service observation to point at source Pod %s for %s", pod.Name, slot),
			After:   2 * time.Second,
		}
	}
	if !observation.Endpoints {
		return &model.Result{
			Reason:  "WaitingForMemberEndpoints",
			Message: fmt.Sprintf("member Service for %s does not select source Pod %s yet", slot, pod.Name),
			After:   2 * time.Second,
		}
	}
	return nil
}

func verifySourceReplacement(p *model.Pass, slot string, binding model.Binding, pod *corev1.Pod) (*model.Result, error) {
	index := slotIndex(p, slot)
	if index < 0 {
		return &model.Result{Reason: "RecoveryRequired", Message: fmt.Sprintf("unknown source slot %s", slot)}, nil
	}
	observation, ok := p.Observations[index]
	if !ok || observation.Standalone && observation.StorageID == "" ||
		!observation.Standalone && (observation.NB.CID == "" || observation.SB.CID == "" || observation.NB.SID == "" || observation.SB.SID == "") {
		return &model.Result{
			Reason:  "WaitingForSourceIdentity",
			Message: fmt.Sprintf("waiting to verify replacement source Pod for %s", slot),
			After:   2 * time.Second,
		}, nil
	}
	if observation.PodUID != "" && observation.PodUID != pod.UID {
		return &model.Result{
			Reason:  "WaitingForSourceIdentity",
			Message: fmt.Sprintf("database observation for %s still points to the replaced Pod", slot),
			After:   2 * time.Second,
		}, nil
	}
	if observationMatchesBinding(observation, binding) {
		return nil, nil
	}
	return recoveryPointer(fmt.Errorf("replacement source Pod for %s changes the recorded database identity or storage", slot)), nil
}

func verifySourcePod(ctx context.Context, p *model.Pass, slot int, binding model.Binding, pod *corev1.Pod) (*model.Result, error) {
	if binding.Address != "" {
		present, _ := podAddressMatch(pod, binding.Address)
		if !present {
			wait := waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod %s has no available address yet", pod.Name))
			return &wait, nil
		}
	}
	if err := verifyPodIdentity(ctx, p, slot, pod); err != nil {
		return nil, fmt.Errorf("source Pod %s identity: %w", pod.Name, err)
	}
	if observation, ok := p.Observations[slot]; ok && !observationMatchesBinding(observation, binding) {
		return nil, fmt.Errorf("source Pod %s database identity or storage differs from %s binding", pod.Name, model.SlotName(slot))
	}
	return nil, nil
}

func observationMatchesBinding(observation model.Observation, binding model.Binding) bool {
	if observation.StorageID != "" && observation.Standalone != binding.Standalone {
		return false
	}
	if observation.NB.CID != "" && binding.NBCID != "" && observation.NB.CID != binding.NBCID {
		return false
	}
	if observation.NB.SID != "" && binding.NBSID != "" && observation.NB.SID != binding.NBSID {
		return false
	}
	if observation.SB.CID != "" && binding.SBCID != "" && observation.SB.CID != binding.SBCID {
		return false
	}
	if observation.SB.SID != "" && binding.SBSID != "" && observation.SB.SID != binding.SBSID {
		return false
	}
	if observation.StorageID != "" && binding.StorageID != "" && observation.StorageID != binding.StorageID {
		return false
	}
	return true
}

func sourceDeployment(ctx context.Context, p *model.Pass) (*appsv1.Deployment, bool, error) {
	deployment := &appsv1.Deployment{}
	err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: sharedDeploymentName}, deployment)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read shared ovn-central Deployment: %w", err)
	}
	expected := sourceSharedUID(p)
	if expected != "" && string(deployment.UID) != expected {
		return nil, false, fmt.Errorf("shared ovn-central Deployment UID changed from %q to %q", expected, deployment.UID)
	}
	return deployment, true, nil
}

func sharedReplicas(deployment *appsv1.Deployment) (int, error) {
	if deployment.Spec.Replicas == nil {
		return 1, nil
	}
	replicas := int(*deployment.Spec.Replicas)
	if replicas < 0 || replicas > 3 {
		return 0, fmt.Errorf("invalid shared ovn-central replica count %d", replicas)
	}
	return replicas, nil
}

func sourcePods(ctx context.Context, p *model.Pass, sharedUID types.UID) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, client.InNamespace(p.Namespace)); err != nil {
		return nil, fmt.Errorf("list Central Pods: %w", err)
	}
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if podOwnedByDeployment(ctx, p.Client, pod, sharedUID) {
			out = append(out, *pod.DeepCopy())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func verifySharedTemplate(p *model.Pass, shared *appsv1.Deployment) error {
	if len(p.State.SharedTemplate) == 0 {
		return errors.New("adoption journal has no verified shared ovn-central template")
	}
	recorded := &appsv1.Deployment{}
	if err := json.Unmarshal(p.State.SharedTemplate, recorded); err != nil {
		return fmt.Errorf("decode recorded shared ovn-central template: %w", err)
	}
	if !equality.Semantic.DeepEqual(recorded.Spec.Template, shared.Spec.Template) {
		return errors.New("shared ovn-central Pod template changed after verified Helm import")
	}
	return nil
}

func podOwnedByDeployment(ctx context.Context, c client.Client, pod *corev1.Pod, deploymentUID types.UID) bool {
	owner := controllerReference(pod.OwnerReferences)
	if owner == nil || owner.Kind != "ReplicaSet" {
		return false
	}
	replicaSet := &appsv1.ReplicaSet{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: owner.Name}, replicaSet); err != nil {
		return false
	}
	if replicaSet.UID != owner.UID {
		return false
	}
	deployment := controllerReference(replicaSet.OwnerReferences)
	return deployment != nil && deployment.Kind == "Deployment" && deployment.UID == deploymentUID
}

func controllerReference(references []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range references {
		if references[i].Controller != nil && *references[i].Controller {
			return &references[i]
		}
	}
	return nil
}

func selectSourcePod(candidates []corev1.Pod) (*corev1.Pod, error) {
	var active []*corev1.Pod
	for i := range candidates {
		pod := &candidates[i]
		if pod.DeletionTimestamp == nil {
			active = append(active, pod)
		}
	}
	switch len(active) {
	case 0:
		return nil, nil
	case 1:
		return active[0], nil
	default:
		return nil, fmt.Errorf("multiple shared ovn-central Pods share Node %q", active[0].Spec.NodeName)
	}
}

func slotForBinding(bindings []model.Binding, binding model.Binding) (int, bool) {
	for i := range bindings {
		if bindings[i].Node == binding.Node && bindings[i].NodeUID == binding.NodeUID {
			return i, true
		}
	}
	return 0, false
}

func slotIndex(p *model.Pass, slot string) int {
	for i := range p.State.Bindings {
		if model.SlotName(i) == slot {
			return i
		}
	}
	return -1
}

func podMountsPath(pod *corev1.Pod, path string) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.HostPath != nil && volume.HostPath.Path == path {
			return true
		}
	}
	return false
}

func sameIP(left, right string) bool {
	a, errA := parseIP(left)
	b, errB := parseIP(right)
	if errA != nil || errB != nil {
		left, right = strings.TrimSpace(left), strings.TrimSpace(right)
		return left != "" && left == right
	}
	return a.Unmap() == b.Unmap()
}

func parseIP(value string) (netip.Addr, error) {
	value = strings.TrimSpace(value)
	value = strings.TrimPrefix(value, "[")
	value = strings.TrimSuffix(value, "]")
	return netip.ParseAddr(value)
}

func sameAddressList(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !sameIP(left[i], right[i]) {
			return false
		}
	}
	return true
}

func podAddressMatch(pod *corev1.Pod, address string) (bool, bool) {
	if pod == nil {
		return false, false
	}
	present, matched := false, false
	check := func(value string) {
		if strings.TrimSpace(value) == "" {
			return
		}
		present = true
		if sameIP(value, address) {
			matched = true
		}
	}
	check(pod.Status.PodIP)
	for i := range pod.Status.PodIPs {
		check(pod.Status.PodIPs[i].IP)
	}
	return present, matched
}

func podHasAddress(pod *corev1.Pod) bool {
	present, _ := podAddressMatch(pod, "")
	return present
}

func updateObservedPod(p *model.Pass, slot string, pod *corev1.Pod) {
	for i := range p.State.Bindings {
		if model.SlotName(i) == slot {
			if p.Pods == nil {
				p.Pods = map[int]*corev1.Pod{}
			}
			p.Pods[i] = pod.DeepCopy()
			return
		}
	}
}

func recoveryResult(err error) model.Result {
	return model.Result{Reason: "RecoveryRequired", Message: err.Error()}
}

func recoveryPointer(err error) *model.Result {
	result := recoveryResult(err)
	return &result
}

func retiredCheckpoint(checkpoint string) bool {
	switch checkpoint {
	case checkpointRetiringShared, checkpointFinalVerification, checkpointCommitted:
		return true
	default:
		return false
	}
}
