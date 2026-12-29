package adoption

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func verifyPreparation(ctx context.Context, p *model.Pass) (model.Result, error) {
	if res, err := verifyMemberServices(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if res, err := verifySourcePopulation(ctx, p); err != nil || !res.Done {
		return res, err
	}
	for i := range p.State.Bindings {
		slot := model.SlotName(i)
		if containsString(completedMembers(p), slot) {
			if res, err := verifyDedicatedMember(ctx, p, i); err != nil || !res.Done {
				return res, err
			}
			continue
		}
		if res, err := verifySourceMember(ctx, p, i); err != nil || !res.Done {
			return res, err
		}
	}
	if res, err := verifyVoterGroups(p); err != nil || !res.Done {
		return res, err
	}
	return model.Result{Done: true}, nil
}

func verifySourcePopulation(ctx context.Context, p *model.Pass) (model.Result, error) {
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryResult(err), nil
	}
	if !found {
		return recoveryResult(errors.New("shared ovn-central Deployment is missing before transfer")), nil
	}
	replicas, err := sharedReplicas(shared)
	if err != nil {
		return recoveryResult(err), nil
	}
	remaining := len(p.State.Bindings) - len(completedMembers(p))
	if replicas != remaining {
		return recoveryResult(fmt.Errorf("shared ovn-central replicas %d do not match %d remaining members", replicas, remaining)), nil
	}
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
			return waitResult("WaitingForSource", fmt.Sprintf("source Pod %s is terminating", pod.Name)), nil
		}
		if pod.Spec.NodeName == "" {
			return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod %s is not bound to a Node", pod.Name)), nil
		}
		if !knownNodes[pod.Spec.NodeName] {
			return recoveryResult(fmt.Errorf("source Pod %s is scheduled on unexpected Node %s", pod.Name, pod.Spec.NodeName)), nil
		}
		if _, exists := active[pod.Spec.NodeName]; exists {
			return recoveryResult(fmt.Errorf("multiple shared ovn-central Pods occupy Node %s", pod.Spec.NodeName)), nil
		}
		active[pod.Spec.NodeName] = *pod
	}
	if len(active) != remaining {
		return waitResult("WaitingForSource", fmt.Sprintf("shared ovn-central has %d active Pods, want %d", len(active), remaining)), nil
	}
	for i, binding := range p.State.Bindings {
		slot := model.SlotName(i)
		_, exists := active[binding.Node]
		completed := containsString(completedMembers(p), slot)
		if completed && exists {
			return recoveryResult(fmt.Errorf("source Pod still occupies completed slot %s", slot)), nil
		}
		if !completed && !exists {
			return waitResult("WaitingForSource", fmt.Sprintf("source Pod for %s is not present on %s", slot, binding.Node)), nil
		}
	}
	return model.Result{Done: true}, nil
}

func verifySourceMember(ctx context.Context, p *model.Pass, index int) (model.Result, error) {
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil || !found {
		if err != nil {
			return recoveryResult(err), nil
		}
		return recoveryResult(errors.New("shared ovn-central is missing")), nil
	}
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return model.Result{}, err
	}
	binding := p.State.Bindings[index]
	slot := model.SlotName(index)
	var pod *corev1.Pod
	for i := range pods {
		candidate := &pods[i]
		if candidate.Spec.NodeName != binding.Node || candidate.DeletionTimestamp != nil {
			continue
		}
		if pod != nil {
			return recoveryResult(fmt.Errorf("multiple source Pods occupy %s", slot)), nil
		}
		pod = candidate
	}
	if pod == nil {
		return waitResult("WaitingForSource", fmt.Sprintf("source Pod for %s is not active", slot)), nil
	}
	if label := pod.Labels[model.SlotLabel]; label == "" {
		return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod for %s is not bound to its slot", slot)), nil
	} else if label != slot {
		return recoveryResult(fmt.Errorf("source Pod %s has slot label %q, expected %q", pod.Name, label, slot)), nil
	}
	if wait, err := verifySourcePod(ctx, p, index, binding, pod); err != nil {
		return recoveryResult(err), nil
	} else if wait != nil {
		return *wait, nil
	}
	if old := mapString(sourcePodUIDMap(p), slot); old != "" && old != string(pod.UID) {
		return recoveryResult(fmt.Errorf("source Pod UID for %s changed from %s to %s without rebinding", slot, old, pod.UID)), nil
	}
	if !podReady(pod) {
		return waitResult("WaitingForCentralReady", fmt.Sprintf("source %s is not Ready", slot)), nil
	}
	observation, ok := p.Observations[index]
	if !ok {
		return waitResult("WaitingForCentralObservation", fmt.Sprintf("Central observation for %s is not available", slot)), nil
	}
	if !observation.Ready {
		return waitResult("WaitingForCentralReady", fmt.Sprintf("source %s is not Ready", slot)), nil
	}
	if !observation.Endpoints {
		return waitResult("WaitingForMemberEndpoints", fmt.Sprintf("member Service for %s does not select the source Pod", slot)), nil
	}
	if !observation.Clients {
		return waitResult("WaitingForClients", fmt.Sprintf("waiting for successful NB and SB reads through the member Service for %s", slot)), nil
	}
	if !observation.Synced {
		return waitResult("WaitingForDatabaseSync", fmt.Sprintf("%s NB and SB are not synchronized", slot)), nil
	}
	if observation.PodUID != pod.UID {
		return waitResult("WaitingForCentralObservation", fmt.Sprintf("observation for %s still points to another Pod", slot)), nil
	}
	if err := verifyMemberDatabase(observation, binding); err != nil {
		return recoveryResult(err), nil
	}
	return model.Result{Done: true}, nil
}

func verifyDedicatedMember(ctx context.Context, p *model.Pass, index int) (model.Result, error) {
	slot := model.SlotName(index)
	deployment := &appsv1.Deployment{}
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(index)}, deployment); err != nil {
		if apierrors.IsNotFound(err) {
			return waitResult("WaitingForDedicatedCentral", fmt.Sprintf("dedicated Deployment for %s is not created", slot)), nil
		}
		return model.Result{}, err
	}
	if !installationControllerOwner(deployment.OwnerReferences, p.UID) {
		return recoveryResult(fmt.Errorf("dedicated Deployment %s is not controlled by this Installation", deployment.Name)), nil
	}
	recordedUID := mapString(dedicatedUIDMap(p), slot)
	if recordedUID == "" {
		recordedUID = string(inventoryUID(p, "Deployment", p.Namespace, model.CentralName(index)))
	}
	if recordedUID != "" && recordedUID != string(deployment.UID) {
		if !transferStarted(p) {
			return recoveryResult(fmt.Errorf("dedicated Deployment UID for %s changed before transfer", slot)), nil
		}
		recordedUID = string(deployment.UID)
	}
	if deployment.UID == "" {
		return recoveryResult(fmt.Errorf("dedicated Deployment %s has no UID", deployment.Name)), nil
	}
	if recordedUID == "" {
		recordedUID = string(deployment.UID)
	}
	dedicatedUIDMap(p)[slot] = recordedUID
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 1 {
		return waitResult("WaitingForDedicatedCentral", fmt.Sprintf("%s desired replicas are not 1", model.CentralName(index))), nil
	}
	if deployment.Generation != 0 && deployment.Status.ObservedGeneration < deployment.Generation {
		return waitResult("WaitingForDedicatedCentral", fmt.Sprintf("%s rollout has not been observed", model.CentralName(index))), nil
	}
	if deployment.Status.UpdatedReplicas < 1 || deployment.Status.ReadyReplicas < 1 || deployment.Status.AvailableReplicas < 1 {
		return waitResult("WaitingForDedicatedCentral", fmt.Sprintf("%s is not ready", model.CentralName(index))), nil
	}
	pod, res, err := dedicatedPod(ctx, p, index, deployment.UID)
	if err != nil || !res.Done {
		return res, err
	}
	for _, recorded := range []map[string]any{sourcePodUIDMap(p), originalSourcePodUIDMap(p)} {
		if old := mapString(recorded, slot); old != "" && old == string(pod.UID) {
			return recoveryResult(fmt.Errorf("dedicated %s still uses a recorded source Pod UID %s", slot, old)), nil
		}
	}
	if err := verifyPodIdentity(ctx, p, index, pod); err != nil {
		return recoveryResult(err), nil
	}
	if !podReady(pod) {
		return waitResult("WaitingForCentralReady", fmt.Sprintf("dedicated %s is not Ready", slot)), nil
	}
	observation, ok := p.Observations[index]
	if !ok {
		return waitResult("WaitingForCentralObservation", fmt.Sprintf("Central observation for %s is not available", slot)), nil
	}
	if observation.PodUID != pod.UID {
		return waitResult("WaitingForCentralObservation", fmt.Sprintf("observation for %s still points to another Pod", slot)), nil
	}
	if !observation.Ready {
		return waitResult("WaitingForCentralReady", fmt.Sprintf("dedicated %s observation is not Ready", slot)), nil
	}
	if !observation.Endpoints {
		return waitResult("WaitingForMemberEndpoints", fmt.Sprintf("member Service for %s does not select the dedicated Pod", slot)), nil
	}
	if !observation.Clients {
		return waitResult("WaitingForClients", fmt.Sprintf("waiting for successful NB and SB reads through the member Service for %s", slot)), nil
	}
	if !observation.Synced {
		return waitResult("WaitingForDatabaseSync", fmt.Sprintf("%s NB and SB are not synchronized", slot)), nil
	}
	if err := verifyMemberDatabase(observation, p.State.Bindings[index]); err != nil {
		return recoveryResult(err), nil
	}
	return model.Result{Done: true}, nil
}

func dedicatedPod(ctx context.Context, p *model.Pass, index int, deploymentUID types.UID) (*corev1.Pod, model.Result, error) {
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, client.InNamespace(p.Namespace)); err != nil {
		return nil, model.Result{}, err
	}
	slot := model.SlotName(index)
	var matched *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || !podOwnedByDeployment(ctx, p.Client, pod, deploymentUID) {
			continue
		}
		if matched != nil {
			return nil, recoveryResult(fmt.Errorf("multiple dedicated Pods occupy %s", slot)), nil
		}
		matched = pod
	}
	if matched == nil {
		return nil, waitResult("WaitingForDedicatedCentral", fmt.Sprintf("dedicated Pod for %s is not ready", slot)), nil
	}
	if matched.Labels[model.SlotLabel] != slot {
		return nil, waitResult("WaitingForMemberEndpoints", fmt.Sprintf("dedicated Pod for %s lacks its slot label", slot)), nil
	}
	return matched, model.Result{Done: true}, nil
}

func verifyPodIdentity(ctx context.Context, p *model.Pass, index int, pod *corev1.Pod) error {
	binding := p.State.Bindings[index]
	if binding.Node != "" && pod.Spec.NodeName != binding.Node {
		return fmt.Errorf("pod %s is on Node %q, expected %q", pod.Name, pod.Spec.NodeName, binding.Node)
	}
	node := &corev1.Node{}
	if err := p.Client.Get(ctx, client.ObjectKey{Name: binding.Node}, node); err != nil {
		return fmt.Errorf("read Node %s: %w", binding.Node, err)
	}
	if binding.NodeUID != "" && node.UID != binding.NodeUID {
		return fmt.Errorf("node %s UID changed", binding.Node)
	}
	if binding.StoragePath != "" && !podMountsPath(pod, binding.StoragePath) {
		return fmt.Errorf("pod %s does not mount recorded Central path %s", pod.Name, binding.StoragePath)
	}
	if binding.Address != "" {
		if present, matches := podAddressMatch(pod, binding.Address); present && !matches {
			return fmt.Errorf("pod %s has no address matching binding %s", pod.Name, binding.Address)
		}
	}
	return nil
}

func memberServiceReady(service *corev1.Service) bool {
	return service.Spec.ClusterIP != "" && service.Spec.ClusterIP != corev1.ClusterIPNone
}

func verifyNonCentralWorkloads(ctx context.Context, p *model.Pass) (model.Result, error) {
	keys := make([]string, 0, len(p.State.Inventory))
	for key := range p.State.Inventory {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry := p.State.Inventory[key]
		if entry.Kind != "Deployment" && entry.Kind != "DaemonSet" {
			continue
		}
		if strings.HasPrefix(entry.Name, "ovn-central") {
			continue
		}
		switch entry.Kind {
		case "Deployment":
			deployment := &appsv1.Deployment{}
			if err := p.Client.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, deployment); err != nil {
				if apierrors.IsNotFound(err) {
					return waitResult("WaitingForComponents", fmt.Sprintf("%s is not created", entry.Name)), nil
				}
				return model.Result{}, err
			}
			if !deploymentReady(deployment) {
				return waitResult("WaitingForComponents", fmt.Sprintf("%s rollout is not complete", entry.Name)), nil
			}
		case "DaemonSet":
			daemonSet := &appsv1.DaemonSet{}
			if err := p.Client.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, daemonSet); err != nil {
				if apierrors.IsNotFound(err) {
					return waitResult("WaitingForComponents", fmt.Sprintf("%s is not created", entry.Name)), nil
				}
				return model.Result{}, err
			}
			if !daemonSetReady(daemonSet) {
				return waitResult("WaitingForComponents", fmt.Sprintf("%s rollout is not complete", entry.Name)), nil
			}
		}
	}
	return model.Result{Done: true}, nil
}

func deploymentReady(deployment *appsv1.Deployment) bool {
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	if desired == 0 {
		return true
	}
	if deployment.Generation != 0 && deployment.Status.ObservedGeneration < deployment.Generation {
		return false
	}
	return deployment.Status.UpdatedReplicas >= desired &&
		deployment.Status.ReadyReplicas >= desired &&
		deployment.Status.AvailableReplicas >= desired
}

func daemonSetReady(daemonSet *appsv1.DaemonSet) bool {
	if daemonSet.Generation != 0 && daemonSet.Status.ObservedGeneration < daemonSet.Generation {
		return false
	}
	return daemonSet.Status.DesiredNumberScheduled > 0 &&
		daemonSet.Status.UpdatedNumberScheduled >= daemonSet.Status.DesiredNumberScheduled &&
		daemonSet.Status.NumberReady >= daemonSet.Status.DesiredNumberScheduled &&
		daemonSet.Status.NumberAvailable >= daemonSet.Status.DesiredNumberScheduled
}

func verifyVoterGroups(p *model.Pass) (model.Result, error) {
	if model.Standalone(p.State.Bindings) {
		if !p.Observations[0].StandaloneHealthy(p.State.Bindings[0]) {
			return waitResult("WaitingForCentralReady", "waiting for healthy standalone NB and SB on the original storage"), nil
		}
		return model.Result{Done: true}, nil
	}
	expected := len(p.State.Bindings)
	for _, database := range []string{"northbound", "southbound"} {
		connected, caughtUp, leaders := 0, 0, 0
		for i := range expected {
			observation, ok := p.Observations[i]
			if !ok {
				continue
			}
			db := observation.NB
			if database == "southbound" {
				db = observation.SB
			}
			if db.Connected {
				connected++
			}
			if db.CaughtUp {
				caughtUp++
			}
			if strings.EqualFold(strings.TrimSpace(db.Role), "leader") {
				leaders++
			}
		}
		if connected != expected || caughtUp != expected {
			return waitResult("WaitingForDatabaseQuorum", fmt.Sprintf("%s database has %d/%d connected and %d/%d caught-up voters", database, connected, expected, caughtUp, expected)), nil
		}
		if leaders != 1 {
			return waitResult("WaitingForDatabaseLeader", fmt.Sprintf("%s database has %d leaders", database, leaders)), nil
		}
	}
	return model.Result{Done: true}, nil
}

func verifyMemberDatabase(observation model.Observation, binding model.Binding) error {
	if binding.Standalone || observation.Standalone {
		if !observation.StandaloneHealthy(binding) {
			return fmt.Errorf("standalone databases on %s are unavailable or do not match the recorded storage", binding.Node)
		}
		return nil
	}
	if !observation.NB.Connected || !observation.SB.Connected {
		return fmt.Errorf("NB or SB connection is unavailable on %s", binding.Node)
	}
	if !observation.NB.CaughtUp || !observation.SB.CaughtUp {
		return fmt.Errorf("NB or SB has not caught up on %s", binding.Node)
	}
	if !sameDatabaseIdentifier(observation.NB.CID, binding.NBCID) || !sameDatabaseIdentifier(observation.NB.SID, binding.NBSID) {
		return fmt.Errorf("NB identity differs from %s binding", binding.Node)
	}
	if !sameDatabaseIdentifier(observation.SB.CID, binding.SBCID) || !sameDatabaseIdentifier(observation.SB.SID, binding.SBSID) {
		return fmt.Errorf("SB identity differs from %s binding", binding.Node)
	}
	if observation.StorageID != "" && binding.StorageID != "" && observation.StorageID != binding.StorageID {
		return fmt.Errorf("storage identity differs from %s binding", binding.Node)
	}
	if binding.Address != "" {
		if err := verifyDatabaseMemberAddress("NB", observation.NB, binding.Address); err != nil {
			return fmt.Errorf("%w on %s", err, binding.Node)
		}
		if err := verifyDatabaseMemberAddress("SB", observation.SB, binding.Address); err != nil {
			return fmt.Errorf("%w on %s", err, binding.Node)
		}
	}
	return nil
}

func sameDatabaseIdentifier(left, right string) bool {
	return strings.EqualFold(strings.TrimSpace(left), strings.TrimSpace(right))
}

func verifyDatabaseMemberAddress(label string, database model.Database, address string) error {
	if database.SID == "" || len(database.Members) == 0 {
		return fmt.Errorf("%s member mapping for %s is unavailable", label, database.SID)
	}
	mapped := ""
	found := false
	if value, ok := database.Members[database.SID]; ok {
		mapped, found = value, true
	} else {
		for sid, value := range database.Members {
			if strings.EqualFold(sid, database.SID) {
				mapped, found = value, true
				break
			}
		}
	}
	if !found {
		return fmt.Errorf("%s member mapping does not contain %s", label, database.SID)
	}
	if !sameIP(mapped, address) {
		return fmt.Errorf("%s member %s maps to %s instead of %s", label, database.SID, mapped, address)
	}
	return nil
}

func verifyMemberServices(ctx context.Context, p *model.Pass) (model.Result, error) {
	changed := false
	if len(p.ServiceIPs) != len(p.State.Bindings) {
		p.ServiceIPs = make([]string, len(p.State.Bindings))
		changed = true
	}
	for i := range p.State.Bindings {
		slot := model.SlotName(i)
		name := model.CentralName(i)
		service := &corev1.Service{}
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, service); err != nil {
			if apierrors.IsNotFound(err) {
				return waitResult("WaitingForMemberServices", fmt.Sprintf("member Service %s is not created", name)), nil
			}
			return model.Result{}, err
		}
		if service.DeletionTimestamp != nil {
			return waitResult("WaitingForMemberServices", fmt.Sprintf("member Service %s is terminating", name)), nil
		}
		if !memberServiceReady(service) || !memberServicePortsReady(service) || service.Spec.Selector[model.SlotLabel] != slot {
			return waitResult("WaitingForMemberServices", fmt.Sprintf("member Service %s has no usable ClusterIP, ClusterIP ports or %s selector", name, slot)), nil
		}
		expectedSource := p.State.Source[model.Key("Service", p.Namespace, name)]
		recordedUID := mapString(serviceUIDMap(p), slot)
		if recordedUID == "" && expectedSource != "" {
			recordedUID = string(expectedSource)
		}
		if recordedUID != "" && recordedUID != string(service.UID) {
			if !transferStarted(p) {
				return recoveryResult(fmt.Errorf("member Service %s UID changed before transfer from %s to %s", name, recordedUID, service.UID)), nil
			}
			if !installationControllerOwner(service.OwnerReferences, p.UID) {
				return recoveryResult(fmt.Errorf("member Service %s was replaced by a resource outside this Installation", name)), nil
			}
			adoptionState(p)["message"] = fmt.Sprintf("recorded recreated member Service %s with UID %s", name, service.UID)
			changed = true
		}
		expectedIP := mapString(serviceIPMap(p), slot)
		if expectedIP != "" && expectedIP != service.Spec.ClusterIP {
			if recordedUID == string(service.UID) {
				return recoveryResult(fmt.Errorf("member Service %s ClusterIP changed from %s to %s", name, expectedIP, service.Spec.ClusterIP)), nil
			}
			if !transferStarted(p) || !installationControllerOwner(service.OwnerReferences, p.UID) {
				return recoveryResult(fmt.Errorf("member Service %s ClusterIP changed without an authorized recreate", name)), nil
			}
			adoptionState(p)["message"] = fmt.Sprintf("member Service %s was recreated with ClusterIP %s", name, service.Spec.ClusterIP)
			changed = true
		}
		if mapString(serviceUIDMap(p), slot) != string(service.UID) {
			serviceUIDMap(p)[slot] = string(service.UID)
			changed = true
		}
		if mapString(serviceIPMap(p), slot) != service.Spec.ClusterIP {
			serviceIPMap(p)[slot] = service.Spec.ClusterIP
			changed = true
		}
		if p.ServiceIPs[i] != service.Spec.ClusterIP {
			p.ServiceIPs[i] = service.Spec.ClusterIP
			changed = true
		}
	}
	if changed {
		syncAdoptionStatus(p)
		if p.Writer != nil {
			if err := p.Writer.Save(ctx); err != nil {
				return model.Result{}, err
			}
		}
	}
	return model.Result{Done: true, Changed: changed}, nil
}

func memberServicePortsReady(service *corev1.Service) bool {
	nb, sb := false, false
	for _, port := range service.Spec.Ports {
		if port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
			continue
		}
		switch port.Port {
		case 6641:
			nb = true
		case 6642:
			sb = true
		}
	}
	return nb && sb
}

func verifyLayout(ctx context.Context, p *model.Pass) (model.Result, error) {
	if res, err := verifyMemberServices(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if res, err := verifyNonCentralWorkloads(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if res, err := ensureStagedDeploymentCounts(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	for i := range p.State.Bindings {
		if res, err := verifyDedicatedMember(ctx, p, i); err != nil || !res.Done {
			return res, err
		}
	}
	if res, err := ensureStagedDeployments(ctx, p); err != nil {
		if needsRecovery(err) {
			return recoveryFailure(p, err), nil
		}
		return model.Result{}, err
	} else if !res.Done {
		return res, nil
	}
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryResult(err), nil
	}
	if found {
		replicas, err := sharedReplicas(shared)
		if err != nil {
			return recoveryResult(err), nil
		}
		if replicas != 0 || shared.Status.Replicas != 0 || shared.Status.ReadyReplicas != 0 || shared.Status.AvailableReplicas != 0 {
			return waitResult("WaitingForSourceRetirement", "shared ovn-central still has replicas"), nil
		}
		if shared.Generation != 0 && shared.Status.ObservedGeneration < shared.Generation {
			return waitResult("WaitingForSourceRetirement", "shared ovn-central scale to zero has not been observed"), nil
		}
		pods, err := sourcePods(ctx, p, shared.GetUID())
		if err != nil {
			return model.Result{}, err
		}
		if len(pods) != 0 {
			return waitResult("WaitingForSourceRetirement", "shared ovn-central still owns Pods"), nil
		}
	}
	if res, err := verifyVoterGroups(p); err != nil || !res.Done {
		return res, err
	}
	return model.Result{Done: true}, nil
}

func verifyMigrationSet(ctx context.Context, p *model.Pass, current int) (model.Result, error) {
	if current < 0 || current >= len(p.State.Bindings) {
		return recoveryResult(fmt.Errorf("invalid current Central slot %d", current)), nil
	}
	if res, err := verifyMemberServices(ctx, p); err != nil || !res.Done {
		return res, err
	}
	shared, found, err := sourceDeployment(ctx, p)
	if err != nil {
		return recoveryResult(err), nil
	}
	if !found {
		return recoveryResult(errors.New("shared ovn-central is missing while verifying a transferred member")), nil
	}
	replicas, err := sharedReplicas(shared)
	if err != nil {
		return recoveryResult(err), nil
	}
	completed := completedMembers(p)
	currentSlot := model.SlotName(current)
	if containsString(completed, currentSlot) {
		return recoveryResult(fmt.Errorf("current member %s is already marked completed", currentSlot)), nil
	}
	expectedSource := len(p.State.Bindings) - len(completed) - 1
	if replicas != expectedSource {
		return recoveryResult(fmt.Errorf("shared ovn-central replicas %d do not match %d remaining source members", replicas, expectedSource)), nil
	}
	pods, err := sourcePods(ctx, p, shared.GetUID())
	if err != nil {
		return model.Result{}, err
	}
	bindingIndex := make(map[string]int, len(p.State.Bindings))
	for i, binding := range p.State.Bindings {
		bindingIndex[binding.Node] = i
	}
	active := make(map[string]corev1.Pod, len(pods))
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil {
			return waitResult("WaitingForSource", fmt.Sprintf("source Pod %s is terminating", pod.Name)), nil
		}
		if pod.Spec.NodeName == "" {
			return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod %s is not bound to a Node", pod.Name)), nil
		}
		index, known := bindingIndex[pod.Spec.NodeName]
		if !known {
			return recoveryResult(fmt.Errorf("source Pod %s is scheduled on unexpected Node %s", pod.Name, pod.Spec.NodeName)), nil
		}
		if _, duplicate := active[pod.Spec.NodeName]; duplicate {
			return recoveryResult(fmt.Errorf("multiple source Pods occupy Node %s", pod.Spec.NodeName)), nil
		}
		slot := model.SlotName(index)
		if index == current || containsString(completed, slot) {
			return recoveryResult(fmt.Errorf("source Pod %s remains on transferred slot %s", pod.Name, slot)), nil
		}
		active[pod.Spec.NodeName] = *pod
	}
	if len(active) != expectedSource {
		return waitResult("WaitingForSource", fmt.Sprintf("shared ovn-central has %d active source Pods, want %d", len(active), expectedSource)), nil
	}
	for i, binding := range p.State.Bindings {
		slot := model.SlotName(i)
		if i == current || containsString(completed, slot) {
			if res, err := verifyDedicatedMember(ctx, p, i); err != nil || !res.Done {
				return res, err
			}
			continue
		}
		pod, present := active[binding.Node]
		if !present {
			return waitResult("WaitingForSource", fmt.Sprintf("source Pod for %s is not present on %s", slot, binding.Node)), nil
		}
		if pod.Labels[model.SlotLabel] != slot {
			return waitResult("WaitingForSourceBinding", fmt.Sprintf("source Pod %s for %s lacks its slot label", pod.Name, slot)), nil
		}
		if res, err := verifySourceMember(ctx, p, i); err != nil || !res.Done {
			return res, err
		}
	}
	if res, err := verifyVoterGroups(p); err != nil || !res.Done {
		return res, err
	}
	return model.Result{Done: true}, nil
}

func verifyPodReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func podReady(pod *corev1.Pod) bool {
	return podHasAddress(pod) && verifyPodReady(pod)
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
