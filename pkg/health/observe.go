package health

import (
	"context"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	northboundPort int32 = 6641
	southboundPort int32 = 6642
)

type centralObservation struct {
	// bindings is the last committed topology projected into Installation and
	// Member status. workingBindings is the topology currently used for health
	// checks and member replacement.
	bindings        []model.Binding
	workingBindings []model.Binding
	deployments     map[int]*appsv1.Deployment
	pods            map[int]*corev1.Pod
	observations    map[int]model.Observation
	endpointOK      map[int]bool
	databases       map[int]error
	dbObserved      map[int]bool
}

type slotObservation struct {
	endpoints   bool
	observation model.Observation
	dbErr       error
	dbObserved  bool
}

// Observe reads the live Central resources and database state without issuing
// managed writes. Database probe failures are represented as unhealthy
// observations so reconciliation can still repair independent resources.
func Observe(ctx context.Context, p *model.Pass) error {
	if p == nil || p.Client == nil {
		return errors.New("observe health: missing client")
	}
	if p.Now.IsZero() {
		p.Now = time.Now().UTC()
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	if p.State == nil {
		p.State = model.NewState(p.UID)
	}
	if p.State.Bindings == nil && len(p.Bindings) > 0 {
		p.State.Bindings = append([]model.Binding(nil), p.Bindings...)
	}

	working := workingBindings(p)
	committed := committedBindings(p)
	if len(working) == 0 {
		working = append([]model.Binding(nil), committed...)
	}
	snapshot := &centralObservation{
		bindings:        committed,
		workingBindings: working,
		deployments:     map[int]*appsv1.Deployment{},
		pods:            map[int]*corev1.Pod{},
		observations:    map[int]model.Observation{},
		endpointOK:      map[int]bool{},
		databases:       map[int]error{},
		dbObserved:      map[int]bool{},
	}
	p.Pods = snapshot.pods
	p.Observations = snapshot.observations

	if p.Namespace == "" {
		return errors.New("observe health: missing workload namespace")
	}
	if err := collectCentralState(ctx, p, snapshot); err != nil {
		// A partial list must not retain the previous pass's leader or counts.
		p.Pods, p.Observations = nil, nil
		central := asMap(p.Status["central"])
		for _, field := range []string{"northboundLeader", "southboundLeader", "northboundHealthyMembers", "southboundHealthyMembers"} {
			delete(central, field)
		}
		return err
	}
	projectCentralStatus(p, snapshot.bindings)
	return updateMemberStatuses(ctx, p, snapshot)
}

func workingBindings(p *model.Pass) []model.Binding {
	if p != nil && p.State != nil && len(p.State.Bindings) > 0 {
		return append([]model.Binding(nil), p.State.Bindings...)
	}
	if p != nil && len(p.Bindings) > 0 {
		return append([]model.Binding(nil), p.Bindings...)
	}
	return nil
}

func committedBindings(p *model.Pass) []model.Binding {
	if p != nil && p.State != nil && p.State.Applied != nil && len(p.State.Applied.Bindings) > 0 {
		return append([]model.Binding(nil), p.State.Applied.Bindings...)
	}
	return workingBindings(p)
}

func collectCentralState(ctx context.Context, p *model.Pass, snapshot *centralObservation) error {
	deployments := &appsv1.DeploymentList{}
	if err := p.Client.List(ctx, deployments, client.InNamespace(p.Namespace)); err != nil {
		return fmt.Errorf("list Central Deployments: %w", err)
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := p.Client.List(ctx, replicaSets, client.InNamespace(p.Namespace)); err != nil {
		return fmt.Errorf("list Central ReplicaSets: %w", err)
	}
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, client.InNamespace(p.Namespace)); err != nil {
		return fmt.Errorf("list Central Pods: %w", err)
	}
	slices := &discoveryv1.EndpointSliceList{}
	if err := p.Client.List(ctx, slices, client.InNamespace(p.Namespace)); err != nil {
		return fmt.Errorf("list member EndpointSlices: %w", err)
	}

	deploymentsBySlot, shared := centralDeployments(deployments.Items)
	snapshot.deployments = deploymentsBySlot
	// A shared Deployment supplies source Pods only during Helm migration.
	if p.State.Applied != nil || len(p.State.Adoption) == 0 {
		shared = nil
	} else if shared != nil && !matchesUID(p, "Deployment", shared) {
		return fmt.Errorf("shared Central Deployment %s UID differs from inventory", shared.Name)
	}
	rsByDeployment, podsByReplicaSet := podOwnerIndex(replicaSets.Items, pods.Items)
	slicesByService := endpointSlicesByService(slices.Items)

	for slot := range snapshot.workingBindings {
		binding := snapshot.workingBindings[slot]
		if d := deploymentsBySlot[slot]; d != nil && !matchesUID(p, "Deployment", d) {
			return fmt.Errorf("managed Central Deployment %s UID differs from inventory", d.Name)
		}
		pod := selectCentralPod(slot, binding, deploymentsBySlot, shared, rsByDeployment, podsByReplicaSet)
		if pod != nil {
			snapshot.pods[slot] = pod
		}
		observed, err := observeSlot(ctx, p, slot, pod, slicesByService)
		if err != nil {
			return err
		}
		snapshot.endpointOK[slot] = observed.endpoints
		snapshot.observations[slot] = observed.observation
		snapshot.databases[slot] = observed.dbErr
		snapshot.dbObserved[slot] = observed.dbObserved
	}
	return nil
}

func observeSlot(
	ctx context.Context,
	p *model.Pass,
	slot int,
	pod *corev1.Pod,
	slicesByService map[string][]discoveryv1.EndpointSlice,
) (slotObservation, error) {
	result := slotObservation{}
	service := &corev1.Service{}
	err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(slot)}, service)
	if err != nil && !apierrors.IsNotFound(err) {
		return result, fmt.Errorf("read Central member Service %s: %w", model.CentralName(slot), err)
	}
	var serviceIP string
	if err == nil && service.DeletionTimestamp == nil && matchesUID(p, "Service", service) {
		serviceIP, result.endpoints = verifyMemberService(service, pod, slicesByService[service.Name])
		if service.Spec.Selector[model.SlotLabel] != model.SlotName(slot) ||
			slot < len(p.ServiceIPs) && !sameIP(p.ServiceIPs[slot], serviceIP) {
			result.endpoints = false
		}
	}
	result.observation.Endpoints = result.endpoints
	if pod == nil {
		return result, nil
	}
	result.observation.PodUID = pod.UID
	if p.DB == nil {
		return result, nil
	}
	observed, dbErr := p.DB.Observe(ctx, pod, serviceIP)
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	if dbErr != nil {
		result.dbErr = dbErr
		return result, nil
	}
	if observed.PodUID != "" && observed.PodUID != pod.UID {
		result.dbErr = errors.New("database observation belongs to a different Pod UID")
		return result, nil
	}
	observed.PodUID = pod.UID
	observed.Ready = observed.Ready && podReady(pod)
	observed.Endpoints = result.endpoints
	result.observation = observed
	result.dbObserved = true
	return result, nil
}

func matchesUID(p *model.Pass, kind string, obj client.Object) bool {
	key := model.Key(kind, obj.GetNamespace(), obj.GetName())
	uid := p.State.Inventory[key].UID
	if uid == "" && p.State.Applied == nil {
		uid = p.State.Source[key]
	}
	return uid == "" || uid == obj.GetUID()
}

func centralDeployments(items []appsv1.Deployment) (map[int]*appsv1.Deployment, *appsv1.Deployment) {
	bySlot := map[int]*appsv1.Deployment{}
	var shared *appsv1.Deployment
	for i := range items {
		item := &items[i]
		switch item.Name {
		case "ovn-central":
			shared = item
		case model.CentralName(0):
			bySlot[0] = item
		case model.CentralName(1):
			bySlot[1] = item
		case model.CentralName(2):
			bySlot[2] = item
		}
	}
	return bySlot, shared
}

func podOwnerIndex(replicaSets []appsv1.ReplicaSet, pods []corev1.Pod) (map[types.UID][]*appsv1.ReplicaSet, map[types.UID][]*corev1.Pod) {
	rsByDeployment := map[types.UID][]*appsv1.ReplicaSet{}
	rsUIDs := map[types.UID]bool{}
	for i := range replicaSets {
		rs := &replicaSets[i]
		owner := controllerReference(rs.OwnerReferences)
		if owner == nil || owner.Kind != "Deployment" || owner.UID == "" || rs.UID == "" {
			continue
		}
		rsUIDs[rs.UID] = true
		rsByDeployment[owner.UID] = append(rsByDeployment[owner.UID], rs)
	}
	podsByReplicaSet := map[types.UID][]*corev1.Pod{}
	for i := range pods {
		pod := &pods[i]
		owner := controllerReference(pod.OwnerReferences)
		if owner == nil || owner.Kind != "ReplicaSet" || !rsUIDs[owner.UID] {
			continue
		}
		podsByReplicaSet[owner.UID] = append(podsByReplicaSet[owner.UID], pod)
	}
	return rsByDeployment, podsByReplicaSet
}

func selectCentralPod(
	slot int,
	binding model.Binding,
	deployments map[int]*appsv1.Deployment,
	shared *appsv1.Deployment,
	rsByDeployment map[types.UID][]*appsv1.ReplicaSet,
	podsByReplicaSet map[types.UID][]*corev1.Pod,
) *corev1.Pod {
	if deployment := deployments[slot]; deployment != nil && deployment.DeletionTimestamp == nil {
		pods := deploymentPods(deployment, rsByDeployment, podsByReplicaSet)
		if pod := choosePod(pods, binding); pod != nil {
			return pod
		}
	}
	if shared == nil || shared.DeletionTimestamp != nil {
		return nil
	}
	return choosePod(deploymentPods(shared, rsByDeployment, podsByReplicaSet), binding)
}

func deploymentPods(
	deployment *appsv1.Deployment,
	rsByDeployment map[types.UID][]*appsv1.ReplicaSet,
	podsByReplicaSet map[types.UID][]*corev1.Pod,
) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, rs := range rsByDeployment[deployment.UID] {
		pods = append(pods, podsByReplicaSet[rs.UID]...)
	}
	return pods
}

func choosePod(pods []*corev1.Pod, binding model.Binding) *corev1.Pod {
	var selected *corev1.Pod
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || pod.UID == "" || binding.Node == "" || pod.Spec.NodeName != binding.Node {
			continue
		}
		if selected != nil {
			// Central uses Recreate. Two live Pods on one binding cannot
			// establish which process has exclusive access to its storage.
			return nil
		}
		selected = pod
	}
	return selected
}

func podMatchesAddress(pod *corev1.Pod, address string) bool {
	if pod == nil || canonicalIP(address) == "" {
		return false
	}
	for _, ip := range pod.Status.PodIPs {
		if sameIP(ip.IP, address) {
			return true
		}
	}
	return sameIP(pod.Status.PodIP, address)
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

func endpointSlicesByService(items []discoveryv1.EndpointSlice) map[string][]discoveryv1.EndpointSlice {
	indexed := map[string][]discoveryv1.EndpointSlice{}
	for _, slice := range items {
		name := slice.Labels[discoveryv1.LabelServiceName]
		if name != "" {
			indexed[name] = append(indexed[name], slice)
		}
	}
	return indexed
}

func verifyMemberService(service *corev1.Service, pod *corev1.Pod, slices []discoveryv1.EndpointSlice) (string, bool) {
	if service == nil {
		return "", false
	}
	serviceIP, validIP := memberServiceIP(service)
	if !validIP || service.Spec.Type != "" && service.Spec.Type != corev1.ServiceTypeClusterIP || !serviceHasPorts(service) || !podReady(pod) {
		return serviceIP, false
	}
	if pod == nil || !selectorMatchesPod(service.Spec.Selector, pod.Labels) {
		return serviceIP, false
	}
	family := addressFamily(serviceIP)
	podAddresses := podAddressSet(pod, discoveryv1.AddressType(family))
	if len(podAddresses) == 0 {
		return serviceIP, false
	}

	type readyBackend struct {
		endpoint discoveryv1.Endpoint
		hasPorts bool
	}
	var ready []readyBackend
	for i := range slices {
		slice := &slices[i]
		if slice.DeletionTimestamp != nil || slice.AddressType != discoveryv1.AddressType(family) {
			continue
		}
		if owner := controllerReference(slice.OwnerReferences); owner != nil && (owner.Kind != "Service" || owner.UID != service.UID) {
			continue
		}
		hasPorts := sliceHasPorts(slice, northboundPort, southboundPort)
		for _, endpoint := range slice.Endpoints {
			if endpointReady(endpoint) {
				ready = append(ready, readyBackend{endpoint: endpoint, hasPorts: hasPorts})
			}
		}
	}
	if len(ready) != 1 {
		return serviceIP, false
	}
	if !ready[0].hasPorts || !endpointMatchesPod(ready[0].endpoint, pod, podAddresses) {
		return serviceIP, false
	}
	return serviceIP, true
}

func selectorMatchesPod(selector, labels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for key, value := range selector {
		if got, found := labels[key]; !found || got != value {
			return false
		}
	}
	return true
}

func memberServiceIP(service *corev1.Service) (string, bool) {
	if service == nil {
		return "", false
	}
	primary := canonicalIP(service.Spec.ClusterIP)
	if primary == "" || service.Spec.ClusterIP == corev1.ClusterIPNone {
		return "", false
	}
	if len(service.Spec.ClusterIPs) == 0 {
		return primary, true
	}
	matchesPrimary := false
	family := addressFamily(primary)
	for _, value := range service.Spec.ClusterIPs {
		ip := canonicalIP(value)
		if ip == "" || value == corev1.ClusterIPNone || addressFamily(ip) != family {
			return "", false
		}
		if ip == primary {
			matchesPrimary = true
		}
	}
	if !matchesPrimary {
		return "", false
	}
	return primary, true
}

func serviceHasPorts(service *corev1.Service) bool {
	if service == nil {
		return false
	}
	nb, sb := false, false
	for _, port := range service.Spec.Ports {
		if port.Protocol != "" && port.Protocol != corev1.ProtocolTCP || port.TargetPort.StrVal != "" || port.TargetPort.IntVal != 0 && port.TargetPort.IntVal != port.Port {
			continue
		}
		switch port.Port {
		case northboundPort:
			nb = true
		case southboundPort:
			sb = true
		}
	}
	return nb && sb
}

func podAddressSet(pod *corev1.Pod, family discoveryv1.AddressType) map[string]bool {
	addresses := map[string]bool{}
	if pod == nil {
		return addresses
	}
	add := func(value string) {
		ip := canonicalIP(value)
		if ip != "" && addressFamily(ip) == string(family) {
			addresses[ip] = true
		}
	}
	for _, podIP := range pod.Status.PodIPs {
		add(podIP.IP)
	}
	add(pod.Status.PodIP)
	return addresses
}

func sliceHasPorts(slice *discoveryv1.EndpointSlice, ports ...int32) bool {
	if slice == nil {
		return false
	}
	found := map[int32]bool{}
	for _, port := range slice.Ports {
		if port.Port == nil || (port.Protocol != nil && *port.Protocol != corev1.ProtocolTCP) {
			continue
		}
		for _, wanted := range ports {
			if *port.Port == wanted {
				found[wanted] = true
			}
		}
	}
	for _, wanted := range ports {
		if !found[wanted] {
			return false
		}
	}
	return true
}

func endpointReady(endpoint discoveryv1.Endpoint) bool {
	return endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready && (endpoint.Conditions.Terminating == nil || !*endpoint.Conditions.Terminating)
}

func endpointMatchesPod(endpoint discoveryv1.Endpoint, pod *corev1.Pod, podAddresses map[string]bool) bool {
	if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" || endpoint.TargetRef.UID != pod.UID {
		return false
	}
	if len(endpoint.Addresses) == 0 {
		return false
	}
	for _, raw := range endpoint.Addresses {
		address := canonicalIP(raw)
		if address == "" || !podAddresses[address] {
			return false
		}
	}
	return true
}
