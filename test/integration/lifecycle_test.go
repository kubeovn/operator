//go:build integration

package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const lifecycleTimeout = 90 * time.Second

type lifecycleDatabase struct {
	mu           sync.Mutex
	inspectCalls map[string]int
}

func newLifecycleDatabase() *lifecycleDatabase {
	return &lifecycleDatabase{inspectCalls: map[string]int{}}
}

func (d *lifecycleDatabase) Observe(_ context.Context, pod *corev1.Pod, serviceIP string) (model.Observation, error) {
	if pod == nil {
		return model.Observation{}, errors.New("observe Central database: Pod is nil")
	}
	if serviceIP == "" {
		return model.Observation{}, errors.New("observe Central database: member Service has no ClusterIP")
	}
	address := pod.Status.PodIP
	if address == "" && len(pod.Status.PodIPs) > 0 {
		address = pod.Status.PodIPs[0].IP
	}
	if address == "" {
		return model.Observation{}, fmt.Errorf("observe Central database: Pod %s/%s has no address", pod.Namespace, pod.Name)
	}
	if env := lifecyclePodEnv(pod); env["NODE_IPS"] != address {
		return model.Observation{}, fmt.Errorf("expected a single local address %s, got %q", address, env["NODE_IPS"])
	}
	var storagePath string
	for _, volume := range pod.Spec.Volumes {
		if volume.Name == "host-config-ovn" && volume.HostPath != nil {
			storagePath = volume.HostPath.Path
			break
		}
	}
	if storagePath == "" {
		return model.Observation{}, fmt.Errorf("observe Central database: Pod %s/%s has no OVN HostPath", pod.Namespace, pod.Name)
	}
	return model.Observation{
		Standalone:  true,
		NB:          model.Database{Connected: true},
		SB:          model.Database{Connected: true},
		StoragePath: storagePath,
		PodUID:      pod.UID,
		Ready:       true,
		Clients:     true,
		Synced:      true,
	}, nil
}

func (d *lifecycleDatabase) Inspect(_ context.Context, _ string, binding model.Binding) (model.Host, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inspectCalls[binding.Node]++
	return model.Host{Clean: true, Idle: true}, nil
}

func (d *lifecycleDatabase) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return errors.New("fresh lifecycle must not remove database members")
}

func lifecyclePodEnv(pod *corev1.Pod) map[string]string {
	env := map[string]string{}
	for _, container := range pod.Spec.Containers {
		for _, item := range container.Env {
			if item.Value != "" {
				env[item.Name] = item.Value
			}
		}
	}
	return env
}

type lifecycleSimulator struct {
	client client.Client
	node   string
	nodeIP string
}

func newLifecycleSimulator(c client.Client) *lifecycleSimulator {
	return &lifecycleSimulator{client: c, node: workflowNodeName, nodeIP: workflowNodeIP}
}

func (s *lifecycleSimulator) advance(ctx context.Context) error {
	if err := s.ensureNetwork(ctx); err != nil {
		return err
	}
	if err := s.advanceDeployments(ctx); err != nil {
		return err
	}
	if err := s.advanceDaemonSets(ctx); err != nil {
		return err
	}
	return s.advanceEndpoints(ctx)
}

func (s *lifecycleSimulator) ensureNetwork(ctx context.Context) error {
	for _, name := range []string{"vpcs.kubeovn.io", "subnets.kubeovn.io"} {
		var crd apiextensionsv1.CustomResourceDefinition
		if err := s.client.Get(ctx, client.ObjectKey{Name: name}, &crd); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		if !established {
			return nil
		}
	}
	status := map[string]any{
		"default": true,
		"standby": true,
	}
	vpcStatus := maps.Clone(status)
	vpcStatus["router"] = "ovn-cluster"
	vpcStatus["defaultLogicalSwitch"] = "ovn-default"
	if err := s.ensureNetworkObject(ctx, "Vpc", "ovn-cluster", map[string]any{"defaultSubnet": "ovn-default"}, vpcStatus); err != nil {
		return err
	}
	ready := map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}
	if err := s.ensureNetworkObject(ctx, "Subnet", "ovn-default", map[string]any{
		"cidrBlock": "10.16.0.0/16", "protocol": "IPv4", "vpc": "ovn-cluster", "default": true,
	}, ready); err != nil {
		return err
	}
	return s.ensureNetworkObject(ctx, "Subnet", "join", map[string]any{
		"cidrBlock": "100.64.0.0/16", "protocol": "IPv4", "vpc": "ovn-cluster",
	}, ready)
}

func (s *lifecycleSimulator) ensureNetworkObject(ctx context.Context, kind, name string, spec, status map[string]any) error {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("kubeovn.io/v1")
	obj.SetKind(kind)
	obj.SetName(name)

	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(obj.GroupVersionKind())
	err := s.client.Get(ctx, client.ObjectKey{Name: name}, live)
	if apierrors.IsNotFound(err) {
		obj.Object["spec"] = runtime.DeepCopyJSON(spec)
		if err := s.client.Create(ctx, obj); err != nil {
			if meta.IsNoMatchError(err) {
				return nil
			}
			return fmt.Errorf("create simulated %s %s: %w", kind, name, err)
		}
		live = obj
	} else if err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("read simulated %s %s: %w", kind, name, err)
	}
	current, _, err := unstructured.NestedMap(live.Object, "status")
	if err != nil {
		return fmt.Errorf("read simulated %s %s status: %w", kind, name, err)
	}
	if reflect.DeepEqual(current, status) {
		return nil
	}
	live.Object["status"] = runtime.DeepCopyJSON(status)
	if err := s.client.Status().Update(ctx, live); err != nil {
		return fmt.Errorf("update simulated %s %s status: %w", kind, name, err)
	}
	return nil
}

func (s *lifecycleSimulator) advanceDeployments(ctx context.Context) error {
	var deployments appsv1.DeploymentList
	if err := s.client.List(ctx, &deployments, client.InNamespace(workflowNamespace)); err != nil {
		return fmt.Errorf("list Deployments for simulation: %w", err)
	}
	for i := range deployments.Items {
		if err := s.reconcileDeployment(ctx, &deployments.Items[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *lifecycleSimulator) reconcileDeployment(ctx context.Context, deployment *appsv1.Deployment) error {
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	rsName := fmt.Sprintf("%s-g%d", deployment.Name, max(deployment.Generation, int64(1)))

	var replicaSets appsv1.ReplicaSetList
	if err := s.client.List(ctx, &replicaSets, client.InNamespace(workflowNamespace)); err != nil {
		return fmt.Errorf("list ReplicaSets for %s: %w", deployment.Name, err)
	}
	for i := range replicaSets.Items {
		rs := &replicaSets.Items[i]
		owner := lifecycleControllerRef(rs.OwnerReferences)
		if owner == nil || owner.Kind != "Deployment" || owner.UID != deployment.UID || rs.Name == rsName {
			continue
		}
		if err := s.deleteReplicaSetAndPods(ctx, rs); err != nil {
			return err
		}
	}
	if desired == 0 {
		return s.updateDeploymentStatus(ctx, deployment, 0)
	}

	rs := &appsv1.ReplicaSet{}
	err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: rsName}, rs)
	if apierrors.IsNotFound(err) {
		rs = &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:            rsName,
				Namespace:       workflowNamespace,
				OwnerReferences: []metav1.OwnerReference{lifecycleOwner("apps/v1", "Deployment", deployment)},
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &desired,
				Selector: deployment.Spec.Selector.DeepCopy(),
				Template: *deployment.Spec.Template.DeepCopy(),
			},
		}
		if err := s.client.Create(ctx, rs); err != nil {
			return fmt.Errorf("create ReplicaSet %s: %w", rsName, err)
		}
	} else if err != nil {
		return fmt.Errorf("read ReplicaSet %s: %w", rsName, err)
	} else if owner := lifecycleControllerRef(rs.OwnerReferences); owner == nil || owner.UID != deployment.UID {
		if err := s.deleteReplicaSetAndPods(ctx, rs); err != nil {
			return err
		}
		return fmt.Errorf("ReplicaSet %s has an unexpected owner", rsName)
	}

	podName := rs.Name + "-0"
	pod := &corev1.Pod{}
	err = s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: podName}, pod)
	if err == nil {
		owner := lifecycleControllerRef(pod.OwnerReferences)
		if owner == nil || owner.UID != rs.UID || pod.DeletionTimestamp != nil {
			if err := s.deletePodNow(ctx, pod); err != nil {
				return err
			}
			err = apierrors.NewNotFound(corev1.Resource("pods"), podName)
		}
	}
	if apierrors.IsNotFound(err) {
		if err := s.createReadyPod(ctx, podName, deployment.Spec.Template, rs, s.podAddress(deployment.Name, deployment.Generation, 0), "ReplicaSet"); err != nil {
			return err
		}
	} else if err != nil {
		return fmt.Errorf("read Pod %s for Deployment %s: %w", podName, deployment.Name, err)
	} else if err := s.ensurePodReady(ctx, pod, s.podAddress(deployment.Name, deployment.Generation, 0)); err != nil {
		return err
	}
	return s.updateDeploymentStatus(ctx, deployment, desired)
}

func (s *lifecycleSimulator) updateDeploymentStatus(ctx context.Context, deployment *appsv1.Deployment, desired int32) error {
	if deployment.Status.ObservedGeneration == deployment.Generation &&
		deployment.Status.Replicas == desired &&
		deployment.Status.UpdatedReplicas == desired &&
		deployment.Status.ReadyReplicas == desired &&
		deployment.Status.AvailableReplicas == desired {
		return nil
	}
	live := deployment.DeepCopy()
	live.Status = appsv1.DeploymentStatus{
		ObservedGeneration: deployment.Generation,
		Replicas:           desired,
		UpdatedReplicas:    desired,
		ReadyReplicas:      desired,
		AvailableReplicas:  desired,
	}
	if err := s.client.Status().Update(ctx, live); err != nil {
		return fmt.Errorf("update Deployment %s status: %w", deployment.Name, err)
	}
	return nil
}

func (s *lifecycleSimulator) advanceDaemonSets(ctx context.Context) error {
	var daemonSets appsv1.DaemonSetList
	if err := s.client.List(ctx, &daemonSets, client.InNamespace(workflowNamespace)); err != nil {
		return fmt.Errorf("list DaemonSets for simulation: %w", err)
	}
	for i := range daemonSets.Items {
		if err := s.reconcileDaemonSet(ctx, &daemonSets.Items[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *lifecycleSimulator) reconcileDaemonSet(ctx context.Context, daemonSet *appsv1.DaemonSet) error {
	podName := daemonSet.Name + "-" + lifecycleTemplateID(daemonSet.Spec.Template)
	var pods corev1.PodList
	if err := s.client.List(ctx, &pods, client.InNamespace(workflowNamespace)); err != nil {
		return fmt.Errorf("list Pods for DaemonSet %s: %w", daemonSet.Name, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := lifecycleControllerRef(pod.OwnerReferences)
		if owner == nil || owner.Kind != "DaemonSet" || owner.UID != daemonSet.UID || pod.Name == podName {
			continue
		}
		if err := s.deletePodNow(ctx, pod); err != nil {
			return err
		}
	}

	pod := &corev1.Pod{}
	err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: podName}, pod)
	if err == nil {
		owner := lifecycleControllerRef(pod.OwnerReferences)
		if owner == nil || owner.UID != daemonSet.UID || pod.DeletionTimestamp != nil {
			if err := s.deletePodNow(ctx, pod); err != nil {
				return err
			}
			err = apierrors.NewNotFound(corev1.Resource("pods"), podName)
		}
	}
	if apierrors.IsNotFound(err) {
		if err := s.createReadyPod(
			ctx, podName, daemonSet.Spec.Template, daemonSet,
			s.podAddress(daemonSet.Name, daemonSet.Generation, 0), "DaemonSet",
		); err != nil {
			return err
		}
	} else if err != nil {
		return fmt.Errorf("read Pod %s for DaemonSet %s: %w", podName, daemonSet.Name, err)
	} else if err := s.ensurePodReady(ctx, pod, s.podAddress(daemonSet.Name, daemonSet.Generation, 0)); err != nil {
		return err
	}

	const scheduled = int32(1)
	if daemonSet.Status.ObservedGeneration == daemonSet.Generation &&
		daemonSet.Status.DesiredNumberScheduled == scheduled &&
		daemonSet.Status.CurrentNumberScheduled == scheduled &&
		daemonSet.Status.UpdatedNumberScheduled == scheduled &&
		daemonSet.Status.NumberReady == scheduled &&
		daemonSet.Status.NumberAvailable == scheduled {
		return nil
	}
	live := daemonSet.DeepCopy()
	live.Status = appsv1.DaemonSetStatus{
		ObservedGeneration:     daemonSet.Generation,
		CurrentNumberScheduled: scheduled,
		DesiredNumberScheduled: scheduled,
		NumberReady:            scheduled,
		UpdatedNumberScheduled: scheduled,
		NumberAvailable:        scheduled,
	}
	if err := s.client.Status().Update(ctx, live); err != nil {
		return fmt.Errorf("update DaemonSet %s status: %w", daemonSet.Name, err)
	}
	return nil
}

func (s *lifecycleSimulator) createReadyPod(
	ctx context.Context,
	name string,
	template corev1.PodTemplateSpec,
	owner client.Object,
	address, ownerKind string,
) error {
	spec := *template.Spec.DeepCopy()
	if spec.NodeName == "" {
		spec.NodeName = s.node
	}
	if spec.NodeName != s.node {
		return fmt.Errorf("Pod %s is bound to unexpected Node %s", name, spec.NodeName)
	}
	if ownerKind != "ReplicaSet" && ownerKind != "DaemonSet" {
		return fmt.Errorf("unexpected owner kind %s", ownerKind)
	}
	apiVersion := "apps/v1"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       workflowNamespace,
			Labels:          maps.Clone(template.Labels),
			Annotations:     maps.Clone(template.Annotations),
			OwnerReferences: []metav1.OwnerReference{lifecycleOwner(apiVersion, ownerKind, owner)},
		},
		Spec: spec,
	}
	if err := s.client.Create(ctx, pod); err != nil {
		return fmt.Errorf("create Pod %s: %w", name, err)
	}
	if err := s.ensurePodReady(ctx, pod, address); err != nil {
		return err
	}
	return nil
}

func (s *lifecycleSimulator) ensurePodReady(ctx context.Context, pod *corev1.Pod, address string) error {
	if pod.Spec.NodeName != s.node {
		return fmt.Errorf("Pod %s is on Node %q, want %q", pod.Name, pod.Spec.NodeName, s.node)
	}
	if lifecyclePodReady(pod) && pod.Status.Phase == corev1.PodRunning && pod.Status.PodIP == address {
		return nil
	}
	live := pod.DeepCopy()
	live.Status.Phase = corev1.PodRunning
	live.Status.PodIP = address
	live.Status.PodIPs = []corev1.PodIP{{IP: address}}
	live.Status.ContainerStatuses = nil
	for _, container := range live.Spec.Containers {
		live.Status.ContainerStatuses = append(live.Status.ContainerStatuses, corev1.ContainerStatus{
			Name: container.Name, Image: container.Image, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		})
	}
	live.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
	}
	if err := s.client.Status().Update(ctx, live); err != nil {
		return fmt.Errorf("update Pod %s status: %w", pod.Name, err)
	}
	return nil
}

func (s *lifecycleSimulator) podAddress(name string, generation int64, ordinal int) string {
	// Central and the host-network node components use the Node IP.
	if strings.HasPrefix(name, "ovn-central") || name == "kube-ovn-controller" || name == "kube-ovn-monitor" ||
		name == "ovs-ovn" || name == "kube-ovn-cni" {
		return s.nodeIP
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%d", name, generation, ordinal)))
	return fmt.Sprintf("10.244.%d.%d", int(sum[0])%250+1, int(sum[1])%250+1)
}

func (s *lifecycleSimulator) advanceEndpoints(ctx context.Context) error {
	for slot := range 3 {
		serviceName := model.CentralName(slot)
		service := &corev1.Service{}
		err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: serviceName}, service)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read member Service %s: %w", serviceName, err)
		}
		pod, err := s.podForDeployment(ctx, serviceName)
		if err != nil {
			return err
		}
		sliceName := serviceName + "-simulated"
		if pod == nil || !lifecyclePodReady(pod) || pod.Status.PodIP == "" {
			slice := &discoveryv1.EndpointSlice{}
			if err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: sliceName}, slice); err == nil {
				if err := s.client.Delete(ctx, slice); err != nil && !apierrors.IsNotFound(err) {
					return fmt.Errorf("delete EndpointSlice %s: %w", sliceName, err)
				}
			}
			continue
		}
		ready, terminating := true, false
		tcp := corev1.ProtocolTCP
		nbPort, sbPort := int32(6641), int32(6642)
		nbName, sbName := "nb", "sb"
		desired := &discoveryv1.EndpointSlice{
			TypeMeta: metav1.TypeMeta{APIVersion: "discovery.k8s.io/v1", Kind: "EndpointSlice"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      sliceName,
				Namespace: workflowNamespace,
				Labels:    map[string]string{discoveryv1.LabelServiceName: service.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "v1", Kind: "Service", Name: service.Name, UID: service.UID,
				}},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Ports: []discoveryv1.EndpointPort{
				{Name: &nbName, Protocol: &tcp, Port: &nbPort},
				{Name: &sbName, Protocol: &tcp, Port: &sbPort},
			},
			Endpoints: []discoveryv1.Endpoint{{
				Addresses: []string{pod.Status.PodIP},
				Conditions: discoveryv1.EndpointConditions{
					Ready:       &ready,
					Terminating: &terminating,
				},
				TargetRef: &corev1.ObjectReference{
					APIVersion: "v1", Kind: "Pod", Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID,
				},
			}},
		}
		live := &discoveryv1.EndpointSlice{}
		err = s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: sliceName}, live)
		if err == nil && lifecycleEndpointMatches(live, pod) {
			continue
		}
		if err == nil {
			if err := s.client.Delete(ctx, live); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("replace EndpointSlice %s: %w", sliceName, err)
			}
		} else if !apierrors.IsNotFound(err) {
			return fmt.Errorf("read EndpointSlice %s: %w", sliceName, err)
		}
		if err := s.client.Create(ctx, desired); err != nil {
			return fmt.Errorf("create EndpointSlice %s: %w", sliceName, err)
		}
	}
	return nil
}

func (s *lifecycleSimulator) podForDeployment(ctx context.Context, deploymentName string) (*corev1.Pod, error) {
	deployment := &appsv1.Deployment{}
	if err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: deploymentName}, deployment); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	rsName := fmt.Sprintf("%s-g%d", deployment.Name, max(deployment.Generation, int64(1)))
	rs := &appsv1.ReplicaSet{}
	if err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: rsName}, rs); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	pod := &corev1.Pod{}
	if err := s.client.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: rs.Name + "-0"}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return pod, nil
}

func (s *lifecycleSimulator) deleteReplicaSetAndPods(ctx context.Context, rs *appsv1.ReplicaSet) error {
	var pods corev1.PodList
	if err := s.client.List(ctx, &pods, client.InNamespace(workflowNamespace)); err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := lifecycleControllerRef(pod.OwnerReferences)
		if owner != nil && owner.Kind == "ReplicaSet" && owner.UID == rs.UID {
			if err := s.deletePodNow(ctx, pod); err != nil {
				return err
			}
		}
	}
	if err := s.client.Delete(ctx, rs); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete ReplicaSet %s: %w", rs.Name, err)
	}
	return nil
}

func (s *lifecycleSimulator) deletePodNow(ctx context.Context, pod *corev1.Pod) error {
	if err := s.client.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Pod %s: %w", pod.Name, err)
	}
	return nil
}

func lifecyclePodReady(pod *corev1.Pod) bool {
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

func lifecycleControllerRef(references []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range references {
		if references[i].Controller != nil && *references[i].Controller {
			return &references[i]
		}
	}
	return nil
}

func lifecycleOwner(apiVersion, kind string, obj client.Object) metav1.OwnerReference {
	controller, block := true, true
	return metav1.OwnerReference{
		APIVersion: apiVersion, Kind: kind, Name: obj.GetName(), UID: obj.GetUID(),
		Controller: &controller, BlockOwnerDeletion: &block,
	}
}

func lifecycleTemplateID(template corev1.PodTemplateSpec) string {
	raw, err := json.Marshal(template)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:4])
}

func lifecycleEndpointMatches(slice *discoveryv1.EndpointSlice, pod *corev1.Pod) bool {
	if slice == nil || pod == nil || len(slice.Endpoints) != 1 || len(slice.Ports) != 2 {
		return false
	}
	endpoint := slice.Endpoints[0]
	if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" || endpoint.TargetRef.UID != pod.UID {
		return false
	}
	return len(endpoint.Addresses) == 1 && endpoint.Addresses[0] == pod.Status.PodIP
}

// TestLiveLifecycle drives the real reconciler to a committed single-member
// installation, verifies a same-version configuration update, and checks that
// steady-state reconciliation does not rewrite managed resources.
func TestLiveLifecycle(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	c := env.admin
	createWorkflowObjects(ctx, t, c)
	db := newLifecycleDatabase()
	simulator := newLifecycleSimulator(c)
	reconciler := controller.New(env.operator, workflowBundle(), db)
	request := reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}

	driveLifecycle(ctx, t, reconciler, request, simulator, func(ctx context.Context) (bool, error) {
		return lifecycleRevisionReady(ctx, c, 1)
	}, "fresh single-member installation to commit")

	lifecycleRequireReady(ctx, c, t, 1)
	centralPod := lifecycleDeploymentPod(ctx, c, t, "ovn-central1")
	controllerPod := lifecycleDeploymentPod(ctx, c, t, "kube-ovn-controller")
	if centralPod.UID == "" || controllerPod.UID == "" {
		t.Fatal("committed workloads have no Pod UIDs")
	}

	// A no-op pass must leave workload UIDs/resourceVersions and structured
	// reconciliation state untouched.
	before := captureWorkflowResources(ctx, c, t)
	reconciliationBefore := runtime.DeepCopyJSON(installationReconciliation(t, getWorkflowInstallation(ctx, c, t)))
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("idempotent Reconcile() error = %v", err)
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)
	if after := installationReconciliation(t, getWorkflowInstallation(ctx, c, t)); !reflect.DeepEqual(after, reconciliationBefore) {
		t.Fatalf("idempotent reconciliation changed status.reconciliation:\n before=%#v\n after=%#v", reconciliationBefore, after)
	}
	lifecycleRequireReady(ctx, c, t, 1)

	// A same-version configuration change must flow through normal rendering,
	// workload convergence, and post-verification before revision 2 commits.
	installation := getWorkflowInstallation(ctx, c, t)
	configuration, found, err := unstructured.NestedMap(installation.Object, "spec", "config")
	if err != nil || !found {
		t.Fatalf("read Installation config: found=%v err=%v", found, err)
	}
	if err := unstructured.SetNestedField(configuration, int64(5), "controller", "workerNum"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(installation.Object, configuration, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, installation); err != nil {
		t.Fatalf("update Installation config: %v", err)
	}

	// Pause between the API server accepting the new template and the
	// Deployment controller observing it. A new leader reads only CR status.
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	installation = getWorkflowInstallation(ctx, c, t)
	issued := installationReconciliation(t, installation)
	controllerKey := model.Key("Deployment", workflowNamespace, "kube-ovn-controller")
	generation, found, err := unstructured.NestedInt64(issued, "inventory", controllerKey, "rolloutGeneration")
	if err != nil || !found || generation <= 0 {
		t.Fatalf("missing Controller rollout generation: %d, %v", generation, err)
	}
	setManagement := func(mode string) {
		t.Helper()
		current := getWorkflowInstallation(ctx, c, t)
		if err := unstructured.SetNestedField(current.Object, mode, "spec", "managementState"); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(ctx, current); err != nil {
			t.Fatal(err)
		}
	}
	setManagement("Unmanaged")
	reconciler = controller.New(env.operator, workflowBundle(), db)
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	lifecycleRequireCondition(t, getWorkflowInstallation(ctx, c, t), "ReconciliationPaused", "False", "ReconciliationPausePending")
	driveLifecycle(ctx, t, reconciler, request, simulator, func(ctx context.Context) (bool, error) {
		return workflowConditionStatus(getWorkflowInstallation(ctx, c, t), "ReconciliationPaused") == "True", nil
	}, "the accepted Controller rollout to finish in Unmanaged")
	if !reflect.DeepEqual(installationReconciliation(t, getWorkflowInstallation(ctx, c, t)), issued) {
		t.Fatal("Unmanaged advanced the accepted rollout checkpoint")
	}
	setManagement("Managed")
	driveLifecycle(ctx, t, reconciler, request, simulator, func(ctx context.Context) (bool, error) {
		return lifecycleRevisionReady(ctx, c, 2)
	}, "same-version configuration reconciliation to commit")

	lifecycleRequireReady(ctx, c, t, 2)
	settled := installationReconciliation(t, getWorkflowInstallation(ctx, c, t))
	if _, found, err := unstructured.NestedInt64(settled, "inventory", controllerKey, "rolloutGeneration"); err != nil || found {
		t.Fatalf("completed Controller rollout still recorded: found=%v, err=%v", found, err)
	}
	if after := lifecycleDeploymentPod(ctx, c, t, "ovn-central1"); after.UID != centralPod.UID {
		t.Fatalf("unrelated configuration change recreated Central Pod: before=%s after=%s", centralPod.UID, after.UID)
	}
	if after := lifecycleDeploymentPod(ctx, c, t, "kube-ovn-controller"); after.UID == controllerPod.UID {
		t.Fatal("configuration change did not roll the Controller Pod in the workload simulator")
	}
	var controllerDeployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}, &controllerDeployment); err != nil {
		t.Fatalf("read updated Controller Deployment: %v", err)
	}
	if !lifecycleContainerHasArg(&controllerDeployment, "--worker-num=5") {
		t.Fatalf("Controller Deployment args = %#v, want --worker-num=5", lifecycleDeploymentArgs(&controllerDeployment))
	}

	// The updated revision must also remain stable when no desired state changes.
	before = captureWorkflowResources(ctx, c, t)
	reconciliationBefore = runtime.DeepCopyJSON(installationReconciliation(t, getWorkflowInstallation(ctx, c, t)))
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("post-update idempotent Reconcile() error = %v", err)
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)
	if after := installationReconciliation(t, getWorkflowInstallation(ctx, c, t)); !reflect.DeepEqual(after, reconciliationBefore) {
		t.Fatalf("post-update idempotent reconciliation changed status.reconciliation:\n before=%#v\n after=%#v", reconciliationBefore, after)
	}
	lifecycleRequireReady(ctx, c, t, 2)

	// A managed single-replica restart is a planned interruption. Advance only
	// the Central template first and remove its sole Pod before the simulator
	// creates the replacement, so the controller must report the database outage
	// without treating the rollout as failed.
	var centralDeploymentBefore appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "ovn-central1"}, &centralDeploymentBefore); err != nil {
		t.Fatalf("read Central Deployment before restart: %v", err)
	}
	installation = getWorkflowInstallation(ctx, c, t)
	bootstrapBefore, _, err := unstructured.NestedMap(installation.Object, "status", "bootstrap")
	if err != nil {
		t.Fatalf("read bootstrap status before restart: %v", err)
	}
	installationGenerationBeforeRestart := installation.GetGeneration()
	configuration, found, err = unstructured.NestedMap(installation.Object, "spec", "config")
	if err != nil || !found {
		t.Fatalf("read Installation config before restart: found=%v err=%v", found, err)
	}
	if err := unstructured.SetNestedStringMap(configuration, map[string]string{"operator.test/restart": "planned"}, "central", "podAnnotations"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(installation.Object, configuration, "spec", "config"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, installation); err != nil {
		t.Fatalf("update Central Pod annotations: %v", err)
	}

	_, err = reconciler.Reconcile(ctx, request)
	if err != nil {
		t.Fatalf("start managed Central restart: %v", err)
	}
	installation = getWorkflowInstallation(ctx, c, t)
	restartGeneration := installation.GetGeneration()
	if restartGeneration <= installationGenerationBeforeRestart {
		t.Fatalf("Central configuration update did not advance Installation generation: before=%d after=%d", installationGenerationBeforeRestart, restartGeneration)
	}
	var centralDeployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "ovn-central1"}, &centralDeployment); err != nil {
		t.Fatalf("read rolled Central Deployment: %v", err)
	}
	centralDeploymentGeneration := centralDeployment.Generation
	if centralDeployment.UID != centralDeploymentBefore.UID || centralDeploymentGeneration <= centralDeploymentBefore.Generation {
		t.Fatalf(
			"Central Deployment was not rolled in place: UID before=%s after=%s generation before=%d after=%d",
			centralDeploymentBefore.UID, centralDeployment.UID, centralDeploymentBefore.Generation, centralDeploymentGeneration,
		)
	}
	if got := centralDeployment.Spec.Template.Annotations["operator.test/restart"]; got != "planned" {
		t.Fatalf("rolled Central Pod annotation = %q, want planned", got)
	}

	originalBinding := workflowSavedBinding(ctx, t, env.operator, installation)
	if !originalBinding.Standalone || originalBinding.HasRaftIDs() ||
		originalBinding.Node != workflowNodeName || originalBinding.StoragePath != workflowStoragePath {
		t.Fatalf("unexpected original standalone binding: %+v", originalBinding)
	}
	if err := simulator.deletePodNow(ctx, centralPod); err != nil {
		t.Fatalf("delete original Central Pod: %v", err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		var pod corev1.Pod
		err := c.Get(ctx, client.ObjectKeyFromObject(centralPod), &pod)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		t.Fatalf("wait for original Central Pod to disappear: %v", err)
	}

	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("observe unavailable standalone Central: %v", err)
	}
	interrupted := getWorkflowInstallation(ctx, c, t)
	if applied, _, _ := unstructured.NestedInt64(interrupted.Object, "status", "appliedRevision"); applied != 2 {
		t.Fatalf("status.appliedRevision during planned restart = %d, want 2", applied)
	}
	lifecycleRequireCondition(t, interrupted, "Available", "False", "CentralDatabaseUnavailable")
	lifecycleRequireCondition(t, interrupted, "Degraded", "True", "CentralDatabaseUnavailable")
	lifecycleRequireCondition(t, interrupted, "Upgradeable", "False", "")
	lifecycleRequireCondition(t, interrupted, "Progressing", "True", "")
	lifecycleRequireNoUpgrade(t, interrupted)
	if slot, _, err := unstructured.NestedString(interrupted.Object, "status", "reconciliation", "activeSlot"); err != nil || slot != model.SlotName(0) {
		t.Fatalf("activeSlot during planned restart = %q, err=%v, want %q", slot, err, model.SlotName(0))
	}

	driveLifecycle(ctx, t, reconciler, request, simulator, func(ctx context.Context) (bool, error) {
		return lifecycleRevisionReady(ctx, c, 3)
	}, "managed single-replica Central restart to commit")

	lifecycleRequireReady(ctx, c, t, 3)
	recoveredCentralPod := lifecycleDeploymentPod(ctx, c, t, "ovn-central1")
	if recoveredCentralPod.UID == centralPod.UID {
		t.Fatalf("Central Pod was not replaced: UID=%s", recoveredCentralPod.UID)
	}
	if recoveredCentralPod.Spec.NodeName != workflowNodeName || recoveredCentralPod.Spec.NodeName != centralPod.Spec.NodeName {
		t.Fatalf("replacement Central Pod node = %q, want %q", recoveredCentralPod.Spec.NodeName, workflowNodeName)
	}
	if got := lifecyclePodEnv(recoveredCentralPod)["NODE_IPS"]; got != originalBinding.Address {
		t.Fatalf("replacement Central Pod NODE_IPS = %q, want %q", got, originalBinding.Address)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "ovn-central1"}, &centralDeployment); err != nil {
		t.Fatalf("read recovered Central Deployment: %v", err)
	}
	if centralDeployment.UID != centralDeploymentBefore.UID || centralDeployment.Generation != centralDeploymentGeneration {
		t.Fatalf(
			"recovery rewrote Central Deployment again: UID=%s generation=%d, want UID=%s generation=%d",
			centralDeployment.UID, centralDeployment.Generation, centralDeploymentBefore.UID, centralDeploymentGeneration,
		)
	}
	if centralDeployment.Status.ObservedGeneration != centralDeployment.Generation {
		t.Fatalf("Central Deployment status observedGeneration = %d, want %d", centralDeployment.Status.ObservedGeneration, centralDeployment.Generation)
	}

	final := getWorkflowInstallation(ctx, c, t)
	if recovered := workflowSavedBinding(ctx, t, env.operator, final); !reflect.DeepEqual(recovered, originalBinding) {
		t.Fatalf("standalone binding changed during restart: before=%+v after=%+v", originalBinding, recovered)
	}
	if final.GetGeneration() != restartGeneration {
		t.Fatalf("restart required manual resubmission: Installation generation = %d, want %d", final.GetGeneration(), restartGeneration)
	}
	if observed, _, _ := unstructured.NestedInt64(final.Object, "status", "observedGeneration"); observed != restartGeneration {
		t.Fatalf("status.observedGeneration = %d, want %d", observed, restartGeneration)
	}
	bootstrapAfter, _, err := unstructured.NestedMap(final.Object, "status", "bootstrap")
	if err != nil {
		t.Fatalf("read bootstrap status after restart: %v", err)
	}
	if !reflect.DeepEqual(bootstrapAfter, bootstrapBefore) {
		t.Fatalf("managed restart repeated bootstrap or seed state: before=%#v after=%#v", bootstrapBefore, bootstrapAfter)
	}

	// Stage a newer version, then withdraw it without clearing the pause.
	// The Operator must still repair a drifted component image at
	// the installed version without creating an upgrade or a new revision.
	if err := unstructured.SetNestedField(final.Object, true, "spec", "upgrade", "paused"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, final); err != nil {
		t.Fatal(err)
	}
	target := workflowBundle()
	target.UpgradeFrom, target.Version = target.Version, "v1.19.0"
	staged := controller.New(env.operator, target, db)
	if _, err := staged.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	paused := getWorkflowInstallation(ctx, c, t)
	if phase, _, _ := unstructured.NestedString(paused.Object, "status", "upgrade", "phase"); phase != "Paused" {
		t.Fatalf("staged upgrade phase = %q, want Paused", phase)
	}
	key := client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}
	if err := c.Get(ctx, key, &controllerDeployment); err != nil {
		t.Fatal(err)
	}
	image := controllerDeployment.Spec.Template.Spec.Containers[0].Image
	controllerDeployment.Spec.Template.Spec.Containers[0].Image = "mirror.example.net/kube-ovn:" + workflowBundle().Version
	if err := c.Update(ctx, &controllerDeployment); err != nil {
		t.Fatal(err)
	}
	same := workflowBundle()
	same.OperatorVersion, same.UpgradeFrom = "v0.2.0", ""
	reconciler = controller.New(env.operator, same, db)
	driveLifecycle(ctx, t, reconciler, request, simulator, func(ctx context.Context) (bool, error) {
		if err := c.Get(ctx, key, &controllerDeployment); err != nil {
			return false, err
		}
		if controllerDeployment.Spec.Template.Spec.Containers[0].Image != image {
			return false, nil
		}
		return lifecycleRevisionReady(ctx, c, 3)
	}, "same-version image correction after withdrawing the staged upgrade")
	lifecycleRequireReady(ctx, c, t, 3)
	before = captureWorkflowResources(ctx, c, t)
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatal(err)
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, c, t), before)

	t.Run("suffix changes while upgrades are paused", func(t *testing.T) {
		// Downgrades remain disabled, upgradeFrom is empty, and db cannot pin OVS.
		for i, version := range []string{same.Version + "-rc.2", same.Version} {
			bundle := same
			bundle.Version = version
			revision := int64(4 + i)
			r := controller.New(env.operator, bundle, db)
			driveLifecycle(ctx, t, r, request, simulator, func(ctx context.Context) (bool, error) {
				lifecycleRequireNoUpgrade(t, getWorkflowInstallation(ctx, c, t))
				return lifecycleRevisionReady(ctx, c, revision)
			}, version)
			in := getWorkflowInstallation(ctx, c, t)
			record := requireSettledReconciliation(t, in, workflowNamespace, revision)
			for _, field := range []string{"currentVersion", "desiredVersion"} {
				if got, _, _ := unstructured.NestedString(in.Object, "status", field); got != version {
					t.Fatalf("status.%s = %q, want %q", field, got, version)
				}
			}
			if got, _, _ := unstructured.NestedString(record, "applied", "bundle", "version"); got != version {
				t.Fatalf("applied.bundle.version = %q, want %q", got, version)
			}
			for _, name := range []string{"ovn-central1", "kube-ovn-controller"} {
				pod := lifecycleDeploymentPod(ctx, c, t, name)
				if got := pod.Spec.Containers[0].Image; !strings.HasSuffix(got, ":"+version) {
					t.Fatalf("%s image = %q, want tag %q", name, got, version)
				}
			}
		}
	})
}

func lifecycleRequireCondition(t *testing.T, installation *unstructured.Unstructured, conditionType, status, reason string) {
	t.Helper()
	conditions, found, err := unstructured.NestedSlice(installation.Object, "status", "conditions")
	if err != nil || !found {
		t.Fatalf("read Installation conditions: found=%v err=%v", found, err)
	}
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != conditionType {
			continue
		}
		if condition["status"] != status {
			t.Fatalf("condition %s status = %v, want %s", conditionType, condition["status"], status)
		}
		if reason != "" && condition["reason"] != reason {
			t.Fatalf("condition %s reason = %v, want %s", conditionType, condition["reason"], reason)
		}
		return
	}
	t.Fatalf("condition %s is missing", conditionType)
}

func driveLifecycle(
	ctx context.Context,
	t *testing.T,
	reconciler *controller.Reconciler,
	request reconcile.Request,
	simulator *lifecycleSimulator,
	ready func(context.Context) (bool, error),
	description string,
) {
	t.Helper()
	err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, lifecycleTimeout, true, func(ctx context.Context) (bool, error) {
		if err := simulator.advance(ctx); err != nil {
			return false, err
		}
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			return false, err
		}
		return ready(ctx)
	})
	if err != nil {
		t.Fatalf("wait for %s: %v", description, err)
	}
}

func lifecycleRevisionReady(ctx context.Context, c client.Client, revision int64) (bool, error) {
	installation := model.Installation()
	if err := c.Get(ctx, client.ObjectKey{Name: model.Name}, installation); err != nil {
		return false, err
	}
	got, found, err := unstructured.NestedInt64(installation.Object, "status", "appliedRevision")
	if err != nil || !found || got != revision {
		return false, err
	}
	record, found, err := unstructured.NestedMap(installation.Object, "status", "reconciliation")
	if err != nil || !found {
		return false, err
	}
	applied, found, err := unstructured.NestedMap(record, "applied")
	if err != nil || !found {
		return false, err
	}
	structuredRevision, found, err := unstructured.NestedInt64(applied, "revision")
	if err != nil || !found || structuredRevision != revision {
		return false, err
	}
	return workflowConditionStatus(installation, "Available") == "True" &&
		workflowConditionStatus(installation, "Progressing") == "False" &&
		workflowConditionStatus(installation, "Degraded") == "False", nil
}

func lifecycleRequireNoUpgrade(t *testing.T, installation *unstructured.Unstructured) {
	t.Helper()
	upgrade, _, err := unstructured.NestedMap(installation.Object, "status", "upgrade")
	if err != nil || !reflect.DeepEqual(upgrade, map[string]any{"phase": "Idle"}) {
		t.Fatalf("same-version reconciliation changed status.upgrade: %#v, err=%v", upgrade, err)
	}
	record := installationReconciliation(t, installation)
	if record["release"] != nil || record["upgrade"] != nil {
		t.Fatalf("same-version reconciliation started a version upgrade: release=%v upgrade=%v", record["release"], record["upgrade"])
	}
}

func lifecycleRequireReady(ctx context.Context, c client.Client, t *testing.T, revision int64) {
	t.Helper()
	installation := getWorkflowInstallation(ctx, c, t)
	got, found, err := unstructured.NestedInt64(installation.Object, "status", "appliedRevision")
	if err != nil || !found || got != revision {
		t.Fatalf("status.appliedRevision = %d found=%v err=%v, want %d", got, found, err, revision)
	}
	requireSettledReconciliation(t, installation, workflowNamespace, revision)
	lifecycleRequireNoUpgrade(t, installation)
	if version, _, _ := unstructured.NestedString(installation.Object, "status", "currentVersion"); version != workflowBundle().Version {
		t.Fatalf("status.currentVersion = %q, want %q", version, workflowBundle().Version)
	}
	if phase, _, _ := unstructured.NestedString(installation.Object, "status", "bootstrap", "phase"); phase != "Completed" {
		t.Fatalf("status.bootstrap.phase = %q, want Completed", phase)
	}
	workflowRequireCondition(t, installation, "Available", "True")
	workflowRequireCondition(t, installation, "Progressing", "False")
	workflowRequireCondition(t, installation, "Degraded", "False")
	workflowRequireCondition(t, installation, "Upgradeable", "True")
	workflowRequireCondition(t, installation, "ReconciliationPaused", "False")
	workflowRequireCondition(t, installation, "CentralTopologyConsistent", "True")
	if replicas, found, err := unstructured.NestedInt64(installation.Object, "status", "central", "replicas"); err != nil || !found || replicas != 1 {
		t.Fatalf("status.central.replicas = %d found=%v err=%v, want 1", replicas, found, err)
	}
	if mode, _, err := unstructured.NestedString(installation.Object, "status", "central", "mode"); err != nil || mode != "Standalone" {
		t.Fatalf("status.central.mode = %q, err %v, want Standalone", mode, err)
	}
	nodeIPs, found, err := unstructured.NestedStringSlice(installation.Object, "status", "central", "nodeIps")
	if err != nil || !found || !reflect.DeepEqual(nodeIPs, []string{workflowNodeIP}) {
		t.Fatalf("status.central.nodeIps = %#v found=%v err=%v", nodeIPs, found, err)
	}
	requirePolicyAPIsAbsent(t, c)
	var controllerDeployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}, &controllerDeployment); err != nil {
		t.Fatalf("read Controller Deployment: %v", err)
	}
	if !lifecycleContainerHasArg(&controllerDeployment, "--enable-anp=false") ||
		lifecycleContainerHasArg(&controllerDeployment, "--enable-anp=true") {
		t.Fatalf("default Controller Deployment args = %#v, want --enable-anp=false", lifecycleDeploymentArgs(&controllerDeployment))
	}

	member := model.Member()
	if err := c.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, member); err != nil {
		t.Fatalf("read Central Member: %v", err)
	}
	if phase, _, _ := unstructured.NestedString(member.Object, "status", "phase"); phase != "Ready" {
		t.Fatalf("member status.phase = %q, want Ready", phase)
	}
	if node, _, _ := unstructured.NestedString(member.Object, "status", "currentNode"); node != workflowNodeName {
		t.Fatalf("member status.currentNode at convergence = %q, want %q", node, workflowNodeName)
	}
	if topology, _, _ := unstructured.NestedInt64(member.Object, "status", "topologyRevision"); topology != 1 {
		t.Fatalf("member status.topologyRevision at convergence = %d, want 1", topology)
	}
	workflowRequireCondition(t, member, "Ready", "True")
}

func lifecycleDeploymentPod(ctx context.Context, c client.Client, t *testing.T, deploymentName string) *corev1.Pod {
	t.Helper()
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: deploymentName}, deployment); err != nil {
		t.Fatalf("read Deployment %s: %v", deploymentName, err)
	}
	var replicaSets appsv1.ReplicaSetList
	if err := c.List(ctx, &replicaSets, client.InNamespace(workflowNamespace)); err != nil {
		t.Fatalf("list ReplicaSets: %v", err)
	}
	rsUIDs := map[types.UID]bool{}
	for i := range replicaSets.Items {
		rs := &replicaSets.Items[i]
		owner := lifecycleControllerRef(rs.OwnerReferences)
		if owner != nil && owner.Kind == "Deployment" && owner.UID == deployment.UID {
			rsUIDs[rs.UID] = true
		}
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(workflowNamespace)); err != nil {
		t.Fatalf("list Pods: %v", err)
	}
	var selected *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := lifecycleControllerRef(pod.OwnerReferences)
		if owner == nil || owner.Kind != "ReplicaSet" || !rsUIDs[owner.UID] || !lifecyclePodReady(pod) {
			continue
		}
		selected = pod.DeepCopy()
		break
	}
	if selected == nil {
		t.Fatalf("Deployment %s has no Ready Pod owned through its ReplicaSet", deploymentName)
	}
	return selected
}

func lifecycleContainerHasArg(deployment *appsv1.Deployment, want string) bool {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		for _, arg := range container.Args {
			if arg == want {
				return true
			}
		}
	}
	return false
}

func lifecycleDeploymentArgs(deployment *appsv1.Deployment) []string {
	var args []string
	for _, container := range deployment.Spec.Template.Spec.Containers {
		args = append(args, container.Args...)
	}
	return args
}
