package render

import (
	"errors"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const centralComponent = "ovn-central"

func centralLayout(in model.RenderInput) error {
	if in.Namespace == "" || in.UID == "" {
		return errors.New("render Central: namespace and Installation UID are required")
	}
	count := len(in.Bindings)
	if count != 1 && count != 3 {
		return fmt.Errorf("render Central: expected one or three bindings, got %d", count)
	}
	replicas, found, err := componentInt64At(in.Config, "central", "replicas")
	if err != nil {
		return err
	}
	if found && replicas != int64(count) {
		return fmt.Errorf("central.replicas %d does not match %d bindings", replicas, count)
	}
	return nil
}

func centralLabels() map[string]string {
	return map[string]string{baseAppNameKey: centralComponent, basePartOfKey: basePartOf}
}

func centralMetadata(in model.RenderInput, name string, labels map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: name, Namespace: in.Namespace, Labels: labels,
		OwnerReferences: []metav1.OwnerReference{model.Owner(in.UID)},
	}
}

func centralPort(name string, port int32) corev1.ServicePort {
	return corev1.ServicePort{
		Name: name, Protocol: corev1.ProtocolTCP, Port: port, TargetPort: intstr.FromInt32(port),
	}
}

// Services renders the slot ClusterIPs before allocation, followed by the
// three leader Services. Only the latter accept central.service overrides.
func Services(in model.RenderInput) ([]client.Object, error) {
	if err := centralLayout(in); err != nil {
		return nil, err
	}
	shared, err := centralSharedService(in.Config)
	if err != nil {
		return nil, err
	}
	component := centralLabels()
	if in.Legacy {
		// The source Pod receives only the slot label during transfer.
		component = map[string]string{"app": centralComponent}
	}

	objects := make([]client.Object, 0, len(in.Bindings)+3)
	for slot := range in.Bindings {
		selector := maps.Clone(component)
		selector[model.SlotLabel] = model.SlotName(slot)
		objects = append(objects, &corev1.Service{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: centralMetadata(in, model.CentralName(slot), maps.Clone(selector)),
			Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, Selector: selector,
				Ports: []corev1.ServicePort{centralPort("nb", 6641), centralPort("sb", 6642)},
			},
		})
	}
	for _, port := range []corev1.ServicePort{
		centralPort("ovn-nb", 6641), centralPort("ovn-sb", 6642), centralPort("ovn-northd", 6643),
	} {
		spec := shared.DeepCopy()
		spec.Selector = maps.Clone(component)
		spec.Selector[port.Name+"-leader"] = "true"
		spec.Ports = []corev1.ServicePort{port}
		objects = append(objects, &corev1.Service{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: centralMetadata(in, port.Name, maps.Clone(component)),
			Spec:       *spec,
		})
	}
	return objects, nil
}

func centralSharedService(config map[string]any) (corev1.ServiceSpec, error) {
	var spec corev1.ServiceSpec
	kind, err := componentStringDefaultAt(config, string(corev1.ServiceTypeClusterIP), "central", "service", "type")
	if err != nil {
		return spec, err
	}
	spec.Type = corev1.ServiceType(kind)
	switch spec.Type {
	case corev1.ServiceTypeClusterIP, corev1.ServiceTypeNodePort, corev1.ServiceTypeLoadBalancer:
	default:
		return spec, fmt.Errorf("unsupported central.service.type %q", kind)
	}
	spec.LoadBalancerIP, _, err = componentStringAt(config, "central", "service", "loadBalancerIP")
	if err != nil {
		return spec, err
	}
	if spec.LoadBalancerIP != "" && spec.Type != corev1.ServiceTypeLoadBalancer {
		return spec, errors.New("central.service.loadBalancerIP requires LoadBalancer")
	}
	policy, _, err := componentStringAt(config, "central", "service", "externalTrafficPolicy")
	if err != nil {
		return spec, err
	}
	if policy != "" && (policy != "Cluster" && policy != "Local" || spec.Type == corev1.ServiceTypeClusterIP) {
		return spec, fmt.Errorf("invalid central.service.externalTrafficPolicy %q for %s", policy, kind)
	}
	spec.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicy(policy)
	stack, _, err := componentStringAt(config, "networking", "stack")
	if err != nil {
		return spec, err
	}
	if stack == "Dual" {
		preferDual := corev1.IPFamilyPolicyPreferDualStack
		spec.IPFamilyPolicy = &preferDual
	}
	return spec, nil
}
