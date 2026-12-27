package render

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	baseAppNameKey = "app.kubernetes.io/name"
	basePartOfKey  = "app.kubernetes.io/part-of"
	basePartOf     = "kube-ovn"

	baseDefaultControllerMetricsPort int32 = 10660
	baseDefaultAgentMetricsPort      int32 = 10665
	baseDefaultPingerMetricsPort     int32 = 8080
	baseDefaultMonitorMetricsPort    int32 = 10661
)

// Base renders the cluster and namespace scoped support resources for a
// primary Kube-OVN network. Workloads, Central Services, the OVN TLS Secret
// and dynamic network objects are intentionally outside this inventory.
func Base(in model.RenderInput) ([]client.Object, error) {
	if in.Namespace == "" {
		return nil, errors.New("render base: namespace is required")
	}

	crds, err := baseCRDs(in.Config)
	if err != nil {
		return nil, err
	}
	accounts, err := baseServiceAccounts(in)
	if err != nil {
		return nil, err
	}
	clusterRoles, err := baseClusterRoles(in)
	if err != nil {
		return nil, err
	}
	roles := baseRoles(in)
	clusterRoleBindings := baseClusterRoleBindings(in)
	roleBindings := baseRoleBindings(in)
	services, err := baseServices(in)
	if err != nil {
		return nil, err
	}
	configMaps, err := baseConfigMaps(in)
	if err != nil {
		return nil, err
	}

	objects := make([]client.Object, 0, len(crds)+len(accounts)+len(clusterRoles)+len(roles)+len(clusterRoleBindings)+len(roleBindings)+len(services)+len(configMaps))
	objects = append(objects, crds...)
	objects = append(objects, accounts...)
	objects = append(objects, clusterRoles...)
	objects = append(objects, roles...)
	objects = append(objects, clusterRoleBindings...)
	objects = append(objects, roleBindings...)
	objects = append(objects, services...)
	objects = append(objects, configMaps...)
	return objects, nil
}

func baseServiceAccounts(in model.RenderInput) ([]client.Object, error) {
	pullSecrets, err := baseImagePullSecrets(in.Config)
	if err != nil {
		return nil, err
	}
	accounts := []struct {
		name      string
		automount bool
	}{
		{name: "ovn", automount: false},
		{name: "kube-ovn-controller", automount: true},
		{name: "ovn-ovs", automount: false},
		{name: "kube-ovn-app", automount: false},
		{name: "kube-ovn-cni", automount: false},
		{name: "vpc-nat-gw", automount: false},
	}
	objects := make([]client.Object, 0, len(accounts))
	for _, account := range accounts {
		automount := account.automount
		sa := &corev1.ServiceAccount{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      account.name,
				Namespace: in.Namespace,
			},
			AutomountServiceAccountToken: &automount,
		}
		if in.AccountPullSecrets[account.name] {
			sa.ImagePullSecrets = baseLocalObjectReferences(pullSecrets)
		}
		objects = append(objects, sa)
	}
	return objects, nil
}

func baseServices(in model.RenderInput) ([]client.Object, error) {
	stack, err := baseConfigString(in.Config, "networking", "stack")
	if err != nil {
		return nil, err
	}
	var policy *corev1.IPFamilyPolicy
	if stack == "Dual" {
		preferDualStack := corev1.IPFamilyPolicyPreferDualStack
		policy = &preferDualStack
	}

	services := []struct {
		name string
		port int32
	}{
		{name: "kube-ovn-controller", port: baseDefaultControllerMetricsPort},
		{name: "kube-ovn-cni", port: baseDefaultAgentMetricsPort},
		{name: "kube-ovn-pinger", port: baseDefaultPingerMetricsPort},
		{name: "kube-ovn-monitor", port: baseDefaultMonitorMetricsPort},
	}
	objects := make([]client.Object, 0, len(services))
	for _, service := range services {
		labels := map[string]string{
			baseAppNameKey: service.name,
			basePartOfKey:  basePartOf,
		}
		objects = append(objects, &corev1.Service{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      service.name,
				Namespace: in.Namespace,
				Labels:    labels,
			},
			Spec: corev1.ServiceSpec{
				Type:           corev1.ServiceTypeClusterIP,
				IPFamilyPolicy: policy,
				Selector:       labels,
				Ports: []corev1.ServicePort{{
					Name:       "metrics",
					Protocol:   corev1.ProtocolTCP,
					Port:       service.port,
					TargetPort: intstr.FromInt32(service.port),
				}},
			},
		})
	}
	return objects, nil
}

func baseConfigMaps(in model.RenderInput) ([]client.Object, error) {
	image := strings.TrimSpace(in.Images["natGw"])
	if image == "" {
		return nil, errors.New("render base: natGw image is required")
	}
	enabled, err := baseConfigBool(in.Config, true, "natGw", "enabled")
	if err != nil {
		return nil, err
	}

	return []client.Object{
		&corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ovn-vpc-nat-config",
				Namespace: in.Namespace,
			},
			// imagePullSecret is maintained by the native controller and is
			// preserved by the resource update merge rather than rendered here.
			Data: map[string]string{"image": image},
		},
		&corev1.ConfigMap{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ovn-vpc-nat-gw-config",
				Namespace: in.Namespace,
			},
			Data: map[string]string{"enable-vpc-nat-gw": strconv.FormatBool(enabled)},
		},
	}, nil
}

func baseConfigString(config map[string]any, path ...string) (string, error) {
	value, found, err := baseConfigValue(config, path...)
	if err != nil || !found || value == nil {
		return "", err
	}
	result, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("render base: %s must be a string", strings.Join(path, "."))
	}
	return result, nil
}

func baseConfigBool(config map[string]any, defaultValue bool, path ...string) (bool, error) {
	value, found, err := baseConfigValue(config, path...)
	if err != nil || !found || value == nil {
		return defaultValue, err
	}
	result, ok := value.(bool)
	if !ok {
		return false, fmt.Errorf("render base: %s must be a boolean", strings.Join(path, "."))
	}
	return result, nil
}

func baseConfigValue(config map[string]any, path ...string) (any, bool, error) {
	var current any = config
	for index, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			if current == nil {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("render base: %s must be an object", strings.Join(path[:index], "."))
		}
		current, ok = object[key]
		if !ok {
			return nil, false, nil
		}
	}
	return current, true, nil
}

func baseImagePullSecrets(config map[string]any) ([]string, error) {
	value, found, err := baseConfigValue(config, "image", "pullSecrets")
	if err != nil || !found || value == nil {
		return nil, err
	}
	switch secrets := value.(type) {
	case []string:
		return append([]string(nil), secrets...), nil
	case []any:
		result := make([]string, 0, len(secrets))
		for index, item := range secrets {
			name, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("render base: image.pullSecrets[%d] must be a string", index)
			}
			result = append(result, name)
		}
		return result, nil
	default:
		return nil, errors.New("render base: image.pullSecrets must be a list")
	}
}

func baseLocalObjectReferences(names []string) []corev1.LocalObjectReference {
	if len(names) == 0 {
		return nil
	}
	refs := make([]corev1.LocalObjectReference, 0, len(names))
	for _, name := range names {
		refs = append(refs, corev1.LocalObjectReference{Name: name})
	}
	return refs
}
