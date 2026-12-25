package render

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	componentDefaultNamespace = "kube-system"
	componentDefaultImagePol  = string(corev1.PullIfNotPresent)
	componentDefaultLogDir    = "/var/log"
	componentDefaultKubelet   = "/var/lib/kubelet"
	componentDefaultOVSPath   = "/etc/origin/openvswitch"
	componentDefaultOVNPath   = "/etc/origin/ovn"
	componentDefaultIPSecPath = "/etc/origin/ovs_ipsec_keys"
)

type componentNetwork struct {
	Stack       string
	PodCIDR     string
	PodGateway  string
	JoinCIDR    string
	ServiceCIDR string
	MTU         int64
}

func componentLookup(config map[string]any, path ...string) (any, bool, error) {
	if len(path) == 0 {
		return config, config != nil, nil
	}
	var current any = config
	for index, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			if current == nil {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("%s must be an object", strings.Join(path[:index], "."))
		}
		current, ok = object[key]
		if !ok {
			return nil, false, nil
		}
	}
	if current == nil {
		return nil, false, nil
	}
	return current, true, nil
}

func componentMapAt(config map[string]any, path ...string) (map[string]any, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	result, ok := value.(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%s must be an object", strings.Join(path, "."))
	}
	return result, true, nil
}

func componentStringAt(config map[string]any, path ...string) (string, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return "", found, err
	}
	result, ok := value.(string)
	if !ok {
		return "", false, fmt.Errorf("%s must be a string", strings.Join(path, "."))
	}
	return result, true, nil
}

func componentBoolAt(config map[string]any, path ...string) (bool, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return false, found, err
	}
	result, ok := value.(bool)
	if !ok {
		return false, false, fmt.Errorf("%s must be a boolean", strings.Join(path, "."))
	}
	return result, true, nil
}

func componentInt64At(config map[string]any, path ...string) (int64, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return 0, found, err
	}
	result, ok := componentInteger(value)
	if !ok {
		return 0, false, fmt.Errorf("%s must be an integer", strings.Join(path, "."))
	}
	return result, true, nil
}

func componentStringDefaultAt(config map[string]any, defaultValue string, path ...string) (string, error) {
	value, found, err := componentStringAt(config, path...)
	if err != nil {
		return "", err
	}
	if !found {
		return defaultValue, nil
	}
	return value, nil
}

func componentBoolDefaultAt(config map[string]any, defaultValue bool, path ...string) (bool, error) {
	value, found, err := componentBoolAt(config, path...)
	if err != nil {
		return false, err
	}
	if !found {
		return defaultValue, nil
	}
	return value, nil
}

func componentInt64DefaultAt(config map[string]any, defaultValue int64, path ...string) (int64, error) {
	value, found, err := componentInt64At(config, path...)
	if err != nil {
		return 0, err
	}
	if !found {
		return defaultValue, nil
	}
	return value, nil
}

func componentStringListAt(config map[string]any, path ...string) ([]string, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	switch values := value.(type) {
	case []string:
		return append([]string(nil), values...), true, nil
	case []any:
		result := make([]string, 0, len(values))
		for index, item := range values {
			text, ok := item.(string)
			if !ok {
				return nil, false, fmt.Errorf("%s[%d] must be a string", strings.Join(path, "."), index)
			}
			result = append(result, text)
		}
		return result, true, nil
	default:
		return nil, false, fmt.Errorf("%s must be a list of strings", strings.Join(path, "."))
	}
}

func componentStringMapAt(config map[string]any, path ...string) (map[string]string, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	switch values := value.(type) {
	case map[string]string:
		result := make(map[string]string, len(values))
		for key, item := range values {
			result[key] = item
		}
		return result, true, nil
	case map[string]any:
		result := make(map[string]string, len(values))
		for key, item := range values {
			text, ok := item.(string)
			if !ok {
				return nil, false, fmt.Errorf("%s.%s must be a string", strings.Join(path, "."), key)
			}
			result[key] = text
		}
		return result, true, nil
	default:
		return nil, false, fmt.Errorf("%s must be an object of strings", strings.Join(path, "."))
	}
}

func componentScalarString(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	default:
		if integer, ok := componentInteger(typed); ok {
			return strconv.FormatInt(integer, 10), true
		}
	}
	return "", false
}

func componentInteger(value any) (int64, bool) {
	reflected := reflect.ValueOf(value)
	if !reflected.IsValid() {
		return 0, false
	}
	switch reflected.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflected.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		unsigned := reflected.Uint()
		if unsigned > math.MaxInt64 {
			return 0, false
		}
		return int64(unsigned), true
	case reflect.Float32, reflect.Float64:
		number := reflected.Float()
		if math.Trunc(number) != number || number > math.MaxInt64 || number < math.MinInt64 {
			return 0, false
		}
		return int64(number), true
	default:
		return 0, false
	}
}

func componentTolerationsAt(config map[string]any, path ...string) ([]corev1.Toleration, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", strings.Join(path, "."), err)
	}
	var tolerations []corev1.Toleration
	if err := json.Unmarshal(data, &tolerations); err != nil {
		return nil, false, fmt.Errorf("%s must be a list of tolerations: %w", strings.Join(path, "."), err)
	}
	return tolerations, true, nil
}

func componentAffinityAt(config map[string]any, path ...string) (*corev1.Affinity, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", strings.Join(path, "."), err)
	}
	affinity := &corev1.Affinity{}
	if err := json.Unmarshal(data, affinity); err != nil {
		return nil, false, fmt.Errorf("%s must be a Kubernetes affinity object: %w", strings.Join(path, "."), err)
	}
	return affinity, true, nil
}

func componentEnvironmentAt(config map[string]any, path ...string) ([]corev1.EnvVar, bool, error) {
	value, found, err := componentLookup(config, path...)
	if err != nil || !found {
		return nil, found, err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", strings.Join(path, "."), err)
	}
	var variables []corev1.EnvVar
	if err := json.Unmarshal(data, &variables); err != nil {
		return nil, false, fmt.Errorf("%s must be a list of literal environment variables: %w", strings.Join(path, "."), err)
	}
	field := strings.Join(path, ".")
	for index := range variables {
		if variables[index].Name == "" {
			return nil, false, fmt.Errorf("%s[%d].name is required", field, index)
		}
		if variables[index].ValueFrom != nil {
			return nil, false, fmt.Errorf("%s[%d] must be a literal value", field, index)
		}
	}
	return variables, true, nil
}

func componentNetworkSettings(config map[string]any) (componentNetwork, error) {
	stack, err := componentStringDefaultAt(config, "IPv4", "networking", "stack")
	if err != nil {
		return componentNetwork{}, err
	}
	switch stack {
	case "IPv4", "IPv6", "Dual":
	default:
		return componentNetwork{}, errors.New("networking.stack must be IPv4, IPv6 or Dual")
	}

	podV4, err := componentStringDefaultAt(config, "10.16.0.0/16", "networking", "pods", "cidr", "v4")
	if err != nil {
		return componentNetwork{}, err
	}
	podV6, err := componentStringDefaultAt(config, "fd00:10:16::/112", "networking", "pods", "cidr", "v6")
	if err != nil {
		return componentNetwork{}, err
	}
	gatewayV4, err := componentStringDefaultAt(config, "10.16.0.1", "networking", "pods", "gateways", "v4")
	if err != nil {
		return componentNetwork{}, err
	}
	gatewayV6, err := componentStringDefaultAt(config, "fd00:10:16::1", "networking", "pods", "gateways", "v6")
	if err != nil {
		return componentNetwork{}, err
	}
	joinV4, err := componentStringDefaultAt(config, "100.64.0.0/16", "networking", "join", "cidr", "v4")
	if err != nil {
		return componentNetwork{}, err
	}
	joinV6, err := componentStringDefaultAt(config, "fd00:100:64::/112", "networking", "join", "cidr", "v6")
	if err != nil {
		return componentNetwork{}, err
	}
	serviceV4, err := componentStringDefaultAt(config, "10.96.0.0/12", "networking", "services", "cidr", "v4")
	if err != nil {
		return componentNetwork{}, err
	}
	serviceV6, err := componentStringDefaultAt(config, "fd00:10:96::/112", "networking", "services", "cidr", "v6")
	if err != nil {
		return componentNetwork{}, err
	}
	mtu, err := componentInt64DefaultAt(config, 0, "networking", "pods", "mtu")
	if err != nil {
		return componentNetwork{}, err
	}
	if mtu < 0 || mtu > 9216 {
		return componentNetwork{}, errors.New("networking.pods.mtu must be between 0 and 9216")
	}

	network := componentNetwork{Stack: stack, MTU: mtu}
	network.PodCIDR, err = componentActivePair(stack, podV4, podV6, "networking.pods.cidr")
	if err != nil {
		return componentNetwork{}, err
	}
	network.PodGateway, err = componentActivePair(stack, gatewayV4, gatewayV6, "networking.pods.gateways")
	if err != nil {
		return componentNetwork{}, err
	}
	network.JoinCIDR, err = componentActivePair(stack, joinV4, joinV6, "networking.join.cidr")
	if err != nil {
		return componentNetwork{}, err
	}
	network.ServiceCIDR, err = componentActivePair(stack, serviceV4, serviceV6, "networking.services.cidr")
	if err != nil {
		return componentNetwork{}, err
	}
	return network, nil
}

func componentActivePair(stack, v4, v6, field string) (string, error) {
	switch stack {
	case "IPv4":
		if v4 == "" {
			return "", fmt.Errorf("%s.v4 is required for IPv4 networking", field)
		}
		return v4, nil
	case "IPv6":
		if v6 == "" {
			return "", fmt.Errorf("%s.v6 is required for IPv6 networking", field)
		}
		return v6, nil
	case "Dual":
		if v4 == "" || v6 == "" {
			return "", fmt.Errorf("%s.v4 and %s.v6 are required for dual-stack networking", field, field)
		}
		return v4 + "," + v6, nil
	default:
		return "", fmt.Errorf("unsupported network stack %q", stack)
	}
}

func componentServiceIPList(in model.RenderInput) string {
	return strings.Join(in.ServiceIPs, ",")
}

func componentImage(in model.RenderInput, key string) (string, error) {
	image := strings.TrimSpace(in.Images[key])
	if image == "" {
		return "", fmt.Errorf("image for %s is required", key)
	}
	return image, nil
}

func componentPullPolicy(config map[string]any) (corev1.PullPolicy, error) {
	policy, err := componentStringDefaultAt(config, componentDefaultImagePol, "image", "pullPolicy")
	if err != nil {
		return "", err
	}
	if policy == "" {
		policy = componentDefaultImagePol
	}
	return corev1.PullPolicy(policy), nil
}

func componentPullSecrets(in model.RenderInput, account string) ([]corev1.LocalObjectReference, error) {
	if in.AccountPullSecrets[account] {
		return nil, nil
	}
	names, found, err := componentStringListAt(in.Config, "image", "pullSecrets")
	if err != nil || !found || len(names) == 0 {
		return nil, err
	}
	secrets := make([]corev1.LocalObjectReference, 0, len(names))
	for index, name := range names {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("image.pullSecrets[%d] must not be empty", index)
		}
		secrets = append(secrets, corev1.LocalObjectReference{Name: name})
	}
	return secrets, nil
}
