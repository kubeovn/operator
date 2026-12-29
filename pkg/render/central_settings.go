package render

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func centralPlacement(template *corev1.PodTemplateSpec, in model.RenderInput, node string) error {
	config := in.Config
	labels, _, err := componentStringMapAt(config, "central", "podLabels")
	if err != nil {
		return err
	}
	for key, value := range labels {
		switch key {
		case "ovn-nb-leader", "ovn-sb-leader", "ovn-northd-leader":
			return fmt.Errorf("central.podLabels.%s is maintained by the leader checker", key)
		}
		if required, exists := template.Labels[key]; exists && required != value {
			return fmt.Errorf("central.podLabels.%s conflicts with the Central template", key)
		}
		template.Labels[key] = value
	}
	template.Annotations, _, err = componentStringMapAt(config, "central", "podAnnotations")
	if err != nil {
		return err
	}

	pod := &template.Spec
	// central.nodeSelector was evaluated when the binding was chosen. Do not
	// carry the asset's initial master selection into an already bound slot.
	pod.NodeName = node
	if global, found, err := componentStringMapAt(config, "global", "nodeSelector"); err != nil {
		return err
	} else if found {
		// Resolve copies inherited selectors into central. Never apply a
		// different global constraint after a component override, including {}.
		selector, set, err := componentStringMapAt(config, "central", "nodeSelector")
		if err != nil {
			return err
		}
		if !set || maps.Equal(selector, global) {
			pod.NodeSelector = global
		}
	}
	for _, section := range []string{"central", "global"} {
		tolerations, found, err := componentTolerationsAt(config, section, "tolerations")
		if err != nil {
			return err
		}
		if found {
			pod.Tolerations = tolerations
			break
		}
	}
	pod.PriorityClassName, err = componentStringDefaultAt(config, pod.PriorityClassName, "central", "priorityClassName")
	if err != nil {
		return err
	}
	affinity, found, err := componentAffinityAt(config, "central", "affinity")
	if err != nil {
		return err
	}
	if !found {
		affinity = &corev1.Affinity{}
	}
	if affinity.PodAntiAffinity == nil {
		affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
	}
	// Keep the packaged hostname constraint alongside any user-supplied
	// terms, matching the source Pods as well during a legacy transfer.
	required := pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if in.Legacy {
		required[0].LabelSelector.MatchLabels = map[string]string{"app": centralComponent}
	}
	anti := affinity.PodAntiAffinity
	anti.RequiredDuringSchedulingIgnoredDuringExecution = append(anti.RequiredDuringSchedulingIgnoredDuringExecution, required...)
	pod.Affinity = affinity
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	pod.TerminationGracePeriodSeconds = &grace
	return nil
}

// Override only configured values, preserving the embedded process defaults
// and the order of the downward API entries in every container.
func centralEnvironment(config map[string]any) (map[string]string, error) {
	values := map[string]string{}
	for _, option := range []struct {
		name string
		path []string
	}{
		{"PROBE_INTERVAL", []string{"central", "databaseInactivityProbeIntervalMs"}},
		{"OVN_NORTHD_PROBE_INTERVAL", []string{"central", "northd", "probeIntervalMs"}},
		{"OVN_LEADER_PROBE_INTERVAL", []string{"central", "leaderCheckIntervalSeconds"}},
		{"OVN_NORTHD_N_THREADS", []string{"central", "northd", "threads"}},
	} {
		value, found, err := componentInt64At(config, option.path...)
		if err != nil {
			return nil, err
		}
		if found {
			if value < 0 || option.name == "OVN_NORTHD_N_THREADS" && value == 0 {
				return nil, fmt.Errorf("invalid %s: %d", strings.Join(option.path, "."), value)
			}
			values[option.name] = strconv.FormatInt(value, 10)
		}
	}
	if compact, found, err := componentBoolAt(config, "networking", "enableCompact"); err != nil {
		return nil, err
	} else if found {
		values["ENABLE_COMPACT"] = strconv.FormatBool(compact)
	}
	if bind, found, err := componentBoolAt(config, "features", "enableBindLocalIp"); err != nil {
		return nil, err
	} else if found {
		values["ENABLE_BIND_LOCAL_IP"] = strconv.FormatBool(bind)
	}
	for _, bound := range []struct{ key, name string }{
		{"minVersion", "TLS_MIN_VERSION"}, {"maxVersion", "TLS_MAX_VERSION"},
	} {
		version, found, err := componentStringAt(config, "networking", "tls", bound.key)
		if err != nil {
			return nil, err
		}
		if found {
			values[bound.name] = version
		}
	}
	suites, found, err := componentStringListAt(config, "networking", "tls", "cipherSuites")
	if err != nil {
		return nil, err
	}
	if found {
		values["TLS_CIPHER_SUITES"] = strings.Join(suites, ",")
	}
	return values, nil
}

func centralProbes(c *corev1.Container, config map[string]any) error {
	for _, item := range []struct {
		name  string
		probe *corev1.Probe
	}{
		{"startupProbe", c.StartupProbe}, {"readinessProbe", c.ReadinessProbe}, {"livenessProbe", c.LivenessProbe},
	} {
		p := item.probe
		if p == nil {
			continue
		}
		// DeepDerivative compares integer zeroes literally. Match the API
		// defaults so an unchanged live template passes the rollout check.
		if p.SuccessThreshold == 0 {
			p.SuccessThreshold = 1
		}
		if p.FailureThreshold == 0 {
			p.FailureThreshold = 3
		}
		for _, field := range []struct {
			name   string
			target *int32
		}{
			{"initialDelaySeconds", &p.InitialDelaySeconds},
			{"periodSeconds", &p.PeriodSeconds},
			{"timeoutSeconds", &p.TimeoutSeconds},
			{"failureThreshold", &p.FailureThreshold},
			{"successThreshold", &p.SuccessThreshold},
		} {
			value, found, err := componentInt64At(config, "central", item.name, field.name)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if value < 0 || value > math.MaxInt32 || (value == 0 && field.name != "initialDelaySeconds") ||
				(field.name == "successThreshold" && item.name != "readinessProbe" && value != 1) {
				return fmt.Errorf("invalid central.%s.%s: %d", item.name, field.name, value)
			}
			*field.target = int32(value)
		}
	}
	return nil
}

func centralManagerSettings(pod *corev1.PodSpec, config map[string]any) error {
	manager := &pod.Containers[0]
	for _, option := range []struct{ key, flag string }{
		{"level", "--v="}, {"maxSizeMB", "--log_file_max_size="},
	} {
		for _, section := range []string{"central", "global"} {
			value, found, err := componentInt64At(config, section, "logging", option.key)
			if err != nil {
				return err
			}
			if found {
				manager.Args = append(manager.Args, option.flag+strconv.FormatInt(value, 10))
				break
			}
		}
	}
	args, _, err := componentStringListAt(config, "central", "extraArgs")
	if err != nil {
		return err
	}
	if len(args) != 0 {
		return errors.New("central.extraArgs are unsupported for the upstream Central entrypoint")
	}
	extra, _, err := componentEnvironmentAt(config, "central", "extraEnv")
	if err != nil {
		return err
	}
	if len(extra) != 0 {
		return errors.New("central.extraEnv are unsupported for the upstream Central entrypoint")
	}
	for _, group := range []struct {
		name string
		list corev1.ResourceList
	}{
		{"requests", manager.Resources.Requests}, {"limits", manager.Resources.Limits},
	} {
		overrides, _, err := componentMapAt(config, "central", "resources", group.name)
		if err != nil {
			return err
		}
		for name, raw := range overrides {
			text, ok := componentScalarString(raw)
			if !ok {
				return fmt.Errorf("central.resources.%s.%s must be a quantity", group.name, name)
			}
			quantity, err := resource.ParseQuantity(text)
			if err != nil {
				return fmt.Errorf("central.resources.%s.%s: %w", group.name, name, err)
			}
			if name == "ephemeralStorage" {
				name = string(corev1.ResourceEphemeralStorage)
			}
			group.list[corev1.ResourceName(name)] = quantity
		}
	}
	return nil
}
