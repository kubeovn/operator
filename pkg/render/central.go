package render

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"path"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// Central renders one independently stoppable member. replicas is the target
// for this Deployment.
func Central(in model.RenderInput, slot int, replicas int32) (*appsv1.Deployment, error) {
	if err := centralLayout(in); err != nil {
		return nil, err
	}
	if slot < 0 || slot >= len(in.Bindings) {
		return nil, fmt.Errorf("Central slot %d outside %d bindings", slot, len(in.Bindings))
	}
	if replicas != 0 && replicas != 1 {
		return nil, fmt.Errorf("Central slot %d requires zero or one replica, got %d", slot, replicas)
	}
	mode, err := componentStringDefaultAt(in.Config, "cluster", "central", "mode")
	if err != nil {
		return nil, err
	}
	if mode != "cluster" {
		return nil, fmt.Errorf("unsupported central.mode %q", mode)
	}
	binding := in.Bindings[slot]
	if err := validateCentralStartup(in, slot); err != nil {
		return nil, fmt.Errorf("render %s: %w", model.CentralName(slot), err)
	}

	deployment, err := componentLoadDeployment("components_assets/central.yaml")
	if err != nil {
		return nil, err
	}
	// Dedicated selectors always exclude the temporarily labelled source Pods.
	selector := centralLabels()
	selector[model.Group+"/installation-uid"] = string(in.UID)
	selector[model.SlotLabel] = model.SlotName(slot)
	deployment.ObjectMeta = centralMetadata(in, model.CentralName(slot), maps.Clone(selector))
	deployment.Spec.Selector = &metav1.LabelSelector{MatchLabels: selector}
	deployment.Spec.Replicas = &replicas
	deployment.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}

	template := &deployment.Spec.Template
	maps.Copy(template.Labels, selector)
	if in.Bundle.Version != "" {
		deployment.Labels["app.kubernetes.io/version"] = in.Bundle.Version
	}
	if err := centralPlacement(template, in, binding.Node); err != nil {
		return nil, err
	}
	tls, err := componentBoolDefaultAt(in.Config, false, "networking", "tls", "enabled")
	if err != nil {
		return nil, err
	}
	if err := centralVolumes(&template.Spec, in.Config, binding.StoragePath, tls); err != nil {
		return nil, err
	}
	if err := centralContainers(template, in, slot, tls); err != nil {
		return nil, err
	}
	return deployment, nil
}

func validateCentralStartup(in model.RenderInput, slot int) error {
	b := in.Bindings[slot]
	if b.Node == "" || b.NodeUID == "" || b.Address == "" {
		return errors.New("incomplete Node binding")
	}
	switch b.Mode {
	case "seed", "join", "restart":
	default:
		return fmt.Errorf("invalid Central startup mode %q", b.Mode)
	}
	count := len(in.Bindings)
	if b.Standalone {
		if count != 1 || b.Mode == "join" || b.HasRaftIDs() {
			return errors.New("invalid standalone Central binding")
		}
	} else if count == 1 || b.Mode == "restart" || b.NBSID != "" || b.SBSID != "" {
		if b.NBCID == "" || b.SBCID == "" || b.NBSID == "" || b.SBSID == "" {
			return errors.New("missing persisted NB or SB identity")
		}
	}
	// Health evaluation renders join targets before the bootstrap inspection.
	if b.StorageID == "" && b.Mode != "join" {
		return errors.New("missing Central storage identity")
	}
	if _, err := centralAddresses("OVN_DB_IPS", in.ServiceIPs, count, slot); err != nil {
		return err
	}
	// Native joiners fall back to the first address when no peer replies.
	// A replacement can therefore have a different peer order from its slot.
	index := slices.Index(b.StartupIPs, b.Address)
	if index < 0 || b.Mode == "join" && index == 0 || b.Mode == "seed" && index != 0 {
		return fmt.Errorf("invalid native %s address order for %s", b.Mode, b.Address)
	}
	_, err := centralAddresses("NODE_IPS", b.StartupIPs, count, index)
	return err
}

func centralAddresses(name string, addresses []string, count, slot int) (netip.Addr, error) {
	if len(addresses) != count {
		return netip.Addr{}, fmt.Errorf("%s requires %d addresses, got %d", name, count, len(addresses))
	}
	parsed := make([]netip.Addr, 0, count)
	for i, raw := range addresses {
		ip, err := netip.ParseAddr(raw)
		if err != nil || ip.Zone() != "" || ip.IsUnspecified() {
			return netip.Addr{}, fmt.Errorf("invalid %s[%d] address %q", name, i, raw)
		}
		if slices.Contains(parsed, ip.Unmap()) {
			return netip.Addr{}, fmt.Errorf("duplicate %s address %q", name, raw)
		}
		if i != 0 && ip.Unmap().Is6() != parsed[0].Is6() {
			return netip.Addr{}, fmt.Errorf("%s must use a single address family", name)
		}
		parsed = append(parsed, ip.Unmap())
	}
	return parsed[slot], nil
}

func centralVolumes(pod *corev1.PodSpec, config map[string]any, storage string, tls bool) error {
	if storage == "" {
		var err error
		storage, err = componentStringDefaultAt(config, componentDefaultOVNPath, "ovsOvn", "hostPaths", "ovn")
		if err != nil {
			return err
		}
	}
	if !path.IsAbs(storage) || path.Clean(storage) == "/" || slices.Contains(strings.Split(storage, "/"), "..") {
		return fmt.Errorf("invalid Central storage path %q", storage)
	}
	logDir, err := componentStringDefaultAt(config, componentDefaultLogDir, "logging", "directory")
	if err != nil {
		return err
	}
	if !path.IsAbs(logDir) {
		return errors.New("logging.directory must be an absolute path")
	}
	if !tls {
		pod.Volumes = slices.DeleteFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == "kube-ovn-tls" })
	}
	for i := range pod.Volumes {
		volume := &pod.Volumes[i]
		switch volume.Name {
		case "host-config-ovn":
			volume.HostPath.Path = storage
		case "host-log-ovn":
			volume.HostPath.Path = path.Join(logDir, "ovn")
		case "kube-ovn-tls":
			// An enabled database cannot safely start without the trust bundle.
			volume.Secret.Optional = nil
		}
	}
	return nil
}

func centralContainers(template *corev1.PodTemplateSpec, in model.RenderInput, slot int, tls bool) error {
	if err := setComponentImages(in, template, false); err != nil {
		return err
	}
	pod := &template.Spec
	values, err := centralEnvironment(in.Config)
	if err != nil {
		return err
	}
	values["ENABLE_SSL"] = strconv.FormatBool(tls)
	for i := range pod.Containers {
		c := &pod.Containers[i]
		values["NODE_IPS"] = centralNodeIPs(in, slot, c.Name)
		for j := range c.Env {
			if value, ok := values[c.Env[j].Name]; ok {
				c.Env[j].Value = value
			}
		}
		if !tls {
			c.VolumeMounts = slices.DeleteFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" })
		}
		if err := centralProbes(c, in.Config); err != nil {
			return err
		}
	}
	return centralManagerSettings(pod, in.Config)
}

// RebindCentral moves an issued template to a replacement host without
// picking up any other changes from a paused release.
func RebindCentral(pod *corev1.PodSpec, in model.RenderInput, slot int) error {
	if pod.NodeName == in.Bindings[slot].Node {
		return nil
	}
	if err := validateCentralStartup(in, slot); err != nil {
		return fmt.Errorf("rebind %s: %w", model.CentralName(slot), err)
	}
	pod.NodeName = in.Bindings[slot].Node
	for i := range pod.Containers {
		c := &pod.Containers[i]
		for j := range c.Env {
			if c.Env[j].Name == "NODE_IPS" {
				c.Env[j].Value = centralNodeIPs(in, slot, c.Name)
			}
		}
	}
	return nil
}

func centralNodeIPs(in model.RenderInput, slot int, container string) string {
	addresses := in.Bindings[slot].StartupIPs
	if len(in.Bindings) == 3 {
		switch container {
		case "ovn-northd":
			addresses = in.ServiceIPs
		case "ovn-central":
			// The native leader checker excludes itself by Pod IP.
			addresses = slices.Clone(in.ServiceIPs)
			addresses[slot] = in.Bindings[slot].Address
		}
	}
	return strings.Join(addresses, ",")
}
