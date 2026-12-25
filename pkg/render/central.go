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

// Central renders one independently stoppable voter. replicas is the target
// for this Deployment, not the size of the Raft group.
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
	managed, err := centralStartup(in, slot)
	if err != nil {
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
	if err := centralContainers(&template.Spec, in, slot, managed, tls); err != nil {
		return nil, err
	}
	return deployment, nil
}

func centralStartup(in model.RenderInput, slot int) ([]corev1.EnvVar, error) {
	b := in.Bindings[slot]
	if b.Node == "" || b.NodeUID == "" || b.Address == "" {
		return nil, errors.New("incomplete Node binding")
	}
	switch b.Mode {
	case "seed", "join", "restart":
	default:
		return nil, fmt.Errorf("invalid OVN_START_MODE %q", b.Mode)
	}
	if b.NBCID == "" || b.SBCID == "" || b.NBSID == "" || b.SBSID == "" {
		return nil, errors.New("missing persisted NB or SB identity")
	}
	// Health evaluation renders join targets before the bootstrap inspection.
	// Only the start path can authorize and persist their actual storage ID.
	if b.StorageID == "" && b.Mode != "join" {
		return nil, errors.New("missing OVN_STORAGE_ID")
	}

	count := len(in.Bindings)
	if _, err := centralAddresses("OVN_DB_IPS", in.ServiceIPs, count, slot); err != nil {
		return nil, err
	}
	address, err := netip.ParseAddr(b.Address)
	if err != nil || address.Zone() != "" || address.IsUnspecified() {
		return nil, fmt.Errorf("invalid bound Raft address %q", b.Address)
	}
	// Retained voters must not roll when a peer moves. Use only this slot's
	// original startup list, never a list reconstructed from current Nodes.
	if b.Mode != "restart" || len(b.StartupIPs) != 0 {
		local, err := centralAddresses("NODE_IPS", b.StartupIPs, count, slot)
		if err != nil {
			return nil, err
		}
		if local.Unmap() != address.Unmap() {
			return nil, fmt.Errorf("NODE_IPS[%d] does not match the bound address %q", slot, b.Address)
		}
	}
	return []corev1.EnvVar{
		{Name: "KUBE_OVN_OPERATOR", Value: "true"},
		{Name: "OVN_MEMBER", Value: model.SlotName(slot)},
		{Name: "OVN_DB_IPS", Value: componentServiceIPList(in)},
		{Name: "LOCAL_SERVICE_IP", Value: in.ServiceIPs[slot]},
		{Name: "OVN_START_MODE", Value: b.Mode},
		{Name: "OVN_STORAGE_ID", Value: b.StorageID},
		{Name: "OVN_NB_CID", Value: b.NBCID},
		{Name: "OVN_NB_SID", Value: b.NBSID},
		{Name: "OVN_SB_CID", Value: b.SBCID},
		{Name: "OVN_SB_SID", Value: b.SBSID},
	}, nil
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

func centralContainers(pod *corev1.PodSpec, in model.RenderInput, slot int, managed []corev1.EnvVar, tls bool) error {
	image, err := componentImage(in, "kubeovn")
	if err != nil {
		return err
	}
	policy, err := componentPullPolicy(in.Config)
	if err != nil {
		return err
	}
	pod.ImagePullSecrets, err = componentPullSecrets(in, pod.ServiceAccountName)
	if err != nil {
		return err
	}
	for i := range pod.InitContainers {
		pod.InitContainers[i].Image = image
		pod.InitContainers[i].ImagePullPolicy = policy
	}
	values, err := centralEnvironment(in.Config)
	if err != nil {
		return err
	}
	values["ENABLE_SSL"] = strconv.FormatBool(tls)
	values["NODE_IPS"] = strings.Join(in.Bindings[slot].StartupIPs, ",")
	for i := range pod.Containers {
		c := &pod.Containers[i]
		c.Image, c.ImagePullPolicy = image, policy
		for j := range c.Env {
			if value, ok := values[c.Env[j].Name]; ok {
				c.Env[j].Value = value
			}
		}
		c.Env = append(c.Env, managed...)
		if !tls {
			c.VolumeMounts = slices.DeleteFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" })
		}
		if err := centralProbes(c, in.Config); err != nil {
			return err
		}
	}
	return centralManagerSettings(pod, in.Config)
}
