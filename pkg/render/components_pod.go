package render

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	api "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

func setComponentImages(in model.RenderInput, template *corev1.PodTemplateSpec, dpdk bool) error {
	pod := &template.Spec
	key := release.ComponentKubeOVN
	if dpdk {
		key = release.ComponentDPDK
	}
	image, err := componentImage(in, key)
	if err != nil {
		return err
	}
	policy, err := componentPullPolicy(in.Config)
	if err != nil {
		return err
	}
	names, err := baseImagePullSecrets(in.Config)
	if err != nil {
		return err
	}
	for i, name := range names {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("image.pullSecrets[%d] must not be empty", i)
		}
	}
	if in.AccountPullSecrets[pod.ServiceAccountName] {
		// Admission copies ServiceAccount references only on Pod creation.
		// Keep a hash even for an empty list so OnDelete can identify old Pods.
		pod.ImagePullSecrets = nil
		if template.Annotations == nil {
			template.Annotations = map[string]string{}
		}
		digest := sha256.Sum256([]byte(strings.Join(names, "\x00")))
		template.Annotations[model.Group+"/image-pull-refs-hash"] = hex.EncodeToString(digest[:])
	} else {
		pod.ImagePullSecrets = baseLocalObjectReferences(names)
	}
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			c := &containers[i]
			c.Image, c.ImagePullPolicy = image, policy
		}
	}
	return nil
}

func (r *componentRenderer) containers(template *corev1.PodTemplateSpec, opts *componentPodSettings, asset string) error {
	if err := setComponentImages(r.in, template, asset == componentOVSDPDKAsset); err != nil {
		return err
	}

	pod := &template.Spec
	r.volumes(pod)
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			c := &containers[i]
			for j := range c.VolumeMounts {
				m := &c.VolumeMounts[j]
				switch m.Name {
				case "shared-dir", "shareddir":
					m.MountPath = path.Join(*r.cfg.Kubelet.Directory, "pods")
				case "cni-conf":
					m.MountPath = *r.cfg.CNI.ConfigFile.MountDirectory
				}
			}
			switch c.Name {
			case "install-cni":
				if err := r.installer(pod, c); err != nil {
					return err
				}
			case "hostpath-init":
				if asset == componentOVSAsset && *r.cfg.OVSOvn.DisableModulesManagement {
					const loadModules = "/usr/share/openvswitch/scripts/ovs-ctl load-kmod"
					const disableModules = "ln -sf /bin/true /usr/local/sbin/modprobe\nln -sf /bin/true /usr/local/sbin/modinfo\nln -sf /bin/true /usr/local/sbin/rmmod"
					c.Command[2] = strings.Replace(c.Command[2], loadModules, disableModules, 1)
				}
			}
		}
	}

	// The first container is the component process in every native asset.
	// Sidecars keep their own security contexts, budgets and health checks.
	main := &pod.Containers[0]
	r.arguments(main, opts, asset)
	r.environment(main, asset)
	main.Env = append(main.Env, opts.ExtraEnv...)
	if logging := r.cfg.OVSOvn.Logging; logging != nil {
		switch main.Name {
		case "openvswitch":
			if logging.Level != nil {
				componentOVSVerbosity(main, *logging.Level)
			}
		case "cni-server":
			if logging.MaxSizeMB != nil {
				componentOVSRotation(pod, *logging.MaxSizeMB)
			}
		}
	}
	r.probes(main, opts, asset)
	return r.resources(&main.Resources, opts.Resources, asset == componentOVSDPDKAsset)
}

func (r *componentRenderer) volumes(pod *corev1.PodSpec) {
	cfg := &r.cfg
	if !*cfg.Networking.TLS.Enabled {
		pod.Volumes = slices.DeleteFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == "kube-ovn-tls" })
		main := &pod.Containers[0]
		main.VolumeMounts = slices.DeleteFunc(main.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" })
	}
	logDir := *cfg.Logging.Directory
	for i := range pod.Volumes {
		v := &pod.Volumes[i]
		switch v.Name {
		case "kube-ovn-tls":
			v.Secret.Optional = nil
		case "kube-ovn-log":
			v.HostPath.Path = path.Join(logDir, "kube-ovn")
		case "host-log-ovn", "ovn-log":
			v.HostPath.Path = path.Join(logDir, "ovn")
		case "host-log-ovs":
			v.HostPath.Path = path.Join(logDir, "openvswitch")
		case "host-config-openvswitch", "systemid":
			v.HostPath.Path = *cfg.OVSOvn.HostPaths.OVS
		case "host-config-ovn":
			v.HostPath.Path = *cfg.OVSOvn.HostPaths.OVN
		case "shared-dir", "shareddir":
			v.HostPath.Path = path.Join(*cfg.Kubelet.Directory, "pods")
		case "cni-conf":
			v.HostPath.Path = *cfg.CNI.ConfigFile.HostDirectory
		case "cni-bin":
			v.HostPath.Path = *cfg.CNI.BinaryDirectory
		case "ovs-ipsec-keys":
			v.HostPath.Path = *cfg.Networking.IPsec.KeysDirectory
		}
	}
}

func (r *componentRenderer) installer(pod *corev1.PodSpec, c *corev1.Container) error {
	cni := r.cfg.CNI
	dir := path.Clean(*cni.ConfigFile.MountDirectory)
	if dir == "/opt/cni/bin" || *cni.Tooling.Mount && dir == "/usr/local/bin" {
		return fmt.Errorf("cni.configFile.mountDirectory %q conflicts with another install-cni mount", dir)
	}
	c.Command = componentFlags{
		"--install-cni-plugins": *cni.InstallCNIPlugins,
		"--cni-conf-dir":        *cni.ConfigFile.MountDirectory,
		"--cni-conf-file":       *cni.ConfigFile.SourceFile,
		"--cni-conf-name":       *cni.ConfigFile.Priority + "-kube-ovn.conflist",
	}.apply(c.Command)
	if *cni.Tooling.Mount {
		pod.Volumes = append(pod.Volumes, corev1.Volume{
			Name:         "local-bin",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: *cni.Tooling.HostDirectory}},
		})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "local-bin", MountPath: "/usr/local/bin"})
	}
	return nil
}

func (r *componentRenderer) environment(c *corev1.Container, asset string) {
	cfg := &r.cfg
	tls := cfg.Networking.TLS
	for i := range c.Env {
		e := &c.Env[i]
		switch e.Name {
		case "ENABLE_SSL":
			e.Value = strconv.FormatBool(*tls.Enabled)
		case "KUBE_OVN_TLS_ROTATION_INTERVAL":
			e.Value = *tls.RenewalCheckInterval
		case "ENABLE_BIND_LOCAL_IP":
			e.Value = strconv.FormatBool(*cfg.Features.EnableBindLocalIP)
		case "OVN_DB_IPS":
			e.Value = componentServiceIPList(r.in)
		case "ENABLE_OVN_IPSEC":
			e.Value = strconv.FormatBool(*cfg.Networking.IPsec.Enabled)
		case "HW_OFFLOAD":
			e.Value = strconv.FormatBool(*cfg.Features.EnableHardwareOffload)
		case "TUNNEL_TYPE":
			e.Value = *cfg.Networking.TunnelType
		case "DPDK_TUNNEL_IFACE":
			e.Value = *cfg.Agent.TunnelInterface.DPDK
		case "OVN_REMOTE_PROBE_INTERVAL":
			e.Value = strconv.Itoa(int(*cfg.OVSOvn.ProbeIntervals.SouthboundMS))
		case "OVN_REMOTE_OPENFLOW_INTERVAL":
			e.Value = strconv.Itoa(int(*cfg.OVSOvn.ProbeIntervals.OpenFlowSeconds))
		}
	}
	if *tls.Enabled {
		c.Env = append(c.Env,
			corev1.EnvVar{Name: "TLS_MIN_VERSION", Value: string(*tls.MinVersion)},
			corev1.EnvVar{Name: "TLS_MAX_VERSION", Value: string(*tls.MaxVersion)},
			corev1.EnvVar{Name: "TLS_CIPHER_SUITES", Value: strings.Join(tls.CipherSuites, ",")},
		)
	}
	if asset == componentOVSDPDKAsset {
		// start-ovs-dpdk-v2.sh consumes the explicit SB connection string,
		// unlike start-ovs.sh which constructs it from OVN_DB_IPS.
		protocol := "tcp:"
		if *tls.Enabled {
			protocol = "ssl:"
		}
		endpoints := make([]string, len(r.in.ServiceIPs))
		for i, ip := range r.in.ServiceIPs {
			endpoints[i] = protocol + net.JoinHostPort(ip, "6642")
		}
		c.Env = append(c.Env, corev1.EnvVar{Name: "OVN_SB_ADDR", Value: strings.Join(endpoints, ",")})
	}
}

func (r *componentRenderer) probes(c *corev1.Container, opts *componentPodSettings, asset string) {
	n := r.cfg.Networking
	if asset == componentPingerAsset && !*n.EnableMetrics {
		// Pinger has no health-only listener when metrics are disabled.
		// Use the OVS socket it checks for readiness. An OVS restart must
		// not cause the liveness probe to kill the pinger.
		c.ReadinessProbe.ProbeHandler = corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"test", "-S", "/var/run/openvswitch/db.sock"}}}
		c.LivenessProbe.ProbeHandler = corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"grep", "-qx", "kube-ovn-pinger", "/proc/1/comm"}}}
	}
	if opts.StartupProbe != nil && c.StartupProbe == nil {
		c.StartupProbe = &corev1.Probe{ProbeHandler: *c.ReadinessProbe.ProbeHandler.DeepCopy()}
	}
	for _, entry := range []struct {
		probe    *corev1.Probe
		settings *api.ProbeConfig
	}{
		{c.StartupProbe, opts.StartupProbe}, {c.ReadinessProbe, opts.ReadinessProbe}, {c.LivenessProbe, opts.LivenessProbe},
	} {
		p, settings := entry.probe, entry.settings
		if p == nil {
			continue
		}
		if p.HTTPGet != nil && asset != componentPingerAsset && *n.EnableMetrics && *n.TLS.SecureServing {
			p.HTTPGet.Scheme = corev1.URISchemeHTTPS
		}
		if settings == nil {
			continue
		}
		if settings.InitialDelaySeconds != nil {
			p.InitialDelaySeconds = *settings.InitialDelaySeconds
		}
		if settings.TimeoutSeconds != nil {
			p.TimeoutSeconds = *settings.TimeoutSeconds
		}
		if settings.PeriodSeconds != nil {
			p.PeriodSeconds = *settings.PeriodSeconds
		}
		if settings.SuccessThreshold != nil {
			p.SuccessThreshold = *settings.SuccessThreshold
		}
		if settings.FailureThreshold != nil {
			p.FailureThreshold = *settings.FailureThreshold
		}
	}
}

func (r *componentRenderer) resources(dst *corev1.ResourceRequirements, settings *api.ResourceRequirements, dpdk bool) error {
	requests, limits := corev1.ResourceList{}, corev1.ResourceList{}
	if settings != nil {
		componentResourceList(requests, settings.Requests)
		componentResourceList(limits, settings.Limits)
	}
	if dpdk {
		cfg := r.cfg.OVSOvn.DPDKHybrid
		delete(dst.Limits, "hugepages-2Mi")
		size := corev1.ResourceName(*cfg.HugepageSizeType)
		amount, err := resource.ParseQuantity(*cfg.Hugepages)
		if err != nil {
			return fmt.Errorf("ovsOvn.dpdkHybrid.hugepages: %w", err)
		}
		limits[size], requests[size] = amount, amount
		if cfg.Resources != nil && cfg.Resources.Requests != nil {
			values := cfg.Resources.Requests
			for key, value := range map[corev1.ResourceName]*string{corev1.ResourceCPU: values.CPU, corev1.ResourceMemory: values.Memory} {
				if value == nil {
					continue
				}
				q, err := resource.ParseQuantity(*value)
				if err != nil {
					return fmt.Errorf("ovsOvn.dpdkHybrid.resources.requests.%s: %w", key, err)
				}
				requests[key] = q
			}
		}
	}
	maps.Copy(dst.Requests, requests)
	maps.Copy(dst.Limits, limits)
	// When a single override crosses the packaged default for the other
	// bound, align only that default. Never change an explicit bound.
	for key, req := range dst.Requests {
		limit, ok := dst.Limits[key]
		if !ok || req.Cmp(limit) <= 0 {
			continue
		}
		_, requestSet := requests[key]
		_, limitSet := limits[key]
		switch {
		case requestSet && limitSet:
			return fmt.Errorf("resources.requests.%s exceeds resources.limits.%s", key, key)
		case requestSet:
			dst.Limits[key] = req
		default:
			dst.Requests[key] = limit
		}
	}
	return nil
}

func componentResourceList(dst corev1.ResourceList, src *api.ResourceList) {
	if src == nil {
		return
	}
	if src.CPU != nil {
		dst[corev1.ResourceCPU] = *src.CPU
	}
	if src.Memory != nil {
		dst[corev1.ResourceMemory] = *src.Memory
	}
	if src.EphemeralStorage != nil {
		dst[corev1.ResourceEphemeralStorage] = *src.EphemeralStorage
	}
}
