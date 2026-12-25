package helmimport

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func (s *snapshot) workloadSettings() error {
	for _, w := range s.workloads {
		if err := s.workload(w); err != nil {
			return fmt.Errorf("%s: %w", w.name, err)
		}
	}
	if s.observed["networking.ipsec.enabled"] == true && s.observed["networking.ipsec.keysDirectory"] == nil {
		return errors.New("networking.ipsec.enabled requires a mounted keysDirectory")
	}
	if s.observed["networking.tls.enabled"] == true {
		// The API has no configurable Secret name. Preserve the original
		// reference; TLS contents are verified by the TLS reconciler.
		for _, c := range s.Shared.Spec.Template.Spec.Containers {
			found := false
			for _, m := range c.VolumeMounts {
				if m.MountPath != "/var/run/tls" {
					continue
				}
				for _, v := range s.Shared.Spec.Template.Spec.Volumes {
					if v.Name == m.Name && v.Secret != nil && v.Secret.SecretName == "kube-ovn-tls" {
						found = true
					}
				}
			}
			if !found {
				return errors.New("networking.tls.enabled requires original kube-ovn-tls Secret mount")
			}
		}
	}
	return nil
}

func (s *snapshot) workload(w workload) error {
	comp := w.component
	spec := &w.template.Spec
	if comp == "ic" {
		return s.observe("features.enableOvnInterconnections", true)
	}
	if comp == "dpdk" {
		return s.observe("ovsOvn.dpdkHybrid.enabled", true)
	}
	if comp != "central" && len(spec.Containers) != 1 {
		return errors.New("cannot map multiple source containers")
	}
	if comp == "controller" || comp == "monitor" {
		if n := get(w.live.Object, "spec.replicas"); n != nil {
			put(s.Config, comp+".replicas", n)
		}
	}
	if comp != "central" {
		kind := "updateStrategy"
		if w.live.GetKind() == "Deployment" {
			kind = "strategy"
		}
		strategy, _ := get(w.live.Object, "spec."+kind).(map[string]any)
		if strategy == nil {
			strategy = map[string]any{"type": "RollingUpdate"}
		}
		if strategy["type"] == "Recreate" || strategy["type"] == "OnDelete" {
			strategy = map[string]any{"type": strategy["type"]}
		}
		put(s.Config, comp+"."+kind, strategy)
	}
	for _, k := range []string{"nodeSelector", "tolerations", "affinity", "priorityClassName"} {
		if v := get(w.live.Object, "spec.template.spec."+k); v != nil {
			put(s.Config, comp+"."+k, v)
		} else if k == "nodeSelector" && comp == "central" {
			// An affinity-only source has no nodeSelector. Preserve that
			// distinction from the fresh installation's default selector.
			put(s.Config, comp+".nodeSelector", map[string]any{})
		}
	}
	for _, k := range []string{"podAnnotations", "podLabels"} {
		if v := get(s.values, comp+"."+k); v != nil {
			desired, ok := v.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid %s", k)
			}
			live := w.template.Labels
			if k == "podAnnotations" {
				live = w.template.Annotations
			}
			for key := range desired {
				val, exists := live[key]
				if !exists || sensitive(key, val) {
					return fmt.Errorf("cannot reproduce %s safely", k)
				}
				desired[key] = val
			}
			put(s.Config, comp+"."+k, desired)
		}
	}
	for _, c := range spec.Containers {
		if comp != "central" || c.Name == "ovn-central" || c.Name == "central" {
			if err := s.resourceSettings(w, c); err != nil {
				return err
			}
		}
		if err := s.options(comp, spec, c); err != nil {
			return err
		}
	}
	for _, c := range spec.InitContainers {
		for _, e := range c.Env {
			if e.ValueFrom == nil && sensitive(e.Name, e.Value) {
				return errors.New("cannot import inline init container credentials")
			}
		}
		if c.Name == "install-cni" {
			if err := s.options(comp, spec, c); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *snapshot) resourceSettings(w workload, c corev1.Container) error {
	for kind, list := range map[string]corev1.ResourceList{"requests": c.Resources.Requests, "limits": c.Resources.Limits} {
		key := w.component + ".resources." + kind
		if list == nil {
			raw := get(s.values, key)
			if raw == nil {
				raw = get(s.values, w.name+"."+kind)
			}
			if raw == nil {
				continue
			}
			obj, ok := raw.(map[string]any)
			if !ok || runtime.DefaultUnstructuredConverter.FromUnstructured(obj, &list) != nil {
				return fmt.Errorf("invalid %s", key)
			}
		}
		result := map[string]any{}
		for name, q := range list {
			switch name {
			case corev1.ResourceCPU, corev1.ResourceMemory:
				result[string(name)] = q.String()
			case corev1.ResourceEphemeralStorage:
				result["ephemeralStorage"] = q.String()
			default:
				return fmt.Errorf("%s contains unsupported resource %s", key, name)
			}
		}
		put(s.Config, key, result)
	}
	for name, p := range map[string]*corev1.Probe{"livenessProbe": c.LivenessProbe, "readinessProbe": c.ReadinessProbe, "startupProbe": c.StartupProbe} {
		if p == nil {
			continue
		}
		timing := map[string]any{"initialDelaySeconds": int64(p.InitialDelaySeconds)}
		for key, n := range map[string]int32{"periodSeconds": p.PeriodSeconds, "timeoutSeconds": p.TimeoutSeconds, "successThreshold": p.SuccessThreshold, "failureThreshold": p.FailureThreshold} {
			if n != 0 {
				timing[key] = int64(n)
			}
		}
		put(s.Config, w.component+"."+name, timing)
	}
	return nil
}

func sensitive(name, val string) bool {
	key := strings.ToLower(name)
	for _, word := range []string{"password", "passwd", "private_key", "private-key", "token", "credential", "secret"} {
		if strings.Contains(key, word) {
			return true
		}
	}
	return strings.Contains(val, "PRIVATE KEY-----")
}

func (s *snapshot) options(comp string, spec *corev1.PodSpec, c corev1.Container) error {
	opts := map[string]string{}
	var extras, env []any
	for _, e := range c.Env {
		if e.ValueFrom != nil {
			switch e.Name {
			case "TLS_MIN_VERSION", "TLS_MAX_VERSION", "TLS_CIPHER_SUITES", "ENABLE_OVN_IPSEC", "GOMAXPROCS", "GOGC":
				return fmt.Errorf("cannot resolve %s from valueFrom", e.Name)
			}
			for _, f := range fields {
				if e.Name == f.option {
					return fmt.Errorf("cannot resolve %s from valueFrom", f.target)
				}
			}
			continue
		}
		if sensitive(e.Name, e.Value) {
			return errors.New("cannot import inline environment credentials")
		}
		if _, present := opts[e.Name]; present {
			return errors.New("duplicate container environment setting")
		}
		opts[e.Name] = e.Value
		if e.Name == "GOMAXPROCS" || e.Name == "GOGC" {
			env = append(env, map[string]any{"name": e.Name, "value": e.Value})
		}
	}
	for _, arg := range c.Args {
		if !strings.HasPrefix(arg, "--") {
			continue
		}
		flag, v, ok := strings.Cut(arg, "=")
		if !ok || sensitive(flag, v) {
			return errors.New("unsupported or sensitive workload argument")
		}
		if prev, exists := opts[flag]; exists {
			if flag != "--tls-cipher-suites" {
				return fmt.Errorf("duplicate workload option %s", flag)
			}
			v = prev + "," + v
		}
		opts[flag] = v
		switch flag {
		case "--np-enforcement":
			// Chart v2 emits literal quotes. Only unquote the standard
			// fallback, as a quoted "lax" does not enable lax enforcement.
			if v == `"standard"` {
				opts[flag] = "standard"
			}
			if opts[flag] != "standard" && opts[flag] != "lax" {
				return errors.New("unrepresentable networkPolicies.enforcement")
			}
		case "--vmodule", "--enable-verbose-conn-check", "--cust-crd-retry-min-delay", "--cust-crd-retry-max-delay":
			extras = append(extras, arg)
		case "--cni-conf-name":
			priority, ok := strings.CutSuffix(v, "-kube-ovn.conflist")
			if !ok || priority == "" {
				return errors.New("cannot reproduce cni.configFile.priority")
			}
			put(s.Config, "cni.configFile.priority", priority)
		case "--image":
			if v != c.Image {
				return errors.New("unsupported controller --image override")
			}
		case "--ovn-nb-addr", "--ovn-sb-addr", "--ovn-db-ips", "--node-ips":
			return fmt.Errorf("cannot import explicit database address override %s", flag)
		case "--default-cidr", "--default-gateway", "--node-switch-cidr", "--service-cluster-ip-range",
			"--external-address", "--external-dns", "--tls-min-version", "--tls-max-version", "--tls-cipher-suites",
			"--v", "--log_file_max_size", "--worker-num", "--ovn-timeout", "--leader-elect-lease-duration",
			"--leader-elect-renew-deadline", "--leader-elect-retry-period", "--log_file":
			// These inputs are resolved separately from the scalar Chart settings.
		default:
			if slices.ContainsFunc(fields, func(f field) bool { return f.option == flag }) {
				continue
			}
			if fixed, ok := generatedFlags[flag]; !ok || v != fixed {
				return fmt.Errorf("unsupported %s workload option %s", comp, flag)
			}
		}
	}
	if err := s.extraSettings(comp, c.Name, extras, env); err != nil {
		return err
	}
	if err := s.liveSettings(comp, opts); err != nil {
		return err
	}
	return s.mounts(spec, c)
}

// These arguments are generated by the source and target templates and have
// no Installation field. A non-default setting cannot be silently discarded.
var generatedFlags = map[string]string{
	"--logtostderr": "false", "--alsologtostderr": "true", "--controller-runtime-mode": "disabled",
	"--enable-nm-helper": "false", "--mac-learning-fallback": "true", "--host-tunnel-src": "false",
	"--enable-tunnel-notrack": "true", "--enable-gw-nftable-lb-svc": "false", "--enable-gw-nftable-svc-cluster-ip": "false",
	"--cert-manager-ipsec-cert": "false", "--cert-manager-issuer-name": "kube-ovn", "--tls-curve-preferences": "X25519MLKEM768",
}

func (s *snapshot) extraSettings(comp, container string, extras, env []any) error {
	if container != "install-cni" {
		for key, list := range map[string][]any{"extraArgs": extras, "extraEnv": env} {
			path := comp + "." + key
			if raw := get(s.values, path); raw != nil {
				declared, ok := raw.([]any)
				if !ok || len(declared) != len(list) {
					return fmt.Errorf("%s contains unsupported or missing settings", path)
				}
				if list == nil {
					list = []any{}
				}
			}
			if list != nil {
				put(s.Config, path, list)
			}
		}
	}
	return nil
}

func (s *snapshot) liveSettings(comp string, opts map[string]string) error {
	for _, f := range fields {
		if val, ok := opts[f.option]; f.option != "" && ok {
			target := f.target
			if comp == "agent" && f.option == "--network-type" {
				target = "networking.tunnelType"
			}
			if err := s.setting(target, val, f.kind); err != nil {
				return err
			}
		}
	}
	if comp == "controller" {
		if _, ok := opts["--ovsdb-con-maxretry"]; !ok {
			// Legacy controller's pflag default when the chart omits it.
			if err := s.observe("controller.ovsdb.maxRetries", int64(60)); err != nil {
				return err
			}
		}
	}
	if v, ok := opts["ENABLE_OVN_IPSEC"]; ok {
		if err := s.setting("networking.ipsec.enabled", v, boolean); err != nil {
			return err
		}
	}
	more := map[string]field{
		"--v":                           {target: comp + ".logging.level", kind: integer},
		"--log_file_max_size":           {target: comp + ".logging.maxSizeMB", kind: integer},
		"--worker-num":                  {target: "controller.workerNum", kind: integer},
		"--ovn-timeout":                 {target: "controller.ovnTimeout", kind: seconds},
		"--leader-elect-lease-duration": {target: "controller.leaderElection.leaseDuration"},
		"--leader-elect-renew-deadline": {target: "controller.leaderElection.renewDeadline"},
		"--leader-elect-retry-period":   {target: "controller.leaderElection.retryPeriod"},
	}
	for k, f := range more {
		if v, ok := opts[k]; ok {
			if err := s.setting(f.target, v, f.kind); err != nil {
				return err
			}
		}
	}
	if err := s.networkOptions(opts); err != nil {
		return err
	}
	if comp == "central" && opts["ENABLE_SSL"] == "true" || opts["--secure-serving"] == "true" {
		if err := s.tlsOptions(opts, comp == "central"); err != nil {
			return err
		}
	}
	return nil
}

func (s *snapshot) mounts(spec *corev1.PodSpec, c corev1.Container) error {
	if c.Name == "install-cni" {
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "cni-conf" }) {
			return errors.New("missing CNI configuration mount")
		}
		mounted := slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "local-bin" })
		if err := s.observe("cni.tooling.mount", mounted); err != nil {
			return err
		}
	}
	for _, m := range c.VolumeMounts {
		key := ""
		switch m.MountPath {
		case "/etc/ovn":
			key = "ovsOvn.hostPaths.ovn"
		case "/etc/openvswitch":
			key = "ovsOvn.hostPaths.ovs"
		case "/etc/ovs_ipsec_keys":
			key = "networking.ipsec.keysDirectory"
		}
		if c.Name == "install-cni" {
			switch m.Name {
			case "local-bin":
				key = "cni.tooling.hostDirectory"
			case "cni-bin":
				key = "cni.binaryDirectory"
			case "cni-conf":
				key = "cni.configFile.hostDirectory"
				if err := s.observe("cni.configFile.mountDirectory", m.MountPath); err != nil {
					return err
				}
			}
		}
		if key == "" {
			continue
		}
		p, err := hostPath(spec, m)
		if err != nil {
			return err
		}
		if err := s.observe(key, p); err != nil {
			return err
		}
	}
	return nil
}
