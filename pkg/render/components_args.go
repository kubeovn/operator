package render

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	api "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

// Keep the entrypoint, fixed flags and ordering of the embedded asset.
// Append options absent from the asset in stable order across reconciles.
type componentFlags map[string]any

func (flags componentFlags) apply(args []string) []string {
	for i, arg := range args {
		key, _, ok := strings.Cut(arg, "=")
		if !ok {
			continue
		}
		if value, found := flags[key]; found {
			args[i] = key + "=" + fmt.Sprint(value)
			delete(flags, key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(flags)) {
		args = append(args, key+"="+fmt.Sprint(flags[key]))
	}
	return args
}

// Resolve canonicalizes the second-based flags to whole seconds plus "s".
// Leader election and certificate renewal accept Go durations verbatim.
func componentSeconds(duration *string) string {
	return strings.TrimSuffix(*duration, "s")
}

func (r *componentRenderer) arguments(c *corev1.Container, opts *componentPodSettings, asset string) {
	cfg := &r.cfg
	n := cfg.Networking
	flags := componentFlags{}
	switch asset {
	case componentControllerAsset:
		flags = r.controllerFlags()
	case componentMonitorAsset:
		flags["--ovs.poll-interval"] = componentSeconds(cfg.Monitor.PollInterval)
		flags["--ovs.timeout"] = componentSeconds(cfg.Monitor.OVSTimeout)
	case componentPingerAsset:
		p := cfg.Pinger
		flags["--interval"] = componentSeconds(p.Interval)
		flags["--ovs.poll-interval"] = componentSeconds(p.OVSPollInterval)
		flags["--ovs.timeout"] = componentSeconds(p.OVSTimeout)
		flags["--external-address"] = r.pingerTarget(p.Targets.ExternalAddress, false)
		flags["--external-dns"] = r.pingerTarget(p.Targets.ExternalDomain, true)
	case componentOVSAsset, componentOVSDPDKAsset:
		// These shell entrypoints do not consume Go logging flags.
		return
	case componentInterconnectionAsset:
		// Only the global logging fields apply to the IC controller.
	default:
		flags = r.agentFlags()
	}
	if asset != componentInterconnectionAsset {
		flags["--enable-metrics"] = *n.EnableMetrics
	}
	if asset != componentPingerAsset && asset != componentInterconnectionAsset {
		flags["--secure-serving"] = *n.TLS.SecureServing
		flags["--tls-min-version"] = *n.TLS.MinVersion
		flags["--tls-max-version"] = *n.TLS.MaxVersion
		if len(n.TLS.CipherSuites) > 0 {
			flags["--tls-cipher-suites"] = strings.Join(n.TLS.CipherSuites, ",")
		}
	}
	if logging := opts.Logging; logging != nil {
		if logging.Level != nil {
			flags["--v"] = *logging.Level
		}
		if logging.MaxSizeMB != nil {
			flags["--log_file_max_size"] = *logging.MaxSizeMB
		}
	}
	c.Args = append(flags.apply(c.Args), opts.ExtraArgs...)
}

func (r *componentRenderer) controllerFlags() componentFlags {
	cfg := &r.cfg
	n, c, f := cfg.Networking, cfg.Controller, cfg.Features
	flags := componentFlags{
		"--image":                          r.image,
		"--worker-num":                     *c.WorkerNum,
		"--leader-elect-lease-duration":    *c.LeaderElection.LeaseDuration,
		"--leader-elect-renew-deadline":    *c.LeaderElection.RenewDeadline,
		"--leader-elect-retry-period":      *c.LeaderElection.RetryPeriod,
		"--default-ls":                     *n.Pods.SubnetName,
		"--default-cidr":                   r.network.PodCIDR,
		"--default-gateway":                r.network.PodGateway,
		"--default-gateway-check":          *n.Pods.EnableGatewayChecks,
		"--default-logical-gateway":        *n.Pods.EnableLogicalGateways,
		"--default-u2o-interconnection":    *f.EnableU2OInterconnections,
		"--default-exclude-ips":            *n.Pods.ExcludeIPs,
		"--cluster-router":                 *n.DefaultVPCName,
		"--node-switch":                    *n.Join.SubnetName,
		"--node-switch-cidr":               r.network.JoinCIDR,
		"--service-cluster-ip-range":       r.network.ServiceCIDR,
		"--network-type":                   *n.NetworkType,
		"--default-provider-name":          *n.VLAN.ProviderName,
		"--default-interface-name":         *n.VLAN.InterfaceName,
		"--default-exchange-link-name":     *n.VLAN.ExchangeLinkName,
		"--default-vlan-name":              *n.VLAN.Name,
		"--default-vlan-id":                n.VLAN.ID.String(),
		"--ls-dnat-mod-dl-dst":             *c.LogicalSwitch.DNATModifyDestinationMAC,
		"--ls-ct-skip-dst-lport-ips":       *c.LogicalSwitch.ConntrackSkipDestinationLportIPs,
		"--pod-nic-type":                   *n.Pods.NICType,
		"--enable-lb":                      *cfg.LoadBalancer.Enabled,
		"--enable-ovn-lb-prefer-local":     *cfg.LoadBalancer.PreferLocal,
		"--enable-np":                      *cfg.NetworkPolicies.Enabled,
		"--np-enforcement":                 *cfg.NetworkPolicies.Enforcement,
		"--enable-eip-snat":                *n.ExternalGateway.EIPSNATEnabled,
		"--enable-external-vpc":            *f.EnableExternalVPCs,
		"--enable-ecmp":                    *n.EnableECMP,
		"--gc-interval":                    componentSeconds(c.GCInterval),
		"--inspect-interval":               componentSeconds(c.InspectInterval),
		"--ovn-timeout":                    componentSeconds(c.OVNTimeout),
		"--enable-lb-svc":                  *f.EnableLoadBalancerService,
		"--keep-vm-ip":                     *f.KubeVirt.KeepVMIPs,
		"--node-local-dns-ip":              *n.NodeLocalDNSIP,
		"--skip-conntrack-dst-cidrs":       *n.SkipConntrackDstCIDRs,
		"--enable-ovn-ipsec":               *n.IPsec.Enabled,
		"--enable-anp":                     *f.EnableANP,
		"--enable-dns-name-resolver":       *f.EnableDNSNameResolver,
		"--ovsdb-con-timeout":              componentSeconds(c.OVSDB.ConnectionTimeout),
		"--ovsdb-inactivity-timeout":       componentSeconds(c.OVSDB.InactivityTimeout),
		"--ovsdb-con-maxretry":             *c.OVSDB.MaxRetries,
		"--enable-live-migration-optimize": *f.KubeVirt.OptimizeLiveMigration,
		"--non-primary-cni-mode":           *cfg.CNI.NonPrimaryCNI,
	}
	if ns := *n.ExternalGateway.ConfigNamespace; ns != "" {
		flags["--external-gateway-config-ns"] = ns
	}
	if acl := cfg.ACLSampling; *acl.Enabled {
		flags["--enable-acl-sampling"] = true
		flags["--acl-sampling-set-id"] = *acl.SetID
		flags["--acl-sampling-app-id-new"] = *acl.AppIDNew
		flags["--acl-sampling-app-id-established"] = *acl.AppIDEstablished
		flags["--acl-sampling-collector-id-allow"] = *acl.CollectorIDAllow
		flags["--acl-sampling-collector-id-default-deny"] = *acl.CollectorIDDefaultDeny
		flags["--acl-sampling-allow-probability-percent"] = *acl.AllowProbabilityPercent
		flags["--acl-sampling-default-deny-probability-percent"] = *acl.DefaultDenyProbabilityPercent
	}
	return flags
}

func (r *componentRenderer) agentFlags() componentFlags {
	cfg := &r.cfg
	n, a := cfg.Networking, cfg.Agent
	flags := componentFlags{
		"--enable-mirror":            *a.Mirroring.Enabled,
		"--mirror-iface":             *a.Mirroring.Interface,
		"--node-switch":              *n.Join.SubnetName,
		"--encap-checksum":           *a.EncapChecksum,
		"--iface":                    *a.TunnelInterface.Default,
		"--service-cluster-ip-range": r.network.ServiceCIDR,
		"--dpdk-tunnel-iface":        *a.TunnelInterface.DPDK,
		"--network-type":             *n.TunnelType,
		"--default-interface-name":   *n.VLAN.InterfaceName,
		"--kubelet-dir":              *cfg.Kubelet.Directory,
		"--enable-tproxy":            *cfg.Features.EnableTProxy,
		"--enable-recompute":         *cfg.Features.EnableRecompute,
		"--set-geneve-tx-off":        *a.TunnelOffload.DisableGeneveTX,
		"--set-vxlan-tx-off":         *a.TunnelOffload.DisableVxlanTX,
		"--non-primary-cni-mode":     *cfg.CNI.NonPrimaryCNI,
	}
	if r.network.MTU > 0 {
		flags["--mtu"] = r.network.MTU
	}
	if a.OVSVsctlConcurrency != nil {
		flags["--ovs-vsctl-concurrency"] = *a.OVSVsctlConcurrency
	}
	if acl := cfg.ACLSampling; *acl.Enabled {
		flags["--enable-acl-sampling"] = true
		flags["--acl-sampling-set-id"] = *acl.SetID
		flags["--acl-sampling-local-group-id"] = *acl.LocalGroupID
	}
	return flags
}

func (r *componentRenderer) pingerTarget(target *api.ExternalTarget, domain bool) string {
	if target.Override != nil {
		return *target.Override
	}
	switch r.network.Stack {
	case "IPv4":
		return *target.V4
	case "IPv6":
		return *target.V6
	default:
		// The pinger accepts a list of addresses but only one DNS name.
		// Match v2 and the import converter's IPv6 preference in dual stack.
		if *target.V6 == "" {
			return *target.V4
		}
		if domain || *target.V4 == "" {
			return *target.V6
		}
		return *target.V4 + "," + *target.V6
	}
}
