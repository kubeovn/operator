package helmimport

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Helm coalesces maps recursively. Lists and scalars, including false, 0,
// empty strings and empty lists, replace the entire corresponding default.
func merge(defaults, overrides map[string]any) map[string]any {
	result := map[string]any{}
	maps.Copy(result, defaults)
	for key, v := range overrides {
		if m, ok := v.(map[string]any); ok {
			base, _ := result[key].(map[string]any)
			result[key] = merge(base, m)
		} else if v == nil {
			delete(result, key)
		} else {
			result[key] = v
		}
	}
	return result
}

func get(obj map[string]any, key string) any {
	v, _, _ := unstructured.NestedFieldNoCopy(obj, strings.Split(key, ".")...)
	return v
}

func put(obj map[string]any, key string, v any) {
	// All intermediate paths are internal API field names.
	for head, tail, more := strings.Cut(key, "."); more; head, tail, more = strings.Cut(key, ".") {
		child, _ := obj[head].(map[string]any)
		if child == nil {
			child = map[string]any{}
			obj[head] = child
		}
		obj, key = child, tail
	}
	obj[key] = v
}

type format int

const (
	literal format = iota
	boolean
	integer
	seconds
	interval
)

func convert(v any, kind format) (any, error) {
	switch kind {
	case boolean:
		switch v {
		case true, "true":
			return true, nil
		case false, "false":
			return false, nil
		}
	case integer, seconds:
		n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
		if err == nil {
			if kind == seconds {
				return strconv.FormatInt(n, 10) + "s", nil
			}
			return n, nil
		}
	case interval:
		if v == "0" || v == int64(0) {
			return "0s", nil
		}
		fallthrough
	case literal:
		if text, ok := v.(string); ok {
			return text, nil
		}
	}
	return nil, errors.New("invalid value or type")
}

// The same field may be consumed by several processes. A live observation
// wins over values, but two incompatible live observations cannot be merged.
func (s *snapshot) observe(key string, v any) error {
	if prev, exists := s.observed[key]; exists && !reflect.DeepEqual(prev, v) {
		return fmt.Errorf("conflicting live settings for %s", key)
	}
	s.observed[key] = v
	return nil
}

func (s *snapshot) setting(key string, v any, kind format) error {
	value, err := convert(v, kind)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	return s.observe(key, value)
}

type field struct {
	target, legacy, v2, option string
	kind                       format
}

// An empty v2 alias means the v2 field already uses the API path. Options
// correspond to literal env names or long flags on deployed containers.
var fields = []field{
	{"image.pullPolicy", "", "", "", literal},
	{"networking.networkType", "networking.NETWORK_TYPE", "", "--network-type", literal},
	{"networking.tunnelType", "networking.TUNNEL_TYPE", "", "TUNNEL_TYPE", literal},
	{"networking.pods.subnetName", "networking.DEFAULT_SUBNET", "", "--default-ls", literal},
	{"networking.join.subnetName", "networking.NODE_SUBNET", "", "--node-switch", literal},
	{"networking.defaultVpcName", "networking.DEFAULT_VPC", "", "--cluster-router", literal},
	{"networking.pods.excludeIps", "networking.EXCLUDE_IPS", "networking.excludeIps", "--default-exclude-ips", literal},
	{"networking.pods.nicType", "networking.POD_NIC_TYPE", "networking.podNicType", "--pod-nic-type", literal},
	{"networking.pods.mtu", "networking.MTU", "", "--mtu", integer},
	{"networking.pods.enableGatewayChecks", "func.CHECK_GATEWAY", "", "--default-gateway-check", boolean},
	{"networking.pods.enableLogicalGateways", "func.LOGICAL_GATEWAY", "", "--default-logical-gateway", boolean},
	{"networking.enableEcmp", "networking.ENABLE_ECMP", "", "--enable-ecmp", boolean},
	{"networking.enableMetrics", "networking.ENABLE_METRICS", "", "--enable-metrics", boolean},
	{"networking.enableCompact", "networking.ENABLE_COMPACT", "", "ENABLE_COMPACT", boolean},
	{"networking.nodeLocalDnsIp", "networking.NODE_LOCAL_DNS_IP", "", "--node-local-dns-ip", literal},
	{"networking.skipConntrackDstCidrs", "networking.SKIP_CONNTRACK_DST_CIDRS", "", "--skip-conntrack-dst-cidrs", literal},
	{"networking.vlan.providerName", "networking.vlan.PROVIDER_NAME", "", "--default-provider-name", literal},
	{"networking.vlan.interfaceName", "networking.vlan.VLAN_INTERFACE_NAME", "", "--default-interface-name", literal},
	{"networking.vlan.name", "networking.vlan.VLAN_NAME", "", "--default-vlan-name", literal},
	{"networking.vlan.id", "networking.vlan.VLAN_ID", "", "--default-vlan-id", integer},
	{"networking.vlan.exchangeLinkName", "networking.EXCHANGE_LINK_NAME", "networking.exchangeLinkName", "--default-exchange-link-name", boolean},
	{"networking.externalGateway.eipSnatEnabled", "networking.ENABLE_EIP_SNAT", "networking.enableEipSnat", "--enable-eip-snat", boolean},
	{"networking.externalGateway.configNamespace", "networking.EXTERNAL_GATEWAY_CONFIG_NS", "networking.externalGatewayConfigNs", "--external-gateway-config-ns", literal},
	{"networking.ipsec.enabled", "func.ENABLE_OVN_IPSEC", "features.enableOvnIpsec", "--enable-ovn-ipsec", boolean},
	{"networking.ipsec.keysDirectory", "OVN_IPSEC_KEY_DIR", "ovsOvn.ovsIpsecKeysDirectory", "", literal},
	{"networking.tls.enabled", "networking.ENABLE_SSL", "networking.enableSsl", "ENABLE_SSL", boolean},
	{"networking.tls.secureServing", "func.SECURE_SERVING", "features.enableSecureServing", "--secure-serving", boolean},
	{"networking.tls.renewalCheckInterval", "networking.KUBE_OVN_TLS_ROTATION_INTERVAL", "networking.kubeOvnTlsRotationInterval", "KUBE_OVN_TLS_ROTATION_INTERVAL", interval},
	{"central.databaseInactivityProbeIntervalMs", "networking.PROBE_INTERVAL", "ovsOvn.probeInterval", "PROBE_INTERVAL", integer},
	{"central.leaderCheckIntervalSeconds", "networking.OVN_LEADER_PROBE_INTERVAL", "central.ovnLeaderProbeInterval", "OVN_LEADER_PROBE_INTERVAL", integer},
	{"central.northd.threads", "networking.OVN_NORTHD_N_THREADS", "central.ovnNorthdNThreads", "OVN_NORTHD_N_THREADS", integer},
	{"central.northd.probeIntervalMs", "networking.OVN_NORTHD_PROBE_INTERVAL", "central.ovnNorthdProbeInterval", "OVN_NORTHD_PROBE_INTERVAL", integer},
	{"ovsOvn.hostPaths.ovn", "OVN_DIR", "ovsOvn.ovnDirectory", "", literal},
	{"ovsOvn.hostPaths.ovs", "OPENVSWITCH_DIR", "ovsOvn.ovsDirectory", "", literal},
	{"ovsOvn.disableModulesManagement", "DISABLE_MODULES_MANAGEMENT", "", "", boolean},
	{"ovsOvn.probeIntervals.southboundMs", "networking.OVN_REMOTE_PROBE_INTERVAL", "ovsOvn.ovnRemoteProbeInterval", "OVN_REMOTE_PROBE_INTERVAL", integer},
	{"ovsOvn.probeIntervals.openFlowSeconds", "networking.OVN_REMOTE_OPENFLOW_INTERVAL", "ovsOvn.ovnRemoteOpenflowInterval", "OVN_REMOTE_OPENFLOW_INTERVAL", integer},
	{"ovsOvn.dpdkHybrid.enabled", "HYBRID_DPDK", "", "", boolean},
	{"ovsOvn.dpdkHybrid.hugepageSizeType", "HUGEPAGE_SIZE_TYPE", "", "", literal},
	{"ovsOvn.dpdkHybrid.hugepages", "HUGEPAGES", "", "", literal},
	{"ovsOvn.dpdkHybrid.resources.requests.cpu", "DPDK_CPU", "", "", literal},
	{"ovsOvn.dpdkHybrid.resources.requests.memory", "DPDK_MEMORY", "", "", literal},
	{"controller.gcInterval", "performance.GC_INTERVAL", "performance.gcInterval", "--gc-interval", seconds},
	{"controller.inspectInterval", "performance.INSPECT_INTERVAL", "performance.inspectInterval", "--inspect-interval", seconds},
	{"controller.ovsdb.connectionTimeout", "func.OVSDB_CON_TIMEOUT", "features.OVSDB_CON_TIMEOUT", "--ovsdb-con-timeout", seconds},
	{"controller.ovsdb.inactivityTimeout", "func.OVSDB_INACTIVITY_TIMEOUT", "features.OVSDB_INACTIVITY_TIMEOUT", "--ovsdb-inactivity-timeout", seconds},
	{"controller.ovsdb.maxRetries", "func.OVSDB_CON_MAXRETRY", "features.OVSDB_CON_MAXRETRY", "--ovsdb-con-maxretry", integer},
	{"controller.logicalSwitch.dnatModifyDestinationMac", "func.LS_DNAT_MOD_DL_DST", "features.LS_DNAT_MOD_DL_DST", "--ls-dnat-mod-dl-dst", boolean},
	{"controller.logicalSwitch.conntrackSkipDestinationLportIps", "func.LS_CT_SKIP_DST_LPORT_IPS", "features.LS_CT_SKIP_DST_LPORT_IPS", "--ls-ct-skip-dst-lport-ips", boolean},
	{"agent.tunnelInterface.default", "networking.IFACE", "agent.interface", "--iface", literal},
	{"agent.tunnelInterface.dpdk", "networking.DPDK_TUNNEL_IFACE", "agent.dpdkTunnelInterface", "--dpdk-tunnel-iface", literal},
	{"agent.tunnelOffload.disableGeneveTx", "func.SET_GENEVE_TX_OFF", "features.SET_GENEVE_TX_OFF", "--set-geneve-tx-off", boolean},
	{"agent.tunnelOffload.disableVxlanTx", "func.SET_VXLAN_TX_OFF", "features.SET_VXLAN_TX_OFF", "--set-vxlan-tx-off", boolean},
	{"agent.mirroring.enabled", "debug.ENABLE_MIRROR", "", "--enable-mirror", boolean},
	{"agent.mirroring.interface", "debug.MIRROR_IFACE", "", "--mirror-iface", literal},
	{"agent.encapChecksum", "", "features.enableEncapChecksum", "--encap-checksum", boolean},
	{"agent.ovsVsctlConcurrency", "performance.OVS_VSCTL_CONCURRENCY", "", "--ovs-vsctl-concurrency", integer},
	{"cni.configFile.hostDirectory", "cni_conf.CNI_CONF_DIR", "cni.configDirectory", "", literal},
	{"cni.configFile.mountDirectory", "cni_conf.MOUNT_CNI_CONF_DIR", "cni.mountConfigDirectory", "--cni-conf-dir", literal},
	{"cni.configFile.sourceFile", "cni_conf.CNI_CONF_FILE", "cni.localConfigFile", "--cni-conf-file", literal},
	{"cni.configFile.priority", "cni_conf.CNI_CONFIG_PRIORITY", "cni.configPriority", "", literal},
	{"cni.tooling.hostDirectory", "cni_conf.LOCAL_BIN_DIR", "cni.toolingDirectory", "", literal},
	{"cni.tooling.mount", "cni_conf.MOUNT_LOCAL_BIN_DIR", "cni.mountToolingDirectory", "", boolean},
	{"cni.binaryDirectory", "cni_conf.CNI_BIN_DIR", "", "", literal},
	{"cni.installCNIPlugins", "cni_conf.INSTALL_CNI_PLUGINS", "", "--install-cni-plugins", boolean},
	{"cni.nonPrimaryCNI", "cni_conf.NON_PRIMARY_CNI", "", "--non-primary-cni-mode", boolean},
	{"kubelet.directory", "kubelet_conf.KUBELET_DIR", "", "--kubelet-dir", literal},
	{"logging.directory", "log_conf.LOG_DIR", "", "", literal},
	{"networkPolicies.enabled", "func.ENABLE_NP", "features.enableNetworkPolicies", "--enable-np", boolean},
	{"networkPolicies.enforcement", "func.NP_ENFORCEMENT", "", "--np-enforcement", literal},
	{"natGw.enabled", "func.ENABLE_NAT_GW", "features.enableNatGateways", "", boolean},
	{"loadBalancer.enabled", "func.ENABLE_LB", "features.enableLoadbalancer", "--enable-lb", boolean},
	{"loadBalancer.preferLocal", "func.ENABLE_OVN_LB_PREFER_LOCAL", "", "--enable-ovn-lb-prefer-local", boolean},
	{"features.enableExternalVpcs", "func.ENABLE_EXTERNAL_VPC", "", "--enable-external-vpc", boolean},
	{"features.enableHardwareOffload", "func.HW_OFFLOAD", "", "HW_OFFLOAD", boolean},
	{"features.enableLoadbalancerService", "func.ENABLE_LB_SVC", "", "--enable-lb-svc", boolean},
	{"features.kubeVirt.keepVmIps", "func.ENABLE_KEEP_VM_IP", "features.enableKeepVmIps", "--keep-vm-ip", boolean},
	{"features.kubeVirt.optimizeLiveMigration", "func.ENABLE_LIVE_MIGRATION_OPTIMIZE", "features.enableLiveMigrationOptimization", "--enable-live-migration-optimize", boolean},
	{"features.enableBindLocalIp", "func.ENABLE_BIND_LOCAL_IP", "features.ENABLE_BIND_LOCAL_IP", "ENABLE_BIND_LOCAL_IP", boolean},
	{"features.enableU2OInterconnections", "func.U2O_INTERCONNECTION", "", "--default-u2o-interconnection", boolean},
	{"features.enableTproxy", "func.ENABLE_TPROXY", "", "--enable-tproxy", boolean},
	{"features.enableRecompute", "func.ENABLE_RECOMPUTE", "", "--enable-recompute", boolean},
	{"features.enableOvnInterconnections", "func.ENABLE_IC", "", "", boolean},
	{"features.enableAnp", "func.ENABLE_ANP", "features.ENABLE_ANP", "--enable-anp", boolean},
	{"features.enableDnsNameResolver", "func.ENABLE_DNS_NAME_RESOLVER", "features.ENABLE_DNS_NAME_RESOLVER", "--enable-dns-name-resolver", boolean},
	{"aclSampling.enabled", "", "", "--enable-acl-sampling", boolean},
	{"aclSampling.setID", "", "", "--acl-sampling-set-id", integer},
	{"aclSampling.localGroupID", "", "", "--acl-sampling-local-group-id", integer},
	{"aclSampling.appIDNew", "", "", "--acl-sampling-app-id-new", integer},
	{"aclSampling.appIDEstablished", "", "", "--acl-sampling-app-id-established", integer},
	{"aclSampling.collectorIDAllow", "", "", "--acl-sampling-collector-id-allow", integer},
	{"aclSampling.collectorIDDefaultDeny", "", "", "--acl-sampling-collector-id-default-deny", integer},
	{"aclSampling.allowProbabilityPercent", "", "", "--acl-sampling-allow-probability-percent", integer},
	{"aclSampling.defaultDenyProbabilityPercent", "", "", "--acl-sampling-default-deny-probability-percent", integer},
}

func (s *snapshot) configure() error {
	put(s.Config, "namespace", s.Namespace)
	put(s.Config, "central.replicas", int64(len(s.Bindings)))
	put(s.Config, "central.mode", "cluster")
	for _, f := range fields {
		key := f.v2
		if key == "" {
			key = f.target
		}
		v := get(s.values, key)
		if f.legacy != "" && get(s.values, f.legacy) != nil {
			if v != nil {
				return fmt.Errorf("ambiguous Chart values for %s", f.target)
			}
			v = get(s.values, f.legacy)
		}
		if v == nil {
			continue
		}
		value, err := convert(v, f.kind)
		if err != nil {
			return fmt.Errorf("chart setting %s: %w", f.target, err)
		}
		put(s.Config, f.target, value)
	}
	for _, key := range []string{"global.nodeSelector", "global.tolerations"} {
		if v := get(s.values, key); v != nil {
			put(s.Config, key, v)
		}
	}
	if err := s.sourceImages(); err != nil {
		return err
	}
	if err := s.networks(); err != nil {
		return err
	}
	if err := s.workloadSettings(); err != nil {
		return err
	}
	if err := s.tlsDefaults(); err != nil {
		return err
	}
	for key, v := range s.observed {
		if prev := get(s.Config, key); prev != nil && !reflect.DeepEqual(prev, v) {
			s.Drift = append(s.Drift, key+" uses live setting instead of Helm values")
		}
		if v != nil {
			put(s.Config, key, v)
		}
	}
	if get(s.Config, "cni.nonPrimaryCNI") == true {
		return errors.New("unsupported cni.nonPrimaryCNI")
	}
	stack, _ := get(s.Config, "networking.stack").(string)
	for _, r := range ranges {
		for _, family := range families(stack) {
			key := r.key + "." + family
			if text, ok := get(s.Config, key).(string); !ok || text == "" {
				return fmt.Errorf("cannot establish %s from Helm or live settings", key)
			}
		}
	}
	return nil
}
