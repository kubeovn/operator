// Package config normalizes KubeOVNInstallation.spec.config for rendering,
// adoption and comparison with the committed configuration.
package config

import (
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
)

const root = "spec.config"

var components = []string{"central", "controller", "ovsOvn", "agent", "pinger", "monitor"}

// Resolve validates a JSON object with int64 numbers and returns a detached
// effective configuration. The caller supplies any retained installation
// defaults (stack and rollout strategies) before resolving an update.
func Resolve(raw map[string]any) (map[string]any, error) {
	value, err := configSchema.copy(root, raw)
	if err != nil {
		return nil, err
	}
	cfg := value.(object)
	applyDefaults(cfg)
	for _, validate := range []func(object) error{validateSettings, validateNetwork, validateTiming, validateWorkloads} {
		if err := validate(cfg); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

// Defaults are per call. Map-valued selectors and lists are replaced as a
// whole, including when explicitly empty.
func fill(dst, defaults object) {
	for k, v := range defaults {
		current, exists := dst[k]
		if !exists {
			dst[k] = runtime.DeepCopyJSONValue(v)
		} else if nested, ok := v.(object); ok && k != "nodeSelector" {
			fill(current.(object), nested)
		}
	}
}

func section(cfg object, name string) object {
	child, _ := cfg[name].(object)
	return child
}

func lookup(cfg object, path string) any {
	for {
		part, tail, more := strings.Cut(path, ".")
		if !more {
			return cfg[part]
		}
		cfg = section(cfg, part)
		path = tail
	}
}

// These values follow the native component manifests and process defaults.
// Keep omitted workload resources, probes and scheduling lists with the
// templates, which have distinct defaults for different containers.
func applyDefaults(cfg object) {
	// Shared defaults apply only where a component left its own field
	// omitted. Initialize the component objects first so component-specific
	// defaults are applied after, and cannot mask an explicit global value.
	for _, name := range components {
		if _, exists := cfg[name]; !exists {
			cfg[name] = object{}
		}
	}
	if global := section(cfg, "global"); global != nil {
		for _, name := range components {
			fill(section(cfg, name), runtime.DeepCopyJSON(global))
		}
	}
	fill(cfg, object{
		"namespace": "kube-system",
		"image": object{
			"registry": "docker.io", "pullPolicy": "IfNotPresent",
			"repositories": object{"kubeovn": "kubeovn/kube-ovn", "natGw": "kubeovn/vpc-nat-gateway"},
		},
		"networking": object{
			"stack": "IPv4", "networkType": "geneve", "tunnelType": "geneve", "defaultVpcName": "ovn-cluster",
			"pods": object{
				"subnetName": "ovn-default", "mtu": int64(0), "nicType": "veth-pair", "excludeIps": "",
				"enableGatewayChecks": true, "enableLogicalGateways": false,
			},
			"join":            object{"subnetName": "join"},
			"tls":             object{"enabled": false, "secureServing": false, "minVersion": "TLS13", "maxVersion": "TLS13", "renewalCheckInterval": "8760h"},
			"ipsec":           object{"enabled": false, "keysDirectory": "/etc/origin/ovs_ipsec_keys"},
			"vlan":            object{"exchangeLinkName": false, "providerName": "provider", "interfaceName": "", "name": "ovn-vlan", "id": int64(100)},
			"externalGateway": object{"eipSnatEnabled": true, "configNamespace": ""},
			"nodeLocalDnsIp":  "", "skipConntrackDstCidrs": "",
			"enableEcmp": false, "enableMetrics": true, "enableCompact": false,
		},
		"central": object{
			"mode": "cluster", "replicas": int64(3), "nodeSelector": object{"kube-ovn/role": "master"},
			"priorityClassName": "system-cluster-critical", "service": object{"type": "ClusterIP"},
			"northd":                            object{"threads": int64(1), "probeIntervalMs": int64(5000)},
			"databaseInactivityProbeIntervalMs": int64(180000), "leaderCheckIntervalSeconds": int64(5),
		},
		"controller": object{
			"priorityClassName": "system-cluster-critical",
			"workerNum":         int64(3), "gcInterval": "360s", "inspectInterval": "20s", "ovnTimeout": "60s",
			"leaderElection": object{"leaseDuration": "30s", "renewDeadline": "20s", "retryPeriod": "6s"},
			"ovsdb":          object{"connectionTimeout": "3s", "maxRetries": int64(60), "inactivityTimeout": "10s"},
			"logicalSwitch":  object{"dnatModifyDestinationMac": true, "conntrackSkipDestinationLportIps": false},
		},
		"ovsOvn": object{
			"hostPaths":                object{"ovn": "/etc/origin/ovn", "ovs": "/etc/origin/openvswitch"},
			"priorityClassName":        "system-node-critical",
			"probeIntervals":           object{"southboundMs": int64(10000), "openFlowSeconds": int64(180)},
			"disableModulesManagement": false,
			"dpdkHybrid":               object{"enabled": false, "hugepageSizeType": "hugepages-2Mi", "hugepages": "1Gi"},
		},
		"agent": object{
			"priorityClassName": "system-node-critical", "encapChecksum": true,
			"tunnelInterface": object{"default": "", "dpdk": "br-phy"},
			"mirroring":       object{"enabled": false, "interface": "mirror0"},
			"tunnelOffload":   object{"disableGeneveTx": false, "disableVxlanTx": false},
		},
		"cni": object{
			"nonPrimaryCNI": false, "installCNIPlugins": true, "binaryDirectory": "/opt/cni/bin",
			"configFile": object{"hostDirectory": "/etc/cni/net.d", "mountDirectory": "/etc/cni/net.d", "sourceFile": "/kube-ovn/01-kube-ovn.conflist", "priority": "01"},
			"tooling":    object{"hostDirectory": "/usr/local/bin", "mount": false},
		},
		"features": object{
			"enableBindLocalIp": true, "enableExternalVpcs": false, "enableHardwareOffload": false, "enableLoadbalancerService": false,
			"enableU2OInterconnections": false, "enableTproxy": false, "enableRecompute": false,
			"enableOvnInterconnections": false, "enableAnp": false, "enableDnsNameResolver": false,
			"kubeVirt": object{"keepVmIps": true, "optimizeLiveMigration": true},
		},
		"loadBalancer":    object{"enabled": true, "preferLocal": false},
		"networkPolicies": object{"enabled": true, "enforcement": "standard"},
		"natGw":           object{"enabled": true},
		"monitor":         object{"replicas": int64(1), "priorityClassName": "system-cluster-critical", "pollInterval": "30s", "ovsTimeout": "2s"},
		"pinger":          object{"priorityClassName": "system-node-critical", "interval": "5s", "ovsPollInterval": "15s", "ovsTimeout": "2s"},
		"aclSampling": object{
			"enabled": false, "setID": int64(142), "localGroupID": int64(142),
			"appIDNew": int64(102), "appIDEstablished": int64(103), "collectorIDAllow": int64(1), "collectorIDDefaultDeny": int64(2),
			"allowProbabilityPercent": int64(1), "defaultDenyProbabilityPercent": int64(100),
		},
		"logging": object{"directory": "/var/log"}, "kubelet": object{"directory": "/var/lib/kubelet"},
	})
	// The native chart sizes the controller from the Central member count.
	fill(section(cfg, "controller"), object{"replicas": lookup(cfg, "central.replicas")})
	net := section(cfg, "networking")
	for _, family := range families {
		if !family.active(net["stack"]) {
			continue
		}
		fill(net, object{
			"pods":     object{"cidr": object{family.key: family.pods}, "gateways": object{family.key: family.gateway}},
			"services": object{"cidr": object{family.key: family.services}},
			"join":     object{"cidr": object{family.key: family.join}},
		})
		fill(section(cfg, "pinger"), object{"targets": object{
			"externalAddress": object{family.key: family.ping}, "externalDomain": object{family.key: family.domain},
		}})
	}
}
