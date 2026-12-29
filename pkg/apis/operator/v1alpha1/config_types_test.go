package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func ptr[T any](value T) *T {
	return &value
}

func testAffinity() *corev1.Affinity {
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      "topology.kubernetes.io/zone",
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{"zone-a"},
					}},
				}},
			},
		},
	}
}

func testResources() *ResourceRequirements {
	return &ResourceRequirements{
		Requests: &ResourceList{
			CPU:              ptr(resource.MustParse("250m")),
			Memory:           ptr(resource.MustParse("512Mi")),
			EphemeralStorage: ptr(resource.MustParse("1Gi")),
		},
		Limits: &ResourceList{
			CPU:              ptr(resource.MustParse("1")),
			Memory:           ptr(resource.MustParse("2Gi")),
			EphemeralStorage: ptr(resource.MustParse("4Gi")),
		},
	}
}

func testNetworkConfig() *NetworkingConfig {
	return &NetworkingConfig{
		Stack: ptr(NetworkStackDual),
		Pods: &PodNetworkConfig{
			ExcludeIPs:            ptr("10.16.0.1..10.16.0.10"),
			NICType:               ptr("veth-pair"),
			SubnetName:            ptr("ovn-default"),
			CIDR:                  &CIDRConfig{V4: ptr("10.16.0.0/16"), V6: ptr("fd00:10:16::/64")},
			Gateways:              &GatewayConfig{V4: ptr("10.16.0.1"), V6: ptr("fd00:10:16::1")},
			MTU:                   ptr(int32(1400)),
			EnableGatewayChecks:   ptr(false),
			EnableLogicalGateways: ptr(false),
		},
		Services:       &ServiceNetworkConfig{CIDR: &CIDRConfig{V4: ptr("10.96.0.0/12")}},
		Join:           &JoinNetworkConfig{SubnetName: ptr("join"), CIDR: &CIDRConfig{V4: ptr("100.64.0.0/16")}},
		DefaultVPCName: ptr("ovn-vpc"),
		NetworkType:    ptr("geneve"),
		TunnelType:     ptr("geneve"),
		TLS: &TLSConfig{
			Enabled:              ptr(false),
			SecureServing:        ptr(true),
			MinVersion:           ptr(TLSVersionTLS12),
			MaxVersion:           ptr(TLSVersionTLS13),
			CipherSuites:         []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
			RenewalCheckInterval: ptr("24h"),
		},
		VLAN: &VLANConfig{
			ExchangeLinkName: ptr(true),
			ProviderName:     ptr("provider"),
			InterfaceName:    ptr("eth0"),
			Name:             ptr("vlan100"),
			ID:               ptr(intstr.FromInt32(100)),
		},
		ExternalGateway:       &ExternalGatewayConfig{EIPSNATEnabled: ptr(true), ConfigNamespace: ptr("kube-system")},
		IPsec:                 &IPsecConfig{Enabled: ptr(false), KeysDirectory: ptr("/etc/ipsec")},
		EnableECMP:            ptr(true),
		EnableMetrics:         ptr(false),
		NodeLocalDNSIP:        ptr("169.254.20.10"),
		SkipConntrackDstCIDRs: ptr("10.0.0.0/8"),
		EnableCompact:         ptr(false),
	}
}

func testCentralConfig() *CentralConfig {
	return &CentralConfig{
		Replicas:     ptr(int32(3)),
		NodeSelector: map[string]string{"node-role.kubernetes.io/control-plane": ""},
		Mode:         ptr(CentralModeCluster),
		Resources:    testResources(),
		Tolerations: []corev1.Toleration{{
			Key:      "node-role.kubernetes.io/control-plane",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		}},
		Northd:                            &NorthdConfig{Threads: ptr(int32(2)), ProbeIntervalMS: ptr(int32(1000))},
		DatabaseInactivityProbeIntervalMS: ptr(int32(5000)),
		LeaderCheckIntervalSeconds:        ptr(int32(10)),
		Service:                           &CentralServiceConfig{Type: ptr("ClusterIP"), LoadBalancerIP: ptr(""), ExternalTrafficPolicy: ptr("Cluster")},
		Affinity:                          testAffinity(),
		PriorityClassName:                 ptr("system-cluster-critical"),
		PodLabels:                         map[string]string{"app": "ovn-central"},
		PodAnnotations:                    map[string]string{"example": "true"},
		Logging:                           &LoggingSettings{Level: ptr(int32(0)), MaxSizeMB: ptr(int32(100))},
		StartupProbe:                      &ProbeConfig{InitialDelaySeconds: ptr(int32(0)), PeriodSeconds: ptr(int32(5))},
		LivenessProbe:                     &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:                    &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:                         []string{"--verbose"},
		ExtraEnv:                          []EnvironmentVariable{{Name: "MODE", Value: "cluster"}},
	}
}

func testControllerConfig() *ControllerConfig {
	return &ControllerConfig{
		Replicas: ptr(int32(1)),
		Strategy: &DeploymentStrategy{
			Type: ptr(DeploymentStrategyRollingUpdate),
			RollingUpdate: &RollingUpdateConfig{
				MaxUnavailable: ptr(intstr.FromString("0%")),
				MaxSurge:       ptr(intstr.FromInt32(1)),
			},
		},
		Resources:         testResources(),
		LeaderElection:    &LeaderElectionConfig{LeaseDuration: ptr("15s"), RenewDeadline: ptr("10s"), RetryPeriod: ptr("2s")},
		WorkerNum:         ptr(int32(3)),
		GCInterval:        ptr("5m"),
		InspectInterval:   ptr("1m"),
		OVSDB:             &OVSDBConfig{ConnectionTimeout: ptr("5s"), MaxRetries: ptr(int32(0)), InactivityTimeout: ptr("10s")},
		LogicalSwitch:     &LogicalSwitchConfig{DNATModifyDestinationMAC: ptr(false), ConntrackSkipDestinationLportIPs: ptr(true)},
		OVNTimeout:        ptr("10s"),
		NodeSelector:      map[string]string{"kubernetes.io/os": "linux"},
		Tolerations:       []corev1.Toleration{{Key: "control-plane", Operator: corev1.TolerationOpExists}},
		Affinity:          testAffinity(),
		PriorityClassName: ptr("system-cluster-critical"),
		PodLabels:         map[string]string{"app": "kube-ovn-controller"},
		PodAnnotations:    map[string]string{"example": "true"},
		Logging:           &LoggingSettings{Level: ptr(int32(4)), MaxSizeMB: ptr(int32(50))},
		StartupProbe:      &ProbeConfig{PeriodSeconds: ptr(int32(10))},
		LivenessProbe:     &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:    &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:         []string{"--enable-metrics"},
		ExtraEnv:          []EnvironmentVariable{{Name: "LOG_LEVEL", Value: "info"}},
	}
}

func testDataPlaneConfig() (*OVSOvnConfig, *AgentConfig, *CNIConfig) {
	ovs := &OVSOvnConfig{
		Resources: testResources(),
		UpdateStrategy: &DaemonSetUpdateStrategy{
			Type: ptr(DaemonSetUpdateStrategyOnDelete),
			RollingUpdate: &RollingUpdateConfig{
				MaxUnavailable: ptr(intstr.FromString("10%")),
				MaxSurge:       ptr(intstr.FromInt32(0)),
			},
		},
		HostPaths:                &OVSOvnHostPaths{OVS: ptr("/etc/origin/openvswitch"), OVN: ptr("/etc/origin/ovn")},
		ProbeIntervals:           &OVSOvnProbeIntervals{SouthboundMS: ptr(int32(500)), OpenFlowSeconds: ptr(int32(30))},
		DisableModulesManagement: ptr(false),
		DPDKHybrid: &DPDKHybridConfig{
			Enabled:          ptr(true),
			HugepageSizeType: ptr("2M"),
			Hugepages:        ptr("1024"),
			Resources:        &DPDKHybridResources{Requests: &DPDKResourceList{CPU: ptr("2"), Memory: ptr("2Gi")}},
		},
		NodeSelector:      map[string]string{"kubernetes.io/os": "linux"},
		Tolerations:       []corev1.Toleration{{Key: "not-ready", Operator: corev1.TolerationOpExists}},
		Affinity:          testAffinity(),
		PriorityClassName: ptr("system-node-critical"),
		PodLabels:         map[string]string{"app": "ovs-ovn"},
		PodAnnotations:    map[string]string{"example": "true"},
		Logging:           &LoggingSettings{Level: ptr(int32(4)), MaxSizeMB: ptr(int32(50))},
		StartupProbe:      &ProbeConfig{PeriodSeconds: ptr(int32(10))},
		LivenessProbe:     &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:    &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:         []string{"--logtostderr"},
		ExtraEnv:          []EnvironmentVariable{{Name: "OVS_LOG", Value: "info"}},
	}
	agent := &AgentConfig{
		Resources:           testResources(),
		TunnelInterface:     &TunnelInterfaceConfig{Default: ptr("eth0"), Overrides: map[string]string{"node-a": "eth1"}, DPDK: ptr("")},
		Mirroring:           &MirroringConfig{Enabled: ptr(false), Interface: ptr("eth0")},
		TunnelOffload:       &TunnelOffloadConfig{DisableGeneveTX: ptr(false), DisableVxlanTX: ptr(true)},
		EncapChecksum:       ptr(false),
		OVSVsctlConcurrency: ptr(int32(0)), // zero is preserved for explicit pointer fields.
		NodeSelector:        map[string]string{"kubernetes.io/os": "linux"},
		Tolerations:         []corev1.Toleration{{Key: "not-ready", Operator: corev1.TolerationOpExists}},
		Affinity:            testAffinity(),
		PriorityClassName:   ptr("system-node-critical"),
		PodLabels:           map[string]string{"app": "kube-ovn-cni"},
		PodAnnotations:      map[string]string{"example": "true"},
		Logging:             &LoggingSettings{Level: ptr(int32(4)), MaxSizeMB: ptr(int32(50))},
		StartupProbe:        &ProbeConfig{PeriodSeconds: ptr(int32(10))},
		LivenessProbe:       &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:      &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:           []string{"--cni"},
		ExtraEnv:            []EnvironmentVariable{{Name: "CNI", Value: "true"}},
		UpdateStrategy:      &DaemonSetUpdateStrategy{Type: ptr(DaemonSetUpdateStrategyRollingUpdate)},
	}
	cni := &CNIConfig{
		ConfigFile:        &CNIConfigFile{HostDirectory: ptr("/etc/cni/net.d"), MountDirectory: ptr("/host/etc/cni/net.d"), SourceFile: ptr("10-kube-ovn.conflist"), Priority: ptr("10")},
		InstallCNIPlugins: ptr(true),
		BinaryDirectory:   ptr("/opt/cni/bin"),
		Tooling:           &CNIToolingConfig{HostDirectory: ptr("/opt/cni/bin"), Mount: ptr(false)},
		NonPrimaryCNI:     ptr(false),
	}
	return ovs, agent, cni
}

func testMiscConfig() (*PingerConfig, *MonitorConfig) {
	pinger := &PingerConfig{
		Targets: &PingerTargets{
			ExternalAddress: &ExternalTarget{Override: ptr(""), V4: ptr("114.114.114.114"), V6: ptr("2400:3200::1")},
			ExternalDomain:  &ExternalTarget{V4: ptr("www.example.com"), V6: ptr("ipv6.example.com")},
		},
		Resources:         testResources(),
		Interval:          ptr("10s"),
		OVSPollInterval:   ptr("2s"),
		OVSTimeout:        ptr("5s"),
		NodeSelector:      map[string]string{"kubernetes.io/os": "linux"},
		Tolerations:       []corev1.Toleration{{Key: "not-ready", Operator: corev1.TolerationOpExists}},
		Affinity:          testAffinity(),
		PriorityClassName: ptr("system-node-critical"),
		PodLabels:         map[string]string{"app": "kube-ovn-pinger"},
		PodAnnotations:    map[string]string{"example": "true"},
		Logging:           &LoggingSettings{Level: ptr(int32(4)), MaxSizeMB: ptr(int32(50))},
		StartupProbe:      &ProbeConfig{PeriodSeconds: ptr(int32(10))},
		LivenessProbe:     &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:    &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:         []string{"--ping"},
		ExtraEnv:          []EnvironmentVariable{{Name: "PINGER", Value: "true"}},
		UpdateStrategy:    &DaemonSetUpdateStrategy{Type: ptr(DaemonSetUpdateStrategyRollingUpdate)},
	}
	monitor := &MonitorConfig{
		Resources: testResources(),
		Replicas:  ptr(int32(1)),
		Strategy: &DeploymentStrategy{
			Type: ptr(DeploymentStrategyRecreate),
		},
		PollInterval:      ptr("30s"),
		OVSTimeout:        ptr("5s"),
		NodeSelector:      map[string]string{"kubernetes.io/os": "linux"},
		Tolerations:       []corev1.Toleration{{Key: "control-plane", Operator: corev1.TolerationOpExists}},
		Affinity:          testAffinity(),
		PriorityClassName: ptr("system-cluster-critical"),
		PodLabels:         map[string]string{"app": "kube-ovn-monitor"},
		PodAnnotations:    map[string]string{"example": "true"},
		Logging:           &LoggingSettings{Level: ptr(int32(4)), MaxSizeMB: ptr(int32(50))},
		StartupProbe:      &ProbeConfig{PeriodSeconds: ptr(int32(10))},
		LivenessProbe:     &ProbeConfig{TimeoutSeconds: ptr(int32(3))},
		ReadinessProbe:    &ProbeConfig{FailureThreshold: ptr(int32(3))},
		ExtraArgs:         []string{"--metrics"},
		ExtraEnv:          []EnvironmentVariable{{Name: "MONITOR", Value: "true"}},
	}
	return pinger, monitor
}

func fullConfig() *Config {
	ovs, agent, cni := testDataPlaneConfig()
	pinger, monitor := testMiscConfig()
	return &Config{
		Namespace: ptr("kube-system"),
		Global: &GlobalConfig{
			NodeSelector: map[string]string{"kubernetes.io/os": "linux"},
			Tolerations:  []corev1.Toleration{{Key: "node-role.kubernetes.io/control-plane", Operator: corev1.TolerationOpExists}},
			Logging:      &LoggingSettings{Level: ptr(int32(0)), MaxSizeMB: ptr(int32(100))},
		},
		Image: &ImageConfig{
			Registry:     ptr("registry.example.com"),
			Repositories: &ImageRepositoriesConfig{KubeOVN: ptr("kube-ovn"), NATGW: ptr("kube-ovn")},
			PullPolicy:   ptr("IfNotPresent"),
			PullSecrets:  []string{"regcred"},
		},
		Networking: testNetworkConfig(),
		Central:    testCentralConfig(),
		Controller: testControllerConfig(),
		OVSOvn:     ovs,
		Agent:      agent,
		CNI:        cni,
		Features: &FeaturesConfig{
			EnableExternalVPCs:        ptr(true),
			EnableHardwareOffload:     ptr(false),
			EnableLoadBalancerService: ptr(true),
			KubeVirt:                  &KubeVirtFeatures{KeepVMIPs: ptr(true), OptimizeLiveMigration: ptr(false)},
			EnableBindLocalIP:         ptr(false),
			EnableU2OInterconnections: ptr(true),
			EnableTProxy:              ptr(false),
			EnableRecompute:           ptr(true),
			EnableOVNInterconnections: ptr(true),
			EnableANP:                 ptr(false),
			EnableDNSNameResolver:     ptr(true),
		},
		LoadBalancer:    &LoadBalancerConfig{Enabled: ptr(true), PreferLocal: ptr(false)},
		NetworkPolicies: &NetworkPoliciesConfig{Enabled: ptr(true), Enforcement: ptr("standard")},
		NATGW:           &NATGWConfig{Enabled: ptr(false)},
		Pinger:          pinger,
		Monitor:         monitor,
		ACLSampling: &ACLSamplingConfig{
			Enabled:                       ptr(true),
			SetID:                         ptr(int32(1)),
			LocalGroupID:                  ptr(int32(2)),
			AppIDNew:                      ptr(int32(3)),
			AppIDEstablished:              ptr(int32(4)),
			CollectorIDAllow:              ptr(int32(5)),
			CollectorIDDefaultDeny:        ptr(int32(6)),
			AllowProbabilityPercent:       ptr(int32(1)),
			DefaultDenyProbabilityPercent: ptr(int32(1)),
		},
		Kubelet: &KubeletConfig{Directory: ptr("/var/lib/kubelet")},
		Logging: &LoggingConfig{Directory: ptr("/var/log/kube-ovn")},
	}
}

func TestResourceRequirementsUseCRDFieldNames(t *testing.T) {
	raw := marshalMap(t, testResources())
	requests := raw["requests"].(map[string]any)
	if _, exists := requests["ephemeralStorage"]; !exists {
		t.Fatalf("requests lacks CRD field ephemeralStorage: %#v", requests)
	}
	if _, exists := requests["ephemeral-storage"]; exists {
		t.Fatalf("requests uses Kubernetes resource key ephemeral-storage: %#v", requests)
	}
	limits := raw["limits"].(map[string]any)
	if _, exists := limits["ephemeralStorage"]; !exists {
		t.Fatalf("limits lacks CRD field ephemeralStorage: %#v", limits)
	}
}

func TestConfigJSONRoundTripPreservesPresence(t *testing.T) {
	original := fullConfig()
	original.Central.ExtraArgs = nil // nil lists must be omitted.
	original.Central.ExtraEnv = nil
	original.Image.PullSecrets = []string{} // empty list must be serialized as [].

	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal Config: %v", err)
	}
	if string(data) == "null" {
		t.Fatal("marshaled Config as null")
	}

	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal raw Config: %v", err)
	}
	image := raw["image"].(map[string]any)
	pullSecrets, ok := image["pullSecrets"].([]any)
	if !ok || len(pullSecrets) != 0 {
		t.Fatalf("pullSecrets = %#v, want explicit empty array", image["pullSecrets"])
	}
	central := raw["central"].(map[string]any)
	if _, exists := central["extraArgs"]; exists {
		t.Fatalf("nil extraArgs was serialized: %#v", central["extraArgs"])
	}
	if _, exists := central["extraEnv"]; exists {
		t.Fatalf("nil extraEnv was serialized: %#v", central["extraEnv"])
	}
	tls := raw["networking"].(map[string]any)["tls"].(map[string]any)
	if enabled, ok := tls["enabled"].(bool); !ok || enabled {
		t.Fatalf("explicit tls.enabled=false was not preserved: %#v", tls["enabled"])
	}
	agent := raw["agent"].(map[string]any)
	if concurrency, ok := agent["ovsVsctlConcurrency"].(float64); !ok || concurrency != 0 {
		t.Fatalf("explicit zero ovsVsctlConcurrency was lost: %#v", agent["ovsVsctlConcurrency"])
	}
	var decoded Config
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal Config: %v", err)
	}
	if decoded.Image.PullSecrets == nil || len(decoded.Image.PullSecrets) != 0 {
		t.Fatalf("empty pullSecrets lost nil/empty distinction after round trip: %#v", decoded.Image.PullSecrets)
	}
	if decoded.Central.ExtraArgs != nil {
		t.Fatalf("omitted extraArgs decoded as %#v, want nil", decoded.Central.ExtraArgs)
	}
	if !reflect.DeepEqual(original, &decoded) {
		// JSON map ordering and [] vs nil are checked explicitly above. Re-marshaling
		// provides a representation-independent comparison for resource quantities.
		originalData, _ := json.Marshal(original)
		decodedData, _ := json.Marshal(&decoded)
		if string(originalData) != string(decodedData) {
			t.Fatalf("Config changed across JSON round trip\noriginal: %s\ndecoded:  %s", originalData, decodedData)
		}
	}
}

func TestCentralNodeSelectorRoundTrip(t *testing.T) {
	for _, selector := range []map[string]string{nil, {}, {"kube-ovn/role": "master"}} {
		in := Config{Central: &CentralConfig{NodeSelector: selector}, Global: &GlobalConfig{NodeSelector: selector}}
		data, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		var out Config
		if err := json.Unmarshal(data, &out); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(out, in) {
			t.Fatalf("selector %#v changed through %s", selector, data)
		}
	}
}
