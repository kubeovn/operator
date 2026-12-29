package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ManagementState controls whether the Operator writes managed resources.
type ManagementState string

const (
	ManagementStateManaged   ManagementState = "Managed"
	ManagementStateUnmanaged ManagementState = "Unmanaged"
)

// AdoptionMode selects fresh installation or Helm adoption behavior.
type AdoptionMode string

const (
	AdoptionModeDisabled AdoptionMode = "Disabled"
	AdoptionModeAdopt    AdoptionMode = "Adopt"
)

// AdoptionSpec identifies the Helm release to import during adoption.
type AdoptionSpec struct {
	Mode             *AdoptionMode `json:"mode,omitempty"`
	ReleaseName      *string       `json:"releaseName,omitempty"`
	ReleaseNamespace *string       `json:"releaseNamespace,omitempty"`
}

// UpgradeSpec controls Helm takeover and managed Kube-OVN version changes.
type UpgradeSpec struct {
	Paused *bool `json:"paused,omitempty"`
	// AllowDowngrade permits a target below the committed Kube-OVN version.
	// It defaults to false and does not apply to Helm adoption.
	AllowDowngrade *bool `json:"allowDowngrade,omitempty"`
}

// Config contains the declarative component and network settings consumed by
// the Operator's own renderer.
type Config struct {
	Namespace       *string                `json:"namespace,omitempty"`
	Global          *GlobalConfig          `json:"global,omitempty"`
	Image           *ImageConfig           `json:"image,omitempty"`
	Networking      *NetworkingConfig      `json:"networking,omitempty"`
	Central         *CentralConfig         `json:"central,omitempty"`
	Controller      *ControllerConfig      `json:"controller,omitempty"`
	OVSOvn          *OVSOvnConfig          `json:"ovsOvn,omitempty"`
	Agent           *AgentConfig           `json:"agent,omitempty"`
	CNI             *CNIConfig             `json:"cni,omitempty"`
	Features        *FeaturesConfig        `json:"features,omitempty"`
	LoadBalancer    *LoadBalancerConfig    `json:"loadBalancer,omitempty"`
	NetworkPolicies *NetworkPoliciesConfig `json:"networkPolicies,omitempty"`
	NATGW           *NATGWConfig           `json:"natGw,omitempty"`
	Pinger          *PingerConfig          `json:"pinger,omitempty"`
	Monitor         *MonitorConfig         `json:"monitor,omitempty"`
	ACLSampling     *ACLSamplingConfig     `json:"aclSampling,omitempty"`
	Kubelet         *KubeletConfig         `json:"kubelet,omitempty"`
	Logging         *LoggingConfig         `json:"logging,omitempty"`
}

func (in Config) MarshalJSON() ([]byte, error) {
	type alias Config
	return marshalWithoutNulls(alias(in))
}

// GlobalConfig contains settings shared by multiple workloads.
type GlobalConfig struct {
	// +optional
	NodeSelector map[string]string   `json:"nodeSelector"`
	Tolerations  []corev1.Toleration `json:"tolerations"`
	Logging      *LoggingSettings    `json:"logging,omitempty"`
}

func (in GlobalConfig) MarshalJSON() ([]byte, error) {
	type alias GlobalConfig
	return marshalWithoutNulls(alias(in))
}

type ImageConfig struct {
	Registry     *string                  `json:"registry,omitempty"`
	Repositories *ImageRepositoriesConfig `json:"repositories,omitempty"`
	PullPolicy   *string                  `json:"pullPolicy,omitempty"`
	PullSecrets  []string                 `json:"pullSecrets"`
}

func (in ImageConfig) MarshalJSON() ([]byte, error) {
	type alias ImageConfig
	return marshalWithoutNulls(alias(in))
}

type ImageRepositoriesConfig struct {
	KubeOVN *string `json:"kubeovn,omitempty"`
	NATGW   *string `json:"natGw,omitempty"`
}

// NetworkStack selects the Pod, Service and join address families.
type NetworkStack string

const (
	NetworkStackIPv4 NetworkStack = "IPv4"
	NetworkStackIPv6 NetworkStack = "IPv6"
	NetworkStackDual NetworkStack = "Dual"
)

type NetworkingConfig struct {
	Stack                 *NetworkStack          `json:"stack,omitempty"`
	Pods                  *PodNetworkConfig      `json:"pods,omitempty"`
	Services              *ServiceNetworkConfig  `json:"services,omitempty"`
	Join                  *JoinNetworkConfig     `json:"join,omitempty"`
	DefaultVPCName        *string                `json:"defaultVpcName,omitempty"`
	NetworkType           *string                `json:"networkType,omitempty"`
	TunnelType            *string                `json:"tunnelType,omitempty"`
	TLS                   *TLSConfig             `json:"tls,omitempty"`
	VLAN                  *VLANConfig            `json:"vlan,omitempty"`
	ExternalGateway       *ExternalGatewayConfig `json:"externalGateway,omitempty"`
	IPsec                 *IPsecConfig           `json:"ipsec,omitempty"`
	EnableECMP            *bool                  `json:"enableEcmp,omitempty"`
	EnableMetrics         *bool                  `json:"enableMetrics,omitempty"`
	NodeLocalDNSIP        *string                `json:"nodeLocalDnsIp,omitempty"`
	SkipConntrackDstCIDRs *string                `json:"skipConntrackDstCidrs,omitempty"`
	EnableCompact         *bool                  `json:"enableCompact,omitempty"`
}

type PodNetworkConfig struct {
	ExcludeIPs            *string        `json:"excludeIps,omitempty"`
	NICType               *string        `json:"nicType,omitempty"`
	SubnetName            *string        `json:"subnetName,omitempty"`
	CIDR                  *CIDRConfig    `json:"cidr,omitempty"`
	Gateways              *GatewayConfig `json:"gateways,omitempty"`
	MTU                   *int32         `json:"mtu,omitempty"`
	EnableGatewayChecks   *bool          `json:"enableGatewayChecks,omitempty"`
	EnableLogicalGateways *bool          `json:"enableLogicalGateways,omitempty"`
}

type CIDRConfig struct {
	V4 *string `json:"v4,omitempty"`
	V6 *string `json:"v6,omitempty"`
}

type GatewayConfig struct {
	V4 *string `json:"v4,omitempty"`
	V6 *string `json:"v6,omitempty"`
}

type ServiceNetworkConfig struct {
	CIDR *CIDRConfig `json:"cidr,omitempty"`
}

type JoinNetworkConfig struct {
	SubnetName *string     `json:"subnetName,omitempty"`
	CIDR       *CIDRConfig `json:"cidr,omitempty"`
}

// TLSVersion is an allowed minimum or maximum TLS protocol version.
type TLSVersion string

const (
	TLSVersionTLS10 TLSVersion = "TLS10"
	TLSVersionTLS11 TLSVersion = "TLS11"
	TLSVersionTLS12 TLSVersion = "TLS12"
	TLSVersionTLS13 TLSVersion = "TLS13"
)

type TLSConfig struct {
	Enabled              *bool       `json:"enabled,omitempty"`
	SecureServing        *bool       `json:"secureServing,omitempty"`
	MinVersion           *TLSVersion `json:"minVersion,omitempty"`
	MaxVersion           *TLSVersion `json:"maxVersion,omitempty"`
	CipherSuites         []string    `json:"cipherSuites"`
	RenewalCheckInterval *string     `json:"renewalCheckInterval,omitempty"`
}

func (in TLSConfig) MarshalJSON() ([]byte, error) {
	type alias TLSConfig
	return marshalWithoutNulls(alias(in))
}

type VLANConfig struct {
	ExchangeLinkName *bool               `json:"exchangeLinkName,omitempty"`
	ProviderName     *string             `json:"providerName,omitempty"`
	InterfaceName    *string             `json:"interfaceName,omitempty"`
	Name             *string             `json:"name,omitempty"`
	ID               *intstr.IntOrString `json:"id,omitempty"`
}

type ExternalGatewayConfig struct {
	EIPSNATEnabled  *bool   `json:"eipSnatEnabled,omitempty"`
	ConfigNamespace *string `json:"configNamespace,omitempty"`
}

type IPsecConfig struct {
	Enabled       *bool   `json:"enabled,omitempty"`
	KeysDirectory *string `json:"keysDirectory,omitempty"`
}

// ResourceRequirements matches the CRD's resource fields. It intentionally
// models the camelCase ephemeralStorage key instead of Kubernetes'
// ephemeral-storage resource name.
type ResourceRequirements struct {
	Requests *ResourceList `json:"requests,omitempty"`
	Limits   *ResourceList `json:"limits,omitempty"`
}

// ResourceList contains supported container resource quantities.
type ResourceList struct {
	CPU              *resource.Quantity `json:"cpu,omitempty"`
	Memory           *resource.Quantity `json:"memory,omitempty"`
	EphemeralStorage *resource.Quantity `json:"ephemeralStorage,omitempty"`
}

// CentralMode is the committed OVN Central deployment mode.
type CentralMode string

const (
	CentralModeCluster CentralMode = "cluster"
)

type CentralConfig struct {
	Replicas *int32 `json:"replicas,omitempty"`
	// An omitted or null selector inherits global.nodeSelector, then defaults
	// to kube-ovn/role=master. An explicit {} matches all eligible Nodes.
	// +optional
	NodeSelector                      map[string]string     `json:"nodeSelector"`
	Mode                              *CentralMode          `json:"mode,omitempty"`
	Resources                         *ResourceRequirements `json:"resources,omitempty"`
	Tolerations                       []corev1.Toleration   `json:"tolerations"`
	Northd                            *NorthdConfig         `json:"northd,omitempty"`
	DatabaseInactivityProbeIntervalMS *int32                `json:"databaseInactivityProbeIntervalMs,omitempty"`
	LeaderCheckIntervalSeconds        *int32                `json:"leaderCheckIntervalSeconds,omitempty"`
	Service                           *CentralServiceConfig `json:"service,omitempty"`
	Affinity                          *corev1.Affinity      `json:"affinity,omitempty"`
	PriorityClassName                 *string               `json:"priorityClassName,omitempty"`
	PodLabels                         map[string]string     `json:"podLabels,omitempty"`
	PodAnnotations                    map[string]string     `json:"podAnnotations,omitempty"`
	Logging                           *LoggingSettings      `json:"logging,omitempty"`
	StartupProbe                      *ProbeConfig          `json:"startupProbe,omitempty"`
	LivenessProbe                     *ProbeConfig          `json:"livenessProbe,omitempty"`
	ReadinessProbe                    *ProbeConfig          `json:"readinessProbe,omitempty"`
	ExtraArgs                         []string              `json:"extraArgs"`
	ExtraEnv                          []EnvironmentVariable `json:"extraEnv"`
}

func (in CentralConfig) MarshalJSON() ([]byte, error) {
	type alias CentralConfig
	return marshalWithoutNulls(alias(in))
}

type NorthdConfig struct {
	Threads         *int32 `json:"threads,omitempty"`
	ProbeIntervalMS *int32 `json:"probeIntervalMs,omitempty"`
}

type CentralServiceConfig struct {
	Type                  *string `json:"type,omitempty"`
	LoadBalancerIP        *string `json:"loadBalancerIP,omitempty"`
	ExternalTrafficPolicy *string `json:"externalTrafficPolicy,omitempty"`
}

// LoggingSettings configures container log verbosity and rotation.
type LoggingSettings struct {
	Level     *int32 `json:"level,omitempty"`
	MaxSizeMB *int32 `json:"maxSizeMB,omitempty"`
}

// ProbeConfig configures Kubernetes startup, liveness and readiness probes.
type ProbeConfig struct {
	InitialDelaySeconds *int32 `json:"initialDelaySeconds,omitempty"`
	PeriodSeconds       *int32 `json:"periodSeconds,omitempty"`
	TimeoutSeconds      *int32 `json:"timeoutSeconds,omitempty"`
	FailureThreshold    *int32 `json:"failureThreshold,omitempty"`
	SuccessThreshold    *int32 `json:"successThreshold,omitempty"`
}

// EnvironmentVariable is a literal, non-sensitive environment setting.
type EnvironmentVariable struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// DeploymentStrategyType selects a Deployment rollout strategy.
type DeploymentStrategyType string

const (
	DeploymentStrategyRollingUpdate DeploymentStrategyType = "RollingUpdate"
	DeploymentStrategyRecreate      DeploymentStrategyType = "Recreate"
)

type DeploymentStrategy struct {
	Type          *DeploymentStrategyType `json:"type,omitempty"`
	RollingUpdate *RollingUpdateConfig    `json:"rollingUpdate,omitempty"`
}

type RollingUpdateConfig struct {
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
	MaxSurge       *intstr.IntOrString `json:"maxSurge,omitempty"`
}

// DaemonSetUpdateStrategyType selects a DaemonSet update strategy.
type DaemonSetUpdateStrategyType string

const (
	DaemonSetUpdateStrategyRollingUpdate DaemonSetUpdateStrategyType = "RollingUpdate"
	DaemonSetUpdateStrategyOnDelete      DaemonSetUpdateStrategyType = "OnDelete"
)

type DaemonSetUpdateStrategy struct {
	Type          *DaemonSetUpdateStrategyType `json:"type,omitempty"`
	RollingUpdate *RollingUpdateConfig         `json:"rollingUpdate,omitempty"`
}

type ControllerConfig struct {
	Replicas          *int32                `json:"replicas,omitempty"`
	Strategy          *DeploymentStrategy   `json:"strategy,omitempty"`
	Resources         *ResourceRequirements `json:"resources,omitempty"`
	LeaderElection    *LeaderElectionConfig `json:"leaderElection,omitempty"`
	WorkerNum         *int32                `json:"workerNum,omitempty"`
	GCInterval        *string               `json:"gcInterval,omitempty"`
	InspectInterval   *string               `json:"inspectInterval,omitempty"`
	OVSDB             *OVSDBConfig          `json:"ovsdb,omitempty"`
	LogicalSwitch     *LogicalSwitchConfig  `json:"logicalSwitch,omitempty"`
	OVNTimeout        *string               `json:"ovnTimeout,omitempty"`
	NodeSelector      map[string]string     `json:"nodeSelector,omitempty"`
	Tolerations       []corev1.Toleration   `json:"tolerations"`
	Affinity          *corev1.Affinity      `json:"affinity,omitempty"`
	PriorityClassName *string               `json:"priorityClassName,omitempty"`
	PodLabels         map[string]string     `json:"podLabels,omitempty"`
	PodAnnotations    map[string]string     `json:"podAnnotations,omitempty"`
	Logging           *LoggingSettings      `json:"logging,omitempty"`
	StartupProbe      *ProbeConfig          `json:"startupProbe,omitempty"`
	LivenessProbe     *ProbeConfig          `json:"livenessProbe,omitempty"`
	ReadinessProbe    *ProbeConfig          `json:"readinessProbe,omitempty"`
	ExtraArgs         []string              `json:"extraArgs"`
	ExtraEnv          []EnvironmentVariable `json:"extraEnv"`
}

func (in ControllerConfig) MarshalJSON() ([]byte, error) {
	type alias ControllerConfig
	return marshalWithoutNulls(alias(in))
}

type LeaderElectionConfig struct {
	LeaseDuration *string `json:"leaseDuration,omitempty"`
	RenewDeadline *string `json:"renewDeadline,omitempty"`
	RetryPeriod   *string `json:"retryPeriod,omitempty"`
}

type OVSDBConfig struct {
	ConnectionTimeout *string `json:"connectionTimeout,omitempty"`
	MaxRetries        *int32  `json:"maxRetries,omitempty"`
	InactivityTimeout *string `json:"inactivityTimeout,omitempty"`
}

type LogicalSwitchConfig struct {
	DNATModifyDestinationMAC         *bool `json:"dnatModifyDestinationMac,omitempty"`
	ConntrackSkipDestinationLportIPs *bool `json:"conntrackSkipDestinationLportIps,omitempty"`
}

type OVSOvnConfig struct {
	Resources                *ResourceRequirements    `json:"resources,omitempty"`
	UpdateStrategy           *DaemonSetUpdateStrategy `json:"updateStrategy,omitempty"`
	HostPaths                *OVSOvnHostPaths         `json:"hostPaths,omitempty"`
	ProbeIntervals           *OVSOvnProbeIntervals    `json:"probeIntervals,omitempty"`
	DisableModulesManagement *bool                    `json:"disableModulesManagement,omitempty"`
	DPDKHybrid               *DPDKHybridConfig        `json:"dpdkHybrid,omitempty"`
	NodeSelector             map[string]string        `json:"nodeSelector,omitempty"`
	Tolerations              []corev1.Toleration      `json:"tolerations"`
	Affinity                 *corev1.Affinity         `json:"affinity,omitempty"`
	PriorityClassName        *string                  `json:"priorityClassName,omitempty"`
	PodLabels                map[string]string        `json:"podLabels,omitempty"`
	PodAnnotations           map[string]string        `json:"podAnnotations,omitempty"`
	Logging                  *LoggingSettings         `json:"logging,omitempty"`
	StartupProbe             *ProbeConfig             `json:"startupProbe,omitempty"`
	LivenessProbe            *ProbeConfig             `json:"livenessProbe,omitempty"`
	ReadinessProbe           *ProbeConfig             `json:"readinessProbe,omitempty"`
	ExtraArgs                []string                 `json:"extraArgs"`
	ExtraEnv                 []EnvironmentVariable    `json:"extraEnv"`
}

func (in OVSOvnConfig) MarshalJSON() ([]byte, error) {
	type alias OVSOvnConfig
	return marshalWithoutNulls(alias(in))
}

type OVSOvnHostPaths struct {
	OVS *string `json:"ovs,omitempty"`
	OVN *string `json:"ovn,omitempty"`
}

type OVSOvnProbeIntervals struct {
	SouthboundMS    *int32 `json:"southboundMs,omitempty"`
	OpenFlowSeconds *int32 `json:"openFlowSeconds,omitempty"`
}

type DPDKHybridConfig struct {
	Enabled          *bool                `json:"enabled,omitempty"`
	HugepageSizeType *string              `json:"hugepageSizeType,omitempty"`
	Hugepages        *string              `json:"hugepages,omitempty"`
	Resources        *DPDKHybridResources `json:"resources,omitempty"`
}

type DPDKHybridResources struct {
	Requests *DPDKResourceList `json:"requests,omitempty"`
}

type DPDKResourceList struct {
	CPU    *string `json:"cpu,omitempty"`
	Memory *string `json:"memory,omitempty"`
}

type AgentConfig struct {
	Resources           *ResourceRequirements    `json:"resources,omitempty"`
	TunnelInterface     *TunnelInterfaceConfig   `json:"tunnelInterface,omitempty"`
	Mirroring           *MirroringConfig         `json:"mirroring,omitempty"`
	TunnelOffload       *TunnelOffloadConfig     `json:"tunnelOffload,omitempty"`
	EncapChecksum       *bool                    `json:"encapChecksum,omitempty"`
	OVSVsctlConcurrency *int32                   `json:"ovsVsctlConcurrency,omitempty"`
	NodeSelector        map[string]string        `json:"nodeSelector,omitempty"`
	Tolerations         []corev1.Toleration      `json:"tolerations"`
	Affinity            *corev1.Affinity         `json:"affinity,omitempty"`
	PriorityClassName   *string                  `json:"priorityClassName,omitempty"`
	PodLabels           map[string]string        `json:"podLabels,omitempty"`
	PodAnnotations      map[string]string        `json:"podAnnotations,omitempty"`
	Logging             *LoggingSettings         `json:"logging,omitempty"`
	StartupProbe        *ProbeConfig             `json:"startupProbe,omitempty"`
	LivenessProbe       *ProbeConfig             `json:"livenessProbe,omitempty"`
	ReadinessProbe      *ProbeConfig             `json:"readinessProbe,omitempty"`
	ExtraArgs           []string                 `json:"extraArgs"`
	ExtraEnv            []EnvironmentVariable    `json:"extraEnv"`
	UpdateStrategy      *DaemonSetUpdateStrategy `json:"updateStrategy,omitempty"`
}

func (in AgentConfig) MarshalJSON() ([]byte, error) {
	type alias AgentConfig
	return marshalWithoutNulls(alias(in))
}

type TunnelInterfaceConfig struct {
	Default   *string           `json:"default,omitempty"`
	Overrides map[string]string `json:"overrides,omitempty"`
	DPDK      *string           `json:"dpdk,omitempty"`
}

type MirroringConfig struct {
	Enabled   *bool   `json:"enabled,omitempty"`
	Interface *string `json:"interface,omitempty"`
}

type TunnelOffloadConfig struct {
	DisableGeneveTX *bool `json:"disableGeneveTx,omitempty"`
	DisableVxlanTX  *bool `json:"disableVxlanTx,omitempty"`
}

type CNIConfig struct {
	ConfigFile        *CNIConfigFile    `json:"configFile,omitempty"`
	InstallCNIPlugins *bool             `json:"installCNIPlugins,omitempty"`
	BinaryDirectory   *string           `json:"binaryDirectory,omitempty"`
	Tooling           *CNIToolingConfig `json:"tooling,omitempty"`
	NonPrimaryCNI     *bool             `json:"nonPrimaryCNI,omitempty"`
}

type CNIConfigFile struct {
	HostDirectory  *string `json:"hostDirectory,omitempty"`
	MountDirectory *string `json:"mountDirectory,omitempty"`
	SourceFile     *string `json:"sourceFile,omitempty"`
	Priority       *string `json:"priority,omitempty"`
}

type CNIToolingConfig struct {
	HostDirectory *string `json:"hostDirectory,omitempty"`
	Mount         *bool   `json:"mount,omitempty"`
}

type FeaturesConfig struct {
	EnableExternalVPCs        *bool             `json:"enableExternalVpcs,omitempty"`
	EnableHardwareOffload     *bool             `json:"enableHardwareOffload,omitempty"`
	EnableLoadBalancerService *bool             `json:"enableLoadbalancerService,omitempty"`
	KubeVirt                  *KubeVirtFeatures `json:"kubeVirt,omitempty"`
	EnableBindLocalIP         *bool             `json:"enableBindLocalIp,omitempty"`
	EnableU2OInterconnections *bool             `json:"enableU2OInterconnections,omitempty"`
	EnableTProxy              *bool             `json:"enableTproxy,omitempty"`
	EnableRecompute           *bool             `json:"enableRecompute,omitempty"`
	EnableOVNInterconnections *bool             `json:"enableOvnInterconnections,omitempty"`
	EnableANP                 *bool             `json:"enableAnp,omitempty"`
	EnableDNSNameResolver     *bool             `json:"enableDnsNameResolver,omitempty"`
}

type KubeVirtFeatures struct {
	KeepVMIPs             *bool `json:"keepVmIps,omitempty"`
	OptimizeLiveMigration *bool `json:"optimizeLiveMigration,omitempty"`
}

type LoadBalancerConfig struct {
	Enabled     *bool `json:"enabled,omitempty"`
	PreferLocal *bool `json:"preferLocal,omitempty"`
}

type NetworkPoliciesConfig struct {
	Enabled     *bool   `json:"enabled,omitempty"`
	Enforcement *string `json:"enforcement,omitempty"`
}

type NATGWConfig struct {
	Enabled *bool `json:"enabled,omitempty"`
}

type PingerConfig struct {
	Targets           *PingerTargets           `json:"targets,omitempty"`
	Resources         *ResourceRequirements    `json:"resources,omitempty"`
	Interval          *string                  `json:"interval,omitempty"`
	OVSPollInterval   *string                  `json:"ovsPollInterval,omitempty"`
	OVSTimeout        *string                  `json:"ovsTimeout,omitempty"`
	NodeSelector      map[string]string        `json:"nodeSelector,omitempty"`
	Tolerations       []corev1.Toleration      `json:"tolerations"`
	Affinity          *corev1.Affinity         `json:"affinity,omitempty"`
	PriorityClassName *string                  `json:"priorityClassName,omitempty"`
	PodLabels         map[string]string        `json:"podLabels,omitempty"`
	PodAnnotations    map[string]string        `json:"podAnnotations,omitempty"`
	Logging           *LoggingSettings         `json:"logging,omitempty"`
	StartupProbe      *ProbeConfig             `json:"startupProbe,omitempty"`
	LivenessProbe     *ProbeConfig             `json:"livenessProbe,omitempty"`
	ReadinessProbe    *ProbeConfig             `json:"readinessProbe,omitempty"`
	ExtraArgs         []string                 `json:"extraArgs"`
	ExtraEnv          []EnvironmentVariable    `json:"extraEnv"`
	UpdateStrategy    *DaemonSetUpdateStrategy `json:"updateStrategy,omitempty"`
}

func (in PingerConfig) MarshalJSON() ([]byte, error) {
	type alias PingerConfig
	return marshalWithoutNulls(alias(in))
}

type PingerTargets struct {
	ExternalAddress *ExternalTarget `json:"externalAddress,omitempty"`
	ExternalDomain  *ExternalTarget `json:"externalDomain,omitempty"`
}

type ExternalTarget struct {
	Override *string `json:"override,omitempty"`
	V4       *string `json:"v4,omitempty"`
	V6       *string `json:"v6,omitempty"`
}

type MonitorConfig struct {
	Resources         *ResourceRequirements `json:"resources,omitempty"`
	Replicas          *int32                `json:"replicas,omitempty"`
	Strategy          *DeploymentStrategy   `json:"strategy,omitempty"`
	PollInterval      *string               `json:"pollInterval,omitempty"`
	OVSTimeout        *string               `json:"ovsTimeout,omitempty"`
	NodeSelector      map[string]string     `json:"nodeSelector,omitempty"`
	Tolerations       []corev1.Toleration   `json:"tolerations"`
	Affinity          *corev1.Affinity      `json:"affinity,omitempty"`
	PriorityClassName *string               `json:"priorityClassName,omitempty"`
	PodLabels         map[string]string     `json:"podLabels,omitempty"`
	PodAnnotations    map[string]string     `json:"podAnnotations,omitempty"`
	Logging           *LoggingSettings      `json:"logging,omitempty"`
	StartupProbe      *ProbeConfig          `json:"startupProbe,omitempty"`
	LivenessProbe     *ProbeConfig          `json:"livenessProbe,omitempty"`
	ReadinessProbe    *ProbeConfig          `json:"readinessProbe,omitempty"`
	ExtraArgs         []string              `json:"extraArgs"`
	ExtraEnv          []EnvironmentVariable `json:"extraEnv"`
}

func (in MonitorConfig) MarshalJSON() ([]byte, error) {
	type alias MonitorConfig
	return marshalWithoutNulls(alias(in))
}

type ACLSamplingConfig struct {
	Enabled                       *bool  `json:"enabled,omitempty"`
	SetID                         *int32 `json:"setID,omitempty"`
	LocalGroupID                  *int32 `json:"localGroupID,omitempty"`
	AppIDNew                      *int32 `json:"appIDNew,omitempty"`
	AppIDEstablished              *int32 `json:"appIDEstablished,omitempty"`
	CollectorIDAllow              *int32 `json:"collectorIDAllow,omitempty"`
	CollectorIDDefaultDeny        *int32 `json:"collectorIDDefaultDeny,omitempty"`
	AllowProbabilityPercent       *int32 `json:"allowProbabilityPercent,omitempty"`
	DefaultDenyProbabilityPercent *int32 `json:"defaultDenyProbabilityPercent,omitempty"`
}

type KubeletConfig struct {
	Directory *string `json:"directory,omitempty"`
}

// LoggingConfig configures host log storage paths.
type LoggingConfig struct {
	Directory *string `json:"directory,omitempty"`
}
