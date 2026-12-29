package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// KubeOVNInstallation declares the primary Kube-OVN network and its lifecycle.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=kovni
type KubeOVNInstallation struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KubeOVNInstallationSpec   `json:"spec"`
	Status KubeOVNInstallationStatus `json:"status,omitempty"`
}

func (in KubeOVNInstallation) MarshalJSON() ([]byte, error) {
	type alias KubeOVNInstallation
	return marshalWithoutNulls(alias(in))
}

// KubeOVNInstallationList contains all KubeOVNInstallation objects.
//
// +kubebuilder:object:root=true
type KubeOVNInstallationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []KubeOVNInstallation `json:"items"`
}

func (in KubeOVNInstallationList) MarshalJSON() ([]byte, error) {
	type alias KubeOVNInstallationList
	return marshalWithoutNulls(alias(in))
}

// KubeOVNInstallationSpec declares the desired Kube-OVN configuration.
type KubeOVNInstallationSpec struct {
	ManagementState               *ManagementState `json:"managementState,omitempty"`
	RolloutProgressTimeoutSeconds *int32           `json:"rolloutProgressTimeoutSeconds,omitempty"`
	Adoption                      *AdoptionSpec    `json:"adoption,omitempty"`
	Config                        *Config          `json:"config,omitempty"`
	Upgrade                       *UpgradeSpec     `json:"upgrade,omitempty"`
}

func (in KubeOVNInstallationSpec) MarshalJSON() ([]byte, error) {
	type alias KubeOVNInstallationSpec
	return marshalWithoutNulls(alias(in))
}

// KubeOVNInstallationStatus reports observed lifecycle, rollout and topology state.
// Reconciliation holds the authoritative structured reconciliation state.
type KubeOVNInstallationStatus struct {
	ObservedGeneration      *int64                `json:"observedGeneration,omitempty"`
	Reconciliation          *ReconciliationStatus `json:"reconciliation,omitempty"`
	OperatorVersion         *string               `json:"operatorVersion,omitempty"`
	DesiredVersion          *string               `json:"desiredVersion,omitempty"`
	DesiredTemplateRevision *string               `json:"desiredTemplateRevision,omitempty"`
	CurrentVersion          *string               `json:"currentVersion,omitempty"`
	AppliedRevision         *int64                `json:"appliedRevision,omitempty"`
	TemplateRevision        *string               `json:"templateRevision,omitempty"`
	ImageDigest             *string               `json:"imageDigest,omitempty"`
	Bootstrap               *BootstrapStatus      `json:"bootstrap,omitempty"`
	AppliedConfigHash       *string               `json:"appliedConfigHash,omitempty"`
	Adoption                *AdoptionStatus       `json:"adoption,omitempty"`
	Central                 *CentralStatus        `json:"central,omitempty"`
	TLS                     *TLSStatus            `json:"tls,omitempty"`
	Upgrade                 *UpgradeStatus        `json:"upgrade,omitempty"`
	Components              []ComponentStatus     `json:"components"`
	Conditions              []metav1.Condition    `json:"conditions"`
	Uninstall               *UninstallStatus      `json:"uninstall,omitempty"`
}

func (in KubeOVNInstallationStatus) MarshalJSON() ([]byte, error) {
	type alias KubeOVNInstallationStatus
	return marshalWithoutNulls(alias(in))
}

// BootstrapPhase is the state of the fresh-installation attempt.
type BootstrapPhase string

const (
	BootstrapPhaseApplying         BootstrapPhase = "Applying"
	BootstrapPhaseBlocked          BootstrapPhase = "Blocked"
	BootstrapPhaseRecoveryRequired BootstrapPhase = "RecoveryRequired"
	BootstrapPhaseCompleted        BootstrapPhase = "Completed"
)

type BootstrapStatus struct {
	AttemptID           *string         `json:"attemptId,omitempty"`
	ReleaseProfileID    *string         `json:"releaseProfileId,omitempty"`
	InputHash           *string         `json:"inputHash,omitempty"`
	Phase               *BootstrapPhase `json:"phase,omitempty"`
	OperandWriteStarted *bool           `json:"operandWriteStarted,omitempty"`
	LastCheckpoint      *string         `json:"lastCheckpoint,omitempty"`
	Reason              *string         `json:"reason,omitempty"`
	Message             *string         `json:"message,omitempty"`
}

// AdoptionConfigImportPhase is the state of Helm values import.
type AdoptionConfigImportPhase string

const (
	AdoptionConfigImportPhasePending   AdoptionConfigImportPhase = "Pending"
	AdoptionConfigImportPhaseSucceeded AdoptionConfigImportPhase = "Succeeded"
	AdoptionConfigImportPhaseFailed    AdoptionConfigImportPhase = "Failed"
)

type AdoptionConfigImportStatus struct {
	Phase        AdoptionConfigImportPhase `json:"phase"`
	HelmRevision *int64                    `json:"helmRevision,omitempty"`
	SourceHash   *string                   `json:"sourceHash,omitempty"`
	ConfigHash   *string                   `json:"configHash,omitempty"`
}

// AdoptionPhase is the state of the Helm-to-Operator transition.
type AdoptionPhase string

const (
	AdoptionPhaseNotRequested       AdoptionPhase = "NotRequested"
	AdoptionPhaseImporting          AdoptionPhase = "Importing"
	AdoptionPhaseImportFailed       AdoptionPhase = "ImportFailed"
	AdoptionPhasePreviewed          AdoptionPhase = "Previewed"
	AdoptionPhasePreparingTarget    AdoptionPhase = "PreparingTarget"
	AdoptionPhaseApplyingComponents AdoptionPhase = "ApplyingComponents"
	AdoptionPhaseMigratingCentral   AdoptionPhase = "MigratingCentral"
	AdoptionPhaseVerifying          AdoptionPhase = "Verifying"
	AdoptionPhasePaused             AdoptionPhase = "Paused"
	AdoptionPhaseAdopted            AdoptionPhase = "Adopted"
	AdoptionPhaseRecoveryRequired   AdoptionPhase = "RecoveryRequired"
	AdoptionPhaseFailed             AdoptionPhase = "Failed"
)

// AdoptionCheckpoint is the last durable conversion checkpoint.
type AdoptionCheckpoint string

const (
	AdoptionCheckpointVersionPinning           AdoptionCheckpoint = "VersionPinning"
	AdoptionCheckpointApplyPending             AdoptionCheckpoint = "ApplyPending"
	AdoptionCheckpointComponentsReady          AdoptionCheckpoint = "ComponentsReady"
	AdoptionCheckpointScalePending             AdoptionCheckpoint = "ScalePending"
	AdoptionCheckpointDeparturePending         AdoptionCheckpoint = "DeparturePending"
	AdoptionCheckpointStartPending             AdoptionCheckpoint = "StartPending"
	AdoptionCheckpointVerifyingMember          AdoptionCheckpoint = "VerifyingMember"
	AdoptionCheckpointVerifyingLayout          AdoptionCheckpoint = "VerifyingLayout"
	AdoptionCheckpointRetiringSharedDeployment AdoptionCheckpoint = "RetiringSharedDeployment"
	AdoptionCheckpointFinalVerification        AdoptionCheckpoint = "FinalVerification"
	AdoptionCheckpointCommitted                AdoptionCheckpoint = "Committed"
)

// AdoptionStatus reports Helm import and transition progress. PlanHash
// identifies the redacted structured plan at status.reconciliation.adoption.plan;
// unsupported pre-transfer targets withhold it, and commit moves the plan to
// status.reconciliation.lastAdoption.plan.
type AdoptionStatus struct {
	ConfigImport         *AdoptionConfigImportStatus `json:"configImport,omitempty"`
	Phase                *AdoptionPhase              `json:"phase,omitempty"`
	PlanHash             *string                     `json:"planHash,omitempty"`
	TargetVersion        *string                     `json:"targetVersion,omitempty"`
	SourceImageDigest    *string                     `json:"sourceImageDigest,omitempty"`
	TargetImageDigest    *string                     `json:"targetImageDigest,omitempty"`
	ObservedGeneration   *int64                      `json:"observedGeneration,omitempty"`
	Reason               *string                     `json:"reason,omitempty"`
	LastCheckpoint       *AdoptionCheckpoint         `json:"lastCheckpoint,omitempty"`
	SharedReplicasTarget *int32                      `json:"sharedReplicasTarget,omitempty"`
	CurrentMember        *string                     `json:"currentMember,omitempty"`
	CompletedMembers     []string                    `json:"completedMembers"`
	DetectedVersion      *string                     `json:"detectedVersion,omitempty"`
	DriftSummary         *string                     `json:"driftSummary,omitempty"`
	Message              *string                     `json:"message,omitempty"`
}

func (in AdoptionStatus) MarshalJSON() ([]byte, error) {
	type alias AdoptionStatus
	return marshalWithoutNulls(alias(in))
}

// CentralStatusMode is the active OVN Central status mode.
type CentralStatusMode string

const (
	CentralStatusModeCluster    CentralStatusMode = "Cluster"
	CentralStatusModeStandalone CentralStatusMode = "Standalone"
)

// CentralLayout describes the committed Central workload layout.
type CentralLayout string

const (
	CentralLayoutPerMember CentralLayout = "PerMember"
)

type CentralStatus struct {
	Replicas                 *int32             `json:"replicas,omitempty"`
	Mode                     *CentralStatusMode `json:"mode,omitempty"`
	Layout                   *CentralLayout     `json:"layout,omitempty"`
	TopologyRevision         *int64             `json:"topologyRevision,omitempty"`
	NodeIPs                  []string           `json:"nodeIps"`
	NorthboundLeader         *string            `json:"northboundLeader,omitempty"`
	SouthboundLeader         *string            `json:"southboundLeader,omitempty"`
	NorthboundHealthyMembers *int32             `json:"northboundHealthyMembers,omitempty"`
	SouthboundHealthyMembers *int32             `json:"southboundHealthyMembers,omitempty"`
}

func (in CentralStatus) MarshalJSON() ([]byte, error) {
	type alias CentralStatus
	return marshalWithoutNulls(alias(in))
}

type TLSStatus struct {
	EffectiveEnabled *bool        `json:"effectiveEnabled,omitempty"`
	NotAfterTime     *metav1.Time `json:"notAfterTime,omitempty"`
	LastRotationTime *metav1.Time `json:"lastRotationTime,omitempty"`
}

// UpgradePhase is the state of a managed version or configuration update.
type UpgradePhase string

const (
	UpgradePhaseIdle                   UpgradePhase = "Idle"
	UpgradePhaseRendering              UpgradePhase = "Rendering"
	UpgradePhaseVersionPinning         UpgradePhase = "VersionPinning"
	UpgradePhaseCentralUpgrade         UpgradePhase = "CentralUpgrade"
	UpgradePhaseApplyingComponents     UpgradePhase = "ApplyingComponents"
	UpgradePhasePostVerification       UpgradePhase = "PostVerification"
	UpgradePhasePaused                 UpgradePhase = "Paused"
	UpgradePhaseCompleted              UpgradePhase = "Completed"
	UpgradePhaseFailed                 UpgradePhase = "Failed"
	UpgradePhaseManualRecoveryRequired UpgradePhase = "ManualRecoveryRequired"
)

// UpgradeStage is the update stage recorded in an upgrade checkpoint.
type UpgradeStage string

const (
	UpgradeStageRendering          UpgradeStage = "Rendering"
	UpgradeStageVersionPinning     UpgradeStage = "VersionPinning"
	UpgradeStageCentralUpgrade     UpgradeStage = "CentralUpgrade"
	UpgradeStageApplyingComponents UpgradeStage = "ApplyingComponents"
	UpgradeStagePostVerification   UpgradeStage = "PostVerification"
)

// UpgradeCheckpointState records whether a substep effect is confirmed.
type UpgradeCheckpointState string

const (
	UpgradeCheckpointStatePending UpgradeCheckpointState = "Pending"
	UpgradeCheckpointStateApplied UpgradeCheckpointState = "Applied"
)

type UpgradeCheckpoint struct {
	Stage       UpgradeStage           `json:"stage"`
	Step        string                 `json:"step"`
	State       UpgradeCheckpointState `json:"state"`
	Target      *string                `json:"target,omitempty"`
	Observation *string                `json:"observation,omitempty"`
}

type UpgradeStatus struct {
	AttemptID          *string            `json:"attemptId,omitempty"`
	ReleaseProfileID   *string            `json:"releaseProfileId,omitempty"`
	FromVersion        *string            `json:"fromVersion,omitempty"`
	ToVersion          *string            `json:"toVersion,omitempty"`
	SourceImageDigest  *string            `json:"sourceImageDigest,omitempty"`
	TargetImageDigest  *string            `json:"targetImageDigest,omitempty"`
	Phase              *UpgradePhase      `json:"phase,omitempty"`
	Checkpoint         *UpgradeCheckpoint `json:"checkpoint,omitempty"`
	ObservedGeneration *int64             `json:"observedGeneration,omitempty"`
	StartedTime        *metav1.Time       `json:"startedTime,omitempty"`
	CompletedTime      *metav1.Time       `json:"completedTime,omitempty"`
	Reason             *string            `json:"reason,omitempty"`
	Message            *string            `json:"message,omitempty"`
}

// WorkloadKind is the Kubernetes workload type summarized in component status.
type WorkloadKind string

const (
	WorkloadKindDeployment WorkloadKind = "Deployment"
	WorkloadKindDaemonSet  WorkloadKind = "DaemonSet"
)

type ComponentStatus struct {
	Name              string       `json:"name"`
	Kind              WorkloadKind `json:"kind"`
	Version           *string      `json:"version,omitempty"`
	Desired           int32        `json:"desired"`
	Updated           int32        `json:"updated"`
	Ready             int32        `json:"ready"`
	ManualUpdateNodes []string     `json:"manualUpdateNodes"`
	LastProgressTime  *metav1.Time `json:"lastProgressTime,omitempty"`
	Hung              *bool        `json:"hung,omitempty"`
}

func (in ComponentStatus) MarshalJSON() ([]byte, error) {
	type alias ComponentStatus
	return marshalWithoutNulls(alias(in))
}

// UninstallPhase is the state of authorized Installation deletion.
type UninstallPhase string

const (
	UninstallPhasePending   UninstallPhase = "Pending"
	UninstallPhaseDeleting  UninstallPhase = "Deleting"
	UninstallPhaseBlocked   UninstallPhase = "Blocked"
	UninstallPhaseCompleted UninstallPhase = "Completed"
)

type UninstallStatus struct {
	Phase             *UninstallPhase `json:"phase,omitempty"`
	Reason            *string         `json:"reason,omitempty"`
	Message           *string         `json:"message,omitempty"`
	BlockingResources []string        `json:"blockingResources"`
}

func (in UninstallStatus) MarshalJSON() ([]byte, error) {
	type alias UninstallStatus
	return marshalWithoutNulls(alias(in))
}

// InstallationReference points at the owning singleton Installation.
type InstallationReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// OVNCentralMember represents one stable OVN Central voter slot.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=ovncm
type OVNCentralMember struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OVNCentralMemberSpec   `json:"spec"`
	Status OVNCentralMemberStatus `json:"status,omitempty"`
}

func (in OVNCentralMember) MarshalJSON() ([]byte, error) {
	type alias OVNCentralMember
	return marshalWithoutNulls(alias(in))
}

// OVNCentralMemberList contains all OVNCentralMember objects.
//
// +kubebuilder:object:root=true
type OVNCentralMemberList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []OVNCentralMember `json:"items"`
}

func (in OVNCentralMemberList) MarshalJSON() ([]byte, error) {
	type alias OVNCentralMemberList
	return marshalWithoutNulls(alias(in))
}

type OVNCentralMemberSpec struct {
	InstallationRef InstallationReference `json:"installationRef"`
	NodeName        string                `json:"nodeName"`
}

// MemberPhase is the lifecycle phase of an OVN Central slot.
type MemberPhase string

const (
	MemberPhasePending          MemberPhase = "Pending"
	MemberPhaseJoining          MemberPhase = "Joining"
	MemberPhaseReplacing        MemberPhase = "Replacing"
	MemberPhaseReady            MemberPhase = "Ready"
	MemberPhaseUnavailable      MemberPhase = "Unavailable"
	MemberPhaseRecoveryRequired MemberPhase = "RecoveryRequired"
)

// MemberStorageType is the supported persistent storage mechanism.
type MemberStorageType string

const (
	MemberStorageTypeHostPath MemberStorageType = "HostPath"
)

type MemberStorageStatus struct {
	Type MemberStorageType `json:"type"`
	Path string            `json:"path"`
}

// ReplacementStage is the current placement transfer stage.
type ReplacementStage string

const (
	ReplacementStagePreparing         ReplacementStage = "Preparing"
	ReplacementStageStoppingSource    ReplacementStage = "StoppingSource"
	ReplacementStageRemovingOldMember ReplacementStage = "RemovingOldMember"
	ReplacementStageJoiningNewMember  ReplacementStage = "JoiningNewMember"
	ReplacementStageVerifying         ReplacementStage = "Verifying"
	ReplacementStageUpdatingEndpoints ReplacementStage = "UpdatingEndpoints"
	ReplacementStageCommitting        ReplacementStage = "Committing"
)

// ReplacementDatabasePhase is the state of one Raft group's member change.
type ReplacementDatabasePhase string

const (
	ReplacementDatabasePhasePending    ReplacementDatabasePhase = "Pending"
	ReplacementDatabasePhaseRemoving   ReplacementDatabasePhase = "Removing"
	ReplacementDatabasePhaseRemoved    ReplacementDatabasePhase = "Removed"
	ReplacementDatabasePhaseJoining    ReplacementDatabasePhase = "Joining"
	ReplacementDatabasePhaseCatchingUp ReplacementDatabasePhase = "CatchingUp"
	ReplacementDatabasePhaseReady      ReplacementDatabasePhase = "Ready"
	ReplacementDatabasePhaseUnknown    ReplacementDatabasePhase = "Unknown"
)

type ReplacementDatabaseStatus struct {
	Phase       ReplacementDatabasePhase `json:"phase"`
	OldServerID *string                  `json:"oldServerID,omitempty"`
	NewServerID *string                  `json:"newServerID,omitempty"`
}

type ReplacementStatus struct {
	SourceNode       string                    `json:"sourceNode"`
	TargetNode       string                    `json:"targetNode"`
	TargetNodeUID    *types.UID                `json:"targetNodeUid,omitempty"`
	TargetGeneration int64                     `json:"targetGeneration"`
	Stage            ReplacementStage          `json:"stage"`
	Northbound       ReplacementDatabaseStatus `json:"northbound"`
	Southbound       ReplacementDatabaseStatus `json:"southbound"`
}

type WorkloadReference struct {
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

// DatabaseRole is the Raft role observed for a local database server.
type DatabaseRole string

const (
	DatabaseRoleLeader    DatabaseRole = "Leader"
	DatabaseRoleFollower  DatabaseRole = "Follower"
	DatabaseRoleCandidate DatabaseRole = "Candidate"
)

type DatabaseStatus struct {
	ClusterID string       `json:"clusterID"`
	ServerID  string       `json:"serverID"`
	Role      DatabaseRole `json:"role"`
	Connected bool         `json:"connected"`
}

// OVNCentralMemberStatus reports committed placement, observed health and slot state.
// ReplacementCheckpoint stores slot-specific replacement move details.
type OVNCentralMemberStatus struct {
	ObservedGeneration    *int64                 `json:"observedGeneration,omitempty"`
	Phase                 *MemberPhase           `json:"phase,omitempty"`
	CurrentNode           *string                `json:"currentNode,omitempty"`
	CurrentNodeUID        *types.UID             `json:"currentNodeUid,omitempty"`
	Address               *string                `json:"address,omitempty"`
	Storage               *MemberStorageStatus   `json:"storage,omitempty"`
	TopologyRevision      *int64                 `json:"topologyRevision,omitempty"`
	Replacement           *ReplacementStatus     `json:"replacement,omitempty"`
	ReplacementCheckpoint *ReplacementCheckpoint `json:"replacementCheckpoint,omitempty"`
	WorkloadRef           *WorkloadReference     `json:"workloadRef,omitempty"`
	Northbound            *DatabaseStatus        `json:"northbound,omitempty"`
	Southbound            *DatabaseStatus        `json:"southbound,omitempty"`
	Conditions            []metav1.Condition     `json:"conditions"`
}

func (in OVNCentralMemberStatus) MarshalJSON() ([]byte, error) {
	type alias OVNCentralMemberStatus
	return marshalWithoutNulls(alias(in))
}
