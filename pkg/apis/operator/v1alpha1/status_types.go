package v1alpha1

import (
	"bytes"
	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sigsjson "sigs.k8s.io/json"
)

// JSONObject is a bounded opaque JSON object for dynamic configuration
// snapshots and structured free-form state. Decoded numbers keep integer
// values as int64 so JSON round trips do not lose precision or turn whole
// numbers into float64.
//
// +kubebuilder:validation:Type=object
// +kubebuilder:pruning:PreserveUnknownFields
type JSONObject map[string]any

func (in *JSONObject) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		*in = nil
		return nil
	}
	var value map[string]any
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(data, &value); err != nil {
		return err
	}
	*in = value
	return nil
}

func (in JSONObject) DeepCopyInto(out *JSONObject) {
	if in == nil {
		*out = nil
		return
	}
	copied := make(JSONObject, len(in))
	for key, value := range in {
		copied[key] = deepCopyJSONValue(value)
	}
	*out = copied
}

func (in JSONObject) DeepCopy() JSONObject {
	if in == nil {
		return nil
	}
	out := make(JSONObject, len(in))
	in.DeepCopyInto(&out)
	return out
}

func deepCopyJSONValue(value any) any {
	switch v := value.(type) {
	case nil, bool, string, int, int32, int64, float32, float64, json.Number, types.UID:
		return v
	case map[string]any:
		if v == nil {
			return nil
		}
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = deepCopyJSONValue(item)
		}
		return out
	case JSONObject:
		return v.DeepCopy()
	case []any:
		if v == nil {
			return nil
		}
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = deepCopyJSONValue(item)
		}
		return out
	case []string:
		if v == nil {
			return nil
		}
		return append([]string(nil), v...)
	case map[string]string:
		if v == nil {
			return nil
		}
		out := make(map[string]string, len(v))
		for key, item := range v {
			out[key] = item
		}
		return out
	default:
		return v
	}
}

// BootstrapState records fresh-installation Central bootstrap progress.
type BootstrapState struct {
	Phase           *string `json:"phase,omitempty"`
	StartedCentral0 *bool   `json:"startedCentral0,omitempty"`
	StartedCentral1 *bool   `json:"startedCentral1,omitempty"`
	StartedCentral2 *bool   `json:"startedCentral2,omitempty"`
}

// ProgressRecord is one rollout or Central migration progress clock.
type ProgressRecord struct {
	Signature        *string `json:"signature,omitempty"`
	ElapsedNanos     *int64  `json:"elapsedNanos,omitempty"`
	Active           *bool   `json:"active,omitempty"`
	LastActiveTime   *string `json:"lastActiveTime,omitempty"`
	LastProgressTime *string `json:"lastProgressTime,omitempty"`
}

// NodeOverrideRecord is the applied and pending tunnel interface override state for one Node.
type NodeOverrideRecord struct {
	UID          *string `json:"uid,omitempty"`
	Value        *string `json:"value,omitempty"`
	PendingUID   *string `json:"pendingUID,omitempty"`
	PendingValue *string `json:"pendingValue,omitempty"`
}

// UpgradeState records a managed release transition and its completed status snapshot.
type UpgradeState struct {
	ReleaseConfig JSONObject        `json:"releaseConfig"`
	VersionPin    map[string]string `json:"versionPin"`
	Completed     *UpgradeStatus    `json:"completed,omitempty"`
}

func (in UpgradeState) MarshalJSON() ([]byte, error) {
	type alias UpgradeState
	return marshalWithoutNulls(alias(in))
}

// ReconciliationStatus is the authoritative durable reconciliation state for
// one KubeOVNInstallation UID. It is committed only through the Installation
// status subresource with UID and resourceVersion preconditions.
type ReconciliationStatus struct {
	InstallationUID types.UID `json:"installationUID"`
	Namespace       string    `json:"namespace"`

	Applied   *AppliedSnapshot          `json:"applied,omitempty"`
	Bindings  []MemberBinding           `json:"bindings"`
	Inventory map[string]InventoryEntry `json:"inventory"`
	Pending   *PendingIntent            `json:"pending,omitempty"`
	// AdoptionPending is derived from Adoption in the same status commit and
	// emitted only when true. Admission DELETE guards read Pending or AdoptionPending.
	AdoptionPending bool           `json:"adoptionPending,omitempty"`
	Cleanup         *CleanupPlan   `json:"cleanup,omitempty"`
	ActiveSlot      string         `json:"activeSlot,omitempty"`
	MoveRef         *MoveReference `json:"moveRef,omitempty"`

	Inputs         JSONObject                    `json:"inputs"`
	Release        *ReleaseBundle                `json:"release,omitempty"`
	LastAdoption   JSONObject                    `json:"lastAdoption"`
	Bootstrap      *BootstrapState               `json:"bootstrap,omitempty"`
	Adoption       JSONObject                    `json:"adoption"`
	Upgrade        *UpgradeState                 `json:"upgrade,omitempty"`
	Progress       map[string]ProgressRecord     `json:"progress"`
	Overrides      map[string]NodeOverrideRecord `json:"overrides"`
	Source         map[string]types.UID          `json:"source"`
	SharedTemplate []byte                        `json:"sharedTemplate"`
	Adopted        bool                          `json:"adopted,omitempty"`
	TLSInitialized bool                          `json:"tlsInitialized,omitempty"`
}

func (in ReconciliationStatus) MarshalJSON() ([]byte, error) {
	type alias ReconciliationStatus
	return marshalWithoutNulls(alias(in))
}

// AppliedSnapshot is the last verified applied configuration and topology.
type AppliedSnapshot struct {
	Revision         int64           `json:"revision,omitempty"`
	TopologyRevision int64           `json:"topologyRevision,omitempty"`
	Config           JSONObject      `json:"config"`
	ConfigHash       string          `json:"configHash,omitempty"`
	Bundle           *ReleaseBundle  `json:"bundle,omitempty"`
	Bindings         []MemberBinding `json:"bindings"`
	CompletedAt      *metav1.Time    `json:"completedAt,omitempty"`
	Generation       int64           `json:"generation,omitempty"`
}

func (in AppliedSnapshot) MarshalJSON() ([]byte, error) {
	type alias AppliedSnapshot
	return marshalWithoutNulls(alias(in))
}

// ReleaseBundle is the immutable packaged component release bundle state.
type ReleaseBundle struct {
	OperatorVersion     string            `json:"operatorVersion,omitempty"`
	Version             string            `json:"version,omitempty"`
	TemplateRevision    string            `json:"templateRevision,omitempty"`
	ProfileID           string            `json:"profileID,omitempty"`
	Digests             map[string]string `json:"digests"`
	Architectures       []string          `json:"architectures"`
	UpgradeFrom         []string          `json:"upgradeFrom"`
	MinimumAdoptVersion string            `json:"minimumAdoptVersion,omitempty"`
}

func (in ReleaseBundle) MarshalJSON() ([]byte, error) {
	type alias ReleaseBundle
	return marshalWithoutNulls(alias(in))
}

// MemberBinding is one ordered OVN Central voter binding in slot order.
type MemberBinding struct {
	Node        string    `json:"node,omitempty"`
	NodeUID     types.UID `json:"nodeUID,omitempty"`
	Address     string    `json:"address,omitempty"`
	StorageID   string    `json:"storageID,omitempty"`
	StoragePath string    `json:"storagePath,omitempty"`
	NBCID       string    `json:"nbCID,omitempty"`
	NBSID       string    `json:"nbSID,omitempty"`
	SBCID       string    `json:"sbCID,omitempty"`
	SBSID       string    `json:"sbSID,omitempty"`
	StartupIPs  []string  `json:"startupIPs"`
	Mode        string    `json:"mode,omitempty"`
	Standalone  bool      `json:"standalone,omitempty"`
}

func (in MemberBinding) MarshalJSON() ([]byte, error) {
	type alias MemberBinding
	return marshalWithoutNulls(alias(in))
}

// InventoryEntry is one verified owned resource identity and its managed fields.
type InventoryEntry struct {
	APIVersion string    `json:"apiVersion,omitempty"`
	Kind       string    `json:"kind,omitempty"`
	Namespace  string    `json:"namespace,omitempty"`
	Name       string    `json:"name,omitempty"`
	UID        types.UID `json:"uid,omitempty"`
	Managed    []byte    `json:"managed"`
	Retain     bool      `json:"retain,omitempty"`
}

func (in InventoryEntry) MarshalJSON() ([]byte, error) {
	type alias InventoryEntry
	return marshalWithoutNulls(alias(in))
}

// PendingIntent is a write-ahead record for one issued network operation.
type PendingIntent struct {
	Entry           *InventoryEntry `json:"entry,omitempty"`
	Key             string          `json:"key,omitempty"`
	Action          string          `json:"action,omitempty"`
	Hash            string          `json:"hash,omitempty"`
	UID             types.UID       `json:"uid,omitempty"`
	RequestUID      types.UID       `json:"requestUID,omitempty"`
	ResourceVersion string          `json:"resourceVersion,omitempty"`
	Generation      int64           `json:"generation,omitempty"`
}

// CleanupPlan records verified uninstall cleanup evidence and progress.
type CleanupPlan struct {
	Entries        []InventoryEntry `json:"entries"`
	WorkloadOwners []WorkloadOwner  `json:"workloadOwners"`
	NextStage      int              `json:"nextStage,omitempty"`
}

func (in CleanupPlan) MarshalJSON() ([]byte, error) {
	type alias CleanupPlan
	return marshalWithoutNulls(alias(in))
}

// WorkloadOwner is a parent workload identity retained across cleanup.
type WorkloadOwner struct {
	Namespace string    `json:"namespace,omitempty"`
	ParentUID types.UID `json:"parentUID,omitempty"`
	UID       types.UID `json:"uid,omitempty"`
}

// MoveReference identifies the Member replacement checkpoint currently
// referenced by Installation reconciliation state.
type MoveReference struct {
	Name   string    `json:"name"`
	UID    types.UID `json:"uid"`
	Digest string    `json:"digest"`
}

// ReplacementCheckpoint stores slot-specific replacement move details on a
// Member. Current is the persisted checkpoint; Previous keeps the prior
// referenced entry across a failed cross-resource compare-and-swap.
type ReplacementCheckpoint struct {
	Current  ReplacementCheckpointEntry  `json:"current"`
	Previous *ReplacementCheckpointEntry `json:"previous,omitempty"`
}

// ReplacementCheckpointEntry binds one move snapshot to its content digest.
type ReplacementCheckpointEntry struct {
	Digest string           `json:"digest"`
	Move   *ReplacementMove `json:"move,omitempty"`
}

func (in ReplacementCheckpointEntry) MarshalJSON() ([]byte, error) {
	type alias ReplacementCheckpointEntry
	return marshalWithoutNulls(alias(in))
}

// ReplacementMove is the full serialized model.State.Move record for one slot replacement.
type ReplacementMove struct {
	Slot                  *string                 `json:"slot,omitempty"`
	Replacement           *ReplacementMoveDetails `json:"replacement,omitempty"`
	TargetAddress         *string                 `json:"targetAddress,omitempty"`
	TargetStorageID       *string                 `json:"targetStorageId,omitempty"`
	TargetStoragePath     *string                 `json:"targetStoragePath,omitempty"`
	JoinNorthboundIndex   *int64                  `json:"joinNorthboundIndex,omitempty"`
	JoinSouthboundIndex   *int64                  `json:"joinSouthboundIndex,omitempty"`
	Retarget              *ReplacementRetarget    `json:"retarget,omitempty"`
	RetiredNorthboundSIDs []string                `json:"retiredNorthboundSids"`
	RetiredSouthboundSIDs []string                `json:"retiredSouthboundSids"`
	RecoveryRequired      *bool                   `json:"recoveryRequired,omitempty"`
	RecoveryMessage       *string                 `json:"recoveryMessage,omitempty"`
}

func (in ReplacementMove) MarshalJSON() ([]byte, error) {
	type alias ReplacementMove
	return marshalWithoutNulls(alias(in))
}

// ReplacementMoveDetails stores the replacing member target, stage and Raft changes.
type ReplacementMoveDetails struct {
	MemberUID        *string                `json:"memberUid,omitempty"`
	SourceNode       *string                `json:"sourceNode,omitempty"`
	TargetNode       *string                `json:"targetNode,omitempty"`
	TargetNodeUID    *string                `json:"targetNodeUid,omitempty"`
	TargetGeneration *int64                 `json:"targetGeneration,omitempty"`
	Stage            *string                `json:"stage,omitempty"`
	Northbound       *ReplacementRaftChange `json:"northbound,omitempty"`
	Southbound       *ReplacementRaftChange `json:"southbound,omitempty"`
}

// ReplacementRaftChange is the Raft membership progress for one database.
type ReplacementRaftChange struct {
	Phase       *string `json:"phase,omitempty"`
	OldServerID *string `json:"oldServerID,omitempty"`
	NewServerID *string `json:"newServerID,omitempty"`
}

// ReplacementRetarget stores provisional voter removal progress toward a newly desired Node.
type ReplacementRetarget struct {
	TargetNode        *string `json:"targetNode,omitempty"`
	TargetNodeUID     *string `json:"targetNodeUid,omitempty"`
	TargetAddress     *string `json:"targetAddress,omitempty"`
	TargetStorageID   *string `json:"targetStorageId,omitempty"`
	TargetStoragePath *string `json:"targetStoragePath,omitempty"`
	TargetGeneration  *int64  `json:"targetGeneration,omitempty"`
	NBPhase           *string `json:"nbPhase,omitempty"`
	SBPhase           *string `json:"sbPhase,omitempty"`
	NBSID             *string `json:"nbSid,omitempty"`
	SBSID             *string `json:"sbSid,omitempty"`
}
