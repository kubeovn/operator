// Package model defines the durable state and the inputs to one network reconciliation.
package model

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	Group      = "operator.kubeovn.io"
	APIVersion = Group + "/v1alpha1"
	Name       = "cluster"
	Finalizer  = Group + "/primary-cni-owner"
	SlotLabel  = Group + "/central-member"
)

func Object(kind string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(APIVersion)
	u.SetKind(kind)
	return u
}
func Installation() *unstructured.Unstructured { return Object("KubeOVNInstallation") }
func Member() *unstructured.Unstructured       { return Object("OVNCentralMember") }
func Owner(uid types.UID) metav1.OwnerReference {
	return *metav1.NewControllerRef(&metav1.ObjectMeta{Name: Name, UID: uid}, schema.FromAPIVersionAndKind(APIVersion, "KubeOVNInstallation"))
}
func SlotName(i int) string    { return fmt.Sprintf("central-%d", i) }
func CentralName(i int) string { return fmt.Sprintf("ovn-central%d", i+1) }

type Bundle struct {
	OperatorVersion     string   `json:"operatorVersion"`
	Version             string   `json:"version"`
	Architectures       []string `json:"architectures"`
	UpgradeFrom         []string `json:"upgradeFrom,omitempty"`
	MinimumAdoptVersion string   `json:"minimumAdoptVersion,omitempty"`
}
type Binding struct {
	Node                            string
	NodeUID                         types.UID
	Address, StorageID, StoragePath string
	NBCID, NBSID, SBCID, SBSID      string
	StartupIPs                      []string
	Mode                            string // seed, join or restart
	Standalone                      bool   `json:",omitempty"` // single replica without Raft, including after restart
}
type Entry struct {
	APIVersion        string    `json:"apiVersion,omitempty"`
	Kind              string    `json:"kind,omitempty"`
	Namespace         string    `json:"namespace,omitempty"`
	Name              string    `json:"name,omitempty"`
	UID               types.UID `json:"uid,omitempty"`
	Managed           []byte    `json:"managed,omitempty"` // last rendered managed fields (gzip JSON), never Secret material
	Retain            bool      `json:"retain,omitempty"`
	RolloutGeneration int64     `json:"rolloutGeneration,omitempty"` // confirmed workload generation awaiting rollout
}
type WorkloadOwner struct {
	Namespace string    `json:"namespace,omitempty"`
	ParentUID types.UID `json:"parentUID,omitempty"`
	UID       types.UID `json:"uid,omitempty"`
}
type CleanupPlan struct {
	Entries        []Entry         `json:"entries,omitempty"`        // verified resource identities captured before the first uninstall mutation
	WorkloadOwners []WorkloadOwner `json:"workloadOwners,omitempty"` // ReplicaSet and Job owners retained before their parents are deleted
	NextStage      int             `json:"nextStage,omitempty"`      // first uninstall dependency stage not yet verified
}

func Key(kind, namespace, name string) string { return kind + "/" + namespace + "/" + name }

type Snapshot struct {
	Revision         int64          `json:"revision,omitempty"`
	TopologyRevision int64          `json:"topologyRevision,omitempty"`
	Config           map[string]any `json:"config,omitempty"`
	ConfigHash       string         `json:"configHash,omitempty"`
	Bundle           Bundle         `json:"bundle,omitzero"`
	Bindings         []Binding      `json:"bindings,omitempty"`
	CompletedAt      time.Time      `json:"completedAt,omitzero"`
	Generation       int64          `json:"generation,omitempty"`
}
type Intent struct {
	Entry           Entry     `json:"entry,omitzero"`
	Key             string    `json:"key,omitempty"`
	Action          string    `json:"action,omitempty"`
	Hash            string    `json:"hash,omitempty"`
	UID             types.UID `json:"uid,omitempty"`
	RequestUID      types.UID `json:"requestUID,omitempty"`
	ResourceVersion string    `json:"resourceVersion,omitempty"`
	Generation      int64     `json:"generation,omitempty"`
}
type State struct {
	Inputs       map[string]any `json:"inputs,omitempty"`
	Release      *Bundle        `json:"release,omitempty"`
	LastAdoption map[string]any `json:"lastAdoption,omitempty"`

	InstallationUID types.UID            `json:"installationUID"`
	Applied         *Snapshot            `json:"applied,omitempty"`
	Bindings        []Binding            `json:"bindings,omitempty"`  // active working topology in slot order
	Inventory       map[string]Entry     `json:"inventory,omitempty"` // Key(kind,namespace,name)
	Cleanup         *CleanupPlan         `json:"cleanup,omitempty"`   // ordered uninstall evidence and checkpoint across retries and restarts
	Pending         *Intent              `json:"pending,omitempty"`
	ActiveSlot      string               `json:"activeSlot,omitempty"`
	Bootstrap       map[string]any       `json:"bootstrap,omitempty"`
	Adoption        map[string]any       `json:"adoption,omitempty"`
	Upgrade         map[string]any       `json:"upgrade,omitempty"`
	Move            map[string]any       `json:"move,omitempty"`
	Progress        map[string]any       `json:"progress,omitempty"`
	Overrides       map[string]any       `json:"overrides,omitempty"`
	Source          map[string]types.UID `json:"source,omitempty"` // verified Helm resources by Key
	SharedTemplate  []byte               `json:"sharedTemplate,omitempty"`
	Adopted         bool                 `json:"adopted,omitempty"`
	TLSInitialized  bool                 `json:"tlsInitialized,omitempty"`
}

func NewState(uid types.UID) *State {
	return &State{InstallationUID: uid, Inventory: map[string]Entry{}, Source: map[string]types.UID{}, Bootstrap: map[string]any{}, Adoption: map[string]any{}, Upgrade: map[string]any{}, Move: map[string]any{}, Progress: map[string]any{}, Overrides: map[string]any{}}
}

// AdoptionRoundInFlight reports whether an issued adoption round has not
// reached a verified safe checkpoint.
func AdoptionRoundInFlight(a map[string]any) bool {
	checkpoint, _ := a["lastCheckpoint"].(string)
	switch checkpoint {
	case "ScalePending":
		started, _ := a["scaleWriteStarted"].(bool)
		return started
	case "DeparturePending", "StartPending", "VerifyingMember":
		return true
	default:
		return false
	}
}

// AdoptionUnsettled reports whether adoption has an issued write or pending
// metadata or Pod mutation that must settle before uninstall can start.
func AdoptionUnsettled(a map[string]any) bool {
	if AdoptionRoundInFlight(a) {
		return true
	}
	metadata, _ := a["pendingMetadataObject"].(string)
	patch, _ := a["pendingPodPatch"].(string)
	return metadata != "" || patch != ""
}

type Database struct {
	CID, SID, Role      string
	Connected, CaughtUp bool
	Members             map[string]string // full SID -> canonical unbracketed IP
	Index               int64
}
type Observation struct {
	NB, SB                            Database
	Standalone                        bool // verified storage model of both NB and SB
	StorageID                         string
	PodUID                            types.UID
	Ready, Endpoints, Clients, Synced bool
}
type Host struct {
	StorageID   string
	Clean, Idle bool
}
type DatabaseClient interface {
	Observe(ctx context.Context, pod *corev1.Pod, serviceIP string) (Observation, error)
	Inspect(ctx context.Context, namespace string, binding Binding) (Host, error)
	Remove(ctx context.Context, leader *corev1.Pod, database, cid, sid string) error // database nb or sb
}
type RenderInput struct {
	Config             map[string]any
	Namespace          string
	UID                types.UID
	Bundle             Bundle
	Bindings           []Binding
	ServiceIPs         []string
	Images             map[string]string // kubeovn, natGw, dpdk
	Legacy             bool
	AccountPullSecrets map[string]bool
}
type Result struct {
	Done, Changed   bool
	Reason, Message string
	After           time.Duration
}
type Writer interface {
	Ensure(ctx context.Context, obj client.Object) (bool, error)
	Delete(ctx context.Context, entry Entry) (bool, error)
	Save(ctx context.Context) error  // persist current journal with CAS before external effects
	Check(ctx context.Context) error // recheck dispatch permissions against latest CRs
}
type Pass struct {
	RenderInput
	Client         client.Client // live reads
	Writer         Writer
	DB             DatabaseClient
	Installation   *unstructured.Unstructured
	Members        map[string]*unstructured.Unstructured // keyed by slot name
	State          *State
	Observations   map[int]Observation
	Pods           map[int]*corev1.Pod
	Status         map[string]any // scoped Installation status, initialized from live
	Now            time.Time
	Paused         bool // upgrade.paused
	AllowDowngrade bool // upgrade.allowDowngrade
	Managed        bool
	// AdoptionClients is the client rollout result for this pass. Only source
	// retirement depends on it, since clients may need the new Central schema.
	AdoptionClients Result
	// RolloutPending is scoped to the workload observation in this pass.
	RolloutPending bool
	// OVSNodes is the union of the converged kernel and DPDK DaemonSet
	// placements. Version cleanup uses it only after all health checks pass.
	OVSNodes map[string]bool
	// MixedVersionWarning is temporary observation state for the current pass.
	// nil means workload versions were not observed; an empty value means the
	// observation found converged versions.
	MixedVersionWarning *string
}

// ReleasePaused reports whether a managed version change must wait for resume.
func (p *Pass) ReleasePaused() bool {
	return p.Paused && p.State.Applied != nil && (p.State.Release != nil || p.Bundle.Version != p.State.Applied.Bundle.Version)
}
