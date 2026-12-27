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
	RecordName = "kube-ovn-operator-applied-config"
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
	OperatorVersion     string            `json:"operatorVersion"`
	Version             string            `json:"version"`
	TemplateRevision    string            `json:"templateRevision"`
	ProfileID           string            `json:"profileID"`
	Digests             map[string]string `json:"digests"` // kubeovn, natGw, dpdk
	Architectures       []string          `json:"architectures"`
	UpgradeFrom         []string          `json:"upgradeFrom,omitempty"`
	MinimumAdoptVersion string            `json:"minimumAdoptVersion,omitempty"`
}
type Binding struct {
	Node                            string
	NodeUID                         types.UID
	Address, StorageID, StoragePath string
	NBCID, NBSID, SBCID, SBSID      string
	StartupIPs                      []string
	Mode                            string // seed, join or restart
}
type Entry struct {
	APIVersion, Kind, Namespace, Name string
	UID                               types.UID
	Managed                           []byte // last rendered managed fields (gzip JSON), never Secret material
	Retain                            bool
}
type WorkloadOwner struct {
	Namespace string
	ParentUID types.UID
	UID       types.UID
}
type CleanupPlan struct {
	Entries        []Entry         // verified resource identities captured before the first uninstall mutation
	WorkloadOwners []WorkloadOwner // ReplicaSet and Job owners retained before their parents are deleted
	NextStage      int             // first uninstall dependency stage not yet verified
}

func Key(kind, namespace, name string) string { return kind + "/" + namespace + "/" + name }

type Snapshot struct {
	Revision, TopologyRevision int64
	Config                     map[string]any
	ConfigHash                 string
	Bundle                     Bundle
	Bindings                   []Binding
	CompletedAt                time.Time
	Generation                 int64
}
type Intent struct {
	Entry Entry

	Key, Action, Hash string
	UID, RequestUID   types.UID
	ResourceVersion   string
	Generation        int64
}
type State struct {
	Inputs       map[string]any
	Release      *Bundle
	LastAdoption map[string]any

	InstallationUID                                         types.UID
	Applied                                                 *Snapshot
	Bindings                                                []Binding        // active working topology in slot order
	Inventory                                               map[string]Entry // Key(kind,namespace,name)
	Cleanup                                                 *CleanupPlan     // ordered uninstall evidence and checkpoint across retries and restarts
	Pending                                                 *Intent
	ActiveSlot                                              string
	Bootstrap, Adoption, Upgrade, Move, Progress, Overrides map[string]any
	Source                                                  map[string]types.UID // verified Helm resources by Key
	SharedTemplate                                          []byte
	Adopted                                                 bool
	TLSInitialized                                          bool
}

func NewState(uid types.UID) *State {
	return &State{InstallationUID: uid, Inventory: map[string]Entry{}, Source: map[string]types.UID{}, Bootstrap: map[string]any{}, Adoption: map[string]any{}, Upgrade: map[string]any{}, Move: map[string]any{}, Progress: map[string]any{}, Overrides: map[string]any{}}
}

type Database struct {
	CID, SID, Role      string
	Connected, CaughtUp bool
	Members             map[string]string // full SID -> canonical unbracketed IP
	Index               int64
}
type Observation struct {
	NB, SB                            Database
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
	Client       client.Client // live reads
	Writer       Writer
	DB           DatabaseClient
	Installation *unstructured.Unstructured
	Members      map[string]*unstructured.Unstructured // keyed by slot name
	State        *State
	Observations map[int]Observation
	Pods         map[int]*corev1.Pod
	Status       map[string]any // scoped Installation status, initialized from live
	Now          time.Time
	Paused       bool // upgrade.paused
	Managed      bool
	// MixedVersionWarning is temporary observation state for the current pass.
	// nil means workload versions were not observed; an empty value means the
	// observation found converged versions.
	MixedVersionWarning *string
}
