// Package journal persists the active UID-bound state record for a
// KubeOVNInstallation in its status.reconciliation field. Secret material must
// never be placed in model.State.
package journal

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	sigsjson "sigs.k8s.io/json"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const maxUnpackedStateBytes = 64 << 20

var (
	// ErrInvalidRecord indicates a malformed Installation status checkpoint.
	ErrInvalidRecord = errors.New("invalid journal record")
	// ErrUIDMismatch indicates a checkpoint belongs to another Installation.
	ErrUIDMismatch = errors.New("journal installation UID mismatch")
)

// Store is an opened journal checkpoint. Callers may update State and then
// call Save, which commits through Installation status.
type Store struct {
	pass            *model.Pass
	uid             types.UID
	baseline        []byte
	previousMoveRef *moveRefWire

	State     *model.State
	Exists    bool
	Namespace string
}

// checkpoint projects model.State into status.reconciliation. Binding and
// release use projection types so model.Binding keeps its structural JSON for
// existing hashes and model.Bundle keeps its packaged JSON form. Move is
// shadowed as raw JSON so installation checkpoints reject it while model.State
// keeps its model JSON contract for existing callers.
type checkpoint struct {
	*model.State
	Namespace string          `json:"namespace,omitempty"`
	MoveRef   *moveRefWire    `json:"moveRef,omitempty"`
	Release   *releaseWire    `json:"release,omitempty"`
	Bindings  []bindingWire   `json:"bindings,omitempty"`
	Applied   *snapshotWire   `json:"applied,omitempty"`
	Move      json.RawMessage `json:"move,omitempty"`
	// AdoptionPending is derived from workflow state, never from persisted JSON.
	AdoptionPending bool `json:"adoptionPending,omitempty"`
}

type releaseWire struct {
	OperatorVersion     string            `json:"operatorVersion,omitempty"`
	Version             string            `json:"version,omitempty"`
	TemplateRevision    string            `json:"templateRevision,omitempty"`
	ProfileID           string            `json:"profileID,omitempty"`
	Digests             map[string]string `json:"digests,omitempty"`
	Architectures       []string          `json:"architectures,omitempty"`
	UpgradeFrom         []string          `json:"upgradeFrom,omitempty"`
	MinimumAdoptVersion string            `json:"minimumAdoptVersion,omitempty"`
}

type snapshotWire struct {
	Revision         int64          `json:"revision,omitempty"`
	TopologyRevision int64          `json:"topologyRevision,omitempty"`
	Config           map[string]any `json:"config,omitempty"`
	ConfigHash       string         `json:"configHash,omitempty"`
	Bundle           *releaseWire   `json:"bundle,omitempty"`
	Bindings         []bindingWire  `json:"bindings,omitempty"`
	CompletedAt      time.Time      `json:"completedAt,omitzero"`
	Generation       int64          `json:"generation,omitempty"`
}

type bindingWire struct {
	Node        string    `json:"node,omitempty"`
	NodeUID     types.UID `json:"nodeUID,omitempty"`
	Address     string    `json:"address,omitempty"`
	StorageID   string    `json:"storageID,omitempty"`
	StoragePath string    `json:"storagePath,omitempty"`
	NBCID       string    `json:"nbCID,omitempty"`
	NBSID       string    `json:"nbSID,omitempty"`
	SBCID       string    `json:"sbCID,omitempty"`
	SBSID       string    `json:"sbSID,omitempty"`
	StartupIPs  []string  `json:"startupIPs,omitempty"`
	Mode        string    `json:"mode,omitempty"`
	Standalone  bool      `json:"standalone,omitempty"`
}

type moveRefWire struct {
	Name   string `json:"name"`
	UID    string `json:"uid"`
	Digest string `json:"digest"`
}

// Open reads the Installation status checkpoint through the provided pass. It
// never reloads the Installation or accesses ConfigMaps. A missing checkpoint
// initializes a fresh State; Save persists it later.
func Open(ctx context.Context, p *model.Pass) (*Store, error) {
	if p == nil {
		return nil, errors.New("journal pass is nil")
	}
	if p.Client == nil {
		return nil, errors.New("journal client is nil")
	}
	if p.Installation == nil {
		return nil, errors.New("journal installation is nil")
	}
	uid := p.Installation.GetUID()
	if uid == "" {
		return nil, errors.New("journal installation UID is empty")
	}
	if p.UID != "" && p.UID != uid {
		return nil, fmt.Errorf("%w: pass UID %q does not match installation UID %q", ErrUIDMismatch, p.UID, uid)
	}

	raw, exists, err := installationReconciliation(p.Installation.Object)
	if err != nil {
		return nil, err
	}
	if !exists {
		if p.Namespace == "" {
			return nil, errors.New("journal namespace is empty")
		}
		state := model.NewState(uid)
		return activate(ctx, p, &Store{pass: p, uid: uid, Namespace: p.Namespace, State: state})
	}

	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: encode installation %s checkpoint: %w", ErrInvalidRecord, model.Name, err)
	}
	var wire checkpoint
	strict, err := sigsjson.UnmarshalStrict(encoded, &wire, sigsjson.DisallowDuplicateFields, sigsjson.DisallowUnknownFields)
	if err != nil {
		return nil, fmt.Errorf("%w: decode installation %s checkpoint: %w", ErrInvalidRecord, model.Name, err)
	}
	if len(strict) != 0 {
		return nil, fmt.Errorf("%w: decode installation %s checkpoint: %w", ErrInvalidRecord, model.Name, errors.Join(strict...))
	}
	if wire.State == nil {
		return nil, fmt.Errorf("%w: installation %s checkpoint has no installationUID", ErrInvalidRecord, model.Name)
	}
	if wire.InstallationUID == "" {
		return nil, fmt.Errorf("%w: installation %s checkpoint has no installationUID", ErrInvalidRecord, model.Name)
	}
	if wire.InstallationUID != uid {
		return nil, fmt.Errorf("%w: checkpoint belongs to %q, expected %q", ErrUIDMismatch, wire.InstallationUID, uid)
	}
	if err := wire.MoveRef.validate(); err != nil {
		return nil, err
	}

	state, err := stateFromWire(&wire)
	if err != nil {
		return nil, err
	}
	if err := validateState(state, uid); err != nil {
		return nil, err
	}
	namespace := wire.Namespace
	if namespace == "" {
		namespace = p.Namespace
	}
	if namespace == "" {
		return nil, errors.New("journal namespace is empty")
	}
	baselineWire := checkpointFromState(state, namespace, wire.MoveRef)
	// Baseline records what was read so a stale derived flag is repaired on the next save.
	baselineWire.AdoptionPending = wire.AdoptionPending
	baseline, err := json.Marshal(&baselineWire)
	if err != nil {
		return nil, fmt.Errorf("%w: encode installation %s checkpoint: %w", ErrInvalidRecord, model.Name, err)
	}
	return activate(ctx, p, &Store{
		pass:            p,
		uid:             uid,
		Namespace:       namespace,
		State:           state,
		Exists:          true,
		baseline:        baseline,
		previousMoveRef: wire.MoveRef,
	})
}

// activate attaches state to the pass and loads any Member replacement
// checkpoint. A failure leaves the pass untouched.
func activate(ctx context.Context, p *model.Pass, store *Store) (*Store, error) {
	oldState, oldNamespace := p.State, p.Namespace
	p.State = store.State
	p.Namespace = store.Namespace
	// Deletion cleanup must not depend on Members that may already be removed.
	if p.Installation.GetDeletionTimestamp() == nil {
		loaded, err := loadMoveCheckpoint(ctx, p, store.previousMoveRef.mapValue())
		if err != nil {
			p.State, p.Namespace = oldState, oldNamespace
			return nil, err
		}
		if loaded != nil {
			store.State.Move = loaded
		}
		if store.State.Move == nil {
			store.State.Move = map[string]any{}
		}
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	return store, nil
}

func installationReconciliation(object map[string]any) (map[string]any, bool, error) {
	rawStatus, found := object["status"]
	if !found || rawStatus == nil {
		return nil, false, nil
	}
	status, ok := rawStatus.(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%w: installation %s status is not an object", ErrInvalidRecord, model.Name)
	}
	raw, found := status["reconciliation"]
	if !found || raw == nil {
		return nil, false, nil
	}
	checkpoint, ok := raw.(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%w: installation %s status.reconciliation is not an object", ErrInvalidRecord, model.Name)
	}
	return checkpoint, true, nil
}

// Save writes the current checkpoint through Installation status. It checks
// the live Installation UID and resourceVersion before writing, updates only a
// deep copy's status.reconciliation, and returns API conflicts and errors
// unchanged so callers never force a stale resourceVersion.
func (s *Store) Save(ctx context.Context) error {
	if s == nil || s.pass == nil {
		return errors.New("journal store is not open")
	}
	p := s.pass
	if p.Client == nil {
		return errors.New("journal client is nil")
	}
	if p.Installation == nil {
		return errors.New("journal installation is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.uid == "" {
		return errors.New("journal installation UID is empty")
	}
	state := s.State
	if state == nil {
		state = p.State
	}
	if state == nil {
		return errors.New("journal state is nil")
	}
	if err := validateState(state, s.uid); err != nil {
		return err
	}
	uid := p.Installation.GetUID()
	if uid == "" {
		return errors.New("journal installation UID is empty")
	}
	if uid != s.uid {
		return fmt.Errorf("%w: installation UID changed from %q to %q", ErrUIDMismatch, s.uid, uid)
	}
	if p.UID != "" && p.UID != s.uid {
		return fmt.Errorf("%w: pass UID %q does not match installation UID %q", ErrUIDMismatch, p.UID, s.uid)
	}

	namespace := s.Namespace
	if !s.Exists {
		if p.Namespace != "" {
			namespace = p.Namespace
		}
	} else if p.Namespace != "" && s.Namespace != "" && p.Namespace != s.Namespace {
		return fmt.Errorf("journal namespace %s does not match configured namespace %s", s.Namespace, p.Namespace)
	}
	if namespace == "" {
		return errors.New("journal namespace is empty")
	}

	live := model.Installation()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
		return err
	}
	if live.GetUID() != s.uid {
		return fmt.Errorf("%w: live installation UID %q does not match %q", ErrUIDMismatch, live.GetUID(), s.uid)
	}
	if live.GetResourceVersion() != p.Installation.GetResourceVersion() {
		return apierrors.NewConflict(
			schema.GroupResource{Group: model.Group, Resource: "kubeovninstallations"},
			model.Name,
			errors.New("installation resourceVersion changed"),
		)
	}

	s.State = state
	p.State = state
	var nextRef *moveRefWire
	if p.Installation.GetDeletionTimestamp() == nil {
		rawRef, err := saveMoveCheckpoint(ctx, p, s.previousMoveRef.mapValue())
		if err != nil {
			return err
		}
		if nextRef, err = moveRefFromMap(rawRef); err != nil {
			return err
		}
	}

	wire := checkpointFromState(state, namespace, nextRef)
	encoded, err := json.Marshal(&wire)
	if err != nil {
		return fmt.Errorf("encode installation %s checkpoint: %w", model.Name, err)
	}
	if s.Exists && bytes.Equal(encoded, s.baseline) {
		checkpointMap, err := decodeCheckpointMap(encoded)
		if err != nil {
			return err
		}
		if p.Installation.GetDeletionTimestamp() != nil {
			state.Move = map[string]any{}
		}
		if p.Status == nil {
			p.Status = map[string]any{}
		}
		p.Status["reconciliation"] = runtime.DeepCopyJSON(checkpointMap)
		return nil
	}

	checkpointMap, err := decodeCheckpointMap(encoded)
	if err != nil {
		return err
	}
	next := p.Installation.DeepCopy()
	if next.GroupVersionKind().Empty() {
		next.SetGroupVersionKind(model.Installation().GroupVersionKind())
	}
	if next.Object == nil {
		next.Object = map[string]any{}
	}
	status := map[string]any{}
	if raw, ok := next.Object["status"]; ok && raw != nil {
		current, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("%w: installation %s status is not an object", ErrInvalidRecord, model.Name)
		}
		if current != nil {
			status = current
		}
	}
	status["reconciliation"] = checkpointMap
	next.Object["status"] = status
	if err := p.Client.Status().Update(ctx, next); err != nil {
		return err
	}

	*p.Installation = *next
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	p.Status["reconciliation"] = runtime.DeepCopyJSON(checkpointMap)
	p.Namespace = namespace
	s.Namespace = namespace
	s.Exists = true
	s.baseline = append([]byte(nil), encoded...)
	s.previousMoveRef = nextRef
	if p.Installation.GetDeletionTimestamp() != nil {
		state.Move = map[string]any{}
	}
	return nil
}

func checkpointFromState(state *model.State, namespace string, moveRef *moveRefWire) checkpoint {
	return checkpoint{
		State:           state,
		Namespace:       namespace,
		MoveRef:         moveRef,
		Release:         releaseToWire(state.Release),
		Bindings:        bindingsToWire(state.Bindings),
		Applied:         snapshotToWire(state.Applied),
		AdoptionPending: model.AdoptionUnsettled(state.Adoption),
	}
}

func stateFromWire(wire *checkpoint) (*model.State, error) {
	if len(wire.Move) != 0 {
		return nil, fmt.Errorf("%w: installation %s checkpoint must not persist move directly", ErrInvalidRecord, model.Name)
	}
	state := wire.State
	state.Release = releaseFromWire(wire.Release)
	state.Bindings = bindingsFromWire(wire.Bindings)
	state.Applied = snapshotFromWire(wire.Applied)
	preserveStateMaps(state)
	return state, nil
}

func releaseToWire(bundle *model.Bundle) *releaseWire {
	if bundle == nil {
		return nil
	}
	wire := releaseWire(*bundle)
	return &wire
}

func releaseFromWire(wire *releaseWire) *model.Bundle {
	if wire == nil {
		return nil
	}
	bundle := model.Bundle(*wire)
	return &bundle
}

func snapshotToWire(snapshot *model.Snapshot) *snapshotWire {
	if snapshot == nil {
		return nil
	}
	return &snapshotWire{
		Revision:         snapshot.Revision,
		TopologyRevision: snapshot.TopologyRevision,
		Config:           snapshot.Config,
		ConfigHash:       snapshot.ConfigHash,
		Bundle:           releaseToWire(&snapshot.Bundle),
		Bindings:         bindingsToWire(snapshot.Bindings),
		CompletedAt:      snapshot.CompletedAt.UTC(),
		Generation:       snapshot.Generation,
	}
}

func snapshotFromWire(wire *snapshotWire) *model.Snapshot {
	if wire == nil {
		return nil
	}
	snapshot := &model.Snapshot{
		Revision:         wire.Revision,
		TopologyRevision: wire.TopologyRevision,
		Config:           wire.Config,
		ConfigHash:       wire.ConfigHash,
		Bindings:         bindingsFromWire(wire.Bindings),
		CompletedAt:      wire.CompletedAt,
		Generation:       wire.Generation,
	}
	if wire.Bundle != nil {
		snapshot.Bundle = *releaseFromWire(wire.Bundle)
	}
	return snapshot
}

func bindingsToWire(bindings []model.Binding) []bindingWire {
	if bindings == nil {
		return nil
	}
	out := make([]bindingWire, len(bindings))
	for i := range bindings {
		out[i] = bindingWire(bindings[i])
	}
	return out
}

func bindingsFromWire(bindings []bindingWire) []model.Binding {
	if bindings == nil {
		return nil
	}
	out := make([]model.Binding, len(bindings))
	for i := range bindings {
		out[i] = model.Binding(bindings[i])
	}
	return out
}

func (ref *moveRefWire) validate() error {
	if ref == nil {
		return nil
	}
	if ref.Name == "" || ref.UID == "" || ref.Digest == "" {
		return fmt.Errorf("%w: moveRef requires name, uid and digest", ErrInvalidRecord)
	}
	return nil
}

func (ref *moveRefWire) mapValue() map[string]any {
	if ref == nil {
		return nil
	}
	return map[string]any{"name": ref.Name, "uid": ref.UID, "digest": ref.Digest}
}

func moveRefFromMap(ref map[string]any) (*moveRefWire, error) {
	if len(ref) == 0 {
		return nil, nil
	}
	wire := &moveRefWire{}
	for key, value := range ref {
		text, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("%w: moveRef.%s must be a string", ErrInvalidRecord, key)
		}
		switch key {
		case "name":
			wire.Name = text
		case "uid":
			wire.UID = text
		case "digest":
			wire.Digest = text
		default:
			return nil, fmt.Errorf("%w: unknown moveRef field %q", ErrInvalidRecord, key)
		}
	}
	if err := wire.validate(); err != nil {
		return nil, err
	}
	return wire, nil
}

func validateState(state *model.State, uid types.UID) error {
	if state.InstallationUID != uid {
		return fmt.Errorf("%w: state belongs to %q, expected %q", ErrUIDMismatch, state.InstallationUID, uid)
	}
	for key, entry := range state.Inventory {
		if entry.Kind == "Secret" && len(entry.Managed) != 0 {
			return fmt.Errorf("%w: Secret inventory entry %s must not contain managed data", ErrInvalidRecord, key)
		}
	}
	return nil
}

func preserveStateMaps(state *model.State) {
	if state.Inventory == nil {
		state.Inventory = map[string]model.Entry{}
	}
	if state.Source == nil {
		state.Source = map[string]types.UID{}
	}
	if state.Bootstrap == nil {
		state.Bootstrap = map[string]any{}
	}
	if state.Adoption == nil {
		state.Adoption = map[string]any{}
	}
	if state.Upgrade == nil {
		state.Upgrade = map[string]any{}
	}
	if state.Move == nil {
		state.Move = map[string]any{}
	}
	if state.Progress == nil {
		state.Progress = map[string]any{}
	}
	if state.Overrides == nil {
		state.Overrides = map[string]any{}
	}
}

func decodeCheckpointMap(encoded []byte) (map[string]any, error) {
	result := map[string]any{}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(encoded, &result); err != nil {
		return nil, fmt.Errorf("%w: decode installation %s checkpoint: %w", ErrInvalidRecord, model.Name, err)
	}
	return result, nil
}

// cloneJSONMap copies already-decoded JSON values; replacement checkpoints and
// status isolates never contain Go values outside the JSON type set.
func cloneJSONMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	return runtime.DeepCopyJSON(source)
}

// Pack serializes an arbitrary JSON-compatible value into deterministic gzip data.
func Pack(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal gzip payload: %w", err)
	}

	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	// Zero timestamp and unknown OS keep the output deterministic across calls.
	writer.ModTime = time.Time{}
	writer.OS = 255
	if _, err := writer.Write(raw); err != nil {
		return nil, fmt.Errorf("compress gzip payload: %w", errors.Join(err, writer.Close()))
	}
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("finish gzip payload: %w", err)
	}
	return buf.Bytes(), nil
}

// Unpack decodes gzip-compressed JSON. JSON integer values decoded into
// map[string]any remain int64 so state maps preserve exact values.
func Unpack(data []byte, v any) error {
	if len(data) == 0 {
		return errors.New("unpack gzip payload: empty input")
	}
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("open gzip payload: %w", err)
	}

	raw, readErr := io.ReadAll(io.LimitReader(reader, maxUnpackedStateBytes+1))
	closeErr := reader.Close()
	if readErr != nil {
		return fmt.Errorf("read gzip payload: %w", readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close gzip payload: %w", closeErr)
	}
	if len(raw) > maxUnpackedStateBytes {
		return fmt.Errorf("unpack gzip payload: decoded data exceeds %d bytes", maxUnpackedStateBytes)
	}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(raw, v); err != nil {
		return fmt.Errorf("decode json payload: %w", err)
	}
	return nil
}
