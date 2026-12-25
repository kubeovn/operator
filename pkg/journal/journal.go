// Package journal persists the active UID-bound state record for a
// KubeOVNInstallation and immutable archives retained for earlier UIDs.
// Secret material must never be placed in model.State.
package journal

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	sigsjson "sigs.k8s.io/json"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	// StateKey is the ConfigMap data key holding the compressed journal state.
	StateKey = "state"
	// InstallationUIDLabel binds a journal record to its Installation UID and
	// lets a restarted operator locate the operand namespace.
	InstallationUIDLabel = model.Group + "/installation-uid"
	// ArchiveNamePrefix identifies immutable records retained after their
	// Installation UID has released the active journal name.
	ArchiveNamePrefix = model.RecordName + "-"

	maxUnpackedStateBytes = 64 << 20
)

var (
	// ErrInvalidRecord indicates a missing, malformed or ambiguous journal record.
	ErrInvalidRecord = errors.New("invalid journal record")
	// ErrMultipleRecords indicates more than one journal is bound to the same UID.
	ErrMultipleRecords = errors.New("multiple journal records")
	// ErrUIDMismatch indicates a journal belongs to a different Installation.
	ErrUIDMismatch = errors.New("journal installation UID mismatch")
	// ErrArchiveConflict indicates an archive with the same UID exists with
	// different evidence than the active record.
	ErrArchiveConflict = errors.New("journal archive conflict")
)

// Store is an opened journal record. Callers may update State and then call Save.
type Store struct {
	client    client.Client
	namespace string
	uid       types.UID
	record    *corev1.ConfigMap
	baseline  []byte
	State     *model.State
	Exists    bool
}

// ArchiveName returns the immutable record name retaining uid's final active
// journal after the fixed active name is released for a new Installation.
func ArchiveName(uid types.UID) string {
	return ArchiveNamePrefix + string(uid)
}

// IsArchiveName reports whether name is in the reserved archive namespace.
func IsArchiveName(name string) bool {
	return strings.HasPrefix(name, ArchiveNamePrefix)
}

// Open reads the journal in namespace for uid. A missing record initializes an
// empty in-memory State; Save creates it later.
func Open(ctx context.Context, c client.Client, namespace string, uid types.UID) (*Store, error) {
	if c == nil {
		return nil, errors.New("journal client is nil")
	}
	if namespace == "" {
		return nil, errors.New("journal namespace is empty")
	}
	if uid == "" {
		return nil, errors.New("journal installation UID is empty")
	}

	record := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: namespace, Name: model.RecordName}
	if err := c.Get(ctx, key, record); err != nil {
		if apierrors.IsNotFound(err) {
			return &Store{client: c, namespace: namespace, uid: uid, State: model.NewState(uid)}, nil
		}
		return nil, fmt.Errorf("read journal %s/%s: %w", namespace, model.RecordName, err)
	}

	state, err := decodeRecord(record, uid)
	if err != nil {
		return nil, err
	}
	baseline, err := Pack(state)
	if err != nil {
		return nil, fmt.Errorf("%w: normalize %s/%s: %w", ErrInvalidRecord, namespace, model.RecordName, err)
	}
	return &Store{
		client:    c,
		namespace: namespace,
		uid:       uid,
		record:    record,
		baseline:  baseline,
		State:     state,
		Exists:    true,
	}, nil
}

// ArchiveStale preserves a valid active journal bound to an earlier Installation
// UID, then releases the fixed active name. A missing active record or one that
// already belongs to currentUID is a no-op. Records that are owned, terminating
// or hold a pending write are retained because they may still belong to a live
// reconciliation. Malformed records and conflicting archives are never overwritten.
func ArchiveStale(ctx context.Context, c client.Client, namespace string, currentUID types.UID) (bool, error) {
	if c == nil {
		return false, errors.New("journal client is nil")
	}
	if namespace == "" {
		return false, errors.New("journal namespace is empty")
	}
	if currentUID == "" {
		return false, errors.New("journal installation UID is empty")
	}

	record := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: namespace, Name: model.RecordName}
	if err := c.Get(ctx, key, record); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read active journal %s/%s: %w", namespace, model.RecordName, err)
	}

	bound := types.UID(record.Labels[InstallationUIDLabel])
	if bound == "" {
		return false, fmt.Errorf("%w: %s/%s has no installation UID label",
			ErrInvalidRecord, namespace, model.RecordName)
	}
	if bound == currentUID {
		return false, nil
	}
	if len(record.OwnerReferences) != 0 {
		return false, fmt.Errorf("refuse to archive active journal %s/%s with owner references", namespace, model.RecordName)
	}
	if record.DeletionTimestamp != nil {
		return false, fmt.Errorf("refuse to archive terminating active journal %s/%s", namespace, model.RecordName)
	}
	state, err := decodeRecord(record, bound)
	if err != nil {
		return false, fmt.Errorf("validate active journal %s/%s: %w", namespace, model.RecordName, err)
	}
	if state.Pending != nil {
		return false, fmt.Errorf("refuse to archive active journal %s/%s with a pending write", namespace, model.RecordName)
	}

	archive := archivedRecord(record, bound)
	if err := c.Create(ctx, archive); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("create archived journal %s/%s: %w", namespace, archive.Name, err)
		}
		existing := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(archive), existing); err != nil {
			return false, fmt.Errorf("read existing archived journal %s/%s: %w", namespace, archive.Name, err)
		}
		if err := verifyArchive(existing, record, bound); err != nil {
			return false, err
		}
	} else if err := verifyArchive(archive, record, bound); err != nil {
		return false, fmt.Errorf("verify created archived journal %s/%s: %w", archive.Namespace, archive.Name, err)
	}

	// The archive is durable before the active name is released. Both
	// preconditions prevent a concurrent update or replacement from losing
	// evidence if the record changed after it was captured.
	preconditions := client.Preconditions{UID: &record.UID, ResourceVersion: &record.ResourceVersion}
	if err := c.Delete(ctx, record, preconditions); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("release active journal %s/%s: %w", namespace, model.RecordName, err)
	}
	return true, nil
}

func archivedRecord(source *corev1.ConfigMap, uid types.UID) *corev1.ConfigMap {
	labels := maps.Clone(source.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels[InstallationUIDLabel] = string(uid)
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   source.Namespace,
			Name:        ArchiveName(uid),
			Labels:      labels,
			Annotations: maps.Clone(source.Annotations),
		},
		Immutable:  ptr.To(true),
		Data:       maps.Clone(source.Data),
		BinaryData: cloneBinaryData(source.BinaryData),
	}
}

func verifyArchive(existing, active *corev1.ConfigMap, uid types.UID) error {
	location := existing.Namespace + "/" + existing.Name
	if existing.Name != ArchiveName(uid) {
		return fmt.Errorf("%w: %s does not match installation UID %q", ErrArchiveConflict, location, uid)
	}
	if existing.Immutable == nil || !*existing.Immutable {
		return fmt.Errorf("%w: archived journal %s is not immutable", ErrInvalidRecord, location)
	}
	if len(existing.OwnerReferences) != 0 {
		return fmt.Errorf("%w: archived journal %s must not have owner references", ErrInvalidRecord, location)
	}
	if _, err := decodeRecord(existing, uid); err != nil {
		return fmt.Errorf("validate archived journal %s: %w", location, err)
	}
	if !maps.Equal(existing.Data, active.Data) ||
		!maps.EqualFunc(existing.BinaryData, active.BinaryData, bytes.Equal) {
		return fmt.Errorf("%w: archived journal %s differs from active record bound to %q",
			ErrArchiveConflict, location, uid)
	}
	return nil
}

func cloneBinaryData(source map[string][]byte) map[string][]byte {
	if source == nil {
		return nil
	}
	out := make(map[string][]byte, len(source))
	for key, value := range source {
		out[key] = bytes.Clone(value)
	}
	return out
}

// Find locates the operand namespace holding a journal bound to uid. It rejects
// duplicate records because choosing between them could overwrite committed state.
func Find(ctx context.Context, c client.Client, uid types.UID) (string, error) {
	if c == nil {
		return "", errors.New("journal client is nil")
	}
	if uid == "" {
		return "", errors.New("journal installation UID is empty")
	}

	records := &corev1.ConfigMapList{}
	if err := c.List(ctx, records, client.MatchingLabels{InstallationUIDLabel: string(uid)}); err != nil {
		return "", fmt.Errorf("list journal records for installation %q: %w", uid, err)
	}

	locations := make([]string, 0, len(records.Items))
	namespaces := make([]string, 0, len(records.Items))
	for i := range records.Items {
		record := &records.Items[i]
		if record.Name != model.RecordName || record.Labels[InstallationUIDLabel] != string(uid) {
			continue
		}
		locations = append(locations, record.Namespace+"/"+record.Name)
		namespaces = append(namespaces, record.Namespace)
	}
	switch len(locations) {
	case 0:
		return "", nil
	case 1:
		return namespaces[0], nil
	default:
		sort.Strings(locations)
		return "", fmt.Errorf("%w for installation %q: %s", ErrMultipleRecords, uid, strings.Join(locations, ", "))
	}
}

// Save creates the journal or updates it with the resourceVersion observed by
// Open. A matching encoded state performs no write. Unrelated ConfigMap fields
// and data entries are preserved during updates.
func (s *Store) Save(ctx context.Context) error {
	if s == nil || s.client == nil {
		return errors.New("journal store is not open")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.namespace == "" || s.uid == "" {
		return errors.New("journal store is not bound to a namespace and installation UID")
	}
	if s.State == nil {
		return errors.New("journal state is nil")
	}
	if s.State.InstallationUID != s.uid {
		return fmt.Errorf("%w: state belongs to %q, expected %q", ErrUIDMismatch, s.State.InstallationUID, s.uid)
	}

	packed, err := Pack(s.State)
	if err != nil {
		return fmt.Errorf("encode journal state: %w", err)
	}
	if !s.Exists {
		record := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: s.namespace,
				Name:      model.RecordName,
				Labels:    map[string]string{InstallationUIDLabel: string(s.uid)},
			},
			Data: map[string]string{StateKey: base64.StdEncoding.EncodeToString(packed)},
		}
		if err := s.client.Create(ctx, record); err != nil {
			return fmt.Errorf("create journal %s/%s: %w", s.namespace, model.RecordName, err)
		}
		s.record = record
		s.baseline = packed
		s.Exists = true
		return nil
	}

	if s.record == nil {
		return errors.New("existing journal has no observed ConfigMap")
	}
	if s.record.Namespace != s.namespace || s.record.Name != model.RecordName {
		return fmt.Errorf("%w: observed record %s/%s does not match %s/%s", ErrInvalidRecord,
			s.record.Namespace, s.record.Name, s.namespace, model.RecordName)
	}
	if bound := s.record.Labels[InstallationUIDLabel]; bound != string(s.uid) {
		return fmt.Errorf("%w: record %s/%s is bound to %q, expected %q", ErrUIDMismatch,
			s.namespace, model.RecordName, bound, s.uid)
	}
	if len(s.baseline) > 0 && bytes.Equal(packed, s.baseline) {
		return nil
	}

	next := s.record.DeepCopy()
	if next.Data == nil {
		next.Data = map[string]string{}
	}
	next.Data[StateKey] = base64.StdEncoding.EncodeToString(packed)
	if err := s.client.Update(ctx, next); err != nil {
		return fmt.Errorf("update journal %s/%s: %w", s.namespace, model.RecordName, err)
	}
	s.record = next
	s.baseline = packed
	return nil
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

func decodeRecord(record *corev1.ConfigMap, uid types.UID) (*model.State, error) {
	location := record.Namespace + "/" + record.Name
	bound, ok := record.Labels[InstallationUIDLabel]
	if !ok || bound == "" {
		return nil, fmt.Errorf("%w: %s has no installation UID label", ErrInvalidRecord, location)
	}
	if bound != string(uid) {
		return nil, fmt.Errorf("%w: %s is bound to %q, expected %q", ErrUIDMismatch, location, bound, uid)
	}

	encoded, ok := record.Data[StateKey]
	if !ok || encoded == "" {
		return nil, fmt.Errorf("%w: %s has no %q data", ErrInvalidRecord, location, StateKey)
	}
	compressed, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: decode %s %q: %w", ErrInvalidRecord, location, StateKey, err)
	}
	state := &model.State{}
	if err := Unpack(compressed, state); err != nil {
		return nil, fmt.Errorf("%w: unpack %s %q: %w", ErrInvalidRecord, location, StateKey, err)
	}
	if state.InstallationUID != uid {
		return nil, fmt.Errorf("%w: %s contains installation UID %q, expected %q", ErrUIDMismatch,
			location, state.InstallationUID, uid)
	}
	return state, nil
}
