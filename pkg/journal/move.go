package journal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	sigsjson "sigs.k8s.io/json"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	replacementCheckpointKey    = "replacementCheckpoint"
	replacementCheckpointCur    = "current"
	replacementCheckpointPrev   = "previous"
	moveCheckpointDigestKey     = "digest"
	moveCheckpointMoveKey       = "move"
	moveCheckpointRefNameKey    = "name"
	moveCheckpointRefUIDKey     = "uid"
	moveCheckpointRefDigestKey  = "digest"
	moveCheckpointReplacement   = "replacement"
	moveCheckpointSlotKey       = "slot"
	moveCheckpointMemberUIDKey  = "memberUid"
	moveCheckpointTargetGenKey  = "targetGeneration"
	moveCheckpointInstallName   = "name"
	moveCheckpointInstallUID    = "uid"
	moveCheckpointInstallRefKey = "installationRef"
)

var (
	errMoveCheckpointRef     = fmt.Errorf("%w: invalid move reference", ErrInvalidRecord)
	errMoveCheckpointCorrupt = fmt.Errorf("%w: corrupt replacement checkpoint", ErrInvalidRecord)
	errMoveCheckpointMissing = fmt.Errorf("%w: missing replacement checkpoint", ErrInvalidRecord)
	errMoveCheckpointStale   = errors.New("stale replacement member")
)

type moveCheckpointEntry struct {
	digest string
	move   map[string]any
}

type moveCheckpoint struct {
	current  moveCheckpointEntry
	previous *moveCheckpointEntry
}

func (c *moveCheckpoint) find(digest string) (moveCheckpointEntry, bool) {
	if c == nil {
		return moveCheckpointEntry{}, false
	}
	if c.current.digest == digest {
		return c.current, true
	}
	if c.previous != nil && c.previous.digest == digest {
		return *c.previous, true
	}
	return moveCheckpointEntry{}, false
}

// loadMoveCheckpoint loads the active replacement from the referenced
// OVNCentralMember. It reads the live Member so journal Open works before the
// pass member cache is populated. A nil reference means no active replacement.
func loadMoveCheckpoint(ctx context.Context, p *model.Pass, ref map[string]any) (map[string]any, error) {
	if ref == nil {
		return map[string]any{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, uid, digest, err := parseMoveCheckpointRef(ref)
	if err != nil {
		return nil, err
	}
	member, err := readMoveCheckpointMember(ctx, p, name)
	if err != nil {
		return nil, err
	}
	if string(member.GetUID()) != uid {
		return nil, fmt.Errorf("%w: move reference UID %q does not match OVNCentralMember %s UID %q",
			errMoveCheckpointStale, uid, name, member.GetUID())
	}

	status, found, err := unstructured.NestedMap(member.Object, "status")
	if err != nil {
		return nil, fmt.Errorf("read OVNCentralMember %s status: %w", name, err)
	}
	if !found {
		return nil, fmt.Errorf("%w: OVNCentralMember %s has no replacement checkpoint for digest %s",
			errMoveCheckpointMissing, name, digest)
	}
	checkpoint, present, err := parseMoveCheckpoint(status, name)
	if err != nil {
		return nil, fmt.Errorf("OVNCentralMember %s: %w", name, err)
	}
	if !present {
		return nil, fmt.Errorf("%w: OVNCentralMember %s has no replacement checkpoint for digest %s",
			errMoveCheckpointMissing, name, digest)
	}
	entry, ok := checkpoint.find(digest)
	if !ok {
		return nil, fmt.Errorf("%w: OVNCentralMember %s does not store referenced digest %s",
			errMoveCheckpointMissing, name, digest)
	}
	if err := validateMoveCheckpointMove(entry.move, member, name); err != nil {
		return nil, fmt.Errorf("OVNCentralMember %s checkpoint: %w", name, err)
	}
	normalized, err := normalizeMoveCheckpoint(entry.move)
	if err != nil {
		return nil, fmt.Errorf("OVNCentralMember %s checkpoint: %w", name, err)
	}
	return normalized, nil
}

// saveMoveCheckpoint persists p.State.Move on the target Member and returns
// the move reference to publish with the Installation status. An empty Move
// returns a nil reference without touching the Member so the prior checkpoint
// remains readable until the Installation update commits.
func saveMoveCheckpoint(ctx context.Context, p *model.Pass, previousRef map[string]any) (map[string]any, error) {
	if p == nil {
		return nil, errors.New("save move checkpoint: reconciliation pass is nil")
	}
	if p.State == nil {
		return nil, errors.New("save move checkpoint: reconciliation state is nil")
	}
	if len(p.State.Move) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	rawSlot, ok := p.State.Move[moveCheckpointSlotKey]
	if !ok {
		return nil, errors.New("save move checkpoint: move is missing its slot")
	}
	slotName, ok := moveCheckpointSlot(rawSlot)
	if !ok {
		return nil, fmt.Errorf("save move checkpoint: invalid Central slot %v", rawSlot)
	}
	move, err := normalizeMoveCheckpoint(p.State.Move)
	if err != nil {
		return nil, fmt.Errorf("save move checkpoint: %w", err)
	}
	digest, err := moveCheckpointDigest(move)
	if err != nil {
		return nil, fmt.Errorf("save move checkpoint: %w", err)
	}

	member, err := readMoveCheckpointMember(ctx, p, slotName)
	if err != nil {
		return nil, err
	}
	if err := validateMoveCheckpointMove(move, member, slotName); err != nil {
		return nil, fmt.Errorf("OVNCentralMember %s checkpoint: %w", slotName, err)
	}
	if p.Members != nil {
		if cached := p.Members[slotName]; cached != nil {
			if cached.GetUID() != member.GetUID() {
				return nil, fmt.Errorf("%w: cached OVNCentralMember %s UID %q differs from live UID %q",
					errMoveCheckpointStale, slotName, cached.GetUID(), member.GetUID())
			}
			if cached.GetGeneration() != member.GetGeneration() {
				return nil, fmt.Errorf("%w: cached OVNCentralMember %s generation %d differs from live generation %d",
					errMoveCheckpointStale, slotName, cached.GetGeneration(), member.GetGeneration())
			}
		}
	}

	previousDigest := ""
	if previousRef != nil {
		previousName, previousUID, previous, err := parseMoveCheckpointRef(previousRef)
		if err != nil {
			return nil, fmt.Errorf("save move checkpoint previous reference: %w", err)
		}
		if previousName != slotName {
			return nil, fmt.Errorf("%w: previous move reference names %s, current slot is %s",
				errMoveCheckpointStale, previousName, slotName)
		}
		if previousUID != string(member.GetUID()) {
			return nil, fmt.Errorf("%w: previous move reference UID %q does not match OVNCentralMember %s UID %q",
				errMoveCheckpointStale, previousUID, slotName, member.GetUID())
		}
		previousDigest = previous
	}

	status, _, err := unstructured.NestedMap(member.Object, "status")
	if err != nil {
		return nil, fmt.Errorf("read OVNCentralMember %s status: %w", slotName, err)
	}
	if status == nil {
		status = map[string]any{}
	}
	existing, present, err := parseMoveCheckpoint(status, slotName)
	if err != nil {
		return nil, fmt.Errorf("OVNCentralMember %s: %w", slotName, err)
	}
	ref := moveCheckpointRef(slotName, string(member.GetUID()), digest)
	if previousDigest != "" {
		if !present {
			return nil, fmt.Errorf("%w: OVNCentralMember %s has no replacement checkpoint for previous digest %s",
				errMoveCheckpointMissing, slotName, previousDigest)
		}
		if _, ok := existing.find(previousDigest); !ok {
			return nil, fmt.Errorf("%w: previous referenced digest %s is not stored on OVNCentralMember %s",
				errMoveCheckpointMissing, previousDigest, slotName)
		}
	}

	if present && existing.current.digest == digest {
		syncMoveCheckpointMember(p, slotName, member)
		return ref, nil
	}

	checkpoint := map[string]any{
		replacementCheckpointCur: map[string]any{
			moveCheckpointDigestKey: digest,
			moveCheckpointMoveKey:   move,
		},
	}
	if previousDigest != "" && previousDigest != digest {
		previous, ok := existing.find(previousDigest)
		if !ok {
			return nil, fmt.Errorf("%w: previous referenced digest %s is not stored on OVNCentralMember %s",
				errMoveCheckpointMissing, previousDigest, slotName)
		}
		checkpoint[replacementCheckpointPrev] = map[string]any{
			moveCheckpointDigestKey: previous.digest,
			moveCheckpointMoveKey:   cloneJSONMap(previous.move),
		}
	}

	status[replacementCheckpointKey] = checkpoint
	member.Object["status"] = status
	if err := p.Client.Status().Update(ctx, member); err != nil {
		return nil, fmt.Errorf("update OVNCentralMember %s status checkpoint: %w", slotName, err)
	}
	syncMoveCheckpointMember(p, slotName, member)
	return ref, nil
}

func parseMoveCheckpointRef(ref map[string]any) (string, string, string, error) {
	if ref == nil {
		return "", "", "", fmt.Errorf("%w: reference is nil", errMoveCheckpointRef)
	}
	rawName, exists := ref[moveCheckpointRefNameKey]
	if !exists {
		return "", "", "", fmt.Errorf("%w: name is missing", errMoveCheckpointRef)
	}
	name, ok := rawName.(string)
	if !ok {
		return "", "", "", fmt.Errorf("%w: name must be a string", errMoveCheckpointRef)
	}
	if _, ok := moveCheckpointSlot(name); !ok {
		return "", "", "", fmt.Errorf("%w: invalid Central slot %q", errMoveCheckpointRef, name)
	}
	rawUID, exists := ref[moveCheckpointRefUIDKey]
	if !exists {
		return "", "", "", fmt.Errorf("%w: uid is missing", errMoveCheckpointRef)
	}
	uid, ok := rawUID.(string)
	if !ok || uid == "" {
		return "", "", "", fmt.Errorf("%w: uid must be a non-empty string", errMoveCheckpointRef)
	}
	rawDigest, exists := ref[moveCheckpointRefDigestKey]
	if !exists {
		return "", "", "", fmt.Errorf("%w: digest is missing", errMoveCheckpointRef)
	}
	digest, ok := rawDigest.(string)
	if !ok || digest == "" {
		return "", "", "", fmt.Errorf("%w: digest must be a non-empty string", errMoveCheckpointRef)
	}
	return name, uid, digest, nil
}

func moveCheckpointRef(name, uid, digest string) map[string]any {
	return map[string]any{
		moveCheckpointRefNameKey:   name,
		moveCheckpointRefUIDKey:    uid,
		moveCheckpointRefDigestKey: digest,
	}
}

func moveCheckpointSlot(value any) (string, bool) {
	name, ok := value.(string)
	if !ok {
		return "", false
	}
	for slot := range 3 {
		if name == model.SlotName(slot) {
			return name, true
		}
	}
	return "", false
}

func readMoveCheckpointMember(ctx context.Context, p *model.Pass, name string) (*unstructured.Unstructured, error) {
	if p == nil {
		return nil, errors.New("move checkpoint: reconciliation pass is nil")
	}
	if p.Client == nil {
		return nil, errors.New("move checkpoint: client is nil")
	}
	if p.UID == "" {
		return nil, errors.New("move checkpoint: installation UID is empty")
	}
	if _, ok := moveCheckpointSlot(name); !ok {
		return nil, fmt.Errorf("move checkpoint: invalid Central slot %q", name)
	}
	member := model.Member()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, member); err != nil {
		return nil, fmt.Errorf("read OVNCentralMember %s: %w", name, err)
	}
	if member.GetDeletionTimestamp() != nil {
		return nil, fmt.Errorf("%w: OVNCentralMember %s is being deleted", errMoveCheckpointStale, name)
	}
	if member.GetUID() == "" {
		return nil, fmt.Errorf("%w: OVNCentralMember %s has no UID", errMoveCheckpointStale, name)
	}
	ref, found, err := unstructured.NestedMap(member.Object, "spec", moveCheckpointInstallRefKey)
	if err != nil {
		return nil, fmt.Errorf("read OVNCentralMember %s spec.installationRef: %w", name, err)
	}
	if !found {
		return nil, fmt.Errorf("%w: OVNCentralMember %s has no spec.installationRef", errMoveCheckpointStale, name)
	}
	refName, ok := ref[moveCheckpointInstallName].(string)
	if !ok || refName != model.Name {
		return nil, fmt.Errorf("%w: OVNCentralMember %s spec.installationRef.name must be %s",
			errMoveCheckpointStale, name, model.Name)
	}
	refUID, ok := ref[moveCheckpointInstallUID].(string)
	if !ok || refUID != string(p.UID) {
		return nil, fmt.Errorf("%w: OVNCentralMember %s belongs to a different installation",
			errMoveCheckpointStale, name)
	}
	return member, nil
}

func validateMoveCheckpointMove(move map[string]any, member *unstructured.Unstructured, slotName string) error {
	if len(move) == 0 {
		return fmt.Errorf("%w: move is empty", errMoveCheckpointCorrupt)
	}
	rawSlot, ok := move[moveCheckpointSlotKey]
	if !ok {
		return fmt.Errorf("%w: move is missing slot", errMoveCheckpointCorrupt)
	}
	slot, ok := moveCheckpointSlot(rawSlot)
	if !ok || slot != slotName {
		return fmt.Errorf("%w: move slot %v does not match OVNCentralMember %s",
			errMoveCheckpointCorrupt, rawSlot, slotName)
	}
	rawReplacement, exists := move[moveCheckpointReplacement]
	if !exists || rawReplacement == nil {
		return nil
	}
	replacement, ok := rawReplacement.(map[string]any)
	if !ok {
		return fmt.Errorf("%w: move replacement must be an object", errMoveCheckpointCorrupt)
	}
	if rawUID, exists := replacement[moveCheckpointMemberUIDKey]; exists && rawUID != nil {
		uid, ok := rawUID.(string)
		if !ok || uid == "" {
			return fmt.Errorf("%w: replacement memberUid must be a non-empty string", errMoveCheckpointCorrupt)
		}
		if uid != string(member.GetUID()) {
			return fmt.Errorf("%w: replacement memberUid %q does not match OVNCentralMember %s UID %q",
				errMoveCheckpointStale, uid, slotName, member.GetUID())
		}
	}
	if rawGeneration, exists := replacement[moveCheckpointTargetGenKey]; exists && rawGeneration != nil {
		generation, ok := moveCheckpointInt64(rawGeneration)
		if !ok || generation < 1 {
			return fmt.Errorf("%w: replacement targetGeneration must be a positive integer", errMoveCheckpointCorrupt)
		}
		if member.GetGeneration() > 0 && generation > member.GetGeneration() {
			return fmt.Errorf("%w: replacement targetGeneration %d is ahead of OVNCentralMember %s generation %d",
				errMoveCheckpointStale, generation, slotName, member.GetGeneration())
		}
	}
	return nil
}

func moveCheckpointInt64(value any) (int64, bool) {
	switch number := value.(type) {
	case int64:
		return number, true
	case int:
		return int64(number), true
	case int32:
		return int64(number), true
	case float64:
		if math.IsNaN(number) || math.IsInf(number, 0) || number != math.Trunc(number) || number < math.MinInt64 || number > math.MaxInt64 {
			return 0, false
		}
		return int64(number), true
	default:
		return 0, false
	}
}

func moveCheckpointDigest(move map[string]any) (string, error) {
	raw, err := json.Marshal(move)
	if err != nil {
		return "", fmt.Errorf("encode move checkpoint digest: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func normalizeMoveCheckpoint(move map[string]any) (map[string]any, error) {
	if len(move) == 0 {
		return nil, fmt.Errorf("%w: move is empty", errMoveCheckpointCorrupt)
	}
	raw, err := json.Marshal(move)
	if err != nil {
		return nil, fmt.Errorf("encode move checkpoint: %w", err)
	}
	normalized := map[string]any{}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(raw, &normalized); err != nil {
		return nil, fmt.Errorf("decode move checkpoint: %w", err)
	}
	if len(normalized) == 0 {
		return nil, fmt.Errorf("%w: move is empty", errMoveCheckpointCorrupt)
	}
	return normalized, nil
}

func parseMoveCheckpoint(status map[string]any, slotName string) (*moveCheckpoint, bool, error) {
	if status == nil {
		return nil, false, nil
	}
	raw, exists := status[replacementCheckpointKey]
	if !exists || raw == nil {
		return nil, false, nil
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return nil, true, fmt.Errorf("%w: status.%s must be an object", errMoveCheckpointCorrupt, replacementCheckpointKey)
	}
	rawCurrent, exists := object[replacementCheckpointCur]
	if !exists || rawCurrent == nil {
		return nil, true, fmt.Errorf("%w: status.%s.current is missing", errMoveCheckpointCorrupt, replacementCheckpointKey)
	}
	current, err := parseMoveCheckpointEntry(rawCurrent, slotName, replacementCheckpointCur)
	if err != nil {
		return nil, true, err
	}
	checkpoint := &moveCheckpoint{current: current}
	rawPrevious, exists := object[replacementCheckpointPrev]
	if exists && rawPrevious != nil {
		previous, err := parseMoveCheckpointEntry(rawPrevious, slotName, replacementCheckpointPrev)
		if err != nil {
			return nil, true, err
		}
		checkpoint.previous = &previous
	}
	return checkpoint, true, nil
}

func parseMoveCheckpointEntry(raw any, slotName, field string) (moveCheckpointEntry, error) {
	object, ok := raw.(map[string]any)
	if !ok {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s must be an object", errMoveCheckpointCorrupt, field)
	}
	rawDigest, exists := object[moveCheckpointDigestKey]
	if !exists || rawDigest == nil {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s.digest is missing", errMoveCheckpointCorrupt, field)
	}
	digest, ok := rawDigest.(string)
	if !ok || digest == "" {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s.digest must be a non-empty string", errMoveCheckpointCorrupt, field)
	}
	rawMove, exists := object[moveCheckpointMoveKey]
	if !exists || rawMove == nil {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s.move is missing", errMoveCheckpointCorrupt, field)
	}
	rawMap, ok := rawMove.(map[string]any)
	if !ok || len(rawMap) == 0 {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s.move must be a non-empty object", errMoveCheckpointCorrupt, field)
	}
	move, err := normalizeMoveCheckpoint(rawMap)
	if err != nil {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s.move: %w", errMoveCheckpointCorrupt, field, err)
	}
	expected, err := moveCheckpointDigest(move)
	if err != nil {
		return moveCheckpointEntry{}, fmt.Errorf("%s.move: %w", field, err)
	}
	if digest != expected {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s digest does not match its move", errMoveCheckpointCorrupt, field)
	}
	slot, ok := move[moveCheckpointSlotKey].(string)
	if !ok || slot != slotName {
		return moveCheckpointEntry{}, fmt.Errorf("%w: %s move slot %v does not match OVNCentralMember %s",
			errMoveCheckpointCorrupt, field, move[moveCheckpointSlotKey], slotName)
	}
	return moveCheckpointEntry{digest: digest, move: move}, nil
}

func syncMoveCheckpointMember(p *model.Pass, slotName string, member *unstructured.Unstructured) {
	if p == nil || p.Members == nil || member == nil {
		return
	}
	cached := p.Members[slotName]
	if cached == nil {
		return
	}
	*cached = *member.DeepCopy()
}
