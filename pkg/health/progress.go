package health

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	defaultRolloutTimeout    = 600 * time.Second
	rolloutProgressPrefix    = "rollout:"
	centralMigrationProgress = "central-migration"
)

// Keep the active interval open across observations and leader changes. Only
// transitions write the journal, so a status resync cannot restart a timer.
type progressRecord struct {
	signature string
	elapsed   time.Duration
	since     time.Time
	progress  time.Time
	active    bool
}

type progressClock struct {
	now     time.Time
	timeout time.Duration
	records map[string]progressRecord
	state   map[string]any
}

func newProgressClock(p *model.Pass) (*progressClock, error) {
	timeout := defaultRolloutTimeout
	if p.Installation != nil {
		seconds, found, err := unstructured.NestedInt64(p.Installation.Object, "spec", "rolloutProgressTimeoutSeconds")
		if err != nil {
			return nil, err
		}
		if found {
			if seconds < 120 || seconds > 3600 {
				return nil, errors.New("spec.rolloutProgressTimeoutSeconds must be between 120 and 3600")
			}
			timeout = time.Duration(seconds) * time.Second
		}
	}
	if p.State.Progress == nil {
		p.State.Progress = map[string]any{}
	}
	c := &progressClock{now: p.Now.UTC(), timeout: timeout, records: map[string]progressRecord{}, state: p.State.Progress}
	for key, value := range c.state {
		if key != centralMigrationProgress && !strings.HasPrefix(key, rolloutProgressPrefix) {
			continue
		}
		raw := asMap(value)
		elapsed, ok := asInt64(raw["elapsedNanos"])
		active, activeOK := raw["active"].(bool)
		signature := asString(raw["signature"])
		if !ok || elapsed < 0 || !activeOK || signature == "" {
			return nil, fmt.Errorf("invalid progress record %q", key)
		}
		since, err := time.Parse(time.RFC3339Nano, asString(raw["lastActiveTime"]))
		if err != nil {
			return nil, fmt.Errorf("progress %q lastActiveTime: %w", key, err)
		}
		progress, err := time.Parse(time.RFC3339Nano, asString(raw["lastProgressTime"]))
		if err != nil {
			return nil, fmt.Errorf("progress %q lastProgressTime: %w", key, err)
		}
		c.records[key] = progressRecord{signature: signature, elapsed: time.Duration(elapsed), since: since, progress: progress, active: active}
	}
	// Unmanaged only publishes status. On the first pass after a handover
	// the journal can still describe the interval before the pause.
	if raw := previousTransitionTime(p.Status, "ReconciliationPaused", "True"); raw != "" {
		pausedAt, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return nil, fmt.Errorf("ReconciliationPaused lastTransitionTime: %w", err)
		}
		for key, r := range c.records {
			if r.active && !pausedAt.Before(r.since) && !pausedAt.After(c.now) {
				r.elapsed += pausedAt.Sub(r.since)
				r.since = pausedAt
				r.active = false
				c.store(key, r)
			}
		}
	}
	return c, nil
}

func (c *progressClock) remaining(r progressRecord) time.Duration {
	remaining := c.timeout - r.elapsed
	if r.active {
		remaining -= max(0, c.now.Sub(r.since))
	}
	return remaining
}

func (c *progressClock) nextWarning() time.Duration {
	var after time.Duration
	for _, r := range c.records {
		if remaining := c.remaining(r); r.active && remaining > 0 && (after == 0 || remaining < after) {
			after = remaining
		}
	}
	return after
}

func (c *progressClock) remove(key string) {
	delete(c.records, key)
	delete(c.state, key)
}

func (c *progressClock) observe(key, signature string, active bool) progressRecord {
	r, exists := c.records[key]
	switch {
	case !exists || active && signature != r.signature:
		r = progressRecord{signature: signature, since: c.now, progress: c.now, active: active}
	case r.active != active:
		if r.active {
			r.elapsed += max(0, c.now.Sub(r.since))
		}
		r.active = active
		r.since = c.now
	default:
		return r
	}
	c.store(key, r)
	return r
}

func (c *progressClock) store(key string, r progressRecord) {
	c.records[key] = r
	c.state[key] = map[string]any{
		"signature": r.signature, "elapsedNanos": int64(r.elapsed), "active": r.active,
		"lastActiveTime":   r.since.UTC().Format(time.RFC3339Nano),
		"lastProgressTime": r.progress.UTC().Format(time.RFC3339Nano),
	}
}

func rolloutProgressKey(kind, name string) string {
	return rolloutProgressPrefix + kind + ":" + name
}

func (c *progressClock) updateRollouts(p *model.Pass, items []*workloadResult) {
	// A release pause does not suspend fresh installation or same-release repairs.
	suspended := p.Paused && (p.State.Release != nil || p.State.Applied == nil && len(p.State.Adoption) != 0 ||
		asString(asMap(p.Status["upgrade"])["phase"]) == "Paused")
	active := p.Managed && !suspended
	pending := map[string]bool{}
	for _, item := range items {
		if item.progressKey == "" || item.complete {
			continue
		}
		pending[item.progressKey] = true
		r := c.observe(item.progressKey, item.progressSignature, active)
		item.lastProgressTime = r.progress.UTC().Format(time.RFC3339)
		item.hung = item.crashLoop || c.remaining(r) <= 0
	}
	for key := range c.records {
		if strings.HasPrefix(key, rolloutProgressPrefix) && !pending[key] {
			c.remove(key)
		}
	}
}

func migrationActiveState(p *model.Pass) (map[string]any, bool, bool) {
	if p.State.Adopted || p.State.Applied != nil {
		return nil, false, false
	}
	state := p.State.Adoption
	if len(state) == 0 {
		if statusAdoption := asMap(p.Status["adoption"]); len(statusAdoption) > 0 {
			state = statusAdoption
		}
	}
	if len(state) == 0 {
		return nil, false, false
	}
	phase := asString(state["phase"])
	checkpoint := asString(state["lastCheckpoint"])
	reason := asString(state["reason"])
	if phase == "" && checkpoint == "" {
		return nil, false, false
	}

	switch phase {
	case "Adopted", "Committed", "ApplyingComponents", "PreparingTarget", "Previewed":
		return nil, false, false
	case "RecoveryRequired", "ImportFailed", "Failed":
		return nil, false, true
	case "Paused":
		return nil, false, true
	}
	if reason == "RecoveryRequired" || reason == "ConfigImportFailed" || reason == "ConfigImportRequired" || reason == "UpgradePaused" {
		return nil, false, true
	}
	if phase != "MigratingCentral" && phase != "Verifying" {
		return nil, false, false
	}
	switch checkpoint {
	case "ScalePending", "DeparturePending", "StartPending", "VerifyingMember", "ComponentsReady", "VerifyingLayout", "RetiringSharedDeployment", "FinalVerification":
	default:
		return nil, false, false
	}
	if p.Paused || !p.Managed {
		return nil, false, true
	}
	return state, true, true
}

func centralMigrationSignature(state map[string]any, p *model.Pass) (string, error) {
	completed := stringList(state["completedMembers"])
	sort.Strings(completed)
	signature := map[string]any{
		"phase":                asString(state["phase"]),
		"checkpoint":           asString(state["lastCheckpoint"]),
		"currentMember":        asString(state["currentMember"]),
		"sharedReplicasTarget": state["sharedReplicasTarget"],
		"completedMembers":     completed,
		"networkWriteStarted":  asBool(state["networkWriteStarted"]),
		"scaleWriteStarted":    asBool(state["scaleWriteStarted"]),
		"transferStarted":      asBool(state["transferStarted"]),
		"pendingPodPatch":      state["pendingPodPatch"],
		"pendingMetadata":      state["pendingMetadataObject"],
		"sourcePodUids":        state["sourcePodUids"],
		"central":              centralObservationSignature(p),
	}
	return hashValue(signature)
}

func centralObservationSignature(p *model.Pass) []any {
	if p == nil {
		return nil
	}
	slots := make([]int, 0, len(p.Observations))
	for slot := range p.Observations {
		slots = append(slots, slot)
	}
	sort.Ints(slots)
	out := make([]any, 0, len(slots))
	for _, slot := range slots {
		observation := p.Observations[slot]
		podNode, podUID, ready := "", "", false
		if pod := p.Pods[slot]; pod != nil {
			podNode, podUID, ready = pod.Spec.NodeName, string(pod.UID), podReady(pod)
		}
		out = append(out, map[string]any{
			"slot":        int64(slot),
			"podNode":     podNode,
			"podUid":      podUID,
			"podReady":    ready,
			"endpoints":   observation.Endpoints,
			"nbCid":       observation.NB.CID,
			"nbSid":       observation.NB.SID,
			"nbConnected": observation.NB.Connected,
			"nbCaughtUp":  observation.NB.CaughtUp,
			"nbRole":      normalizeRole(observation.NB.Role),
			"sbCid":       observation.SB.CID,
			"sbSid":       observation.SB.SID,
			"sbConnected": observation.SB.Connected,
			"sbCaughtUp":  observation.SB.CaughtUp,
			"sbRole":      normalizeRole(observation.SB.Role),
			"storagePath": observation.StoragePath,
			"clients":     observation.Clients,
			"synced":      observation.Synced,
		})
	}
	return out
}

func (c *progressClock) updateMigration(p *model.Pass) (string, error) {
	for _, status := range []map[string]any{asMap(p.Status["adoption"]), p.State.Adoption} {
		if status["reason"] == "CentralMigrationTimedOut" {
			delete(status, "reason")
			delete(status, "message")
		}
	}
	state, active, keep := migrationActiveState(p)
	if !keep {
		c.remove(centralMigrationProgress)
		return "", nil
	}
	if !active {
		if r, exists := c.records[centralMigrationProgress]; exists {
			c.observe(centralMigrationProgress, r.signature, false)
		}
		return "", nil
	}
	signature, err := centralMigrationSignature(state, p)
	if err != nil {
		return "", fmt.Errorf("encode Central migration progress: %w", err)
	}
	record := c.observe(centralMigrationProgress, signature, true)
	if c.remaining(record) > 0 {
		return "", nil
	}
	message := centralMigrationTimeoutMessage(p, c.timeout)
	projectAdoptionTimeout(p, message)
	return message, nil
}

func centralMigrationTimeoutMessage(p *model.Pass, timeout time.Duration) string {
	state := p.State.Adoption
	if len(state) == 0 {
		state = asMap(p.Status["adoption"])
	}
	checkpoint := asString(state["lastCheckpoint"])
	current := asString(state["currentMember"])
	if current == "" {
		current = "none"
	}
	target := "unobserved"
	if n, ok := asInt64(state["sharedReplicasTarget"]); ok {
		target = strconv.FormatInt(n, 10)
	}
	completed := stringList(state["completedMembers"])
	sort.Strings(completed)
	completedText := "none"
	if len(completed) > 0 {
		completedText = strings.Join(completed, ",")
	}
	return fmt.Sprintf(
		"Central conversion has not recorded verified progress for %s (checkpoint %s, current member %s, shared replica target %s, completed members %s); the checkpoint, process isolation and replica targets are retained",
		timeout, checkpoint, current, target, completedText,
	)
}

func projectAdoptionTimeout(p *model.Pass, message string) {
	status := asMap(p.Status["adoption"])
	if status == nil {
		status = map[string]any{}
	}
	state := p.State.Adoption
	copyAllowedAdoptionField(status, state, "phase")
	copyAllowedAdoptionField(status, state, "lastCheckpoint")
	copyAllowedAdoptionField(status, state, "currentMember")
	if target, ok := asInt64(state["sharedReplicasTarget"]); ok {
		status["sharedReplicasTarget"] = target
	}
	if completed := stringList(state["completedMembers"]); len(completed) > 0 {
		status["completedMembers"] = anyStrings(completed)
	}
	if p.Installation != nil && p.Installation.GetGeneration() > 0 {
		status["observedGeneration"] = p.Installation.GetGeneration()
	}
	// Migrate rebuilds status from the journal before it rechecks a step.
	// Mirror the warning there without changing any dispatch checkpoint.
	if len(state) != 0 {
		state["reason"], state["message"] = "CentralMigrationTimedOut", message
	}
	status["reason"] = "CentralMigrationTimedOut"
	status["message"] = message
	p.Status["adoption"] = status
}

func copyAllowedAdoptionField(target, source map[string]any, key string) {
	if value := asString(source[key]); value != "" {
		target[key] = value
	}
}
