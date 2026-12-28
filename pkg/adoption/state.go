package adoption

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	phaseImporting          = "Importing"
	phaseImportFailed       = "ImportFailed"
	phasePreviewed          = "Previewed"
	phasePreparingTarget    = "PreparingTarget"
	phaseApplyingComponents = "ApplyingComponents"
	phaseMigratingCentral   = "MigratingCentral"
	phaseVerifying          = "Verifying"
	phasePaused             = "Paused"
	phaseAdopted            = "Adopted"
	phaseRecoveryRequired   = "RecoveryRequired"
	phaseFailed             = "Failed"

	checkpointVersionPinning      = "VersionPinning"
	checkpointApplyPending        = "ApplyPending"
	checkpointComponentsReady     = "ComponentsReady"
	checkpointScalePending        = "ScalePending"
	checkpointDeparturePending    = "DeparturePending"
	checkpointStartPending        = "StartPending"
	checkpointVerifyingMember     = "VerifyingMember"
	checkpointVerifyingLayout     = "VerifyingLayout"
	checkpointRetiringShared      = "RetiringSharedDeployment"
	checkpointFinalVerification   = "FinalVerification"
	checkpointCommitted           = "Committed"
	sharedDeploymentName          = "ovn-central"
	adoptionPlan                  = "plan"
	adoptionPlanHash              = "planHash"
	adoptionManagedBy             = "kube-ovn-operator"
	adoptionImportedConfig        = "importedConfig"
	adoptionConfigImport          = "configImport"
	adoptionNetworkWriteStarted   = "networkWriteStarted"
	adoptionTransferStarted       = "transferStarted"
	adoptionScaleWriteStarted     = "scaleWriteStarted"
	adoptionMetadataTransferDone  = "metadataTransferDone"
	adoptionMetadataTransferred   = "metadataTransferredObjects"
	adoptionSourcePodUIDs         = "sourcePodUids"
	adoptionOriginalSourcePodUIDs = "originalSourcePodUids"
	adoptionDedicatedUIDs         = "dedicatedUIDs"
	adoptionServiceUIDs           = "serviceUIDs"
	adoptionServiceIPs            = "serviceIPs"
	adoptionCompletedMembers      = "completedMembers"
	adoptionCurrentPodUID         = "currentPodUid"
	adoptionCurrentDeploymentUID  = "currentDeploymentUid"
	adoptionSharedReplicasTarget  = "sharedReplicasTarget"
	adoptionOriginalCount         = "originalCount"
	adoptionPendingPodPatch       = "pendingPodPatch"
	adoptionPendingMetadataObject = "pendingMetadataObject"
	adoptionSharedReplicaSetUIDs  = "sharedReplicaSetUids"
	adoptionSharedReplicaSetNames = "sharedReplicaSetNames"
)

type checkpointState struct {
	phase      string
	checkpoint string
	reason     string
	message    string
}

type recoveryRequiredError struct {
	err error
}

func (e recoveryRequiredError) Error() string { return e.err.Error() }
func (e recoveryRequiredError) Unwrap() error { return e.err }

func needsRecovery(err error) bool {
	if err == nil {
		return false
	}
	var target recoveryRequiredError
	return errors.As(err, &target)
}

func synchronizeRecoveryResult(p *model.Pass, result *model.Result) {
	if p == nil || result == nil || result.Done || result.Reason != "RecoveryRequired" {
		return
	}
	setPhase(p, checkpointState{
		phase:   phaseRecoveryRequired,
		reason:  "RecoveryRequired",
		message: result.Message,
	})
}

func adoptionState(p *model.Pass) map[string]any {
	if p.State.Adoption == nil {
		p.State.Adoption = map[string]any{}
	}
	return p.State.Adoption
}

func adoptString(p *model.Pass, key string) string {
	if p == nil || p.State == nil {
		return ""
	}
	return mapString(p.State.Adoption, key)
}

func mapString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	value, _ := m[key].(string)
	return value
}

func mapBool(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	value, _ := m[key].(bool)
	return value
}

func mapInt64(m map[string]any, key string) (int64, bool) {
	if m == nil {
		return 0, false
	}
	switch value := m[key].(type) {
	case int:
		return int64(value), true
	case int32:
		return int64(value), true
	case int64:
		return value, true
	case float64:
		return int64(value), true
	case json.Number:
		parsed, err := value.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

func transferStarted(p *model.Pass) bool {
	return mapBool(adoptionState(p), adoptionTransferStarted)
}

func markTransferStarted(p *model.Pass) {
	state := adoptionState(p)
	state[adoptionTransferStarted] = true
	state[adoptionNetworkWriteStarted] = true
}

func scaleWriteStarted(p *model.Pass) bool {
	return mapBool(adoptionState(p), adoptionScaleWriteStarted)
}

func markScaleWriteStarted(p *model.Pass) {
	state := adoptionState(p)
	state[adoptionScaleWriteStarted] = true
	markTransferStarted(p)
}

func mapOf(value any) map[string]any {
	if mapped, ok := value.(map[string]any); ok {
		return mapped
	}
	return nil
}

func nestedMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	return mapOf(m[key])
}

func stringList(value any) []string {
	switch values := value.(type) {
	case []string:
		return slices.Clone(values)
	case []any:
		out := make([]string, 0, len(values))
		for _, value := range values {
			if text, ok := value.(string); ok {
				out = append(out, text)
			}
		}
		return out
	default:
		return nil
	}
}

func completedMembers(p *model.Pass) []string {
	return stringList(adoptionState(p)[adoptionCompletedMembers])
}

func addCompletedMember(p *model.Pass, slot string) []string {
	completed := completedMembers(p)
	if !slices.Contains(completed, slot) {
		completed = append(completed, slot)
	}
	values := make([]any, len(completed))
	for i, name := range completed {
		values[i] = name
	}
	adoptionState(p)[adoptionCompletedMembers] = values
	return completed
}

func currentCheckpoint(p *model.Pass) string {
	return adoptString(p, "lastCheckpoint")
}

func sourcePodUIDMap(p *model.Pass) map[string]any {
	state := adoptionState(p)
	values := nestedMap(state, adoptionSourcePodUIDs)
	if values == nil {
		values = map[string]any{}
		state[adoptionSourcePodUIDs] = values
	}
	return values
}

func originalSourcePodUIDMap(p *model.Pass) map[string]any {
	state := adoptionState(p)
	values := nestedMap(state, adoptionOriginalSourcePodUIDs)
	if values == nil {
		values = map[string]any{}
		state[adoptionOriginalSourcePodUIDs] = values
	}
	return values
}

func dedicatedUIDMap(p *model.Pass) map[string]any {
	state := adoptionState(p)
	values := nestedMap(state, adoptionDedicatedUIDs)
	if values == nil {
		values = map[string]any{}
		state[adoptionDedicatedUIDs] = values
	}
	return values
}

func serviceUIDMap(p *model.Pass) map[string]any {
	state := adoptionState(p)
	values := nestedMap(state, adoptionServiceUIDs)
	if values == nil {
		values = map[string]any{}
		state[adoptionServiceUIDs] = values
	}
	return values
}

func serviceIPMap(p *model.Pass) map[string]any {
	state := adoptionState(p)
	values := nestedMap(state, adoptionServiceIPs)
	if values == nil {
		values = map[string]any{}
		state[adoptionServiceIPs] = values
	}
	return values
}

func setPhase(p *model.Pass, state checkpointState) {
	adoption := adoptionState(p)
	if state.phase != "" {
		adoption["phase"] = state.phase
	}
	if state.checkpoint != "" {
		adoption["lastCheckpoint"] = state.checkpoint
	}
	if state.reason == "" {
		delete(adoption, "reason")
	} else {
		adoption["reason"] = state.reason
	}
	if state.message == "" {
		delete(adoption, "message")
	} else {
		adoption["message"] = state.message
	}
	syncAdoptionStatus(p)
}

func syncAdoptionStatus(p *model.Pass) {
	if p == nil {
		return
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	state := adoptionState(p)
	status := map[string]any{}
	copyStatusString(status, state, "phase")
	copyStatusString(status, state, "targetVersion")
	copyStatusString(status, state, "sourceImageDigest")
	copyStatusString(status, state, "targetImageDigest")
	copyStatusString(status, state, "reason")
	copyStatusString(status, state, "lastCheckpoint")
	copyStatusString(status, state, "currentMember")
	copyStatusString(status, state, "detectedVersion")
	copyStatusString(status, state, "driftSummary")
	copyStatusString(status, state, "message")
	if p.Installation != nil {
		status["observedGeneration"] = p.Installation.GetGeneration()
	}
	if configImport := nestedMap(state, adoptionConfigImport); len(configImport) > 0 {
		status[adoptionConfigImport] = copyConfigImportStatus(configImport)
	}
	// Preserve the journal while withholding a preview that the current target cannot publish.
	preTransferWithheld := (mapString(state, "reason") == "UnsupportedReleaseProfile" ||
		mapString(state, "reason") == "InvalidConfiguration") &&
		!transferStarted(p) && !mapBool(state, adoptionNetworkWriteStarted)
	if planHash := mapString(state, adoptionPlanHash); planHash != "" &&
		len(nestedMap(state, adoptionPlan)) > 0 && !preTransferWithheld {
		status[adoptionPlanHash] = planHash
	}
	if completed := completedMembers(p); completed != nil {
		values := make([]any, len(completed))
		for i, member := range completed {
			values[i] = member
		}
		status[adoptionCompletedMembers] = values
	}
	if target, ok := mapInt64(state, adoptionSharedReplicasTarget); ok {
		status[adoptionSharedReplicasTarget] = target
	}
	p.Status["adoption"] = status
}

// CompleteAdoptionState moves the frozen adoption preview into LastAdoption
// once when an adopted Installation commits, leaving no duplicate payload in
// the active adoption state.
func CompleteAdoptionState(state *model.State) {
	if state == nil {
		return
	}
	adoption := state.Adoption
	if adoption == nil {
		return
	}
	plan := nestedMap(adoption, adoptionPlan)
	if len(plan) > 0 {
		if state.LastAdoption == nil {
			state.LastAdoption = map[string]any{}
		}
		state.LastAdoption[adoptionPlan] = deepCopyMap(plan)
	}
	if hash := mapString(adoption, adoptionPlanHash); hash != "" {
		if state.LastAdoption == nil {
			state.LastAdoption = map[string]any{}
		}
		if mapString(state.LastAdoption, adoptionPlanHash) == "" {
			state.LastAdoption[adoptionPlanHash] = hash
		}
	}
	delete(adoption, adoptionPlan)
	delete(adoption, adoptionPlanHash)
}

func copyStatusString(target, source map[string]any, key string) {
	if value := mapString(source, key); value != "" {
		target[key] = value
	}
}

func copyConfigImportStatus(source map[string]any) map[string]any {
	out := map[string]any{}
	copyStatusString(out, source, "phase")
	copyStatusString(out, source, "sourceHash")
	copyStatusString(out, source, "configHash")
	if revision, ok := mapInt64(source, "helmRevision"); ok && revision > 0 {
		out["helmRevision"] = revision
	}
	return out
}

func deepCopyMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	out := make(map[string]any, len(source))
	for key, value := range source {
		out[key] = deepCopyValue(value)
	}
	return out
}

func deepCopyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return deepCopyMap(typed)
	case []string:
		return slices.Clone(typed)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = deepCopyValue(item)
		}
		return out
	case []model.Binding:
		out := make([]model.Binding, len(typed))
		for i, binding := range typed {
			out[i] = binding
			out[i].StartupIPs = slices.Clone(binding.StartupIPs)
		}
		return out
	default:
		return value
	}
}

func canonicalHash(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode hash input: %w", err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func driftSummary(values []string) string {
	cleaned := make([]string, 0, len(values))
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	return strings.Join(cleaned, "; ")
}
