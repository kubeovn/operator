package health

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func projectCentralStatus(p *model.Pass, bindings []model.Binding) {
	central := map[string]any{}
	if p.State.Applied != nil && (len(bindings) == 1 || len(bindings) == 3) {
		central["mode"] = model.CentralStatusMode(bindings)
		central["replicas"] = int64(len(bindings))
		nodeIPs := make([]string, 0, len(bindings))
		allValid := true
		for _, binding := range bindings {
			ip := canonicalIP(binding.Address)
			if ip == "" {
				allValid = false
				break
			}
			nodeIPs = append(nodeIPs, ip)
		}
		if allValid {
			central["nodeIps"] = anyStrings(nodeIPs)
		}
	}
	if p.State != nil && p.State.Applied != nil {
		if p.State.Applied.TopologyRevision > 0 {
			central["topologyRevision"] = p.State.Applied.TopologyRevision
		}
		if _, ok := central["nodeIps"]; ok && p.State.Applied.TopologyRevision > 0 {
			central["layout"] = "PerMember"
		}
	}

	nb, sb := summarizeDatabases(bindings, p.Pods, p.Observations)
	central["northboundHealthyMembers"] = int64(nb.healthy)
	central["southboundHealthyMembers"] = int64(sb.healthy)
	if len(nb.leaders) == 1 {
		central["northboundLeader"] = nb.leaders[0]
	}
	if len(sb.leaders) == 1 {
		central["southboundLeader"] = sb.leaders[0]
	}
	p.Status["central"] = central
}

type databaseSummary struct {
	healthy int
	leaders []string
}

func (s databaseSummary) quorum(minimum int) bool {
	return s.healthy >= minimum && len(s.leaders) == 1
}

func summarizeDatabases(bindings []model.Binding, pods map[int]*corev1.Pod, observations map[int]model.Observation) (nb, sb databaseSummary) {
	for slot, binding := range bindings {
		pod, observation := pods[slot], observations[slot]
		if pod == nil || pod.DeletionTimestamp != nil || pod.UID == "" || pod.UID != observation.PodUID ||
			pod.Spec.NodeName != binding.Node || !binding.MatchesPodAddress(pod) {
			continue
		}
		count := func(s *databaseSummary, db model.Database, cid, sid string) {
			if databaseHealthy(db, observation, binding, cid, sid) {
				s.healthy++
				if normalizeRole(db.Role) == "Leader" {
					s.leaders = append(s.leaders, pod.Name)
				}
			}
		}
		count(&nb, observation.NB, binding.NBCID, binding.NBSID)
		count(&sb, observation.SB, binding.SBCID, binding.SBSID)
	}
	return nb, sb
}

// databaseHealthy verifies one database against the committed binding.
func databaseHealthy(db model.Database, observation model.Observation, binding model.Binding, cid, sid string) bool {
	if !db.Connected || observation.StorageID == "" || binding.Standalone != observation.Standalone {
		return false
	}
	if binding.Standalone {
		return !binding.HasRaftIDs() && observation.StorageID == binding.StorageID
	}
	if !db.CaughtUp {
		return false
	}
	role := normalizeRole(db.Role)
	if role != "Leader" && role != "Follower" {
		return false
	}
	// A binding without a recorded storage identity has no value to conflict
	// with, but a missing observation still prevents a healthy verdict.
	if binding.StorageID != "" && observation.StorageID != binding.StorageID {
		return false
	}
	return cid != "" && sid != "" && binding.Address != "" && databaseIdentityMatches(db, cid, sid, binding.Address)
}

func updateMemberStatuses(ctx context.Context, p *model.Pass, snapshot *centralObservation) error {
	if len(p.Members) == 0 {
		return nil
	}
	names := make([]string, 0, len(p.Members))
	for name := range p.Members {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		member := p.Members[name]
		slot, ok := slotForMemberName(name)
		if !ok || member == nil {
			continue
		}
		current, found, err := unstructured.NestedMap(member.Object, "status")
		if err != nil {
			return fmt.Errorf("read %s status: %w", name, err)
		}
		desired, err := desiredMemberStatus(p, slot, member, snapshot, current)
		if err != nil {
			return err
		}
		if found && reflect.DeepEqual(current, desired) {
			continue
		}
		if err := writeMemberStatus(ctx, p, member, desired); err != nil {
			return err
		}
	}
	return nil
}

// PublishCommittedPlacement mirrors a newly saved topology before the
// Installation reports convergence.
func PublishCommittedPlacement(ctx context.Context, p *model.Pass) error {
	for slot, binding := range p.State.Applied.Bindings {
		name := model.SlotName(slot)
		member := p.Members[name]
		if member == nil {
			return fmt.Errorf("publish committed placement: missing OVNCentralMember %s", name)
		}
		current, found, err := unstructured.NestedMap(member.Object, "status")
		if err != nil {
			return fmt.Errorf("read %s status: %w", member.GetName(), err)
		}
		if !found {
			current = map[string]any{}
		}
		projectCommittedPlacement(p, current, binding)
		if err := writeMemberStatus(ctx, p, member, current); err != nil {
			return err
		}
	}
	// Observe counted voters against the previous binding. Publish counts
	// and leaders for the new one only after every member write succeeded.
	projectCentralStatus(p, p.State.Applied.Bindings)
	return nil
}

func writeMemberStatus(ctx context.Context, p *model.Pass, member *unstructured.Unstructured, desired map[string]any) error {
	name := member.GetName()
	live := model.Member()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
		return fmt.Errorf("read %s status: %w", name, err)
	}
	if live.GetUID() != member.GetUID() {
		return fmt.Errorf("read %s status: member UID changed from %q to %q", name, member.GetUID(), live.GetUID())
	}
	status := map[string]any{}
	for key, value := range desired {
		status[key] = cloneMemberStatusValue(value)
	}
	if retainMemberCheckpoint(p, name) {
		if checkpoint, found, err := unstructured.NestedFieldCopy(live.Object, "status", "replacementCheckpoint"); err != nil {
			return fmt.Errorf("read %s status replacementCheckpoint: %w", name, err)
		} else if found && checkpoint != nil {
			status["replacementCheckpoint"] = checkpoint
		}
	} else {
		delete(status, "replacementCheckpoint")
	}
	next := live.DeepCopy()
	if next.GroupVersionKind().Empty() {
		next.SetGroupVersionKind(model.Member().GroupVersionKind())
	}
	next.Object["status"] = status
	if err := p.Client.Status().Update(ctx, next); err != nil {
		return fmt.Errorf("update %s status: %w", name, err)
	}
	*member = *next
	return nil
}

func retainMemberCheckpoint(p *model.Pass, slotName string) bool {
	if p == nil {
		return false
	}
	if p.State != nil && len(p.State.Move) > 0 && asString(p.State.Move["slot"]) == slotName {
		return true
	}
	if reconciliationMoveRefTargets(p.Status, slotName) {
		return true
	}
	if p.Installation != nil {
		if status, ok := p.Installation.Object["status"].(map[string]any); ok && reconciliationMoveRefTargets(status, slotName) {
			return true
		}
	}
	return false
}

func reconciliationMoveRefTargets(status map[string]any, slotName string) bool {
	reconciliation := asMap(status["reconciliation"])
	ref := asMap(reconciliation["moveRef"])
	if len(ref) == 0 {
		return false
	}
	return asString(ref["name"]) == slotName
}

func cloneMemberStatusValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = cloneMemberStatusValue(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = cloneMemberStatusValue(item)
		}
		return out
	default:
		return typed
	}
}

func slotForMemberName(name string) (int, bool) {
	for slot := range 3 {
		if model.SlotName(slot) == name {
			return slot, true
		}
	}
	return 0, false
}

func desiredMemberStatus(
	p *model.Pass,
	slot int,
	member *unstructured.Unstructured,
	snapshot *centralObservation,
	existing map[string]any,
) (map[string]any, error) {
	status := map[string]any{}
	if generation := member.GetGeneration(); generation > 0 {
		status["observedGeneration"] = generation
	}
	var binding model.Binding
	hasBinding := slot < len(snapshot.workingBindings)
	if hasBinding {
		binding = snapshot.workingBindings[slot]
		// Placement fields describe the last committed snapshot. Health and
		// identity checks follow the verified working binding until publication.
		if p.State.Applied != nil && slot < len(snapshot.bindings) {
			projectCommittedPlacement(p, status, snapshot.bindings[slot])
		}
	}
	observation := snapshot.observations[slot]
	pod := snapshot.pods[slot]
	replacement := activeReplacement(p, slot)
	if replacement != nil {
		status["replacement"] = replacement
	}
	if deployment := snapshot.deployments[slot]; deployment != nil && deployment.UID != "" {
		status["workloadRef"] = map[string]any{
			"name": deployment.Name,
			"uid":  string(deployment.UID),
		}
	}
	if nb := observedDatabase(observation.NB); nb != nil {
		status["northbound"] = nb
	}
	if sb := observedDatabase(observation.SB); sb != nil {
		status["southbound"] = sb
	}
	if checkpoint, found := existing["replacementCheckpoint"]; found && checkpoint != nil && retainMemberCheckpoint(p, model.SlotName(slot)) {
		status["replacementCheckpoint"] = cloneMemberStatusValue(checkpoint)
	}

	dbObserved := snapshot.dbObserved[slot]
	recoveryReason, recoveryMessage := memberRecovery(p, slot, binding, pod, observation, dbObserved, replacement)
	desiredNode, _, err := unstructured.NestedString(member.Object, "spec", "nodeName")
	if err != nil {
		return nil, fmt.Errorf("read %s nodeName: %w", member.GetName(), err)
	}
	if recoveryReason == "" && replacement == nil && desiredNode != "" && desiredNode != binding.Node {
		recoveryReason, recoveryMessage = "PlacementPending", "desired Node differs from the committed placement"
	}
	status["phase"] = memberPhase(p, binding, pod, observation, dbObserved, replacement, recoveryReason)
	status["conditions"] = memberConditions(
		p, slot, member, binding, pod, observation, dbObserved,
		snapshot.endpointOK[slot], snapshot.databases[slot], replacement,
		recoveryReason, recoveryMessage, existing,
	)
	return status, nil
}

func projectCommittedPlacement(p *model.Pass, status map[string]any, binding model.Binding) {
	if binding.Node != "" {
		status["currentNode"] = binding.Node
	}
	if binding.NodeUID != "" {
		status["currentNodeUid"] = string(binding.NodeUID)
	}
	if address := canonicalIP(binding.Address); address != "" {
		status["address"] = address
	}
	if strings.HasPrefix(binding.StoragePath, "/") {
		status["storage"] = map[string]any{"type": "HostPath", "path": binding.StoragePath}
	}
	if p.State != nil && p.State.Applied != nil && p.State.Applied.TopologyRevision > 0 {
		status["topologyRevision"] = p.State.Applied.TopologyRevision
	}
}

func observedDatabase(db model.Database) map[string]any {
	if !validUUID(db.CID) || !validUUID(db.SID) {
		return nil
	}
	role := normalizeRole(db.Role)
	if role == "" {
		return nil
	}
	return map[string]any{
		"clusterID": db.CID,
		"serverID":  db.SID,
		"role":      role,
		"connected": db.Connected,
	}
}

func activeReplacement(p *model.Pass, slot int) map[string]any {
	if p == nil || p.State == nil || asString(p.State.Move["slot"]) != model.SlotName(slot) {
		return nil
	}
	return sanitizedReplacement(asMap(p.State.Move["replacement"]))
}

func sanitizedReplacement(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	source := asString(raw["sourceNode"])
	target := asString(raw["targetNode"])
	stage := asString(raw["stage"])
	generation, ok := asInt64(raw["targetGeneration"])
	if source == "" || target == "" || !validReplacementStage(stage) || !ok || generation < 1 {
		return nil
	}
	nb := sanitizedRaftChange(asMap(raw["northbound"]))
	sb := sanitizedRaftChange(asMap(raw["southbound"]))
	if nb == nil || sb == nil {
		return nil
	}
	out := map[string]any{
		"sourceNode":       source,
		"targetNode":       target,
		"targetGeneration": generation,
		"stage":            stage,
		"northbound":       nb,
		"southbound":       sb,
	}
	if nodeUID := asString(raw["targetNodeUid"]); nodeUID != "" {
		out["targetNodeUid"] = nodeUID
	}
	return out
}

func validReplacementStage(stage string) bool {
	switch stage {
	case "Preparing", "StoppingSource", "RemovingOldMember", "JoiningNewMember", "Verifying", "UpdatingEndpoints", "Committing":
		return true
	default:
		return false
	}
}

func sanitizedRaftChange(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	phase := asString(raw["phase"])
	switch phase {
	case "Pending", "Removing", "Removed", "Joining", "CatchingUp", "Ready", "Unknown":
	default:
		return nil
	}
	out := map[string]any{"phase": phase}
	if sid := asString(raw["oldServerID"]); validUUID(sid) {
		out["oldServerID"] = sid
	}
	if sid := asString(raw["newServerID"]); validUUID(sid) {
		out["newServerID"] = sid
	}
	return out
}

func memberRecovery(
	p *model.Pass,
	slot int,
	binding model.Binding,
	pod *corev1.Pod,
	observation model.Observation,
	dbObserved bool,
	replacement map[string]any,
) (string, string) {
	if explicitRecoveryRequired(p, slot) {
		return "RecoveryRequired", "recorded Central transition requires administrator verification"
	}
	if !dbObserved || pod == nil {
		return "", ""
	}
	if observation.StorageID != "" && binding.Standalone != observation.Standalone {
		return "CentralIdentityMismatch", "NB/SB storage model differs from the recorded binding"
	}
	if replacement != nil {
		if binding.NBCID != "" && observation.NB.CID != "" && !sameID(observation.NB.CID, binding.NBCID) {
			return "CentralIdentityMismatch", "Northbound CID differs from the committed binding during replacement"
		}
		if binding.SBCID != "" && observation.SB.CID != "" && !sameID(observation.SB.CID, binding.SBCID) {
			return "CentralIdentityMismatch", "Southbound CID differs from the committed binding during replacement"
		}
		if observation.StorageID != "" && !storageIdentityAllowed(p, slot, binding, observation.StorageID) {
			return "StorageIdentityMismatch", "observed host storage identity differs from the committed or target binding"
		}
		return "", ""
	}
	if observation.NB.CID != "" && observation.NB.SID != "" && !databaseIdentityMatches(observation.NB, binding.NBCID, binding.NBSID, binding.Address) {
		return "CentralIdentityMismatch", "Northbound CID, SID or address differs from the committed binding"
	}
	if observation.SB.CID != "" && observation.SB.SID != "" && !databaseIdentityMatches(observation.SB, binding.SBCID, binding.SBSID, binding.Address) {
		return "CentralIdentityMismatch", "Southbound CID, SID or address differs from the committed binding"
	}
	if observation.StorageID != "" && !storageIdentityAllowed(p, slot, binding, observation.StorageID) {
		return "StorageIdentityMismatch", "observed host storage identity differs from the committed binding"
	}
	return "", ""
}

func explicitRecoveryRequired(p *model.Pass, slot int) bool {
	if p == nil || p.State == nil || asString(p.State.Move["slot"]) != model.SlotName(slot) {
		return false
	}
	if asBool(p.State.Move["recoveryRequired"]) {
		return true
	}
	for _, key := range []string{"stage", "phase", "reason"} {
		if asString(p.State.Move[key]) == "RecoveryRequired" {
			return true
		}
	}
	return false
}

func databaseIdentityMatches(db model.Database, cid, sid, address string) bool {
	if !validUUID(db.CID) || !validUUID(db.SID) {
		return false
	}
	if cid != "" && !sameID(db.CID, cid) {
		return false
	}
	if sid != "" && !sameID(db.SID, sid) {
		return false
	}
	if address != "" {
		for id, mapped := range db.Members {
			if sameID(id, db.SID) {
				return sameIP(mapped, address)
			}
		}
		return false
	}
	return true
}

func storageIdentityAllowed(p *model.Pass, slot int, binding model.Binding, observed string) bool {
	// Only compare identities when both sides exist. Missing evidence is
	// reported as StorageNotObserved by the caller rather than as a conflict.
	if observed == "" || binding.StorageID == "" {
		return true
	}
	if observed == binding.StorageID {
		return true
	}
	if p == nil || p.State == nil || asString(p.State.Move["slot"]) != model.SlotName(slot) {
		return false
	}
	if p.State.Applied != nil && slot < len(p.State.Applied.Bindings) {
		committed := p.State.Applied.Bindings[slot].StorageID
		if committed != "" && observed == committed {
			return true
		}
	}
	target := asString(p.State.Move["targetStorageId"])
	return target != "" && observed == target
}

func memberPhase(
	p *model.Pass,
	binding model.Binding,
	pod *corev1.Pod,
	observation model.Observation,
	dbObserved bool,
	replacement map[string]any,
	recoveryReason string,
) string {
	if recoveryReason == "PlacementPending" {
		return "Pending"
	}
	if replacement != nil && recoveryReason == "" {
		return "Replacing"
	}
	if recoveryReason != "" {
		return "RecoveryRequired"
	}
	if dbObserved && observation.NB.Connected && observation.SB.Connected {
		if memberReady(binding, pod, observation) {
			return "Ready"
		}
		return "Joining"
	}
	if pod != nil || p.State.Applied != nil {
		return "Unavailable"
	}
	return "Pending"
}

func memberReady(binding model.Binding, pod *corev1.Pod, observation model.Observation) bool {
	if pod == nil || pod.UID == "" || observation.PodUID != pod.UID || !podReady(pod) || !observation.Ready || !observation.Endpoints || !observation.Clients || !observation.Synced {
		return false
	}
	if !databaseHealthy(observation.NB, observation, binding, binding.NBCID, binding.NBSID) ||
		!databaseHealthy(observation.SB, observation, binding, binding.SBCID, binding.SBSID) {
		return false
	}
	if binding.Node != "" && pod.Spec.NodeName != binding.Node {
		return false
	}
	if binding.Address != "" && !binding.MatchesPodAddress(pod) {
		return false
	}
	return true
}

func memberConditions(
	p *model.Pass,
	slot int,
	member *unstructured.Unstructured,
	binding model.Binding,
	pod *corev1.Pod,
	observation model.Observation,
	dbObserved bool,
	endpoints bool,
	dbErr error,
	replacement map[string]any,
	recoveryReason, recoveryMessage string,
	existing map[string]any,
) []any {
	now := p.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	generation := member.GetGeneration()
	storageOK, storageReason, storageMessage := storageCondition(p, slot, binding, observation, dbObserved, replacement)
	nbOK, nbReason, nbMessage := databaseCondition("Northbound", observation.NB, binding.NBCID, binding.NBSID, binding, dbObserved, observation.Standalone, replacement)
	sbOK, sbReason, sbMessage := databaseCondition("Southbound", observation.SB, binding.SBCID, binding.SBSID, binding, dbObserved, observation.Standalone, replacement)
	if dbErr != nil {
		nbOK, sbOK = false, false
		nbReason, sbReason = "NorthboundObservationFailed", "SouthboundObservationFailed"
		nbMessage = "database observation failed: " + redactError(dbErr.Error())
		sbMessage = nbMessage
	}
	readyOK, readyReason, readyMessage := readyCondition(
		binding, pod, observation, endpoints, replacement, recoveryReason, recoveryMessage,
		storageOK, storageReason, storageMessage, nbOK, nbReason, nbMessage, sbOK, sbReason, sbMessage,
	)
	values := []struct {
		kind, status, reason, message string
	}{
		{"StorageReady", conditionStatus(storageOK), storageReason, storageMessage},
		{"NorthboundReady", conditionStatus(nbOK), nbReason, nbMessage},
		{"SouthboundReady", conditionStatus(sbOK), sbReason, sbMessage},
		{"Ready", conditionStatus(readyOK), readyReason, readyMessage},
	}
	conditions := make([]any, 0, len(values))
	for _, value := range values {
		if !dbObserved && value.kind != "Ready" || strings.HasSuffix(value.reason, "NotObserved") {
			value.status = "Unknown"
		}
		item := map[string]any{
			"type":               value.kind,
			"status":             value.status,
			"reason":             value.reason,
			"message":            value.message,
			"lastTransitionTime": now.UTC().Format(time.RFC3339),
		}
		if generation > 0 {
			item["observedGeneration"] = generation
		}
		if previous := previousTransitionTime(existing, value.kind, value.status); previous != "" {
			item["lastTransitionTime"] = previous
		}
		conditions = append(conditions, item)
	}
	return conditions
}

func storageCondition(
	p *model.Pass,
	slot int,
	binding model.Binding,
	observation model.Observation,
	dbObserved bool,
	replacement map[string]any,
) (bool, string, string) {
	if !dbObserved || observation.StorageID == "" {
		return false, "StorageNotObserved", "Central storage identity is not observed"
	}
	if !storageIdentityAllowed(p, slot, binding, observation.StorageID) {
		if replacement != nil {
			return false, "StorageIdentityMismatch", "observed storage identity differs from the committed or target binding"
		}
		return false, "StorageIdentityMismatch", "observed storage identity differs from the committed binding"
	}
	return true, "StorageVerified", "Central storage identity is verified"
}

func databaseCondition(
	label string,
	db model.Database,
	cid, sid string,
	binding model.Binding,
	dbObserved, standalone bool,
	replacement map[string]any,
) (bool, string, string) {
	if dbObserved && standalone != binding.Standalone {
		return false, label + "IdentityMismatch", label + " storage model differs from the recorded binding"
	}
	if dbObserved && standalone {
		if !db.Connected {
			return false, label + "Unavailable", label + " standalone database storage is unhealthy"
		}
		return true, label + "Ready", label + " standalone database storage is healthy"
	}
	address := binding.Address
	if !dbObserved || db.CID == "" || db.SID == "" {
		return false, label + "NotObserved", label + " database identity is not observed"
	}
	if replacement == nil {
		if cid == "" || sid == "" || address == "" {
			return false, label + "BindingPending", label + " voter identity is not bound yet"
		}
		if !databaseIdentityMatches(db, cid, sid, address) {
			return false, label + "IdentityMismatch", label + " identity differs from the committed binding"
		}
	} else if cid != "" && !sameID(db.CID, cid) {
		return false, label + "IdentityMismatch", label + " cluster ID differs from the committed binding"
	}
	if !db.Connected {
		return false, label + "Disconnected", label + " voter is not connected to its Raft group"
	}
	if !db.CaughtUp {
		return false, label + "NotCaughtUp", label + " voter has not caught up with its Raft group"
	}
	role := normalizeRole(db.Role)
	if role != "Leader" && role != "Follower" {
		return false, label + "NotParticipating", label + " voter is not a participating leader or follower"
	}
	return true, label + "Ready", label + " voter is connected and caught up"
}

func readyCondition(
	binding model.Binding,
	pod *corev1.Pod,
	observation model.Observation,
	endpoints bool,
	replacement map[string]any,
	recoveryReason, recoveryMessage string,
	storageOK bool, storageReason, storageMessage string,
	nbOK bool, nbReason, nbMessage string,
	sbOK bool, sbReason, sbMessage string,
) (bool, string, string) {
	if recoveryReason != "" {
		return false, recoveryReason, recoveryMessage
	}
	if replacement != nil {
		return false, "ReplacementInProgress", "approved member replacement has not committed"
	}
	if pod == nil {
		return false, "PodMissing", "Central Pod is not observed"
	}
	if !podReady(pod) {
		return false, "PodNotReady", "Central Pod is not Ready"
	}
	if binding.Node != "" && pod.Spec.NodeName != binding.Node {
		return false, "NodeMismatch", "Central Pod is not running on the committed Node"
	}
	if binding.Address != "" && !binding.MatchesPodAddress(pod) {
		return false, "AddressMismatch", "Central Pod address differs from the committed binding"
	}
	if !endpoints || !observation.Endpoints {
		return false, "ServiceBackendNotReady", "member Service does not have one Ready backend for both database ports"
	}
	if !storageOK {
		return false, storageReason, storageMessage
	}
	if !nbOK {
		return false, nbReason, nbMessage
	}
	if !sbOK {
		return false, sbReason, sbMessage
	}
	if !observation.Ready {
		return false, "DatabaseNotReady", "local NB or SB readiness check failed"
	}
	if !observation.Clients {
		return false, "DatabaseClientDisconnected", "database client connection through the member Service is not established"
	}
	if !observation.Synced {
		return false, "DatabaseNotSynchronized", "database replication has not synchronized"
	}
	return true, "Ready", "Central member is ready and both database clients are connected"
}

func conditionStatus(ok bool) string {
	if ok {
		return "True"
	}
	return "False"
}

func previousTransitionTime(status map[string]any, conditionType, currentStatus string) string {
	for _, item := range asSlice(status["conditions"]) {
		condition := asMap(item)
		if asString(condition["type"]) != conditionType || asString(condition["status"]) != currentStatus {
			continue
		}
		if value := asString(condition["lastTransitionTime"]); value != "" {
			return value
		}
	}
	return ""
}
