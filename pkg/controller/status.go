package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func section(parent map[string]any, key string) map[string]any {
	m, ok := parent[key].(map[string]any)
	if !ok {
		m = map[string]any{}
		parent[key] = m
	}
	return m
}

func pauseRelease(p *model.Pass) {
	record := section(p.Status, "upgrade")
	target := p.Bundle.Version
	if issued := p.State.Release; issued != nil {
		target = issued.Version
	}
	// A staged target has no issued checkpoint. Keep the prior completion
	// only in the durable history until the target is resumed or withdrawn.
	if p.State.Release == nil || record["phase"] == "Completed" {
		record = map[string]any{}
		p.Status["upgrade"] = record
	}
	record["fromVersion"], record["toVersion"] = p.State.Applied.Bundle.Version, target
	record["phase"] = "Paused"
	record["reason"] = "UpgradePaused"
	record["message"] = "Keeping installed release while component version changes are paused"
	record["observedGeneration"] = p.Installation.GetGeneration()
}

func startUpgrade(p *model.Pass) {
	u := section(p.Status, "upgrade")
	// Topology can commit independently while a release is paused. Only a
	// completed version change starts a new cycle for the same version pair.
	previous := str(p.State.Upgrade, "completed", "attemptId")
	id := hash([]any{p.UID, previous, p.State.Applied.Bundle.Version, p.Bundle.Version})
	if u["attemptId"] != id {
		u = map[string]any{
			"attemptId": id, "startedTime": p.Now.Format(time.RFC3339),
			"fromVersion": p.State.Applied.Bundle.Version, "toVersion": p.Bundle.Version,
		}
		p.Status["upgrade"] = u
	}
	u["observedGeneration"] = p.Installation.GetGeneration()
	const stage = "VersionPinning"
	u["phase"] = stage
	delete(u, "reason")
	delete(u, "message")
	u["checkpoint"] = map[string]any{"stage": stage, "step": stage, "state": "Pending", "target": p.Bundle.Version}
}

func mergeProgress(p *model.Pass, central, ready model.Result) model.Result {
	res := ready
	if ready.Done || !central.Done && (ready.Reason == "" || fault(central.Reason) && !fault(ready.Reason)) {
		res = central
	}
	if !central.Done && !ready.Done && central.Message != "" && ready.Message != "" && central.Message != ready.Message {
		res.Message = central.Message + " " + ready.Message
	}
	res.Done = false
	res.Changed = central.Changed || ready.Changed
	if central.After > 0 && (res.After == 0 || res.After > central.After) {
		res.After = central.After
	}
	if ready.After > 0 && (res.After == 0 || res.After > ready.After) {
		res.After = ready.After
	}
	if p.State.Applied != nil && str(p.Status, "upgrade", "phase") != "Paused" {
		u := section(p.Status, "upgrade")
		if u["attemptId"] != nil && u["phase"] != "Completed" {
			stage := "ApplyingComponents"
			if !central.Done {
				stage = "CentralUpgrade"
			}
			u["phase"] = stage
			u["checkpoint"] = map[string]any{"stage": stage, "step": stage, "state": "Pending", "target": p.State.ActiveSlot}
			u["reason"], u["message"] = res.Reason, res.Message
		}
	}
	return res
}

func commit(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	if p.State.Pending != nil || p.State.ActiveSlot != "" || len(p.State.Move) > 0 {
		return model.Result{Reason: "TopologyTransition"}, nil
	}
	old := p.State.Applied
	snapshot := &model.Snapshot{
		Revision: 1, TopologyRevision: 1, Config: p.Config, ConfigHash: hash(p.Config),
		Bundle: p.Bundle, Bindings: slices.Clone(p.State.Bindings), CompletedAt: p.Now, Generation: p.Installation.GetGeneration(),
	}
	if old != nil {
		snapshot.Revision = old.Revision
		snapshot.TopologyRevision = old.TopologyRevision
		if topologyChanged(old.Bindings, snapshot.Bindings) {
			snapshot.TopologyRevision++
		}
		// A tag-only rollout commits the exact deployed image without an upgrade entry.
		if old.ConfigHash == snapshot.ConfigHash && old.Bundle.Version == snapshot.Bundle.Version && snapshot.TopologyRevision == old.TopologyRevision {
			projectSnapshot(p)
			return model.Result{Done: true}, nil
		}
		snapshot.Revision++
	}
	if adopting(p) {
		commitAdoption(p, len(snapshot.Bindings))
	}
	p.State.Applied = snapshot
	if old != nil && !model.SameComponentVersion(old.Bundle.Version, snapshot.Bundle.Version) {
		u := section(p.Status, "upgrade")
		u["phase"] = "Completed"
		u["completedTime"] = p.Now.Format(time.RFC3339)
		u["checkpoint"] = map[string]any{"stage": "PostVerification", "step": "Commit", "state": "Applied", "observation": snapshot.ConfigHash}
		delete(u, "reason")
		delete(u, "message")
		p.State.Upgrade["completed"] = runtime.DeepCopyJSON(u)
	}
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if old == nil || old.TopologyRevision != snapshot.TopologyRevision {
		if err := health.PublishCommittedPlacement(ctx, p); err != nil {
			return model.Result{}, err
		}
	}
	projectSnapshot(p)
	return model.Result{Done: true, Changed: true}, nil
}

func memberNames(n int) []any {
	out := make([]any, n)
	for i := range n {
		out[i] = model.SlotName(i)
	}
	return out
}

func topologyChanged(a, b []model.Binding) bool {
	return !slices.EqualFunc(a, b, func(x, y model.Binding) bool {
		return x.NodeUID == y.NodeUID && x.Node == y.Node && x.Address == y.Address && x.Standalone == y.Standalone &&
			strings.EqualFold(x.NBCID, y.NBCID) && strings.EqualFold(x.SBCID, y.SBCID) &&
			strings.EqualFold(x.NBSID, y.NBSID) && strings.EqualFold(x.SBSID, y.SBSID)
	})
}

func projectSnapshot(p *model.Pass) {
	if p == nil || p.State == nil {
		return
	}
	snap := p.State.Applied
	if snap == nil {
		return
	}
	s := p.Status
	s["currentVersion"] = snap.Bundle.Version
	s["appliedRevision"], s["appliedConfigHash"] = snap.Revision, snap.ConfigHash
	c := section(s, "central")
	c["layout"], c["mode"], c["replicas"], c["topologyRevision"] = "PerMember", model.CentralStatusMode(snap.Bindings), int64(len(snap.Bindings)), snap.TopologyRevision
	ips := make([]any, len(snap.Bindings))
	for i, b := range snap.Bindings {
		ips[i] = b.Address
	}
	c["nodeIps"] = ips
	if p.State.Adopted {
		s["adoption"] = adoptionStatus(p.State.LastAdoption)
	} else {
		b := section(s, "bootstrap")
		b["phase"] = "Completed"
		delete(b, "reason")
		delete(b, "message")
	}
	if s["upgrade"] == nil {
		s["upgrade"] = map[string]any{"phase": "Idle"}
	}
	if p.State.Release != nil || !p.Managed && snap.Bundle.Version != p.Bundle.Version {
		return
	}
	// A staged target has no issued release. Rebuild the last outcome before
	// admission so revoking downgrade approval cannot leave a stale pause.
	completed, _ := p.State.Upgrade["completed"].(map[string]any)
	if completed["phase"] == "Completed" && model.SameComponentVersion(str(completed, "toVersion"), snap.Bundle.Version) {
		s["upgrade"] = runtime.DeepCopyJSON(completed)
	} else if updating(p) || str(s, "upgrade", "phase") == "Paused" {
		s["upgrade"] = map[string]any{"phase": "Idle"}
	}
}

func copyFields(src map[string]any, fields ...string) map[string]any {
	out := map[string]any{}
	for _, field := range fields {
		if v, ok := src[field]; ok {
			out[field] = runtime.DeepCopyJSONValue(v)
		}
	}
	return out
}

// Only project fields declared by the Installation status schema. The source
// coordinates and ServiceAccount pull-secret mapping stay in reconciliation
// state.
func adoptionStatus(src map[string]any) map[string]any {
	out := copyFields(src, "phase", "targetVersion",
		"observedGeneration", "reason", "lastCheckpoint", "sharedReplicasTarget", "currentMember",
		"completedMembers", "detectedVersion", "driftSummary", "message", "planHash")
	if digest := str(src, "sourceImageDigest"); digest != "" {
		out["sourceImageDigest"] = digest
	}
	if imp, ok := src["configImport"].(map[string]any); ok {
		out["configImport"] = copyFields(imp, "phase", "helmRevision", "sourceHash", "configHash")
	}
	return out
}

func commitAdoption(p *model.Pass, count int) {
	state := p.State
	history := runtime.DeepCopyJSON(state.Adoption)
	if history == nil {
		history = map[string]any{}
	}
	for k, v := range adoptionStatus(section(p.Status, "adoption")) {
		if _, exists := history[k]; !exists {
			history[k] = v
		}
	}
	history["targetVersion"] = p.Bundle.Version
	history["phase"], history["lastCheckpoint"] = "Adopted", "Committed"
	history["observedGeneration"] = p.Installation.GetGeneration()
	history["sharedReplicasTarget"], history["completedMembers"] = int64(0), memberNames(count)
	delete(history, "reason")
	delete(history, "currentMember")
	delete(history, "message")
	if str(history, "releaseName") != "" && str(history, "releaseNamespace") != "" && !adoptionMatches(p) {
		history["message"] = str(p.Status, "adoption", "message")
	}
	// Preserve only the historical evidence, not transient migration artifacts.
	state.LastAdoption = adoptionStatus(history)
	for k, v := range copyFields(history, "releaseName", "releaseNamespace", "workloadNamespace",
		"helmRevision", "sourceHash", "configHash", "accountPullSecrets") {
		state.LastAdoption[k] = v
	}
	adoption.CompleteAdoptionState(state)
	state.Adopted = true
	state.Adoption = map[string]any{}
	state.SharedTemplate, state.Inputs = nil, nil
	clear(state.Source)
	delete(state.Progress, "central-migration")
}

func adoptionMatches(p *model.Pass) bool {
	source := p.State.LastAdoption
	if str(source, "releaseName") == "" {
		source = p.State.Adoption
	}
	name, ns := str(source, "releaseName"), str(source, "releaseNamespace")
	request, _, _ := unstructured.NestedMap(p.Installation.Object, "spec", "adoption")
	mode, editedName, editedNS := str(request, "mode"), str(request, "releaseName"), str(request, "releaseNamespace")
	if name == "" || ns == "" {
		return false
	}
	if mode == "Adopt" && name == editedName && ns == editedNS {
		return true
	}
	if !p.State.Adopted || editedName != "" || editedNS != "" || mode == "Adopt" {
		section(p.Status, "adoption")["message"] = fmt.Sprintf("Ignoring spec.adoption edit (mode=%s, releaseNamespace=%s, releaseName=%s). Active source is %s/%s.", mode, editedNS, editedName, ns, name)
	}
	return false
}

func clearAdoption(ctx context.Context, p *model.Pass) (model.Result, error) {
	if !adoptionMatches(p) {
		return model.Result{}, nil
	}
	obj := p.Installation.DeepCopy()
	if err := unstructured.SetNestedMap(obj.Object, map[string]any{"mode": "Disabled"}, "spec", "adoption"); err != nil {
		return model.Result{}, err
	}
	if err := p.Client.Update(ctx, obj); err != nil {
		return model.Result{}, err
	}
	// The status subresource update in finish must use the new resourceVersion.
	*p.Installation = *obj
	return model.Result{Changed: true}, nil
}

func (r *Reconciler) finish(ctx context.Context, w *writer, res model.Result, stepErr error) (reconcile.Result, error) {
	if w == nil || w.Pass == nil {
		return reconcile.Result{}, stepErr
	}
	p := w.Pass
	if p.State == nil {
		p.State = model.NewState(p.UID)
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	if p.Installation == nil {
		return reconcile.Result{}, errors.Join(stepErr, errors.New("reconciliation pass has no installation"))
	}
	if p.Installation.GetDeletionTimestamp() != nil && res.Done && stepErr == nil &&
		p.State.Pending == nil && res.Reason != "CleanupBlocked" && str(p.Status, "uninstall", "phase") != "Blocked" {
		if controllerutil.RemoveFinalizer(p.Installation, model.Finalizer) {
			return reconcile.Result{}, p.Client.Update(ctx, p.Installation)
		}
		return reconcile.Result{}, nil
	}
	if stepErr != nil {
		if res.Reason == "" {
			res.Reason = "ReconcileFailed"
		}
		if res.Message == "" {
			res.Message = stepErr.Error()
		}
	}
	if stepErr == nil && p.State != nil && p.State.Applied != nil && !res.Changed {
		observeCommitted(ctx, w, &res)
	}
	if stepErr == nil && p.Managed && w.store != nil &&
		(w.store.Exists || w.seedInitialCheckpoint) && p.Installation.GetDeletionTimestamp() == nil {
		if err := w.Save(ctx); err != nil {
			return reconcile.Result{}, err
		}
	}
	s := p.Status
	for key, value := range map[string]string{
		"operatorVersion": r.bundle.OperatorVersion,
		"desiredVersion":  r.bundle.Version,
	} {
		if stepErr != nil && res.Reason == "RecoveryRequired" {
			if _, exists := s[key]; exists {
				continue
			}
		}
		s[key] = value
	}
	s["observedGeneration"] = p.Installation.GetGeneration()
	report(p, res, stepErr)
	syncDurableReconciliation(p)
	if !reflect.DeepEqual(p.Installation.Object["status"], s) {
		obj := p.Installation.DeepCopy()
		obj.Object["status"] = s
		if err := p.Client.Status().Update(ctx, obj); err != nil {
			return reconcile.Result{}, errors.Join(stepErr, err)
		}
		*p.Installation = *obj
	}
	w.durableCheckpoints = snapshotCheckpointStatus(p.Status)
	if res.Changed {
		return reconcile.Result{RequeueAfter: time.Millisecond}, stepErr
	}
	// A leader change, lost quorum or successful Raft catch-up may not cause
	// any Kubernetes event. Audit that state even when the Pod is unchanged.
	if len(p.Bindings) > 0 && (res.After == 0 || res.After > 30*time.Second) {
		res.After = 30 * time.Second
	}
	return reconcile.Result{RequeueAfter: res.After}, stepErr
}

var managedStatusFields = map[string]bool{
	"observedGeneration": true,
	"operatorVersion":    true,
	"desiredVersion":     true,
	"currentVersion":     true,
	"appliedRevision":    true,
	"bootstrap":          true,
	"appliedConfigHash":  true,
	"adoption":           true,
	"central":            true,
	"tls":                true,
	"upgrade":            true,
	"components":         true,
	"conditions":         true,
	"uninstall":          true,
	"reconciliation":     true,
}

// syncDurableReconciliation keeps the status being written anchored to the
// last acknowledged Installation checkpoint and retains unrelated status keys.
func syncDurableReconciliation(p *model.Pass) {
	if p == nil || p.Installation == nil || p.Status == nil {
		return
	}
	live, found, err := unstructured.NestedMap(p.Installation.Object, "status")
	if err != nil {
		return
	}
	if found {
		for key, value := range live {
			if managedStatusFields[key] {
				continue
			}
			if _, exists := p.Status[key]; !exists {
				p.Status[key] = cloneStatusValue(value)
			}
		}
		if reconciliation, ok := live["reconciliation"]; ok && reconciliation != nil {
			p.Status["reconciliation"] = cloneStatusValue(reconciliation)
			return
		}
	}
	delete(p.Status, "reconciliation")
}

func report(p *model.Pass, res model.Result, stepErr error) {
	if p == nil || p.Installation == nil {
		return
	}
	if p.State == nil {
		p.State = model.NewState(p.UID)
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	s := p.Status
	if p.Managed && p.Paused && p.State.Pending != nil && p.Installation.GetDeletionTimestamp() == nil {
		if adopting(p) {
			a := section(s, "adoption")
			a["reason"], a["message"] = "UpgradePausePending", res.Message
		} else if p.ReleasePaused() {
			pauseRelease(p)
			u := section(s, "upgrade")
			u["phase"], u["reason"], u["message"] = "ApplyingComponents", "UpgradePausePending", res.Message
		}
	}
	if p.State.Adopted || p.State.Adoption["transferStarted"] == true {
		adoptionMatches(p)
	}
	if a, ok := s["adoption"].(map[string]any); ok {
		s["adoption"] = adoptionStatus(a)
	}
	reason := res.Reason
	if reason == "" {
		reason = "Reconciling"
		if res.Done {
			reason = "AsExpected"
		}
	}
	degraded := stepErr != nil || fault(reason)
	committed := p.State.Applied != nil && p.Installation.GetDeletionTimestamp() == nil
	observed := observationsComplete(p)
	dbFailure, dbMessage := "CentralQuorumLost", "NB or SB does not have a verified quorum."
	if model.Standalone(p.Bindings) {
		dbFailure, dbMessage = "CentralDatabaseUnavailable", "Standalone NB or SB is unavailable."
	}
	dbReady := observed && databasesAvailable(p) && reason != dbFailure
	available := committed && coreAvailable(p) && dbReady
	transition := p.State.ActiveSlot != "" || len(p.State.Move) != 0 || model.AdoptionUnsettled(p.State.Adoption)
	topology := committed && !transition && topologyMatches(p)
	observedTopology := committed && !transition && len(p.State.Applied.Bindings) > 0 &&
		len(p.Bindings) == len(p.State.Applied.Bindings) && observed
	identityConflict := observedTopology && !topology && topologyConflict(p)
	if committed && observed && !dbReady {
		if detail := health.RaftQuorumProblem(p, p.Bindings); detail != "" {
			dbMessage = detail
		}
		if !degraded {
			reason = dbFailure
		}
		degraded = true
		res.Message = appendStatusMessage(res.Message, dbMessage)
	}
	if p.State.Applied == nil && p.Managed && !adopting(p) && p.Installation.GetDeletionTimestamp() == nil {
		b := section(s, "bootstrap")
		if degraded || reason == "InsufficientCentralNodes" {
			b["phase"] = "Blocked"
			if reason == "RecoveryRequired" {
				b["phase"] = reason
			}
			b["reason"], b["message"] = reason, res.Message
		} else if b["operandWriteStarted"] == true {
			b["phase"] = "Applying"
			b["reason"], b["message"] = reason, res.Message
		}
	}
	if identityConflict {
		if !degraded {
			reason = "CentralIdentityMismatch"
		}
		degraded = true
		res.Message = appendStatusMessage(res.Message, "Live Central placement, hostPath or database identity differs from the committed binding.")
	}
	plannedInterruption := committed && observed && p.Managed && stepErr == nil && !res.Done &&
		reason == dbFailure && plannedSingleRestart(p)
	// Admission may block a resumed release before startUpgrade refreshes
	// its phase. Keep the issued checkpoint and report the current blocker.
	activeUpgrade := updating(p) && str(s, "upgrade", "reason") != "UpgradePausePending" ||
		p.State.Release != nil && !p.Paused
	if committed && p.Managed && degraded && activeUpgrade && !plannedInterruption {
		u := section(s, "upgrade")
		u["observedGeneration"] = p.Installation.GetGeneration()
		u["phase"], u["reason"], u["message"] = "Failed", "UpgradeFailed", res.Message
		if reason == "RecoveryRequired" {
			u["phase"], u["reason"] = "ManualRecoveryRequired", reason
		}
	}
	held := res.Reason == "UpgradePaused" || str(s, "upgrade", "phase") == "Paused" && p.Paused && res.Done
	releaseOpen := p.State.Release != nil && str(s, "upgrade", "phase") != "Paused" && str(s, "adoption", "phase") != "Paused"
	// A workload fault may replace the pending reason during adoption.
	unsettled := p.State.Pending != nil || transition || p.RolloutPending || res.Reason == "ReconciliationPausePending" ||
		!p.Managed && !res.Done && verifyingAdoption(p) || releaseOpen || updating(p)
	handoff := res.Done && res.Reason == "ReconciliationPaused" && p.State.Pending == nil && len(p.State.Move) == 0 && !model.AdoptionUnsettled(p.State.Adoption)
	paused := !p.Managed && (!unsettled || handoff) && stepErr == nil
	availableReason, availableMessage := reason, res.Message
	switch {
	case committed && !observed:
		availableReason = "ObservationPending"
		availableMessage = "Live core workload and Central health has not been fully observed."
		conditionState(p, "Available", "Unknown", availableReason, availableMessage)
	case committed && available:
		availableReason = "AsExpected"
		availableMessage = "Core Kube-OVN workloads and both Central databases are available."
		condition(p, "Available", true, availableReason, availableMessage)
	case committed && !dbReady:
		availableReason, availableMessage = dbFailure, dbMessage
		condition(p, "Available", false, availableReason, availableMessage)
	default:
		condition(p, "Available", available, availableReason, availableMessage)
	}
	condition(p, "Progressing", p.Managed && (!res.Done || unsettled) && (!degraded || plannedInterruption) && !held, reason, res.Message)
	condition(p, "Degraded", degraded, reason, res.Message)
	condition(p, "Upgradeable", available && !degraded && p.Managed && topology && !unsettled && !held, reason, res.Message)
	pauseReason := reason
	if paused {
		pauseReason = "ReconciliationPaused"
	} else if !p.Managed && unsettled && !degraded {
		pauseReason = "ReconciliationPausePending"
	}
	condition(p, "ReconciliationPaused", paused, pauseReason, res.Message)
	switch {
	case transition:
		condition(p, "CentralTopologyConsistent", false, "TopologyTransition", res.Message)
	case !committed:
		condition(p, "CentralTopologyConsistent", false, reason, res.Message)
	case !observedTopology:
		conditionState(p, "CentralTopologyConsistent", "Unknown", "TopologyNotObserved", "Live Central placement and NB/SB identities have not been fully observed.")
	case topology:
		condition(p, "CentralTopologyConsistent", true, "TopologyObserved", "Live Central placement and NB/SB identities match the committed bindings.")
	case identityConflict:
		condition(p, "CentralTopologyConsistent", false, "CentralIdentityMismatch", "Live Central placement, hostPath or database identity differs from the committed binding.")
	default:
		conditionState(p, "CentralTopologyConsistent", "Unknown", "TopologyNotObserved", "Live Central placement and NB/SB identities do not contain sufficient verified evidence.")
	}
	projectVersionWarning(p, res.Message)
}

// A planned single-replica update interrupts both databases while the new
// Pod starts. Do not excuse placement or identity conflicts during this wait.
func plannedSingleRestart(p *model.Pass) bool {
	return p.State.Applied != nil && p.State.ActiveSlot == model.SlotName(0) &&
		len(p.Bindings) == 1 && len(p.State.Applied.Bindings) == 1 &&
		!topologyChanged(p.State.Applied.Bindings, p.Bindings) && !topologyConflict(p)
}

func updating(p *model.Pass) bool {
	switch str(p.Status, "upgrade", "phase") {
	case "VersionPinning", "ApplyingComponents", "CentralUpgrade", "PostVerification", "ManualRecoveryRequired", "Failed":
		return true
	}
	return false
}

func coreAvailable(p *model.Pass) bool {
	components, _, _ := unstructured.NestedSlice(p.Status, "components")
	controller, cni := false, false
	ovsDesired, ovsReady := int64(0), true
	for _, component := range components {
		c, _ := component.(map[string]any)
		desired, _, _ := unstructured.NestedInt64(c, "desired")
		ready, _, _ := unstructured.NestedInt64(c, "ready")
		switch c["name"] {
		case "kube-ovn-controller":
			controller = ready > 0
		case "ovs-ovn", "ovs-ovn-dpdk":
			if desired > 0 {
				ovsDesired += desired
				ovsReady = ovsReady && ready >= desired
			}
		case "kube-ovn-cni":
			cni = desired > 0 && ready >= desired
		}
	}
	return controller && ovsDesired > 0 && ovsReady && cni
}

func databasesAvailable(p *model.Pass) bool {
	if model.Standalone(p.Bindings) {
		b, o, pod := p.Bindings[0], p.Observations[0], p.Pods[0]
		return pod != nil && pod.DeletionTimestamp == nil && o.PodUID != "" && o.PodUID == pod.UID &&
			pod.Spec.NodeName == b.Node && b.MatchesPodAddress(pod) && o.StandaloneHealthy(b) && o.Ready && o.Endpoints && o.Clients
	}
	nb, sb, nbLeaders, sbLeaders := 0, 0, 0, 0
	for i, o := range p.Observations {
		if i < 0 || i >= len(p.Bindings) {
			continue
		}
		b := p.Bindings[i]
		pod := p.Pods[i]
		if pod == nil || o.PodUID == "" || o.PodUID != pod.UID || pod.DeletionTimestamp != nil ||
			pod.Spec.NodeName != b.Node || !b.MatchesPodAddress(pod) || !b.MatchesStoragePath(o.StoragePath) || o.Standalone {
			continue
		}
		if o.NB.Connected && sameDatabase(o.NB, b.NBCID, b.NBSID) {
			nb++
			if strings.EqualFold(o.NB.Role, "leader") {
				nbLeaders++
			}
		}
		if o.SB.Connected && sameDatabase(o.SB, b.SBCID, b.SBSID) {
			sb++
			if strings.EqualFold(o.SB.Role, "leader") {
				sbLeaders++
			}
		}
	}
	n := len(p.Bindings)/2 + 1
	return nb >= n && sb >= n && nbLeaders == 1 && sbLeaders == 1
}

func sameDatabase(db model.Database, cid, sid string) bool {
	return cid != "" && sid != "" && strings.EqualFold(db.CID, cid) && strings.EqualFold(db.SID, sid)
}

func observationsComplete(p *model.Pass) bool {
	if p == nil || len(p.Bindings) == 0 || len(p.Observations) != len(p.Bindings) {
		return false
	}
	for slot := range p.Bindings {
		if _, ok := p.Observations[slot]; !ok {
			return false
		}
	}
	return true
}

// Topology confirmation requires every recorded identity. A mismatch requires
// two present, conflicting values; absent observations are reported as Unknown.
func topologyConflict(p *model.Pass) bool {
	if p == nil || p.State == nil || p.State.Applied == nil || len(p.Bindings) != len(p.State.Applied.Bindings) {
		return false
	}
	for i, expected := range p.State.Applied.Bindings {
		current := p.Bindings[i]
		if expected.Standalone != current.Standalone || identityChanged(expected.Node, current.Node) || identityChanged(string(expected.NodeUID), string(current.NodeUID)) ||
			identityChanged(expected.Address, current.Address) || storagePathChanged(expected, current.StoragePath) ||
			databaseIdentityChanged(expected.NBCID, current.NBCID) || databaseIdentityChanged(expected.NBSID, current.NBSID) ||
			databaseIdentityChanged(expected.SBCID, current.SBCID) || databaseIdentityChanged(expected.SBSID, current.SBSID) {
			return true
		}
		pod, observedPod := p.Pods[i]
		observation, ok := p.Observations[i]
		if !ok {
			continue
		}
		if observedPod && pod != nil {
			if identityChanged(expected.Node, pod.Spec.NodeName) ||
				(pod.Status.PodIP != "" || len(pod.Status.PodIPs) != 0) && !expected.MatchesPodAddress(pod) {
				return true
			}
			if identityChanged(string(pod.UID), string(observation.PodUID)) {
				return true
			}
		}
		if observation.StoragePath != "" && observation.Standalone != expected.Standalone || storagePathChanged(expected, observation.StoragePath) ||
			databaseIdentityChanged(expected.NBCID, observation.NB.CID) || databaseIdentityChanged(expected.NBSID, observation.NB.SID) ||
			databaseIdentityChanged(expected.SBCID, observation.SB.CID) || databaseIdentityChanged(expected.SBSID, observation.SB.SID) {
			return true
		}
	}
	return false
}

func identityChanged(expected, observed string) bool {
	return expected != "" && observed != "" && expected != observed
}

func storagePathChanged(expected model.Binding, observed string) bool {
	return expected.StoragePath != "" && observed != "" && !expected.MatchesStoragePath(observed)
}

func databaseIdentityChanged(expected, observed string) bool {
	return expected != "" && observed != "" && !strings.EqualFold(expected, observed)
}

func appendStatusMessage(current, detail string) string {
	current = strings.TrimSpace(current)
	if current == "" {
		return detail
	}
	if strings.Contains(current, detail) {
		return current
	}
	return current + " " + detail
}

func topologyMatches(p *model.Pass) bool {
	return p.State.Applied != nil && observationsMatchBindings(p, p.State.Applied.Bindings)
}

func observationsMatchBindings(p *model.Pass, bindings []model.Binding) bool {
	if len(bindings) == 0 || len(p.Bindings) != len(bindings) {
		return false
	}
	for i, b := range bindings {
		o, ok := p.Observations[i]
		pod := p.Pods[i]
		if !ok || pod == nil || pod.DeletionTimestamp != nil || pod.UID == "" || o.PodUID != pod.UID ||
			b.Node == "" || pod.Spec.NodeName != b.Node || !b.MatchesPodAddress(pod) || b.NodeUID == "" || p.Bindings[i].NodeUID != b.NodeUID ||
			p.Bindings[i].Node != b.Node || p.Bindings[i].Address != b.Address ||
			!b.MatchesStoragePath(p.Bindings[i].StoragePath) || !b.MatchesStoragePath(o.StoragePath) ||
			b.Standalone != p.Bindings[i].Standalone || b.Standalone != o.Standalone {
			return false
		}
		if !b.Standalone && (!sameDatabase(o.NB, b.NBCID, b.NBSID) || !sameDatabase(o.SB, b.SBCID, b.SBSID)) {
			return false
		}
	}
	return true
}

func fault(reason string) bool {
	if reason == "DowngradeNotSupported" || reason == "InsufficientCentralNodes" || reason == "PolicyAPIsUnavailable" {
		return true
	}
	for _, word := range []string{"Blocked", "Failed", "Invalid", "Unsupported", "Mismatch", "RecoveryRequired", "Unsafe", "ImagePull", "RolloutHung", "QuorumLost", "ExistingInstallation", "NeverPull", "ImportRequired", "Conflict", "TimedOut"} {
		if strings.Contains(reason, word) {
			return true
		}
	}
	return false
}

func condition(p *model.Pass, key string, value bool, reason, message string) {
	status := "False"
	if value {
		status = "True"
	}
	conditionState(p, key, status, reason, message)
}

func conditionState(p *model.Pass, key, status, reason, message string) {
	conditions, _ := p.Status["conditions"].([]any)
	next := map[string]any{
		"type": key, "status": status, "reason": reason, "message": message,
		"observedGeneration": p.Installation.GetGeneration(), "lastTransitionTime": p.Now.Format(time.RFC3339),
	}
	for i, item := range conditions {
		c, ok := item.(map[string]any)
		if !ok || c["type"] != key {
			continue
		}
		if c["status"] == status {
			next["lastTransitionTime"] = c["lastTransitionTime"]
		}
		conditions[i] = next
		return
	}
	p.Status["conditions"] = append(conditions, next)
}
