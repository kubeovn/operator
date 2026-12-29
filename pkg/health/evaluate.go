// Package health observes the network and checks the targets for one reconciliation.
package health

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// Evaluate checks the current set of rendered workloads. During adoption the
// controller checks the clients first, then includes the dedicated Central
// Deployments once migration has finished. Only the controller commits a pass.
func Evaluate(ctx context.Context, p *model.Pass, workloads []client.Object) (model.Result, error) {
	if p == nil || p.Client == nil || p.State == nil || p.Namespace == "" {
		return model.Result{}, errors.New("evaluate health: missing client, journal or workload namespace")
	}
	if p.Now.IsZero() {
		p.Now = time.Now().UTC()
	}
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	clock, err := newProgressClock(p)
	if err != nil {
		return model.Result{}, err
	}
	observed, err := evaluateWorkloads(ctx, p, workloads)
	if err != nil {
		delete(p.Status, "components")
		return model.Result{After: clock.nextWarning(), Reason: "ObservationFailed"}, err
	}
	versionWarning := observedVersionWarning(p, observed.items)
	p.MixedVersionWarning = &versionWarning
	clock.updateRollouts(p, observed.items)
	migrationWarning, err := clock.updateMigration(p)
	if err != nil {
		return model.Result{After: clock.nextWarning()}, err
	}
	components := make([]any, 0, len(observed.items))
	for _, item := range observed.items {
		components = append(components, componentStatus(item))
	}
	p.Status["components"] = components

	var checks healthChecks
	checks.workloads(observed)
	if observed.centralTargets {
		checks.central(p, observed.items)
	}
	after := clock.nextWarning()
	// Observe client rollouts throughout adoption. Check network resources
	// when the Central targets are included or the installation is committed.
	networkRequired := observed.controllerDone || observed.controllerTarget && p.State.Applied != nil
	if adoptionClientOnly(p, observed) {
		networkRequired = false
	}
	if networkRequired {
		pending, err := checkNetwork(ctx, p)
		if err != nil {
			return model.Result{After: after, Reason: "ObservationFailed"}, err
		}
		if pending != "" {
			if p.State.Applied != nil {
				checks.add("NetworkVerificationFailed", pending)
			} else {
				checks.wait("WaitingForNetwork", pending)
			}
		}
	}
	// Keep migration warnings visible without blocking the next checkpoint.
	if len(checks.messages) == 0 {
		res := model.Result{Done: true, After: after}
		if migrationWarning != "" {
			res.Reason, res.Message = "CentralMigrationTimedOut", migrationWarning
		}
		return res, nil
	}
	if migrationWarning != "" {
		checks.add("CentralMigrationTimedOut", migrationWarning)
	}
	reason := checks.fault
	if reason == "" {
		reason = checks.pending
	}
	message := strings.Join(checks.messages, "; ")
	return model.Result{Reason: reason, Message: message, After: after}, nil
}

func adoptionClientOnly(p *model.Pass, observed *workloadsEvaluation) bool {
	return p.State.Applied == nil && !p.State.Adopted && len(p.State.Adoption) != 0 && !observed.centralTargets
}

// Keep the primary reason stable while reporting every unresolved cause.
type healthChecks struct {
	fault, pending string
	messages       []string
}

func (h *healthChecks) add(reason, message string) {
	if h.fault == "" {
		h.fault = reason
	}
	h.messages = append(h.messages, message)
}

func (h *healthChecks) wait(reason, message string) {
	if h.pending == "" || reason == "ManualUpdateRequired" {
		h.pending = reason
	}
	h.messages = append(h.messages, message)
}

func (h *healthChecks) workloads(e *workloadsEvaluation) {
	if len(e.items) == 0 {
		h.wait("WaitingForWorkloads", "no managed workload targets have been observed")
	}
	for _, failure := range e.imageFailures {
		h.add(failure.reason, podFailureMessage(failure))
	}
	for _, item := range e.items {
		if item.progressDeadline != "" {
			h.add("UpgradeFailed", item.progressDeadline)
		}
	}
	for _, failure := range e.crashFailures {
		h.add("RolloutHung", podFailureMessage(failure))
	}
	for _, item := range e.items {
		switch {
		case item.identityMismatch:
			h.add("WorkloadIdentityMismatch", item.detail)
		case item.progressDeadline != "":
		case item.hung && !item.crashLoop:
			h.add("RolloutHung", item.detail+" (no progress since "+item.lastProgressTime+")")
		case item.manualPending:
			h.wait("ManualUpdateRequired", fmt.Sprintf("DaemonSet %s awaits manual replacement on Nodes %s", item.name, strings.Join(item.manualNodes, ", ")))
		case item.requiredNoNodes:
			h.wait("NoEligibleNodes", item.detail)
		case !item.complete:
			h.wait("WaitingForWorkloads", item.detail)
		}
	}
}

func (h *healthChecks) central(p *model.Pass, items []*workloadResult) {
	bindings := workingBindings(p)
	if len(bindings) != 1 && len(bindings) != 3 {
		h.wait("WaitingForCentral", "waiting for one or three Central bindings")
		return
	}
	if len(p.State.Move) != 0 {
		h.wait("WaitingForCentral", "Central member replacement has not committed")
	}
	if detail := RaftQuorumProblem(p, bindings); detail != "" {
		if p.State.Applied != nil {
			h.add("CentralQuorumLost", detail)
		} else {
			h.wait("WaitingForCentral", detail)
		}
	}
	for slot, binding := range bindings {
		name := model.CentralName(slot)
		pod, observation := p.Pods[slot], p.Observations[slot]
		if len(p.State.Move) == 0 {
			mismatch, message := memberRecovery(p, slot, binding, pod, observation, observation.PodUID != "", nil)
			if mismatch != "" {
				reason := "CentralIdentityMismatch"
				if p.State.Applied == nil {
					reason = "RecoveryRequired"
				}
				h.add(reason, name+" "+message)
				continue
			}
		}
		if !memberReady(binding, pod, observation) {
			h.wait("WaitingForCentral", name+" is waiting for its bound Pod, storage, both databases, Service backend and clients")
			continue
		}
		if !binding.Standalone && (!matchesVoters(bindings, observation.NB, true) || !matchesVoters(bindings, observation.SB, false)) {
			h.wait("WaitingForCentral", name+" has not confirmed the expected NB and SB voter sets")
			continue
		}
		// Observe runs before Central reconciliation. The Deployment or Pod
		// may have been replaced before the final workload list was read.
		found := false
		for _, item := range items {
			if item.kind != "Deployment" || item.name != name {
				continue
			}
			for _, live := range item.livePods {
				if live.UID == observation.PodUID && podReady(live) {
					found = true
					break
				}
			}
		}
		if !found {
			h.wait("WaitingForCentral", name+" has no current Pod matching the database observation")
		}
	}
}

// RaftQuorumProblem describes both groups so the Installation identifies
// which database lost its majority or leader.
func RaftQuorumProblem(p *model.Pass, bindings []model.Binding) string {
	if model.Standalone(bindings) {
		return ""
	}
	nb, sb := summarizeDatabases(bindings, p.Pods, p.Observations)
	quorum := len(bindings)/2 + 1
	if nb.quorum(quorum) && sb.quorum(quorum) {
		return ""
	}
	return fmt.Sprintf("Each Raft group requires a majority (%d) and one leader. NB healthy voters=%d, leaders=%d. SB healthy voters=%d, leaders=%d.",
		quorum, nb.healthy, len(nb.leaders), sb.healthy, len(sb.leaders))
}

// RaftGroupsConverged checks the live databases independently of Service
// routing. Legacy Pods may still need their member label during handover.
func RaftGroupsConverged(p *model.Pass, bindings []model.Binding) bool {
	nb, sb := summarizeDatabases(bindings, p.Pods, p.Observations)
	if !nb.quorum(len(bindings)) || !sb.quorum(len(bindings)) {
		return false
	}
	for slot, b := range bindings {
		o := p.Observations[slot]
		if b.Standalone || b.StorageID == "" || !o.Ready || !podReady(p.Pods[slot]) ||
			!matchesVoters(bindings, o.NB, true) || !matchesVoters(bindings, o.SB, false) {
			return false
		}
	}
	return true
}

// The local SID is full, while OVSDB may publish short peer SID prefixes.
// Every reported voter must resolve unambiguously to one bound host.
func matchesVoters(bindings []model.Binding, db model.Database, northbound bool) bool {
	if len(db.Members) != len(bindings) {
		return false
	}
	seen := map[int]bool{}
	for id, address := range db.Members {
		if len(id) < 4 {
			return false
		}
		slot := -1
		for i, b := range bindings {
			cid, sid := b.SBCID, b.SBSID
			if northbound {
				cid, sid = b.NBCID, b.NBSID
			}
			if !sameID(db.CID, cid) {
				return false
			}
			if strings.HasPrefix(strings.ToLower(sid), strings.ToLower(id)) {
				if slot >= 0 {
					return false
				}
				slot = i
			}
		}
		if slot < 0 || seen[slot] || !sameIP(address, bindings[slot].Address) {
			return false
		}
		seen[slot] = true
	}
	return true
}
