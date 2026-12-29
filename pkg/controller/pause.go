package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/ovntls"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

// Never render an outstanding rollout from a newer CR or bundle. Inventory
// contains the exact accepted targets, including adopted selectors.
func recordedWorkloads(p *model.Pass) ([]client.Object, error) {
	var objects []client.Object
	for key, e := range p.State.Inventory {
		var obj client.Object
		switch e.Kind {
		case "Deployment":
			if e.Name == "ovn-central" {
				continue
			}
			obj = &appsv1.Deployment{}
		case "DaemonSet":
			obj = &appsv1.DaemonSet{}
		default:
			continue
		}
		if err := journal.Unpack(e.Managed, obj); err != nil {
			return nil, fmt.Errorf("read submitted template for %s: %w", key, err)
		}
		if d, ok := obj.(*appsv1.Deployment); ok && adopting(p) && strings.HasPrefix(d.Name, "ovn-central") && d.Spec.Replicas != nil && *d.Spec.Replicas == 0 {
			continue
		}
		obj.SetUID(e.UID)
		objects = append(objects, obj)
	}
	return objects, nil
}

func observeRecorded(ctx context.Context, p *model.Pass) (model.Result, error) {
	savedNamespace := p.Namespace
	if namespace := observationNamespace(p); namespace != "" {
		p.Namespace = namespace
	}
	defer func() { p.Namespace = savedNamespace }()

	if len(p.Bindings) > 0 {
		if err := loadServices(ctx, p); err != nil && !apierrors.IsNotFound(err) {
			return model.Result{}, err
		}
		if err := health.Observe(ctx, p); err != nil {
			return model.Result{}, err
		}
	}
	objects, err := recordedWorkloads(p)
	if err != nil {
		return model.Result{}, err
	}
	if len(objects) == 0 {
		return model.Result{Done: true}, nil
	}
	return health.Evaluate(ctx, p, objects)
}

// observationNamespace keeps live observation on the original recorded
// placement when a pass evaluates a different target namespace.
func observationNamespace(p *model.Pass) string {
	if p == nil {
		return ""
	}
	if namespace := writerObservationNamespace(p.Writer); namespace != "" {
		return namespace
	}
	return p.Namespace
}

func writerObservationNamespace(candidate model.Writer) string {
	switch typed := candidate.(type) {
	case *writer:
		return typed.recordNamespace
	case pinWriter:
		return writerObservationNamespace(typed.Writer)
	case transferWriter:
		return writerObservationNamespace(typed.Writer)
	default:
		return ""
	}
}

func observePaused(ctx context.Context, p *model.Pass) (model.Result, error) {
	if snap := p.State.Applied; snap != nil {
		p.Config = snap.Config
		projectSnapshot(p)
	}
	state, err := observeRecorded(ctx, p)
	if err != nil {
		return blocked("ObservationFailed", err), err
	}
	if !p.Managed && p.State.TLSInitialized {
		tls, err := ovntls.Reconcile(ctx, p)
		if err != nil {
			return blocked("ObservationFailed", err), err
		}
		if !tls.Done && !fault(state.Reason) {
			state = tls
		}
	}
	res := model.Result{Reason: "ReconciliationPaused", Message: "Unmanaged. Network writes are suspended.", After: state.After}
	if p.Managed {
		res.Reason, res.Message = "UpgradePaused", "Holding component release at the verified checkpoint."
	}
	if state.Message != "" {
		res.Message += " " + state.Message
	}
	// ActiveSlot is written before the Deployment update. Clear it only when
	// the recorded workload, Pod and both original voters have been verified.
	activeVerified := false
	if p.State.ActiveSlot != "" && len(p.State.Move) == 0 && state.Done && handoffTopologyMatches(p) && databasesAvailable(p) {
		for slot := range p.Bindings {
			if p.State.ActiveSlot == model.SlotName(slot) && p.State.Inventory[model.Key("Deployment", p.Namespace, model.CentralName(slot))].UID != "" {
				activeVerified = true
				break
			}
		}
	}
	if activeVerified && p.Managed {
		p.State.ActiveSlot = ""
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	pending := p.State.Pending != nil || p.State.ActiveSlot != "" && !activeVerified || len(p.State.Move) > 0 || p.RolloutPending ||
		model.AdoptionUnsettled(p.State.Adoption) || !state.Done && (p.State.Release != nil || updating(p) || verifyingAdoption(p))
	switch {
	case p.Managed:
		pauseRelease(p)
		u := section(p.Status, "upgrade")
		if pending {
			res.Reason = "UpgradePausePending"
			res.Message = "Waiting for the issued step to reach a safe checkpoint. " + state.Message
			u["phase"], u["reason"] = "ApplyingComponents", res.Reason
			if p.State.ActiveSlot != "" || len(p.State.Move) > 0 {
				u["phase"] = "CentralUpgrade"
			}
		}
		u["message"] = res.Message
	case pending:
		res.Reason, res.Message = "ReconciliationPausePending", "Observing outstanding actions without dispatching writes. "+state.Message
	case state.Done && len(p.State.Inventory) > 0:
		// Report a verified handoff without clearing the durable checkpoint.
		res.Done = true
	}
	if fault(state.Reason) {
		res.Reason = state.Reason
	}
	return res, nil
}

func handoffTopologyMatches(p *model.Pass) bool {
	if p.State.Applied != nil {
		return topologyMatches(p)
	}
	// The transferred bindings are authoritative until adoption commits its
	// first snapshot. A pause must not advance or clear that checkpoint.
	return !p.Managed && verifyingAdoption(p) && observationsMatchBindings(p, p.State.Bindings)
}

// After the last transfer, clients can still be rolling out without an
// active Central slot or a version change. Verify them before either pause.
func verifyingAdoption(p *model.Pass) bool {
	if p.State.Applied != nil || p.State.Adoption["transferStarted"] != true {
		return false
	}
	switch str(p.State.Adoption, "lastCheckpoint") {
	case "VerifyingLayout", "RetiringSharedDeployment", "FinalVerification":
		return true
	}
	return false
}

// Do not apply the new version's defaults to the installed version while paused.
// Finish only an already dispatched member operation from its recorded inputs.
func holdRelease(ctx context.Context, p *model.Pass) (model.Result, error) {
	res, err := observePaused(ctx, p)
	if err != nil {
		return res, err
	}
	if len(p.State.Move) != 0 {
		return settleMove(ctx, p, res)
	}
	if res.Reason == "UpgradePaused" {
		res.Message += " Deferring spec.config until the version change resumes."
		section(p.Status, "upgrade")["message"] = res.Message
	}
	return res, nil
}

// Complete only the dispatched replacement. Central reuses the accepted
// Deployment even if another upgrade target has since been recorded.
func settleMove(ctx context.Context, p *model.Pass, pause model.Result) (model.Result, error) {
	progress, err := central.Reconcile(ctx, p)
	if err != nil || fault(progress.Reason) {
		return progress, err
	}
	if progress.Reason == "CentralReplacementCommitted" {
		if err := health.PublishCommittedPlacement(ctx, p); err != nil {
			return model.Result{}, err
		}
		// Project only the verified placement. The pending release is still paused.
		upgrade := p.Status["upgrade"]
		projectSnapshot(p)
		p.Status["upgrade"] = upgrade
	}
	pause.Changed, pause.After = progress.Changed, progress.After
	if progress.Message != "" {
		pause.Message = progress.Message
		section(p.Status, "upgrade")["message"] = progress.Message
	}
	return pause, nil
}

func pauseAdoption(ctx context.Context, p *model.Pass) (model.Result, error) {
	a := p.State.Adoption
	res := model.Result{Reason: "UpgradePaused"}
	// Only the released slot can require additional network writes. Never
	// revisit generic dependencies, client updates or the next scale here.
	finishingStep := model.AdoptionRoundInFlight(a) || str(a, "pendingMetadataObject") != ""
	if finishingStep {
		bundle, ok := a["transferBundle"].(map[string]any)
		if !ok {
			return blocked("RecoveryRequired", errors.New("missing recorded adoption bundle")), nil
		}
		var target model.Bundle
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(bundle, &target); err != nil {
			return blocked("RecoveryRequired", err), nil
		}
		config, ok := a["transferConfig"].(map[string]any)
		if !ok {
			return blocked("RecoveryRequired", errors.New("recorded adoption configuration is unavailable")), nil
		}
		p.Bundle, p.Config = target, config
		images, err := release.Images(target, config)
		if err != nil {
			return profileFailure(err)
		}
		p.Images = images
		if str(a, "pendingMetadataObject") != "" {
			if str(a, "lastCheckpoint") != "ApplyPending" || a["transferStarted"] != true {
				return blocked("RecoveryRequired", errors.New("metadata intent is outside ApplyPending")), nil
			}
			res, err = transferMetadata(ctx, p)
			if err != nil || fault(res.Reason) {
				return res, err
			}
		} else {
			if err := loadServices(ctx, p); err != nil {
				return blocked("ServiceAllocationPending", err), err
			}
			if err := health.Observe(ctx, p); err != nil {
				return blocked("ObservationFailed", err), err
			}
			res, err = adoption.Migrate(ctx, p)
			if err != nil || fault(res.Reason) {
				return res, err
			}
		}
	}
	// Completing the last in-flight member can enter VerifyingLayout here.
	verifying := verifyingAdoption(p)
	if !finishingStep || verifying {
		state, err := observeRecorded(ctx, p)
		if err != nil {
			return blocked("ObservationFailed", err), err
		}
		// A label patch may have succeeded just before the API response was
		// lost. Never start labelling another Pod while the transfer is held.
		if slot := str(a, "pendingPodPatch"); slot != "" {
			for i, pod := range p.Pods {
				if model.SlotName(i) == slot && pod.UID != "" && string(pod.UID) == str(a, "sourcePodUids", slot) && pod.Labels[model.SlotLabel] == slot {
					delete(a, "pendingPodPatch")
				}
			}
		}
		if !state.Done && (verifying || str(a, "lastCheckpoint") == "ApplyPending" || p.State.ActiveSlot != "") {
			res.Reason, res.Message, res.After = "UpgradePausePending", state.Message, state.After
		}
	}
	if model.AdoptionUnsettled(a) || res.Reason == "UpgradePausePending" {
		res.Reason = "UpgradePausePending"
		if res.Message == "" {
			res.Message = "Waiting for the recorded transfer step to settle."
		}
	} else {
		res.Reason, res.Message = "UpgradePaused", "Helm transfer is paused at a safe checkpoint."
		a["phase"] = "Paused"
	}
	a["reason"], a["message"] = res.Reason, res.Message
	a["observedGeneration"] = p.Installation.GetGeneration()
	p.Status["adoption"] = adoptionStatus(a)
	return res, nil
}
