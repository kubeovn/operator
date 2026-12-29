package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

func releasePaused(p *model.Pass) bool {
	return p.Paused && p.State.Applied != nil && (p.State.Release != nil || !sameRelease(p.Bundle, p.State.Applied.Bundle))
}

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
	res, _, err := observePause(ctx, p)
	return res, err
}

func observePause(ctx context.Context, p *model.Pass) (model.Result, bool, error) {
	if snap := p.State.Applied; snap != nil {
		p.Config = snap.Config
		projectSnapshot(p)
	}
	state, err := observeRecorded(ctx, p)
	if err != nil {
		return blocked("ObservationFailed", err), false, err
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
	if p.State.ActiveSlot != "" && len(p.State.Move) == 0 && state.Done && topologyMatches(p) && databasesAvailable(p) {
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
			return model.Result{}, false, err
		}
	}
	pending := p.State.Pending != nil || p.State.ActiveSlot != "" && !activeVerified || len(p.State.Move) > 0 ||
		model.AdoptionUnsettled(p.State.Adoption) || !state.Done && (p.State.Release != nil || updating(p))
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
	return res, state.Done, nil
}

// A newer release can render a configuration edit only with the installed
// profile, template and digests, before any release skew has begun.
func holdRelease(ctx context.Context, p *model.Pass) (bool, model.Result, error) {
	bundle, config := p.Bundle, p.Config
	snap := p.State.Applied
	res, ready, err := observePause(ctx, p)
	if err == nil && len(p.State.Move) != 0 {
		progress, err := settleMove(ctx, p, res)
		return true, progress, err
	}
	if err != nil || str(p.Status, "upgrade", "reason") == "UpgradePausePending" {
		return true, res, err
	}
	var cause string
	switch {
	case p.State.Release != nil:
		cause = "a release transition has already dispatched work"
	case bundle.TemplateRevision != snap.Bundle.TemplateRevision || bundle.ProfileID != snap.Bundle.ProfileID:
		cause = "the exact installed template and parameter profile are unavailable"
	case !ready || !coreAvailable(p) || !topologyMatches(p) || !databasesAvailable(p) || res.Reason != "UpgradePaused":
		cause = "the installed workloads and Central identities are not verified"
	default:
		ok, err := installedImages(p)
		if err != nil {
			return true, blocked("RecoveryRequired", err), err
		}
		if !ok {
			cause = "the submitted workloads do not all match the installed images"
		}
	}
	if cause != "" {
		res.Message += " Deferring spec.config because " + cause + "."
		section(p.Status, "upgrade")["message"] = res.Message
		return true, res, nil
	}
	p.Bundle, p.Config = snap.Bundle, config
	return false, model.Result{}, nil
}

// An already interrupted replacement has its own fencing and quorum checks.
// Re-enter only that move, with the release selected before the interruption.
func settleMove(ctx context.Context, p *model.Pass, pause model.Result) (model.Result, error) {
	target, cfg := p.State.Applied.Bundle, p.State.Applied.Config
	if p.State.Release != nil {
		target = *p.State.Release
		cfg, _ = p.State.Upgrade["releaseConfig"].(map[string]any)
	}
	if cfg == nil || target.TemplateRevision != p.Bundle.TemplateRevision {
		pause.Message = "Waiting for the recorded Central replacement configuration and template."
		section(p.Status, "upgrade")["message"] = pause.Message
		return pause, nil
	}
	images, err := release.Images(target, cfg)
	if err != nil {
		return blocked("RecoveryRequired", err), nil
	}
	p.Config, p.Bundle, p.Images = cfg, target, images
	progress, err := central.Reconcile(ctx, p)
	if err != nil || fault(progress.Reason) {
		return progress, err
	}
	pause.Changed, pause.After = progress.Changed, progress.After
	if progress.Message != "" {
		pause.Message = progress.Message
		section(p.Status, "upgrade")["message"] = progress.Message
	}
	return pause, nil
}

func installedImages(p *model.Pass) (bool, error) {
	snap := p.State.Applied
	images, err := release.Images(snap.Bundle, snap.Config)
	if err != nil {
		return false, err
	}
	targets, err := recordedWorkloads(p)
	if err != nil {
		return false, err
	}
	for _, obj := range targets {
		var template *corev1.PodTemplateSpec
		switch v := obj.(type) {
		case *appsv1.Deployment:
			template = &v.Spec.Template
		case *appsv1.DaemonSet:
			template = &v.Spec.Template
		}
		found := false
		for _, container := range template.Spec.Containers {
			if container.Image == images[release.ComponentKubeOVN] || container.Image == images[release.ComponentDPDK] {
				found = true
			}
		}
		if !found {
			return false, nil
		}
	}
	return len(targets) > 0, nil
}

func pauseAdoption(ctx context.Context, p *model.Pass) (model.Result, error) {
	a := p.State.Adoption
	res := model.Result{Reason: "UpgradePaused"}
	// Only the released slot can require additional network writes. Never
	// revisit generic dependencies, client updates or the next scale here.
	if model.AdoptionRoundInFlight(a) || str(a, "pendingMetadataObject") != "" {
		bundle, ok := a["transferBundle"].(map[string]any)
		if !ok {
			return blocked("RecoveryRequired", errors.New("missing recorded adoption bundle")), nil
		}
		var target model.Bundle
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(bundle, &target); err != nil {
			return blocked("RecoveryRequired", err), nil
		}
		config, ok := a["transferConfig"].(map[string]any)
		if !ok || target.TemplateRevision != p.Bundle.TemplateRevision {
			return blocked("RecoveryRequired", errors.New("recorded adoption configuration or template is unavailable")), nil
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
	} else {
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
		if !state.Done && str(a, "lastCheckpoint") == "ApplyPending" {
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
