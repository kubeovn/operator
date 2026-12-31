package controller

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/overrides"
	"github.com/kubeovn/kube-ovn-operator/pkg/ovntls"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func (r *Reconciler) network(ctx context.Context, p *model.Pass) (model.Result, error) {
	if res, err := beginTransition(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if adopting(p) && p.State.Adoption["metadataTransferDone"] != true {
		return transferMetadata(ctx, p)
	}
	if res, err := dependencies(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if err := loadServices(ctx, p); err != nil {
		return blocked("ServiceAllocationPending", err), err
	}
	if err := health.Observe(ctx, p); err != nil {
		return blocked("ObservationFailed", err), err
	}
	if adopting(p) && !model.AdoptionRoundInFlight(p.State.Adoption) {
		if res, err := adoption.BindSourcePods(ctx, p); err != nil || !res.Done {
			return res, err
		}
	}
	workloads, err := render.Components(p.RenderInput)
	if err != nil {
		return blocked("InvalidConfiguration", err), nil
	}
	if res, err := overrides.Reconcile(ctx, p); err != nil || !res.Done {
		return res, err
	}
	// Independent changes should progress even while a Central image is waiting.
	if _, err := ensureAll(ctx, p, workloads); err != nil {
		return blocked("ApplyFailed", err), err
	}
	if err := removeDisabled(ctx, p, workloads); err != nil {
		return blocked("CleanupFailed", err), err
	}
	var progress model.Result
	if adopting(p) {
		finalizing := str(p.State.Adoption, "lastCheckpoint") == "FinalVerification"
		if !finalizing {
			p.AdoptionClients, err = health.Evaluate(ctx, p, workloads)
			if err != nil {
				return p.AdoptionClients, err
			}
		}
		progress, err = adoption.Migrate(ctx, p)
		if err != nil || !finalizing && !progress.Done {
			return progress, err
		}
	} else {
		progress, err = central.Reconcile(ctx, p)
		if err != nil {
			return progress, err
		}
	}
	p.Bindings = p.State.Bindings
	all, err := withCentral(p, workloads)
	if err != nil {
		return model.Result{}, err
	}
	ready, err := health.Evaluate(ctx, p, all)
	if err != nil {
		return ready, err
	}
	if !progress.Done || !ready.Done {
		return mergeProgress(p, progress, ready), nil
	}
	// A previous rollout may have removed OVS from a Node before its
	// original setting could be restored. Retry when placement changes.
	var cleanup model.Result
	if p.State.Release != nil || p.State.Upgrade["versionPin"] != nil {
		if err := p.Writer.Check(ctx); err != nil {
			return model.Result{}, err
		}
		cleanup, err = raft.Pin(ctx, p, false)
		if err != nil || !cleanup.Done {
			return cleanup, err
		}
		p.State.Release = nil
	}
	res, err := commit(ctx, p)
	if res.Done && cleanup.Reason != "" {
		res.Reason, res.Message = cleanup.Reason, cleanup.Message
	}
	return res, err
}

func beginTransition(ctx context.Context, p *model.Pass) (model.Result, error) {
	if !p.Managed {
		return observePaused(ctx, p)
	}
	applied := p.State.Applied
	changing := applied != nil && !model.SameComponentVersion(applied.Bundle.Version, p.Bundle.Version)
	if p.Paused && (changing || p.State.Release != nil || adopting(p)) {
		if adopting(p) {
			return pauseAdoption(ctx, p)
		}
		return observePaused(ctx, p)
	}
	if changing {
		startUpgrade(p)
	}
	if adopting(p) {
		changing = detectedVersion(p) != p.Bundle.Version
	}
	result := model.Result{Done: true}
	if changing {
		var err error
		result, err = beginVersionChange(ctx, p)
		if err != nil || !result.Done {
			return result, err
		}
	}
	if adopting(p) {
		// A failed protection check must not replace the inputs authorized
		// for finishing a previously issued Central reduction while paused.
		bundle, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&p.Bundle)
		if err != nil {
			return model.Result{}, err
		}
		p.State.Adoption["transferBundle"] = bundle
		p.State.Adoption["transferConfig"] = runtime.DeepCopyJSON(p.Config)
	}
	return result, nil
}

func beginVersionChange(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	target := p.Bundle
	p.State.Release = &target
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if adopting(p) {
		// Pin records control ownership just before its first live OVS write.
		// A read-only pin check alone must not freeze the adoption source.
		original := p.Writer
		p.Writer = pinWriter{original, p}
		defer func() { p.Writer = original }()
	}
	return raft.Pin(ctx, p, true)
}

type pinWriter struct {
	model.Writer
	pass *model.Pass
}

func (w pinWriter) Save(ctx context.Context) error {
	if err := w.Check(ctx); err != nil {
		return err
	}
	if w.pass.State.Upgrade["versionPin"] != nil {
		w.pass.State.Adoption["networkWriteStarted"] = true
	}
	return w.Writer.Save(ctx)
}

// ApplyPending transfers metadata and then renders dedicated Deployments in
// the same call. Yield at the durable boundary so Services can be allocated
// after verified transfer but before rendering those Deployments.
var errMetadataTransferred = errors.New("adoption metadata transferred")

type transferWriter struct {
	model.Writer
	state       *model.State
	onlyPending bool
}

func (w transferWriter) Save(ctx context.Context) error {
	if err := w.Writer.Save(ctx); err != nil {
		return err
	}
	if w.state.Adoption["metadataTransferDone"] == true || w.onlyPending && str(w.state.Adoption, "pendingMetadataObject") == "" {
		return errMetadataTransferred
	}
	return nil
}

func transferMetadata(ctx context.Context, p *model.Pass) (model.Result, error) {
	original := p.Writer
	p.Writer = transferWriter{Writer: original, state: p.State, onlyPending: p.Paused}
	defer func() { p.Writer = original }()
	res, err := adoption.Migrate(ctx, p)
	if errors.Is(err, errMetadataTransferred) {
		return model.Result{Changed: true, Reason: "ApplyingComponents", Message: "Verified Helm metadata transfer"}, nil
	}
	return res, err
}

// A lost response can leave StartPending after the recorded Deployment has
// already reached one replica. Re-enter verification directly: staging an
// incomplete member at zero again would stop the newly authorized voter.
func recoverAdoptionStart(ctx context.Context, p *model.Pass) error {
	a := p.State.Adoption
	for i := range p.Bindings {
		if model.SlotName(i) != str(a, "currentMember") {
			continue
		}
		name := model.CentralName(i)
		entry, tracked := p.State.Inventory[model.Key("Deployment", p.Namespace, name)]
		if !tracked {
			return nil
		}
		var target appsv1.Deployment
		if err := journal.Unpack(entry.Managed, &target); err != nil {
			return err
		}
		if target.Spec.Replicas == nil || *target.Spec.Replicas != 1 {
			return nil
		}
		live := &appsv1.Deployment{}
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, live); err != nil {
			return client.IgnoreNotFound(err)
		}
		if live.UID == "" || live.UID != entry.UID || !metav1.IsControlledBy(live, p.Installation) ||
			live.Annotations[managedUID] != string(p.UID) || live.Annotations[intentHash] != hash(entry.Managed) ||
			live.DeletionTimestamp != nil || live.Spec.Replicas == nil || *live.Spec.Replicas != 1 {
			return fmt.Errorf("cannot verify the recorded activation of %s", name)
		}
		a["lastCheckpoint"], a["phase"] = "VerifyingMember", "MigratingCentral"
		a["reason"] = "VerifyingDedicatedCentral"
		return p.Writer.Save(ctx)
	}
	return errors.New("StartPending has no matching member")
}

// Established can stay true across version changes. Verify the storage
// switch and discovery of the served APIs before starting consumers.
func crdReady(mapper meta.RESTMapper, desired, current *apiextv1.CustomResourceDefinition) (bool, error) {
	if !crdEstablished(current) {
		return false, nil
	}
	gk := schema.GroupKind{Group: desired.Spec.Group, Kind: desired.Spec.Names.Kind}
	for _, version := range desired.Spec.Versions {
		if !version.Served {
			continue
		}
		if !slices.ContainsFunc(current.Spec.Versions, func(v apiextv1.CustomResourceDefinitionVersion) bool {
			return v.Name == version.Name && v.Served && v.Storage == version.Storage
		}) {
			return false, nil
		}
		if _, err := mapper.RESTMapping(gk, version.Name); err != nil {
			if meta.IsNoMatchError(err) {
				return false, nil
			}
			return false, fmt.Errorf("discover %s version %s: %w", desired.Name, version.Name, err)
		}
	}
	return true, nil
}

func dependencies(ctx context.Context, p *model.Pass) (model.Result, error) {
	base, err := render.Base(p.RenderInput)
	if err != nil {
		return blocked("InvalidConfiguration", err), nil
	}
	if _, err := ensureAll(ctx, p, base); err != nil {
		return model.Result{}, err
	}
	if res, err := reconcilePolicyAPIs(ctx, p); err != nil || !res.Done {
		return res, err
	}
	for _, o := range base {
		crd, ok := o.(*apiextv1.CustomResourceDefinition)
		if !ok {
			continue
		}
		var current apiextv1.CustomResourceDefinition
		if err := p.Client.Get(ctx, client.ObjectKeyFromObject(crd), &current); err != nil {
			return model.Result{}, err
		}
		ready, err := crdReady(p.Client.RESTMapper(), crd, &current)
		if err != nil {
			return model.Result{}, err
		}
		if !ready {
			return model.Result{Reason: "EstablishingCRDs", Message: crd.Name}, nil
		}
	}
	if res, err := ovntls.Reconcile(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if err := ensureMembers(ctx, p); err != nil {
		return blocked("RecoveryRequired", err), err
	}
	services, err := render.Services(p.RenderInput)
	if err != nil {
		return model.Result{}, err
	}
	if _, err := ensureAll(ctx, p, services); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true}, nil
}

func ensureAll(ctx context.Context, p *model.Pass, objects []client.Object) (bool, error) {
	changed := false
	for _, obj := range objects {
		wrote, err := p.Writer.Ensure(ctx, obj)
		if err != nil {
			return changed, fmt.Errorf("reconcile %T %s: %w", obj, obj.GetName(), err)
		}
		changed = changed || wrote
	}
	return changed, nil
}

func loadMembers(ctx context.Context, p *model.Pass) error {
	for i := range p.Bindings {
		name := model.SlotName(i)
		m := model.Member()
		if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, m); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if err := validateMemberReference(m, name, p.UID); err != nil {
			return err
		}
		p.Members[name] = m
	}
	return nil
}

func ensureMembers(ctx context.Context, p *model.Pass) error {
	for i, b := range p.Bindings {
		name := model.SlotName(i)
		node := b.Node
		if m := p.Members[name]; m != nil {
			if err := validateMemberReference(m, name, p.UID); err != nil {
				return err
			}
			node = str(m.Object, "spec", "nodeName")
			if node == "" {
				return fmt.Errorf("member %s missing nodeName", name)
			}
			// An existing Member's placement belongs to the administrator. Updating
			// its spec from an earlier read could undo a concurrent replacement.
			if !metav1.IsControlledBy(m, p.Installation) {
				return fmt.Errorf("member %s is missing the Installation owner", name)
			}
			continue
		}
		if p.State.Move["slot"] == name {
			if target := str(p.State.Move, "replacement", "targetNode"); target != "" {
				node = target
			}
		}
		desired := model.Member()
		desired.SetName(name)
		desired.Object["spec"] = map[string]any{"installationRef": map[string]any{"uid": string(p.UID), "name": model.Name}, "nodeName": node}
		if _, err := p.Writer.Ensure(ctx, desired); err != nil {
			return err
		}
	}
	return loadMembers(ctx, p)
}

func loadServices(ctx context.Context, p *model.Pass) error {
	p.ServiceIPs = make([]string, len(p.Bindings))
	seen := map[netip.Addr]bool{}
	for i := range p.Bindings {
		svc := &corev1.Service{}
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(i)}, svc); err != nil {
			return err
		}
		ip, err := netip.ParseAddr(svc.Spec.ClusterIP)
		if err != nil || seen[ip] {
			return fmt.Errorf("invalid or duplicate ClusterIP for %s", svc.Name)
		}
		p.ServiceIPs[i], seen[ip] = ip.String(), true
	}
	return nil
}

func withCentral(p *model.Pass, components []client.Object) ([]client.Object, error) {
	all := slices.Clone(components)
	for i := range p.Bindings {
		d, err := render.Central(p.RenderInput, i, 1)
		if err != nil {
			return nil, err
		}
		all = append(all, d)
	}
	return all, nil
}

func removeDisabled(ctx context.Context, p *model.Pass, workloads []client.Object) error {
	wanted := map[string]bool{}
	for _, obj := range workloads {
		gvk, err := apiutil.GVKForObject(obj, p.Client.Scheme())
		if err != nil {
			return err
		}
		wanted[model.Key(gvk.Kind, obj.GetNamespace(), obj.GetName())] = true
	}
	for i := range p.Bindings {
		wanted[model.Key("Deployment", p.Namespace, model.CentralName(i))] = true
	}
	for key, e := range p.State.Inventory {
		if e.Kind != "Deployment" && e.Kind != "DaemonSet" || wanted[key] || e.Name == "ovn-central" || e.Retain {
			continue
		}
		if _, err := p.Writer.Delete(ctx, e); err != nil {
			return err
		}
	}
	return nil
}

func verifyEmpty(ctx context.Context, p *model.Pass) error {
	for _, o := range []client.Object{&appsv1.Deployment{}, &appsv1.DaemonSet{}, &corev1.Secret{}, &corev1.Service{}} {
		var names []string
		switch o.(type) {
		case *appsv1.Deployment:
			names = []string{"ovn-central", "ovn-central1", "ovn-central2", "ovn-central3", "kube-ovn-controller", "kube-ovn-monitor"}
		case *appsv1.DaemonSet:
			names = []string{"kube-ovn-cni", "ovs-ovn", "kube-ovn-pinger"}
		case *corev1.Secret:
			names = []string{"kube-ovn-tls"}
		case *corev1.Service:
			names = []string{"ovn-nb", "ovn-sb", "ovn-northd", "ovn-central1", "ovn-central2", "ovn-central3"}
		}
		for _, name := range names {
			if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, o); err == nil {
				return fmt.Errorf("existing %s/%s requires verified adoption", p.Namespace, name)
			} else if !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	secrets := &corev1.SecretList{}
	if err := p.Client.List(ctx, secrets, client.MatchingLabels{"owner": "helm", "name": "kube-ovn", "status": "deployed"}); err != nil {
		return err
	}
	if len(secrets.Items) > 0 {
		return errors.New("deployed kube-ovn Helm release detected")
	}
	return nil
}
