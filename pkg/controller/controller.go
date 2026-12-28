// Package controller is the single writer for the primary Kube-OVN network.
package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/adoption"
	"github.com/kubeovn/kube-ovn-operator/pkg/central"
	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
	"github.com/kubeovn/kube-ovn-operator/pkg/uninstall"
)

type Reconciler struct {
	client client.Client
	bundle model.Bundle
	db     model.DatabaseClient
	now    func() time.Time
}

func New(c client.Client, bundle model.Bundle, db model.DatabaseClient) *Reconciler {
	return &Reconciler{client: c, bundle: bundle, db: db, now: time.Now}
}

func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	if req.Name != model.Name || req.Namespace != "" {
		return reconcile.Result{}, nil
	}
	obj := model.Installation()
	if err := r.client.Get(ctx, req.NamespacedName, obj); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	w, err := r.open(ctx, obj)
	if err != nil {
		if w == nil {
			return reconcile.Result{}, err
		}
		return r.finish(ctx, w, blocked("RecoveryRequired", err), err)
	}
	if !w.store.Exists && requiresRecordedState(w.Status) {
		err := errors.New("reconciliation checkpoint is missing for populated Installation status")
		return r.finish(ctx, w, blocked("RecoveryRequired", err), err)
	}
	if w.store.Exists && committedAppliedMissing(w.Status, w.State) {
		err := errors.New("committed reconciliation applied state is missing while Installation status records an applied release")
		return r.finish(ctx, w, blocked("RecoveryRequired", err), err)
	}
	if w.store.Exists && invalidCommittedTopology(w.State) {
		err := errors.New("committed reconciliation state requires matching applied and active Central bindings of one or three members")
		return r.finish(ctx, w, blocked("RecoveryRequired", err), err)
	}
	result, err := r.step(ctx, w)
	if errors.Is(err, errSuperseded) || apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
		return reconcile.Result{RequeueAfter: time.Millisecond}, nil
	}
	if errors.Is(err, errTerminating) {
		result, err = model.Result{Reason: "WaitingForDeletion", Message: err.Error(), After: 5 * time.Second}, nil
	}
	return r.finish(ctx, w, result, err)
}

func (r *Reconciler) open(ctx context.Context, obj *unstructured.Unstructured) (*writer, error) {
	status := map[string]any{}
	if obj.Object["status"] != nil {
		current, _, err := unstructured.NestedMap(obj.Object, "status")
		if err != nil {
			return nil, err
		}
		status = current
	}
	managed := str(obj.Object, "spec", "managementState") != "Unmanaged"
	paused, _, err := unstructured.NestedBool(obj.Object, "spec", "upgrade", "paused")
	if err != nil {
		return nil, err
	}
	cfg, _, err := unstructured.NestedMap(obj.Object, "spec", "config")
	if err != nil {
		return nil, err
	}
	ns := str(cfg, "namespace")
	if ns == "" {
		ns = metav1.NamespaceSystem
	}
	p := &model.Pass{
		RenderInput:  model.RenderInput{UID: obj.GetUID(), Config: cfg, Namespace: ns, Bundle: r.bundle},
		Installation: obj, Members: map[string]*unstructured.Unstructured{}, Pods: map[int]*corev1.Pod{},
		Client: r.client, DB: r.db, Status: status, Now: r.now().UTC().Truncate(time.Second),
		Managed: managed, Paused: paused, Observations: map[int]model.Observation{}, State: model.NewState(obj.GetUID()),
	}
	w := &writer{Pass: p, durableCheckpoints: snapshotCheckpointStatus(status)}
	p.Writer = w
	store, err := journal.Open(ctx, p)
	if err != nil {
		p.State = model.NewState(obj.GetUID())
		return w, err
	}
	if store == nil || store.State == nil {
		p.State = model.NewState(obj.GetUID())
		return w, errors.New("reconciliation state is unavailable")
	}
	p.State = store.State
	// The recorded placement namespace remains authoritative across edits and
	// restarts. A fresh adoption may establish it on first save.
	if store.Namespace != "" {
		p.Namespace = store.Namespace
	}
	if p.Namespace == "" {
		p.State = model.NewState(obj.GetUID())
		return w, errors.New("reconciliation namespace is empty")
	}
	w.store, w.recordNamespace = store, p.Namespace
	w.durableState = cloneState(p.State)
	if !store.Exists && len(status) > 0 && !requiresRecordedState(status) && !observationOnlyStatus(status) {
		w.seedInitialCheckpoint = true
	}
	p.Bindings = p.State.Bindings
	p.Legacy = p.State.Adopted || adopting(p)
	p.AccountPullSecrets = map[string]bool{}
	evidence := p.State.Adoption
	if p.State.Adopted && p.State.LastAdoption != nil {
		evidence = p.State.LastAdoption
	}
	if names, ok := evidence["accountPullSecrets"].(map[string]any); ok {
		for key, v := range names {
			p.AccountPullSecrets[key] = v == true
		}
	}
	return w, nil
}

var committedStatusFields = []string{"appliedRevision", "appliedConfigHash", "currentVersion", "templateRevision", "imageDigest"}

func committedAppliedMissing(status map[string]any, state *model.State) bool {
	if state == nil || state.Applied != nil {
		return false
	}
	for _, key := range committedStatusFields {
		if status[key] != nil {
			return true
		}
	}
	return false
}

func invalidCommittedTopology(state *model.State) bool {
	if state == nil || state.Applied == nil {
		return false
	}
	expected := len(state.Applied.Bindings)
	return (expected != 1 && expected != 3) || len(state.Bindings) != expected
}

// requiresRecordedState reports whether populated public status carries applied
// or pending network evidence that must have a structured reconciliation
// checkpoint. Observation-only and pre-transfer diagnostic status can proceed
// into a first checkpoint or explicit withdrawal.
func requiresRecordedState(status map[string]any) bool {
	if len(status) == 0 {
		return false
	}
	if _, exists := status["reconciliation"]; exists {
		return true
	}
	for _, key := range committedStatusFields {
		if status[key] != nil {
			return true
		}
	}
	if started(status) {
		return true
	}
	if b, ok := status["bootstrap"].(map[string]any); ok {
		if str(b, "lastCheckpoint") != "" {
			return true
		}
		switch str(b, "phase") {
		case "Applying", "Completed":
			return true
		}
	}
	if a, ok := status["adoption"].(map[string]any); ok && len(a) > 0 {
		if a["planHash"] != nil || a["plan"] != nil {
			return true
		}
		if str(a, "lastCheckpoint") != "" || a["currentMember"] != nil || a["sharedReplicasTarget"] != nil {
			return true
		}
		if statusListLen(a["completedMembers"]) > 0 {
			return true
		}
		switch str(a, "phase") {
		case "ApplyingComponents", "MigratingCentral", "Verifying", "Adopted":
			return true
		}
	}
	if u, ok := status["upgrade"].(map[string]any); ok && len(u) > 0 {
		if u["attemptId"] != nil || u["checkpoint"] != nil || u["completedTime"] != nil {
			return true
		}
		if phase := str(u, "phase"); phase != "" && phase != "Idle" {
			return true
		}
	}
	if m, _ := status["uninstall"].(map[string]any); len(m) > 0 {
		return true
	}
	if m, _ := status["central"].(map[string]any); len(m) > 0 {
		return true
	}
	if statusListLen(status["components"]) > 0 {
		return true
	}
	if m, _ := status["tls"].(map[string]any); len(m) > 0 {
		return true
	}
	return false
}

func statusListLen(value any) int {
	switch typed := value.(type) {
	case []any:
		return len(typed)
	case []string:
		return len(typed)
	default:
		return 0
	}
}

func observationOnlyStatus(status map[string]any) bool {
	if status["observedGeneration"] == nil {
		return false
	}
	for _, key := range []string{"operatorVersion", "desiredVersion", "desiredTemplateRevision"} {
		if _, exists := status[key]; !exists {
			return false
		}
	}
	conditions, ok := status["conditions"].([]any)
	return ok && len(conditions) > 0
}

func started(status map[string]any) bool {
	b, _, _ := unstructured.NestedBool(status, "bootstrap", "operandWriteStarted")
	return b || str(status, "adoption", "lastCheckpoint") != ""
}

func adopting(p *model.Pass) bool {
	if p == nil {
		return false
	}
	if p.State == nil {
		return str(p.Installation.Object, "spec", "adoption", "mode") == "Adopt"
	}
	return p.State.Applied == nil && (str(p.Installation.Object, "spec", "adoption", "mode") == "Adopt" || len(p.State.Adoption) > 0)
}

func (r *Reconciler) step(ctx context.Context, w *writer) (model.Result, error) {
	p := w.Pass
	projectSnapshot(p)
	if err := w.resolve(ctx); err != nil {
		return blocked("RecoveryRequired", err), err
	}
	if p.Installation.GetDeletionTimestamp() != nil {
		if !controllerutil.ContainsFinalizer(p.Installation, model.Finalizer) {
			return model.Result{Done: true}, nil
		}
		if !p.Managed {
			return model.Result{Reason: "ReconciliationPaused", Message: "Unmanaged. Cleanup waits for Managed."}, nil
		}
		if model.AdoptionUnsettled(p.State.Adoption) {
			err := errors.New("adoption checkpoint is unsettled; refusing to start uninstall cleanup")
			return blocked("RecoveryRequired", err), err
		}
		return uninstall.Reconcile(ctx, p)
	}
	if err := loadMembers(ctx, p); err != nil {
		return blocked("RecoveryRequired", err), err
	}
	if !p.Managed {
		return observePaused(ctx, p)
	}
	if p.State.Applied != nil && p.State.Adopted {
		if res, err := clearAdoption(ctx, p); err != nil || res.Changed {
			return res, err
		}
	}
	if adopting(p) {
		a := p.State.Adoption
		if str(a, "lastCheckpoint") == "StartPending" {
			if err := recoverAdoptionStart(ctx, p); err != nil {
				return blocked("RecoveryRequired", err), err
			}
		}
		if p.Paused && (a["networkWriteStarted"] == true || a["transferStarted"] == true) {
			return pauseAdoption(ctx, p)
		}
		if !p.Paused && a["phase"] == "Paused" && a["transferStarted"] == true {
			a["phase"] = "ApplyingComponents"
			switch str(a, "lastCheckpoint") {
			case "ComponentsReady", "ScalePending", "DeparturePending", "StartPending", "VerifyingMember":
				a["phase"] = "MigratingCentral"
			case "VerifyingLayout", "RetiringSharedDeployment", "FinalVerification", "Committed":
				a["phase"] = "Verifying"
			}
			delete(a, "reason")
			delete(a, "message")
		}
		// A live pin can precede metadata transfer. Its recorded source must
		// survive edits even before Migrate sets transferStarted.
		if a["networkWriteStarted"] != true || a["transferStarted"] == true || adoptionMatches(p) {
			res, err := adoption.Prepare(ctx, p)
			if err != nil || !res.Done {
				return res, err
			}
			// Prepare reads back the imported spec and refreshes Installation.
			// Do not let that newer resourceVersion hide a concurrent pause.
			paused, _, err := unstructured.NestedBool(p.Installation.Object, "spec", "upgrade", "paused")
			if err != nil {
				return model.Result{}, err
			}
			if paused != p.Paused {
				return model.Result{}, errSuperseded
			}
		}
		p.Bindings = p.State.Bindings
		if p.State.Inputs == nil {
			p.State.Inputs, _ = p.State.Adoption["importedConfig"].(map[string]any)
		}
	}
	ready, err := prepare(ctx, p)
	if err != nil || !ready.Done {
		return ready, err
	}
	if controllerutil.AddFinalizer(p.Installation, model.Finalizer) {
		return model.Result{Changed: true}, p.Client.Update(ctx, p.Installation)
	}
	if p.State.Applied == nil && !adopting(p) {
		if p.State.Inputs == nil {
			if err := verifyEmpty(ctx, p); err != nil {
				return blocked("ExistingInstallationDetected", err), nil
			}
			p.State.Inputs = p.Config
		}
		// A new request may supersede an incomplete bootstrap. Keep the seed
		// placement and record the new target before dispatching any writes.
		inputHash := hash([]any{p.Config, p.Bundle, p.Installation.GetGeneration()})
		if !started(p.Status) || str(p.Status, "bootstrap", "inputHash") != inputHash {
			p.Status["bootstrap"] = map[string]any{
				"phase": "Applying", "operandWriteStarted": true,
				"inputHash": inputHash, "attemptId": string(p.UID),
				"releaseProfileId": p.Bundle.ProfileID, "lastCheckpoint": "PlacementRecorded",
			}
			return model.Result{Changed: true}, w.Save(ctx)
		}
	}
	if err := w.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return r.network(ctx, p)
}

func prepare(ctx context.Context, p *model.Pass) (model.Result, error) {
	applied := p.State.Applied
	if applied != nil {
		from, fromErr := utilversion.ParseSemantic(applied.Bundle.Version)
		to, toErr := utilversion.ParseSemantic(p.Bundle.Version)
		if fromErr == nil && toErr == nil && to.LessThan(from) {
			return blocked("DowngradeNotSupported", fmt.Errorf("cannot downgrade committed %s to bundled %s", from, to)), nil
		}
		if releasePaused(p) {
			if held, res, err := holdRelease(ctx, p); held {
				return res, err
			}
		}
	}
	if p.Config == nil {
		return blocked("InvalidConfiguration", errors.New("missing spec.config")), nil
	}
	if applied != nil {
		keepInstalledDefaults(p.Config, applied.Config)
	}
	cfg, err := config.Resolve(p.Config)
	if err != nil {
		return blocked("InvalidConfiguration", err), nil
	}
	namespace := str(cfg, "namespace")
	if namespace == "" {
		return blocked("InvalidConfiguration", errors.New("empty workload namespace")), nil
	}
	baseline := p.State.Inputs
	if applied != nil {
		baseline = applied.Config
	}
	if baseline != nil {
		if err := config.ValidateChange(baseline, cfg); err != nil {
			return blocked("UnsafeConfigurationChange", err), nil
		}
	}
	p.Config = cfg
	p.Namespace = namespace
	nodes := &corev1.NodeList{}
	if err := p.Client.List(ctx, nodes); err != nil {
		return model.Result{}, err
	}
	source := ""
	if adopting(p) {
		source = detectedVersion(p)
		if source == "" {
			return blocked("UnsupportedReleaseProfile", errors.New("no detected Helm source version")), nil
		}
	}
	if err := release.Validate(p.Bundle, applied, source, nodes.Items); err != nil {
		return profileFailure(err)
	}
	p.Images, err = release.Images(p.Bundle, cfg)
	if err != nil {
		return profileFailure(err)
	}
	if res, err := preflightPolicyAPIs(ctx, p); err != nil || !res.Done {
		return res, err
	}
	if len(p.Bindings) == 0 {
		if applied != nil || adopting(p) {
			return blocked("RecoveryRequired", errors.New("missing recorded Central bindings")), nil
		}
		p.Bindings, err = central.Select(nodes.Items, cfg)
		if err != nil {
			return blocked("InsufficientCentralNodes", err), nil
		}
		p.State.Bindings = p.Bindings
	}
	return model.Result{Done: true}, nil
}

func profileFailure(err error) (model.Result, error) {
	if errors.Is(err, release.ErrUnsupportedReleaseProfile) {
		return blocked("UnsupportedReleaseProfile", err), nil
	}
	return model.Result{}, err
}

func detectedVersion(p *model.Pass) string {
	if v := str(p.State.Adoption, "detectedVersion"); v != "" {
		return v
	}
	return str(p.Status, "adoption", "detectedVersion")
}

func sameRelease(a, b model.Bundle) bool {
	return a.Version == b.Version && a.TemplateRevision == b.TemplateRevision && reflect.DeepEqual(a.Digests, b.Digests)
}

func keepInstalledDefaults(raw, recorded map[string]any) {
	for _, path := range [][]string{{"networking", "stack"}, {"controller", "strategy"}, {"monitor", "strategy"}, {"ovsOvn", "updateStrategy"}, {"agent", "updateStrategy"}, {"pinger", "updateStrategy"}} {
		if _, found, _ := unstructured.NestedFieldNoCopy(raw, path...); found {
			continue
		}
		if v, found, _ := unstructured.NestedFieldCopy(recorded, path...); found {
			if section, ok := raw[path[0]].(map[string]any); ok {
				section[path[1]] = v
			} else if raw[path[0]] == nil {
				raw[path[0]] = map[string]any{path[1]: v}
			}
		}
	}
}

func str(m map[string]any, path ...string) string {
	s, _, _ := unstructured.NestedString(m, path...)
	return s
}

func hash(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("non-JSON input in internal configuration hash: %v", err))
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func blocked(reason string, err error) model.Result {
	return model.Result{Reason: reason, Message: err.Error()}
}
