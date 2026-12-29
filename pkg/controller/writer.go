package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/resource"
)

const (
	managedUID = model.Group + "/installation-uid"
	intentHash = model.Group + "/intent"
)

var (
	errSuperseded  = errors.New("request changed during reconciliation")
	errTerminating = errors.New("waiting for deletion")
	errUnmanaged   = errors.New("management is paused")
)

type writer struct {
	*model.Pass
	store                 *journal.Store
	recordNamespace       string
	durableState          *model.State
	durableCheckpoints    map[string]any
	seedInitialCheckpoint bool
}

func (w *writer) Save(ctx context.Context) error {
	if w == nil || w.Pass == nil {
		return errors.New("writer pass is nil")
	}
	if !w.Managed {
		return errUnmanaged
	}
	if w.store == nil || w.State == nil || w.store.State != w.State {
		return errors.New("reconciliation state is not open")
	}
	if err := w.validateForSave(ctx); err != nil {
		w.rollbackDurable()
		return err
	}
	if err := w.store.Save(ctx); err != nil {
		w.rollbackDurable()
		return err
	}
	if w.store.Namespace != "" {
		w.recordNamespace = w.store.Namespace
		w.Namespace = w.store.Namespace
	}
	w.captureDurable()
	return nil
}

func (w *writer) validateForSave(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.validateNamespace(); err != nil {
		return err
	}
	if err := w.validateCachedMemberReferences(); err != nil {
		return err
	}
	if len(w.State.Move) > 0 && w.Installation != nil && w.Installation.GetDeletionTimestamp() == nil {
		return w.recheckMoveMember(ctx)
	}
	return nil
}

func (w *writer) validateNamespace() error {
	if w.Namespace == "" {
		return errors.New("workload namespace is empty")
	}
	if w.store.Exists {
		// The store rejects a changed recorded namespace with its original
		// conflict error before writing any state.
		return nil
	}
	recorded := w.recordNamespace
	if recorded == "" {
		recorded = w.store.Namespace
	}
	if recorded == "" || w.Namespace == recorded || adopting(w.Pass) {
		return nil
	}
	return fmt.Errorf("workload namespace %s does not match recorded namespace %s", w.Namespace, recorded)
}

func (w *writer) validateCachedMemberReferences() error {
	for name, member := range w.Members {
		if member == nil {
			continue
		}
		if err := validateMemberReference(member, name, w.UID); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) recheckMoveMember(ctx context.Context) error {
	slot := str(w.State.Move, "slot")
	switch slot {
	case model.SlotName(0), model.SlotName(1), model.SlotName(2):
	default:
		return nil
	}
	live := model.Member()
	if err := w.Client.Get(ctx, client.ObjectKey{Name: slot}, live); err != nil {
		return err
	}
	return validateMemberReference(live, slot, w.UID)
}

func validateMemberReference(member *unstructured.Unstructured, name string, uid types.UID) error {
	if member == nil {
		return fmt.Errorf("member %s belongs to another Installation", name)
	}
	refUID, found, err := unstructured.NestedString(member.Object, "spec", "installationRef", "uid")
	if err != nil {
		return fmt.Errorf("read member %s spec.installationRef.uid: %w", name, err)
	}
	if !found || refUID != string(uid) {
		return fmt.Errorf("member %s belongs to another Installation", name)
	}
	refName, foundName, err := unstructured.NestedString(member.Object, "spec", "installationRef", "name")
	if err != nil {
		return fmt.Errorf("read member %s spec.installationRef.name: %w", name, err)
	}
	if foundName && refName != "" && refName != model.Name {
		return fmt.Errorf("member %s belongs to another Installation", name)
	}
	return nil
}

func (w *writer) captureDurable() {
	if w.State != nil {
		w.durableState = cloneState(w.State)
	}
	w.durableCheckpoints = snapshotCheckpointStatus(w.Status)
}

func (w *writer) rollbackDurable() {
	if w == nil || w.Pass == nil {
		return
	}
	if w.durableState != nil && w.State != nil {
		*w.State = *cloneState(w.durableState)
	}
	if w.recordNamespace != "" {
		w.Namespace = w.recordNamespace
	}
	w.restoreDurableCheckpoints()
}

func (w *writer) commitStore(ctx context.Context) error {
	if w == nil || w.store == nil {
		return errors.New("reconciliation state is not open")
	}
	if err := w.store.Save(ctx); err != nil {
		return err
	}
	if w.store.Namespace != "" {
		w.recordNamespace = w.store.Namespace
		w.Namespace = w.store.Namespace
	}
	w.captureDurable()
	return nil
}

var checkpointStatusFields = []string{
	"currentVersion", "appliedRevision", "appliedConfigHash",
	"bootstrap", "adoption", "upgrade", "uninstall",
}

func snapshotCheckpointStatus(status map[string]any) map[string]any {
	out := map[string]any{}
	for _, key := range checkpointStatusFields {
		if value, ok := status[key]; ok {
			out[key] = cloneStatusValue(value)
		}
	}
	return out
}

func (w *writer) restoreDurableCheckpoints() {
	if w == nil || w.Status == nil {
		return
	}
	for _, key := range checkpointStatusFields {
		if value, ok := w.durableCheckpoints[key]; ok {
			w.Status[key] = cloneStatusValue(value)
		} else {
			delete(w.Status, key)
		}
	}
}

func cloneStatusValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = cloneStatusValue(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = cloneStatusValue(item)
		}
		return out
	case []string:
		return slices.Clone(typed)
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, item := range typed {
			out[key] = item
		}
		return out
	case map[string]bool:
		out := make(map[string]bool, len(typed))
		for key, item := range typed {
			out[key] = item
		}
		return out
	case []byte:
		return append([]byte(nil), typed...)
	default:
		return typed
	}
}

func cloneState(state *model.State) *model.State {
	if state == nil {
		return nil
	}
	out := *state
	out.Inputs = cloneStringAnyMap(state.Inputs)
	out.Release = cloneBundlePointer(state.Release)
	out.LastAdoption = cloneStringAnyMap(state.LastAdoption)
	out.Applied = cloneSnapshot(state.Applied)
	out.Bindings = cloneBindings(state.Bindings)
	out.Inventory = cloneInventory(state.Inventory)
	out.Cleanup = cloneCleanupPlan(state.Cleanup)
	out.Pending = cloneIntent(state.Pending)
	out.Bootstrap = cloneStringAnyMap(state.Bootstrap)
	out.Adoption = cloneStringAnyMap(state.Adoption)
	out.Upgrade = cloneStringAnyMap(state.Upgrade)
	out.Move = cloneStringAnyMap(state.Move)
	out.Progress = cloneStringAnyMap(state.Progress)
	out.Overrides = cloneStringAnyMap(state.Overrides)
	if state.Source != nil {
		out.Source = make(map[string]types.UID, len(state.Source))
		for key, value := range state.Source {
			out.Source[key] = value
		}
	}
	out.SharedTemplate = append([]byte(nil), state.SharedTemplate...)
	return &out
}

func cloneStringAnyMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	out := make(map[string]any, len(source))
	for key, value := range source {
		out[key] = cloneStatusValue(value)
	}
	return out
}

func cloneBundlePointer(bundle *model.Bundle) *model.Bundle {
	if bundle == nil {
		return nil
	}
	cloned := cloneBundle(*bundle)
	return &cloned
}

func cloneBundle(bundle model.Bundle) model.Bundle {
	out := bundle
	out.Architectures = slices.Clone(bundle.Architectures)
	out.UpgradeFrom = slices.Clone(bundle.UpgradeFrom)
	return out
}

func cloneSnapshot(snapshot *model.Snapshot) *model.Snapshot {
	if snapshot == nil {
		return nil
	}
	out := *snapshot
	out.Config = cloneStringAnyMap(snapshot.Config)
	out.Bundle = cloneBundle(snapshot.Bundle)
	out.Bindings = cloneBindings(snapshot.Bindings)
	return &out
}

func cloneBindings(bindings []model.Binding) []model.Binding {
	if bindings == nil {
		return nil
	}
	out := make([]model.Binding, len(bindings))
	for i, binding := range bindings {
		out[i] = binding
		out[i].StartupIPs = slices.Clone(binding.StartupIPs)
	}
	return out
}

func cloneEntry(entry model.Entry) model.Entry {
	entry.Managed = append([]byte(nil), entry.Managed...)
	return entry
}

func cloneInventory(inventory map[string]model.Entry) map[string]model.Entry {
	if inventory == nil {
		return nil
	}
	out := make(map[string]model.Entry, len(inventory))
	for key, entry := range inventory {
		out[key] = cloneEntry(entry)
	}
	return out
}

func cloneCleanupPlan(plan *model.CleanupPlan) *model.CleanupPlan {
	if plan == nil {
		return nil
	}
	out := &model.CleanupPlan{NextStage: plan.NextStage}
	if plan.Entries != nil {
		out.Entries = make([]model.Entry, len(plan.Entries))
		for i, entry := range plan.Entries {
			out.Entries[i] = cloneEntry(entry)
		}
	}
	out.WorkloadOwners = slices.Clone(plan.WorkloadOwners)
	return out
}

func cloneIntent(intent *model.Intent) *model.Intent {
	if intent == nil {
		return nil
	}
	out := *intent
	out.Entry = cloneEntry(intent.Entry)
	return &out
}

func (w *writer) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	live := model.Installation()
	if err := w.Client.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
		return err
	}
	if !w.Managed || live.GetUID() != w.UID || live.GetDeletionTimestamp().IsZero() != w.Installation.GetDeletionTimestamp().IsZero() {
		return errSuperseded
	}
	// Management state is sampled at entry. A concurrent edit of anything else
	// invalidates this pass before dispatch, including adoption and upgrade pause.
	if live.GetGeneration() != w.Installation.GetGeneration() {
		a, _, err := unstructured.NestedMap(live.Object, "spec")
		if err != nil {
			return err
		}
		b, _, err := unstructured.NestedMap(w.Installation.Object, "spec")
		if err != nil {
			return err
		}
		delete(a, "managementState")
		delete(b, "managementState")
		if !reflect.DeepEqual(a, b) {
			return errSuperseded
		}
	}
	for key, m := range w.Members {
		if m == nil || w.Installation.GetDeletionTimestamp() != nil {
			continue
		}
		if err := validateMemberReference(m, key, w.UID); err != nil {
			return err
		}
		current := model.Member()
		if err := w.Client.Get(ctx, client.ObjectKey{Name: key}, current); err != nil {
			return err
		}
		if err := validateMemberReference(current, key, w.UID); err != nil {
			return err
		}
		if current.GetUID() != m.GetUID() || current.GetGeneration() != m.GetGeneration() || current.GetDeletionTimestamp() != nil {
			return errSuperseded
		}
	}
	return nil
}

func asObject(e model.Entry) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schema.FromAPIVersionAndKind(e.APIVersion, e.Kind))
	u.SetNamespace(e.Namespace)
	u.SetName(e.Name)
	return u
}

func (w *writer) begin(ctx context.Context, e model.Entry, action string) error {
	return w.beginObserved(ctx, e, action, "")
}

func (w *writer) beginObserved(ctx context.Context, e model.Entry, action, resourceVersion string) error {
	if !w.Managed {
		return errUnmanaged
	}
	if w.State.Pending != nil {
		return fmt.Errorf("unresolved action on %s", w.State.Pending.Key)
	}
	if !slices.Contains(w.Installation.GetFinalizers(), model.Finalizer) {
		return errors.New("installation finalizer missing")
	}
	key := model.Key(e.Kind, e.Namespace, e.Name)
	w.State.Pending = &model.Intent{
		Entry: e, Key: key, Action: action, Hash: hash(e.Managed), UID: e.UID,
		RequestUID: w.UID, ResourceVersion: resourceVersion, Generation: w.Installation.GetGeneration(),
	}
	if err := w.Save(ctx); err != nil {
		w.State.Pending = nil
		return err
	}
	if err := w.Check(ctx); err != nil {
		return w.rejected(ctx, err)
	}
	return nil
}

// Only a pre-dispatch failure or an explicit API rejection proves that no
// effect was issued. A transport failure must leave the intent for resolve.
func (w *writer) rejected(ctx context.Context, cause error) error {
	i := w.State.Pending
	w.State.Pending = nil
	if err := w.Save(ctx); err != nil {
		w.State.Pending = i
		return errors.Join(cause, err)
	}
	return cause
}

// resolve observes a previously issued effect before any other write. An
// unchanged update or delete with verified identity and ownership clears its
// unissued intent. An ambiguous create response is never permission to adopt a
// foreign namesake; only an absent name under management proves that there is
// no live effect to preserve before recomputing the target.
func (w *writer) resolve(ctx context.Context) error {
	i := w.State.Pending
	if i == nil {
		return nil
	}
	e := i.Entry
	if i.RequestUID != w.UID || e.Kind == "" || e.Name == "" || e.APIVersion == "" ||
		i.Key != model.Key(e.Kind, e.Namespace, e.Name) || i.Hash != hash(e.Managed) ||
		i.UID != e.UID || (e.Kind == "Secret" && len(e.Managed) != 0) {
		return fmt.Errorf("invalid pending identity or intent hash for %s", i.Key)
	}
	switch i.Action {
	case "create":
	case "update", "delete":
		if i.UID == "" {
			return fmt.Errorf("missing UID for pending %s of %s", i.Action, i.Key)
		}
	default:
		return fmt.Errorf("unknown pending action %q on %s", i.Action, i.Key)
	}
	live := asObject(e)
	err := w.Client.Get(ctx, client.ObjectKeyFromObject(live), live)
	switch {
	case apierrors.IsNotFound(err) && i.Action == "delete":
		return w.settle(ctx, nil)
	case apierrors.IsNotFound(err) && i.Action == "create" && w.Managed && i.UID == "":
		// A named create whose object is verifiably absent has no live effect.
		// Clear the write-ahead record so the pass recomputes the latest target.
		return w.settle(ctx, nil)
	case err != nil:
		return fmt.Errorf("verify pending %s of %s: %w", i.Action, i.Key, err)
	}
	if (i.Action == "update" || i.Action == "delete") && w.unissued(i, live) {
		// The exact observed object is unchanged, so the conditional write was
		// never dispatched. Keep the previous inventory and let the next pass
		// recompute the latest target instead of replaying this intent.
		return w.clearPending(ctx)
	}
	return w.confirm(ctx, live)
}

// unissued proves that a write-ahead update or delete intent could not have
// changed the live object. Kubernetes resourceVersions advance on every write,
// so an identical UID and nonempty resourceVersion identify the exact object
// observed before dispatch. Ownership must still be unambiguous and verified.
func (w *writer) unissued(i *model.Intent, live client.Object) bool {
	if !w.Managed || i.UID == "" || i.ResourceVersion == "" ||
		live.GetUID() != i.UID || live.GetResourceVersion() != i.ResourceVersion ||
		live.GetDeletionTimestamp() != nil {
		return false
	}
	if uid, ok := live.GetAnnotations()[managedUID]; ok && uid != string(w.UID) {
		return false
	}
	if i.Entry.Retain {
		return i.Action == "update" && noControllerOwner(live)
	}
	if installationOwns(live, w.UID) {
		return true
	}
	return i.Action == "update" && w.adoptionTransferred(i, live)
}

func (w *writer) adoptionTransferred(i *model.Intent, live client.Object) bool {
	if w.State == nil || w.State.Source[i.Key] != i.UID || !noControllerOwner(live) {
		return false
	}
	if w.State.Adoption["metadataTransferDone"] == true {
		return true
	}
	switch transferred := w.State.Adoption["metadataTransferredObjects"].(type) {
	case []any:
		for _, value := range transferred {
			if key, ok := value.(string); ok && key == i.Key {
				return true
			}
		}
	case []string:
		return slices.Contains(transferred, i.Key)
	}
	return false
}

func installationOwns(live client.Object, uid types.UID) bool {
	want := model.Owner(uid)
	count := 0
	for _, ref := range live.GetOwnerReferences() {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		count++
		if ref.APIVersion != want.APIVersion || ref.Kind != want.Kind || ref.Name != want.Name || ref.UID != want.UID {
			return false
		}
	}
	return count == 1
}

func noControllerOwner(live client.Object) bool {
	for _, ref := range live.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller {
			return false
		}
	}
	return true
}

func (w *writer) confirm(ctx context.Context, live client.Object) error {
	i := w.State.Pending
	e := i.Entry
	switch {
	case live.GetUID() == "" || i.UID != "" && i.UID != live.GetUID():
		return fmt.Errorf("unexpected UID for %s, verify ownership", i.Key)
	case live.GetDeletionTimestamp() != nil:
		return fmt.Errorf("%w of %s", errTerminating, i.Key)
	case i.Action == "delete":
		return fmt.Errorf("pending delete of %s is not confirmed", i.Key)
	case live.GetAnnotations()[managedUID] != string(w.UID) || live.GetAnnotations()[intentHash] != i.Hash ||
		!e.Retain && !metav1.IsControlledBy(live, w.Installation) || e.Retain && metav1.GetControllerOf(live) != nil:
		return fmt.Errorf("unverified ownership or intent for pending %s of %s", i.Action, i.Key)
	}
	e.UID = live.GetUID()
	// An accepted workload write can outlive its intent and a change to
	// Unmanaged, even when the Kube-OVN version stays the same.
	if w.State.Applied != nil && (e.Kind == "Deployment" || e.Kind == "DaemonSet") {
		e.RolloutGeneration = live.GetGeneration()
	}
	return w.settle(ctx, &e)
}

// resolve runs before any pass-local edits. Its only Unmanaged write settles a
// verified intent on the existing checkpoint, never creates a fresh checkpoint.
func (w *writer) settle(ctx context.Context, entry *model.Entry) error {
	i := w.State.Pending
	if i == nil || !w.pendingStoreReady() {
		return errors.New("no matching reconciliation state for pending action")
	}
	old, tracked := w.State.Inventory[i.Key]
	if entry == nil {
		delete(w.State.Inventory, i.Key)
	} else {
		w.State.Inventory[i.Key] = *entry
	}
	if err := w.clearPending(ctx); err != nil {
		if tracked {
			w.State.Inventory[i.Key] = old
		} else {
			delete(w.State.Inventory, i.Key)
		}
		return err
	}
	return nil
}

func (w *writer) clearPending(ctx context.Context) error {
	i := w.State.Pending
	if i == nil || !w.pendingStoreReady() {
		return errors.New("no matching reconciliation state for pending action")
	}
	w.State.Pending = nil
	if err := w.commitStore(ctx); err != nil {
		w.State.Pending = i
		return err
	}
	return nil
}

func (w *writer) pendingStoreReady() bool {
	if w == nil || w.store == nil || !w.store.Exists || w.State == nil || w.store.State != w.State {
		return false
	}
	recorded := w.recordNamespace
	if recorded == "" {
		recorded = w.store.Namespace
	}
	if recorded == "" || w.Namespace != recorded {
		return false
	}
	return w.store.Namespace == "" || w.store.Namespace == recorded
}

func (w *writer) Delete(ctx context.Context, e model.Entry) (bool, error) {
	if !w.Managed {
		return false, errUnmanaged
	}
	if w.State.Pending != nil {
		return false, fmt.Errorf("unresolved action on %s", w.State.Pending.Key)
	}
	if e.Retain || e.UID == "" {
		return false, fmt.Errorf("refusing deletion of unverified %s/%s", e.Kind, e.Name)
	}
	obj := asObject(e)
	obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(w.UID)})
	guard := &intentClient{Client: w.Client, writer: w, entry: e}
	changed, err := resource.Delete(ctx, guard, obj, e.UID)
	if err != nil {
		return false, err
	}
	if !guard.issued {
		// resource.Delete also returns false for a terminating object.
		if err := w.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj); !apierrors.IsNotFound(err) {
			if err != nil {
				return false, err
			}
			return false, fmt.Errorf("%w of %s", errTerminating, e.Name)
		}
		delete(w.State.Inventory, model.Key(e.Kind, e.Namespace, e.Name))
		return false, w.Save(ctx)
	}
	if err := w.resolve(ctx); err != nil {
		return false, err
	}
	return changed, nil
}

func (w *writer) Ensure(ctx context.Context, desired client.Object) (bool, error) {
	if !w.Managed {
		return false, errUnmanaged
	}
	if w.State.Pending != nil {
		return false, fmt.Errorf("unresolved action on %s", w.State.Pending.Key)
	}
	gvk, err := apiutil.GVKForObject(desired, w.Client.Scheme())
	if err != nil {
		return false, err
	}
	e := model.Entry{APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind, Namespace: desired.GetNamespace(), Name: desired.GetName()}
	if w.Paused && adopting(w.Pass) {
		slot := str(w.State.Adoption, "currentMember")
		if e.Kind != "Deployment" || slot == "" || desired.GetLabels()[model.SlotLabel] != slot || !model.AdoptionRoundInFlight(w.State.Adoption) {
			return false, fmt.Errorf("paused adoption does not authorize changing %s %s", e.Kind, e.Name)
		}
	}
	key := model.Key(e.Kind, e.Namespace, e.Name)
	prior, tracked := w.State.Inventory[key]
	e.Retain = e.Kind == "CustomResourceDefinition" || e.Kind == "Namespace" || e.Kind == "PriorityClass"
	expected := prior.UID
	if !tracked {
		expected = w.State.Source[key]
	}
	obj := desired.DeepCopyObject().(client.Object)
	var previous client.Object
	if len(prior.Managed) > 0 {
		previous = desired.DeepCopyObject().(client.Object)
		reflect.ValueOf(previous).Elem().SetZero()
		if err := journal.Unpack(prior.Managed, previous); err != nil {
			return false, err
		}
	}
	if w.Legacy && expected != "" {
		if err := w.keepSelectors(ctx, obj, previous, expected); err != nil {
			return false, err
		}
	}
	if !e.Retain {
		obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(w.UID)})
	}
	a := obj.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[managedUID] = string(w.UID)
	obj.SetAnnotations(a)
	if e.Kind != "Secret" && !e.Retain {
		e.Managed, err = journal.Pack(obj)
		if err != nil {
			return false, err
		}
	}
	// The marker disambiguates timeouts, including an update to a previously owned resource.
	a[intentHash] = hash(e.Managed)
	obj.SetAnnotations(a)
	// Delay the write-ahead record until Apply finds a real change.
	guard := &intentClient{Client: w.Client, writer: w, entry: e}
	result, changed, err := resource.Apply(ctx, guard, obj, previous, expected, !tracked && expected != "")
	if err != nil {
		if guard.issued && apierrors.IsAlreadyExists(err) {
			return false, w.resolve(ctx)
		}
		return false, err
	}
	if result == nil {
		return false, fmt.Errorf("no live object for %s", key)
	}
	if changed || guard.issued {
		if err := w.confirm(ctx, result); err != nil {
			return false, err
		}
	} else {
		e.UID = result.GetUID()
		e.RolloutGeneration = prior.RolloutGeneration
		w.State.Inventory[key] = e
	}
	return changed, nil
}

func (w *writer) keepSelectors(ctx context.Context, obj, prior client.Object, expected types.UID) error {
	switch obj.(type) {
	case *appsv1.Deployment, *appsv1.DaemonSet, *corev1.Service:
	default:
		return nil
	}
	if prior == nil {
		prior = obj.DeepCopyObject().(client.Object)
		if err := w.Client.Get(ctx, client.ObjectKeyFromObject(obj), prior); err != nil {
			return err
		}
		if prior.GetUID() != expected {
			return fmt.Errorf("source UID changed for %s", obj.GetName())
		}
	}
	resource.PreserveLegacySelectors(obj, prior)
	return nil
}

type intentClient struct {
	client.Client
	writer *writer
	entry  model.Entry
	issued bool
}

func (c *intentClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	// Typed clients may strip TypeMeta on reads. Kind and apiVersion identify
	// the request, so their absence must not manufacture a managed-field diff.
	if obj.GetObjectKind().GroupVersionKind().Empty() {
		obj.GetObjectKind().SetGroupVersionKind(schema.FromAPIVersionAndKind(c.entry.APIVersion, c.entry.Kind))
	}
	return nil
}

func (c *intentClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := c.writer.begin(ctx, c.entry, "create"); err != nil {
		return err
	}
	c.issued = true
	return c.dispatched(ctx, c.Client.Create(ctx, obj, opts...))
}

func (c *intentClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	c.entry.UID = obj.GetUID()
	if err := c.writer.beginObserved(ctx, c.entry, "update", obj.GetResourceVersion()); err != nil {
		return err
	}
	c.issued = true
	return c.dispatched(ctx, c.Client.Update(ctx, obj, opts...))
}

func (c *intentClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.entry.UID = obj.GetUID()
	if err := c.writer.beginObserved(ctx, c.entry, "delete", obj.GetResourceVersion()); err != nil {
		return err
	}
	c.issued = true
	return c.dispatched(ctx, c.Client.Delete(ctx, obj, opts...))
}

func (c *intentClient) dispatched(ctx context.Context, err error) error {
	if explicitAPIRejection(err) || (apierrors.IsNotFound(err) && c.writer.State.Pending.Action != "delete") {
		return c.writer.rejected(ctx, err)
	}
	return err
}

// explicitAPIRejection reports responses that reject or throttle a request
// before it can take effect. AlreadyExists is deliberately excluded because a
// lost create acknowledgement can surface that response on a retry; resolve
// must verify ownership and UID first. Transport and server errors remain
// ambiguous until observed.
func explicitAPIRejection(err error) bool {
	return apierrors.IsBadRequest(err) ||
		apierrors.IsUnauthorized(err) ||
		apierrors.IsForbidden(err) ||
		apierrors.IsInvalid(err) ||
		apierrors.IsConflict(err) ||
		apierrors.IsGone(err) ||
		apierrors.IsNotAcceptable(err) ||
		apierrors.IsMethodNotSupported(err) ||
		apierrors.IsTooManyRequests(err) ||
		apierrors.IsRequestEntityTooLargeError(err) ||
		apierrors.IsUnsupportedMediaType(err)
}
