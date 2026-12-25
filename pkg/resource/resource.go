// Package resource reconciles Kubernetes objects without server-side apply.
// It preserves Kubernetes defaults, injected values, immutable allocations and
// ownership evidence while reconciling the fields owned by the Operator.
package resource

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

var (
	// ErrInvalidObject reports an object that cannot identify a live resource.
	ErrInvalidObject = errors.New("invalid resource object")
	// ErrUIDMismatch reports that a live object does not have the recorded UID.
	ErrUIDMismatch = errors.New("resource UID mismatch")
	// ErrOwnershipConflict reports missing, disputed or foreign controller ownership.
	ErrOwnershipConflict = errors.New("resource ownership conflict")
	// ErrTerminating reports an object whose deletion has already begun.
	ErrTerminating = errors.New("resource is terminating")
)

const (
	kubeOVNSecretName     = "kube-ovn-tls" // #nosec G101 -- Kubernetes resource name.
	tlsCertificateHashKey = "kube-ovn.io/kube-ovn-tls-cert-hash"
)

// Apply reconciles desired onto the live object, preserving fields outside
// Operator management. previous is the last rendered object, when available.
// A successful create or update returns the written object and true.
func Apply(ctx context.Context, c client.Client, desired, previous client.Object, expectedUID types.UID, adopt bool) (client.Object, bool, error) {
	if ctx == nil {
		return nil, false, fmt.Errorf("%w: context is nil", ErrInvalidObject)
	}
	if c == nil || isNilObject(desired) {
		return nil, false, fmt.Errorf("%w: client or desired object is nil", ErrInvalidObject)
	}
	if desired.GetName() == "" {
		return nil, false, fmt.Errorf("%w: desired object has no name", ErrInvalidObject)
	}
	if err := validateControllerCount(desired); err != nil {
		return nil, false, err
	}
	if err := validatePrevious(desired, previous); err != nil {
		return nil, false, err
	}

	gvk, err := objectGVK(c, desired)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrInvalidObject, err)
	}
	if err := validatePreviousKind(c, gvk, previous); err != nil {
		return nil, false, err
	}
	live := emptyObject(desired, gvk)
	err = c.Get(ctx, client.ObjectKeyFromObject(desired), live)
	if apierrors.IsNotFound(err) {
		created := desired.DeepCopyObject().(client.Object)
		if createErr := c.Create(ctx, created); createErr != nil {
			return nil, false, fmt.Errorf("create %s %s/%s: %w", gvk.Kind, desired.GetNamespace(), desired.GetName(), createErr)
		}
		return created, true, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("get %s %s/%s: %w", gvk.Kind, desired.GetNamespace(), desired.GetName(), err)
	}

	if expectedUID != "" && live.GetUID() != expectedUID {
		return nil, false, fmt.Errorf("%w: %s %s/%s has UID %q, expected %q", ErrUIDMismatch, gvk.Kind, live.GetNamespace(), live.GetName(), live.GetUID(), expectedUID)
	}
	if !live.GetDeletionTimestamp().IsZero() {
		return nil, false, fmt.Errorf("%w: %s %s/%s", ErrTerminating, gvk.Kind, live.GetNamespace(), live.GetName())
	}
	if err := verifyOwnership(live, desired, previous, adopt); err != nil {
		return nil, false, err
	}

	liveMap, err := objectMap(live)
	if err != nil {
		return nil, false, fmt.Errorf("encode live %s %s/%s: %w", gvk.Kind, live.GetNamespace(), live.GetName(), err)
	}
	desiredMap, err := objectMap(desired)
	if err != nil {
		return nil, false, fmt.Errorf("encode desired %s %s/%s: %w", gvk.Kind, desired.GetNamespace(), desired.GetName(), err)
	}
	var previousMap map[string]any
	if !isNilObject(previous) {
		previousMap, err = objectMap(previous)
		if err != nil {
			return nil, false, fmt.Errorf("encode previous %s %s/%s: %w", gvk.Kind, desired.GetNamespace(), desired.GetName(), err)
		}
	}

	kind := gvk.Kind
	if kind == "" {
		kind = concreteKind(desired)
	}
	merged, err := reconcileObject(liveMap, desiredMap, previousMap, mergeContext{kind: kind, name: live.GetName(), adopt: adopt})
	if err != nil {
		return nil, false, fmt.Errorf("reconcile %s %s/%s: %w", kind, live.GetNamespace(), live.GetName(), err)
	}
	if equivalentValue(liveMap, merged, "") {
		return live, false, nil
	}

	updated, err := objectFromMap(live, merged)
	if err != nil {
		return nil, false, fmt.Errorf("decode merged %s %s/%s: %w", kind, live.GetNamespace(), live.GetName(), err)
	}
	if err := c.Update(ctx, updated); err != nil {
		return nil, false, fmt.Errorf("update %s %s/%s: %w", kind, live.GetNamespace(), live.GetName(), err)
	}
	return updated, true, nil
}

// Delete removes obj only when its live UID, controller ownership and observed
// resourceVersion still match. It returns false when the object is already
// absent or has already begun deletion.
func Delete(ctx context.Context, c client.Client, obj client.Object, uid types.UID) (bool, error) {
	if ctx == nil {
		return false, fmt.Errorf("%w: context is nil", ErrInvalidObject)
	}
	if c == nil || isNilObject(obj) {
		return false, fmt.Errorf("%w: client or object is nil", ErrInvalidObject)
	}
	if obj.GetName() == "" {
		return false, fmt.Errorf("%w: object has no name", ErrInvalidObject)
	}
	if err := validateControllerCount(obj); err != nil {
		return false, err
	}

	gvk, err := objectGVK(c, obj)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidObject, err)
	}
	live := emptyObject(obj, gvk)
	err = c.Get(ctx, client.ObjectKeyFromObject(obj), live)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get %s %s/%s: %w", gvk.Kind, obj.GetNamespace(), obj.GetName(), err)
	}

	expectedUID := uid
	if objectUID := obj.GetUID(); objectUID != "" {
		if expectedUID != "" && expectedUID != objectUID {
			return false, fmt.Errorf("%w: supplied UID %q differs from object UID %q", ErrUIDMismatch, expectedUID, objectUID)
		}
		expectedUID = objectUID
	}
	if expectedUID != "" && live.GetUID() != expectedUID {
		return false, fmt.Errorf("%w: %s %s/%s has UID %q, expected %q", ErrUIDMismatch, gvk.Kind, live.GetNamespace(), live.GetName(), live.GetUID(), expectedUID)
	}
	if !live.GetDeletionTimestamp().IsZero() {
		return false, nil
	}
	if err := verifyDeleteOwnership(live, obj); err != nil {
		return false, err
	}

	deleteUID := expectedUID
	if deleteUID == "" {
		deleteUID = live.GetUID()
	}
	resourceVersion := obj.GetResourceVersion()
	if resourceVersion == "" {
		resourceVersion = live.GetResourceVersion()
	}
	preconditions := &metav1.Preconditions{}
	hasPrecondition := false
	if deleteUID != "" {
		preconditions.UID = &deleteUID
		hasPrecondition = true
	}
	if resourceVersion != "" {
		preconditions.ResourceVersion = &resourceVersion
		hasPrecondition = true
	}
	options := &client.DeleteOptions{}
	if hasPrecondition {
		options.Preconditions = preconditions
	}
	if err := c.Delete(ctx, live, options); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("delete %s %s/%s: %w", gvk.Kind, live.GetNamespace(), live.GetName(), err)
	}
	return true, nil
}

func validateControllerCount(obj client.Object) error {
	if count := len(controllerReferences(obj.GetOwnerReferences())); count > 1 {
		return fmt.Errorf("%w: %T has %d controller owners", ErrOwnershipConflict, obj, count)
	}
	return nil
}

func validatePreviousKind(c client.Client, desired schema.GroupVersionKind, previous client.Object) error {
	if isNilObject(previous) {
		return nil
	}
	previousGVK, err := objectGVK(c, previous)
	if err != nil {
		return fmt.Errorf("%w: previous object: %w", ErrInvalidObject, err)
	}
	if previousGVK.GroupKind() != desired.GroupKind() {
		return fmt.Errorf("%w: previous kind %s does not match desired kind %s", ErrInvalidObject, previousGVK.GroupKind(), desired.GroupKind())
	}
	return nil
}

func validatePrevious(desired, previous client.Object) error {
	if isNilObject(previous) {
		return nil
	}
	if err := validateControllerCount(previous); err != nil {
		return err
	}
	if desired.GetName() != previous.GetName() || desired.GetNamespace() != previous.GetNamespace() {
		return fmt.Errorf("%w: previous object %s/%s does not match %s/%s", ErrInvalidObject, previous.GetNamespace(), previous.GetName(), desired.GetNamespace(), desired.GetName())
	}
	return nil
}

func objectGVK(c client.Client, obj client.Object) (schema.GroupVersionKind, error) {
	gvk := obj.GetObjectKind().GroupVersionKind()
	if c != nil && c.Scheme() != nil {
		resolved, err := apiutil.GVKForObject(obj, c.Scheme())
		if err == nil {
			return resolved, nil
		}
		if gvk.Empty() {
			return schema.GroupVersionKind{}, err
		}
	}
	if gvk.Empty() {
		return schema.GroupVersionKind{}, errors.New("object has no GroupVersionKind")
	}
	return gvk, nil
}

func emptyObject(template client.Object, gvk schema.GroupVersionKind) client.Object {
	if _, ok := template.(*unstructured.Unstructured); ok {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		return obj
	}
	t := reflect.TypeOf(template)
	if t.Kind() == reflect.Pointer {
		obj, ok := reflect.New(t.Elem()).Interface().(client.Object)
		if ok {
			return obj
		}
	}
	return &unstructured.Unstructured{Object: map[string]any{}}
}

func objectKindName(obj client.Object) string {
	if kind := obj.GetObjectKind().GroupVersionKind().Kind; kind != "" {
		return kind
	}
	return concreteKind(obj)
}

func concreteKind(obj client.Object) string {
	switch obj.(type) {
	case *corev1.Service:
		return "Service"
	case *corev1.Secret:
		return "Secret"
	case *corev1.ConfigMap:
		return "ConfigMap"
	case *appsv1.Deployment:
		return "Deployment"
	case *appsv1.DaemonSet:
		return "DaemonSet"
	}
	t := reflect.TypeOf(obj)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil {
		return ""
	}
	return t.Name()
}

func objectMap(obj client.Object) (map[string]any, error) {
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return deepCopyMap(u.Object), nil
	}
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	return deepCopyMap(raw), nil
}

func objectFromMap(template client.Object, content map[string]any) (client.Object, error) {
	if _, ok := template.(*unstructured.Unstructured); ok {
		return &unstructured.Unstructured{Object: deepCopyMap(content)}, nil
	}
	t := reflect.TypeOf(template)
	if t.Kind() != reflect.Pointer {
		return nil, fmt.Errorf("%w: template %T is not a pointer", ErrInvalidObject, template)
	}
	obj, ok := reflect.New(t.Elem()).Interface().(client.Object)
	if !ok {
		return nil, fmt.Errorf("%w: template %T does not implement client.Object", ErrInvalidObject, template)
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(content, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func isNilObject(obj client.Object) bool {
	if obj == nil {
		return true
	}
	value := reflect.ValueOf(obj)
	return value.Kind() == reflect.Pointer && value.IsNil()
}

func verifyOwnership(live, desired, previous client.Object, adopt bool) error {
	liveControllers := controllerReferences(live.GetOwnerReferences())
	if len(liveControllers) > 1 {
		return fmt.Errorf("%w: %s %s/%s has %d controller owners", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), len(liveControllers))
	}
	desiredController := soleController(desired.GetOwnerReferences())
	previousController := client.Object(nil)
	if !isNilObject(previous) {
		previousController = previous
	}
	previousControllerRef := (*metav1.OwnerReference)(nil)
	if previousController != nil {
		previousControllerRef = soleController(previousController.GetOwnerReferences())
	}

	var liveController *metav1.OwnerReference
	if len(liveControllers) == 1 {
		liveController = &liveControllers[0]
	}
	switch {
	case liveController != nil && desiredController != nil:
		if ownerMatches(*liveController, *desiredController) {
			return nil
		}
		return fmt.Errorf("%w: %s %s/%s is controlled by %s/%s with UID %q", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), liveController.Kind, liveController.Name, liveController.UID)
	case liveController != nil && previousControllerRef != nil && ownerMatches(*liveController, *previousControllerRef):
		return nil
	case liveController != nil:
		return fmt.Errorf("%w: %s %s/%s has an unexpected controller %s/%s", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), liveController.Kind, liveController.Name)
	case desiredController != nil:
		if adopt || (previousControllerRef != nil && ownerMatches(*desiredController, *previousControllerRef)) {
			return nil
		}
		return fmt.Errorf("%w: %s %s/%s has no owner reference for %s/%s", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), desiredController.Kind, desiredController.Name)
	default:
		return nil
	}
}

func verifyDeleteOwnership(live, target client.Object) error {
	liveControllers := controllerReferences(live.GetOwnerReferences())
	if len(liveControllers) > 1 {
		return fmt.Errorf("%w: %s %s/%s has %d controller owners", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), len(liveControllers))
	}
	targetController := soleController(target.GetOwnerReferences())
	if targetController == nil {
		if len(liveControllers) != 0 {
			liveController := liveControllers[0]
			return fmt.Errorf("%w: %s %s/%s is controlled by %s/%s", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), liveController.Kind, liveController.Name)
		}
		return nil
	}
	if len(liveControllers) == 0 || !ownerMatches(liveControllers[0], *targetController) {
		return fmt.Errorf("%w: %s %s/%s is not controlled by %s/%s", ErrOwnershipConflict, objectKindName(live), live.GetNamespace(), live.GetName(), targetController.Kind, targetController.Name)
	}
	return nil
}

func controllerReferences(refs []metav1.OwnerReference) []metav1.OwnerReference {
	controllers := make([]metav1.OwnerReference, 0, 1)
	for _, ref := range refs {
		if ref.Controller != nil && *ref.Controller {
			controllers = append(controllers, ref)
		}
	}
	return controllers
}

func soleController(refs []metav1.OwnerReference) *metav1.OwnerReference {
	controllers := controllerReferences(refs)
	if len(controllers) != 1 {
		return nil
	}
	ref := controllers[0]
	return &ref
}

func ownerMatches(expected, actual metav1.OwnerReference) bool {
	if expected.UID != "" || actual.UID != "" {
		if expected.UID != actual.UID {
			return false
		}
	}
	return expected.APIVersion == actual.APIVersion && expected.Kind == actual.Kind && expected.Name == actual.Name
}
