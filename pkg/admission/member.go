package admission

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

var centralSlots = map[string]struct{}{
	"central-0": {},
	"central-1": {},
	"central-2": {},
}

type memberValidator struct {
	reader         client.Reader
	serviceAccount string
}

func (v *memberValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	switch req.Operation {
	case "CREATE":
		return v.validateCreate(ctx, req)
	case "UPDATE":
		return v.validateUpdate(ctx, req)
	case "DELETE":
		return v.validateDelete(req)
	default:
		return reject("UnsupportedOperation", fmt.Sprintf("operation %q is not supported on OVNCentralMember", req.Operation))
	}
}

func (v *memberValidator) validateCreate(ctx context.Context, req admission.Request) admission.Response {
	obj, err := decodeObject(req.Object)
	if err != nil {
		return reject("InvalidAdmissionRequest", err.Error())
	}
	if err := validateMemberIdentity(obj, req.Name); err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	if !v.isOperator(req) {
		return reject("MemberManagedByOperator", "OVNCentralMember records are initialized by the Kube-OVN Operator")
	}
	_, refUID, err := memberInstallationRef(obj)
	if err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	if err := v.requireInstallation(ctx, refUID, true); err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	return admission.Allowed("")
}

func (v *memberValidator) validateUpdate(ctx context.Context, req admission.Request) admission.Response {
	obj, err := decodeObject(req.Object)
	if err != nil {
		return reject("InvalidAdmissionRequest", err.Error())
	}
	if err := validateMemberIdentity(obj, req.Name); err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	newRef, refUID, err := memberInstallationRef(obj)
	if err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	old, err := v.oldMember(ctx, req)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("read existing OVNCentralMember: %w", err))
	}
	if err := validateMemberIdentity(old, req.Name); err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("existing OVNCentralMember is invalid: %w", err))
	}
	oldRef, _, err := memberInstallationRef(old)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("existing OVNCentralMember has invalid installationRef: %w", err))
	}
	if !equality.Semantic.DeepEqual(oldRef, newRef) {
		return reject("InvalidCentralMember", "spec.installationRef is immutable")
	}

	installation, err := v.getInstallation(ctx, refUID)
	if err != nil {
		return reject("InvalidCentralMember", err.Error())
	}
	if !v.isOperator(req) {
		if installation.GetDeletionTimestamp() != nil {
			return reject("InstallationDeleting", "member placement cannot change while the Installation is being uninstalled")
		}
		if err := requireOnlyNodeNameChanged(old, obj); err != nil {
			return reject("InvalidCentralMember", err.Error())
		}
		if err := requireOwnershipUnchanged(old, obj); err != nil {
			return reject("InvalidCentralMember", err.Error())
		}
	}
	return admission.Allowed("")
}

func (v *memberValidator) validateDelete(req admission.Request) admission.Response {
	if req.Name == "" {
		return reject("MemberProtected", "collection deletion of OVNCentralMember records is not allowed")
	}
	if _, ok := centralSlots[req.Name]; !ok {
		return reject("InvalidCentralMember", fmt.Sprintf("unsupported Central position %q", req.Name))
	}
	if !v.isOperator(req) {
		return reject("MemberManagedByOperator", "OVNCentralMember records can only be deleted by the Kube-OVN Operator")
	}
	return admission.Allowed("")
}

func (v *memberValidator) oldMember(ctx context.Context, req admission.Request) (*unstructured.Unstructured, error) {
	if obj, err := decodeObject(req.OldObject); err == nil {
		return obj, nil
	}
	if v.reader == nil {
		return nil, errors.New("admission reader is nil")
	}
	obj := model.Member()
	if err := v.reader.Get(ctx, client.ObjectKey{Name: req.Name}, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func (v *memberValidator) requireInstallation(ctx context.Context, uid string, rejectDeleting bool) error {
	installation, err := v.getInstallation(ctx, uid)
	if err != nil {
		return err
	}
	if rejectDeleting && installation.GetDeletionTimestamp() != nil {
		return errors.New("the owning KubeOVNInstallation is being deleted")
	}
	return nil
}

func (v *memberValidator) getInstallation(ctx context.Context, uid string) (*unstructured.Unstructured, error) {
	if v.reader == nil {
		return nil, errors.New("admission reader is nil")
	}
	installation := model.Installation()
	if err := v.reader.Get(ctx, client.ObjectKey{Name: model.Name}, installation); err != nil {
		return nil, fmt.Errorf("read KubeOVNInstallation/%s: %w", model.Name, err)
	}
	if string(installation.GetUID()) != uid {
		return nil, fmt.Errorf("installationRef.uid %q does not match live KubeOVNInstallation/%s UID %q", uid, model.Name, installation.GetUID())
	}
	return installation, nil
}

func (v *memberValidator) isOperator(req admission.Request) bool {
	return isOperatorRequest(req, v.serviceAccount)
}

func validateMemberIdentity(obj *unstructured.Unstructured, requestedName string) error {
	if obj.GetAPIVersion() != model.APIVersion || obj.GetKind() != "OVNCentralMember" {
		return fmt.Errorf("expected %s OVNCentralMember, got %q %q", model.APIVersion, obj.GetAPIVersion(), obj.GetKind())
	}
	name := obj.GetName()
	if requestedName != "" && name != "" && requestedName != name {
		return fmt.Errorf("request name %q does not match object name %q", requestedName, name)
	}
	if name == "" {
		name = requestedName
	}
	if _, ok := centralSlots[name]; !ok {
		return fmt.Errorf("OVNCentralMember must use a supported Central position (central-0, central-1 or central-2), got %q", name)
	}
	if obj.GetNamespace() != "" {
		return errors.New("OVNCentralMember is cluster-scoped")
	}
	return nil
}

func memberInstallationRef(obj *unstructured.Unstructured) (map[string]any, string, error) {
	ref, found, err := unstructured.NestedMap(obj.Object, "spec", "installationRef")
	if err != nil {
		return nil, "", fmt.Errorf("decode spec.installationRef: %w", err)
	}
	if !found {
		return nil, "", errors.New("spec.installationRef is required")
	}
	name, _ := ref["name"].(string)
	uid, _ := ref["uid"].(string)
	if name != model.Name {
		return nil, "", fmt.Errorf("spec.installationRef.name must be %s", model.Name)
	}
	if uid == "" {
		return nil, "", errors.New("spec.installationRef.uid is required")
	}
	nodeName, found, err := unstructured.NestedString(obj.Object, "spec", "nodeName")
	if err != nil {
		return nil, "", fmt.Errorf("decode spec.nodeName: %w", err)
	}
	if !found || nodeName == "" {
		return nil, "", errors.New("spec.nodeName is required")
	}
	return ref, uid, nil
}

func requireOnlyNodeNameChanged(oldObj, newObj *unstructured.Unstructured) error {
	oldSpec, oldFound, err := objectSpec(oldObj)
	if err != nil || !oldFound {
		return errors.New("existing OVNCentralMember has no readable spec")
	}
	newSpec, newFound, err := objectSpec(newObj)
	if err != nil || !newFound {
		return errors.New("updated OVNCentralMember has no readable spec")
	}
	oldRest := runtime.DeepCopyJSONValue(oldSpec).(map[string]any)
	newRest := runtime.DeepCopyJSONValue(newSpec).(map[string]any)
	delete(oldRest, "nodeName")
	delete(newRest, "nodeName")
	if !equality.Semantic.DeepEqual(oldRest, newRest) {
		return errors.New("only spec.nodeName may be changed by a cluster administrator")
	}
	return nil
}

func requireOwnershipUnchanged(oldObj, newObj *unstructured.Unstructured) error {
	if !equality.Semantic.DeepEqual(oldObj.GetOwnerReferences(), newObj.GetOwnerReferences()) {
		return errors.New("metadata.ownerReferences is managed by the Operator")
	}
	if !equality.Semantic.DeepEqual(oldObj.GetFinalizers(), newObj.GetFinalizers()) {
		return errors.New("metadata.finalizers is managed by the Operator")
	}
	return nil
}
