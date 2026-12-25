package admission

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type recordValidator struct {
	reader         client.Reader
	serviceAccount string
}

func (v *recordValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	switch req.Operation {
	case "CREATE":
		return v.validateWrite(ctx, req, false)
	case "UPDATE":
		return v.validateWrite(ctx, req, true)
	case "DELETE":
		return v.validateDelete(ctx, req)
	default:
		return reject("UnsupportedOperation", fmt.Sprintf("operation %q is not supported on ConfigMap", req.Operation))
	}
}

func (v *recordValidator) validateWrite(ctx context.Context, req admission.Request, updating bool) admission.Response {
	cm := &corev1.ConfigMap{}
	if len(req.Object.Raw) == 0 {
		return reject("InvalidAdmissionRequest", "ConfigMap object is missing")
	}
	if err := json.Unmarshal(req.Object.Raw, cm); err != nil {
		return reject("InvalidAdmissionRequest", fmt.Sprintf("decode ConfigMap: %v", err))
	}
	if cm.Name != model.RecordName && !journal.IsArchiveName(cm.Name) {
		return admission.Allowed("")
	}
	if err := validateRecordIdentity(cm, req.Namespace); err != nil {
		return reject("InvalidAdmissionRequest", err.Error())
	}
	if !v.isOperator(req) {
		return reject("ProtectedOperatorRecord", fmt.Sprintf("%s/%s is owned by the Kube-OVN Operator", cm.Namespace, cm.Name))
	}
	if journal.IsArchiveName(cm.Name) {
		return validateArchiveWrite(cm, updating)
	}
	if updating {
		old, err := v.oldRecord(ctx, req, cm.Namespace)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, fmt.Errorf("read existing operator journal: %w", err))
		}
		if err := validateBoundIdentity(old, cm); err != nil {
			return reject("ProtectedOperatorRecord", err.Error())
		}
	}
	installation, err := v.validateRecordState(ctx, cm)
	if err != nil {
		return reject("InvalidOperatorRecord", err.Error())
	}
	if namespace, err := configuredNamespace(installation); err != nil {
		return reject("InvalidOperatorRecord", err.Error())
	} else if namespace != "" && namespace != cm.Namespace {
		return reject("InvalidOperatorRecord", fmt.Sprintf("operator journal namespace %q does not match spec.config.namespace %q", cm.Namespace, namespace))
	}
	return admission.Allowed("")
}

func (v *recordValidator) validateDelete(ctx context.Context, req admission.Request) admission.Response {
	if req.Name != "" && req.Name != model.RecordName && !journal.IsArchiveName(req.Name) {
		return admission.Allowed("")
	}
	if req.Namespace == "" {
		return reject("InvalidAdmissionRequest", "ConfigMap namespace is missing")
	}
	if journal.IsArchiveName(req.Name) {
		terminating, err := v.namespaceTerminating(ctx, req.Namespace)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, fmt.Errorf("check Namespace %q before deleting archived Operator journal: %w", req.Namespace, err))
		}
		if !terminating {
			return reject("ProtectedOperatorRecord", fmt.Sprintf("archived Operator journal %s/%s is immutable", req.Namespace, req.Name))
		}
		return admission.Allowed("")
	}
	if !v.isOperator(req) {
		return reject("ProtectedOperatorRecord", fmt.Sprintf("%s/%s is owned by the Kube-OVN Operator", req.Namespace, model.RecordName))
	}
	if req.Name == "" {
		return reject("ProtectedOperatorRecord", "collection deletion could remove the protected Operator journal and is not allowed")
	}
	return admission.Allowed("")
}

func (v *recordValidator) namespaceTerminating(ctx context.Context, namespace string) (bool, error) {
	if v.reader == nil {
		return false, errors.New("admission reader is nil")
	}
	obj := &corev1.Namespace{}
	if err := v.reader.Get(ctx, client.ObjectKey{Name: namespace}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read Namespace %s: %w", namespace, err)
	}
	return obj.DeletionTimestamp != nil, nil
}

func validateArchiveWrite(cm *corev1.ConfigMap, updating bool) admission.Response {
	if updating {
		return reject("ProtectedOperatorRecord", fmt.Sprintf("archived Operator journal %s/%s is immutable", cm.Namespace, cm.Name))
	}
	if cm.Immutable == nil || !*cm.Immutable {
		return reject("InvalidOperatorRecord", fmt.Sprintf("archived Operator journal %s/%s must be immutable", cm.Namespace, cm.Name))
	}
	if len(cm.OwnerReferences) != 0 {
		return reject("InvalidOperatorRecord", fmt.Sprintf("archived Operator journal %s/%s must not have owner references", cm.Namespace, cm.Name))
	}
	uid := types.UID(cm.Labels[journal.InstallationUIDLabel])
	if uid == "" {
		return reject("InvalidOperatorRecord", fmt.Sprintf("archived Operator journal %s/%s has no installation UID label", cm.Namespace, cm.Name))
	}
	if expected := journal.ArchiveName(uid); cm.Name != expected {
		return reject("InvalidOperatorRecord", fmt.Sprintf("archived Operator journal name %q does not match installation UID %q", cm.Name, uid))
	}
	if _, err := decodeJournalState(cm, uid); err != nil {
		return reject("InvalidOperatorRecord", err.Error())
	}
	return admission.Allowed("")
}

func (v *recordValidator) oldRecord(ctx context.Context, req admission.Request, namespace string) (*corev1.ConfigMap, error) {
	if len(req.OldObject.Raw) > 0 {
		old := &corev1.ConfigMap{}
		if err := json.Unmarshal(req.OldObject.Raw, old); err != nil {
			return nil, fmt.Errorf("decode previous ConfigMap: %w", err)
		}
		return old, nil
	}
	if v.reader == nil {
		return nil, errors.New("admission reader is nil")
	}
	old := &corev1.ConfigMap{}
	if err := v.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: model.RecordName}, old); err != nil {
		return nil, err
	}
	return old, nil
}

func (v *recordValidator) validateRecordState(ctx context.Context, cm *corev1.ConfigMap) (*unstructured.Unstructured, error) {
	uid := types.UID(cm.Labels[journal.InstallationUIDLabel])
	if uid == "" {
		return nil, fmt.Errorf("missing label %s", journal.InstallationUIDLabel)
	}
	state, err := decodeJournalState(cm, uid)
	if err != nil {
		return nil, err
	}
	if state.InstallationUID != uid {
		return nil, fmt.Errorf("journal state UID %q does not match label %q", state.InstallationUID, uid)
	}
	if v.reader == nil {
		return nil, errors.New("admission reader is nil")
	}
	installation := model.Installation()
	if err := v.reader.Get(ctx, client.ObjectKey{Name: model.Name}, installation); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errors.New("owning KubeOVNInstallation/cluster does not exist")
		}
		return nil, fmt.Errorf("read owning KubeOVNInstallation/cluster: %w", err)
	}
	if installation.GetUID() != uid {
		return nil, fmt.Errorf("journal UID %q does not match live KubeOVNInstallation UID %q", uid, installation.GetUID())
	}
	return installation, nil
}

func validateRecordIdentity(cm *corev1.ConfigMap, requestNamespace string) error {
	if cm.APIVersion != "" && cm.APIVersion != "v1" {
		return fmt.Errorf("expected apiVersion v1, got %q", cm.APIVersion)
	}
	if cm.Kind != "" && cm.Kind != "ConfigMap" {
		return fmt.Errorf("expected kind ConfigMap, got %q", cm.Kind)
	}
	if cm.Namespace == "" {
		return errors.New("ConfigMap namespace is empty")
	}
	if requestNamespace != "" && requestNamespace != cm.Namespace {
		return fmt.Errorf("request namespace %q does not match object namespace %q", requestNamespace, cm.Namespace)
	}
	return nil
}

func validateBoundIdentity(old, current *corev1.ConfigMap) error {
	if old.Name != model.RecordName || old.Namespace != current.Namespace {
		return errors.New("operator journal identity is immutable")
	}
	oldUID := types.UID(old.Labels[journal.InstallationUIDLabel])
	if oldUID == "" {
		return fmt.Errorf("existing journal is missing label %s", journal.InstallationUIDLabel)
	}
	newUID := types.UID(current.Labels[journal.InstallationUIDLabel])
	if oldUID != newUID {
		return fmt.Errorf("journal installation UID is immutable: %q to %q", oldUID, newUID)
	}
	if _, err := decodeJournalState(old, oldUID); err != nil {
		return fmt.Errorf("existing journal is invalid: %w", err)
	}
	return nil
}

func (v *recordValidator) isOperator(req admission.Request) bool {
	return isOperatorRequest(req, v.serviceAccount)
}
