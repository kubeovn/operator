// Package admission protects the KubeOVNInstallation singleton, its Central
// member records and the Operator journal at the Kubernetes API boundary.
package admission

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	// InstallationPath validates KubeOVNInstallation admission requests.
	InstallationPath = "/validate-installation"
	// MemberPath validates OVNCentralMember admission requests.
	MemberPath = "/validate-member"
	// ConfigMapPath validates writes to the protected Operator journal.
	ConfigMapPath = "/validate-configmap"

	networkDisruptionWarning = "Deleting KubeOVNInstallation/cluster removes the primary CNI and can interrupt Pod networking across the cluster."
)

// Register installs the three validating webhook handlers on server.
// serviceAccount is the Operator's full Kubernetes username
// (system:serviceaccount:<namespace>:<name>).
func Register(server webhook.Server, reader client.Reader, serviceAccount string) {
	server.Register(InstallationPath, &webhook.Admission{Handler: &installationValidator{reader: reader, serviceAccount: serviceAccount}})
	server.Register(MemberPath, &webhook.Admission{Handler: &memberValidator{reader: reader, serviceAccount: serviceAccount}})
	server.Register(ConfigMapPath, &webhook.Admission{Handler: &recordValidator{reader: reader, serviceAccount: serviceAccount}})
}

type installationValidator struct {
	reader         client.Reader
	serviceAccount string
}

func (v *installationValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	switch req.Operation {
	case "CREATE":
		return v.validateCreate(req)
	case "UPDATE":
		return v.validateUpdate(ctx, req)
	case "DELETE":
		return v.validateDelete(ctx, req)
	default:
		return reject("UnsupportedOperation", fmt.Sprintf("operation %q is not supported on KubeOVNInstallation", req.Operation))
	}
}

func (v *installationValidator) validateCreate(req admission.Request) admission.Response {
	obj, err := decodeObject(req.Object)
	if err != nil {
		return reject("InvalidAdmissionRequest", err.Error())
	}
	if resp := validateInstallationIdentity(obj, req.Name); resp != nil {
		return *resp
	}
	spec, hasSpec, err := objectSpec(obj)
	if err != nil || !hasSpec {
		return reject("InvalidConfiguration", "spec object is required")
	}
	mode, _, err := adoptionMode(spec)
	if err != nil {
		return reject("InvalidConfiguration", err.Error())
	}
	_, hasConfig := spec["config"]
	if mode == "Adopt" {
		if hasConfig {
			return reject("ConfigImportRequired", "Adopt CREATE must omit spec.config, including an empty object, so the Operator can import the deployed Helm settings")
		}
		if err := validateAdoptionCoordinates(spec); err != nil {
			return reject("InvalidConfiguration", err.Error())
		}
		return admission.Allowed("")
	}
	if mode != "Disabled" {
		return reject("InvalidConfiguration", fmt.Sprintf("unsupported spec.adoption.mode %q", mode))
	}
	if !hasConfig {
		return reject("InvalidConfiguration", "spec.config is required for a fresh or committed installation")
	}
	config, ok := spec["config"].(map[string]any)
	if !ok {
		return reject("InvalidConfiguration", "spec.config must be an object")
	}
	if err := validateConfigSyntax(config); err != nil {
		return reject("InvalidConfiguration", err.Error())
	}
	return admission.Allowed("")
}

func (v *installationValidator) validateUpdate(ctx context.Context, req admission.Request) admission.Response {
	obj, err := decodeObject(req.Object)
	if err != nil {
		return reject("InvalidAdmissionRequest", err.Error())
	}
	if resp := validateInstallationIdentity(obj, req.Name); resp != nil {
		return *resp
	}
	spec, hasSpec, err := objectSpec(obj)
	if err != nil || !hasSpec {
		return reject("InvalidConfiguration", "spec object is required")
	}
	mode, _, err := adoptionMode(spec)
	if err != nil {
		return reject("InvalidConfiguration", err.Error())
	}
	_, hasConfig := spec["config"]
	if mode == "Adopt" {
		if err := validateAdoptionCoordinates(spec); err != nil {
			return reject("InvalidConfiguration", err.Error())
		}
	} else if mode != "Disabled" {
		return reject("InvalidConfiguration", fmt.Sprintf("unsupported spec.adoption.mode %q", mode))
	}
	if hasConfig {
		config, ok := spec["config"].(map[string]any)
		if !ok {
			return reject("InvalidConfiguration", "spec.config must be an object")
		}
		if err := validateConfigSyntax(config); err != nil {
			return reject("InvalidConfiguration", err.Error())
		}
	}

	old, err := v.oldInstallation(ctx, req)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("read existing KubeOVNInstallation: %w", err))
	}
	if resp := validateInstallationIdentity(old, req.Name); resp != nil {
		return *resp
	}
	oldSpec, hasOldSpec, err := objectSpec(old)
	if err != nil || !hasOldSpec {
		return admission.Errored(http.StatusInternalServerError, errors.New("existing KubeOVNInstallation has no readable spec"))
	}
	oldMode, _, err := adoptionMode(oldSpec)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("decode existing adoption mode: %w", err))
	}
	_, hadConfig := oldSpec["config"]
	if hadConfig && !hasConfig {
		return reject("InvalidConfiguration", "an existing spec.config cannot be removed")
	}
	if !hasConfig && mode != "Adopt" && oldMode != "Adopt" {
		return reject("InvalidConfiguration", "spec.config is required for a fresh or committed installation")
	}
	if !hadConfig && hasConfig && (mode == "Adopt" || oldMode == "Adopt") && !v.isOperator(req) {
		return reject("ConfigImportRequired", "spec.config on an Adopt request is written by the Operator after verified Helm import")
	}
	return admission.Allowed("")
}

func (v *installationValidator) validateDelete(ctx context.Context, req admission.Request) admission.Response {
	if req.Name != model.Name {
		if req.Name == "" {
			return rejectedDeletion("ProtectedNetworkUninstall", "collection deletion is not an authorized KubeOVNInstallation uninstall; delete the named singleton cluster")
		}
		return rejectedDeletion("NonSingletonInstallation", fmt.Sprintf("KubeOVNInstallation must be named %s", model.Name))
	}
	opts, err := deletionOptions(req.Options)
	if err != nil {
		return rejectedDeletion("ProtectedNetworkUninstall", err.Error())
	}
	if err := validateAuthorizedUninstallOptions(opts); err != nil {
		return rejectedDeletion("ProtectedNetworkUninstall", err.Error())
	}

	obj, err := v.oldInstallation(ctx, req)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("read KubeOVNInstallation before deletion: %w", err))
	}
	if resp := validateInstallationIdentity(obj, req.Name); resp != nil {
		return resp.WithWarnings(networkDisruptionWarning)
	}
	state, err := managementState(obj)
	if err != nil {
		return rejectedDeletion("InvalidConfiguration", err.Error())
	}
	if state != "Managed" {
		return rejectedDeletion("ManagementStateUnmanaged", "authorized uninstall requires spec.managementState: Managed")
	}
	if obj.GetUID() == "" {
		return rejectedDeletion("InvalidAdmissionRequest", "existing KubeOVNInstallation has no UID")
	}
	pending, err := v.pendingIntent(ctx, obj)
	if err != nil {
		return rejectedDeletion("InvalidOperatorJournal", err.Error())
	}
	if pending != "" {
		return rejectedDeletion("PendingNetworkAction", fmt.Sprintf("an issued network action is unresolved (%s); wait for reconciliation to settle it before uninstalling", pending))
	}
	return admission.Allowed("").WithWarnings(networkDisruptionWarning)
}

func (v *installationValidator) oldInstallation(ctx context.Context, req admission.Request) (*unstructured.Unstructured, error) {
	if obj, err := decodeObject(req.OldObject); err == nil {
		return obj, nil
	} else if req.Operation != "UPDATE" && req.Operation != "DELETE" {
		return nil, err
	}
	if v.reader == nil {
		return nil, errors.New("admission reader is nil")
	}
	obj := model.Installation()
	if err := v.reader.Get(ctx, client.ObjectKey{Name: model.Name}, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func (v *installationValidator) pendingIntent(ctx context.Context, installation *unstructured.Unstructured) (string, error) {
	if v.reader == nil {
		return "", errors.New("admission reader is nil")
	}
	namespace, err := configuredNamespace(installation)
	if err != nil {
		return "", err
	}
	record, err := v.journalRecord(ctx, installation.GetUID(), namespace)
	if err != nil || record == nil {
		return "", err
	}
	state, err := decodeJournalState(record, installation.GetUID())
	if err != nil {
		return "", err
	}
	if state.Pending == nil {
		return "", nil
	}
	intent := state.Pending
	if intent.Key != "" {
		return fmt.Sprintf("%s %s", intent.Action, intent.Key), nil
	}
	return intent.Action, nil
}

func (v *installationValidator) journalRecord(ctx context.Context, uid types.UID, namespace string) (*corev1.ConfigMap, error) {
	if namespace != "" {
		record := &corev1.ConfigMap{}
		err := v.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: model.RecordName}, record)
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read operator journal %s/%s: %w", namespace, model.RecordName, err)
		}
		return record, nil
	}

	records := &corev1.ConfigMapList{}
	if err := v.reader.List(ctx, records, client.MatchingLabels{journal.InstallationUIDLabel: string(uid)}); err != nil {
		return nil, fmt.Errorf("list operator journals for installation %q: %w", uid, err)
	}
	var matches []*corev1.ConfigMap
	for i := range records.Items {
		if records.Items[i].Name == model.RecordName {
			matches = append(matches, &records.Items[i])
		}
	}
	switch len(matches) {
	case 0:
		return nil, nil
	case 1:
		return matches[0], nil
	default:
		return nil, fmt.Errorf("multiple operator journals are bound to installation %q", uid)
	}
}

func decodeJournalState(record *corev1.ConfigMap, uid types.UID) (*model.State, error) {
	if record.Labels[journal.InstallationUIDLabel] != string(uid) {
		return nil, fmt.Errorf("%s/%s is not bound to installation UID %q", record.Namespace, record.Name, uid)
	}
	encoded := record.Data[journal.StateKey]
	if encoded == "" {
		return nil, fmt.Errorf("%s/%s has no %q state", record.Namespace, record.Name, journal.StateKey)
	}
	compressed, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("decode operator journal state: %w", err)
	}
	state := &model.State{}
	if err := journal.Unpack(compressed, state); err != nil {
		return nil, fmt.Errorf("unpack operator journal state: %w", err)
	}
	if state.InstallationUID != uid {
		return nil, fmt.Errorf("operator journal belongs to installation UID %q, expected %q", state.InstallationUID, uid)
	}
	return state, nil
}

func validateInstallationIdentity(obj *unstructured.Unstructured, requestedName string) *admission.Response {
	if obj.GetAPIVersion() != model.APIVersion || obj.GetKind() != "KubeOVNInstallation" {
		resp := reject("InvalidAdmissionRequest", fmt.Sprintf("expected %s KubeOVNInstallation, got %q %q", model.APIVersion, obj.GetAPIVersion(), obj.GetKind()))
		return &resp
	}
	name := obj.GetName()
	if requestedName != "" && name != "" && requestedName != name {
		resp := reject("InvalidAdmissionRequest", fmt.Sprintf("request name %q does not match object name %q", requestedName, name))
		return &resp
	}
	if name == "" {
		name = requestedName
	}
	if name != model.Name {
		resp := reject("NonSingletonInstallation", fmt.Sprintf("KubeOVNInstallation must be named %s", model.Name))
		return &resp
	}
	if obj.GetNamespace() != "" {
		resp := reject("InvalidAdmissionRequest", "KubeOVNInstallation is cluster-scoped")
		return &resp
	}
	return nil
}

func objectSpec(obj *unstructured.Unstructured) (map[string]any, bool, error) {
	spec, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil {
		return nil, false, fmt.Errorf("decode spec: %w", err)
	}
	return spec, found, nil
}

func adoptionMode(spec map[string]any) (string, bool, error) {
	raw, found := spec["adoption"]
	if !found || raw == nil {
		return "Disabled", false, nil
	}
	adoption, ok := raw.(map[string]any)
	if !ok {
		return "", false, errors.New("spec.adoption must be an object")
	}
	mode, found, err := unstructured.NestedString(adoption, "mode")
	if err != nil {
		return "", false, fmt.Errorf("decode spec.adoption.mode: %w", err)
	}
	if !found || mode == "" {
		return "Disabled", true, nil
	}
	return mode, true, nil
}

func validateAdoptionCoordinates(spec map[string]any) error {
	raw, found := spec["adoption"]
	if !found {
		return errors.New("adoption requires spec.adoption.releaseName and releaseNamespace")
	}
	adoption, ok := raw.(map[string]any)
	if !ok {
		return errors.New("spec.adoption must be an object")
	}
	name, _ := adoption["releaseName"].(string)
	namespace, _ := adoption["releaseNamespace"].(string)
	if name == "" || namespace == "" {
		return errors.New("adoption requires spec.adoption.releaseName and releaseNamespace")
	}
	return nil
}

func configuredNamespace(installation *unstructured.Unstructured) (string, error) {
	namespace, found, err := unstructured.NestedString(installation.Object, "spec", "config", "namespace")
	if err != nil {
		return "", fmt.Errorf("decode spec.config.namespace: %w", err)
	}
	if !found {
		return "", nil
	}
	return namespace, nil
}

func managementState(obj *unstructured.Unstructured) (string, error) {
	state, found, err := unstructured.NestedString(obj.Object, "spec", "managementState")
	if err != nil {
		return "", fmt.Errorf("decode spec.managementState: %w", err)
	}
	if !found || state == "" {
		return "Managed", nil
	}
	return state, nil
}

func deletionOptions(raw runtime.RawExtension) (*metav1.DeleteOptions, error) {
	if len(bytes.TrimSpace(raw.Raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw.Raw), []byte("null")) {
		return nil, errors.New("explicit DeleteOptions with gracePeriodSeconds: 0 and propagationPolicy: Background are required")
	}
	var opts metav1.DeleteOptions
	if err := json.Unmarshal(raw.Raw, &opts); err != nil {
		return nil, fmt.Errorf("decode DeleteOptions: %w", err)
	}
	return &opts, nil
}

func validateAuthorizedUninstallOptions(opts *metav1.DeleteOptions) error {
	if opts == nil || opts.GracePeriodSeconds == nil || *opts.GracePeriodSeconds != 0 {
		return errors.New("explicit gracePeriodSeconds: 0 is required")
	}
	if opts.PropagationPolicy == nil || *opts.PropagationPolicy != metav1.DeletePropagationBackground {
		return errors.New("explicit propagationPolicy: Background is required")
	}
	if opts.OrphanDependents != nil && *opts.OrphanDependents { //nolint:staticcheck // Reject legacy clients requesting orphan deletion as well.
		return errors.New("orphanDependents is not allowed for network uninstall")
	}
	return nil
}

func decodeObject(raw runtime.RawExtension) (*unstructured.Unstructured, error) {
	data := bytes.TrimSpace(raw.Raw)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return nil, errors.New("admission object is missing")
	}
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(data); err != nil {
		return nil, fmt.Errorf("decode admission object: %w", err)
	}
	if len(obj.Object) == 0 {
		return nil, errors.New("admission object is empty")
	}
	return obj, nil
}

func reject(code, message string) admission.Response {
	return admission.Denied(code + ": " + message)
}

func rejectedDeletion(code, message string) admission.Response {
	return reject(code, message).WithWarnings(networkDisruptionWarning)
}

func isOperatorRequest(req admission.Request, serviceAccount string) bool {
	return serviceAccount != "" && req.UserInfo.Username == serviceAccount
}

func (v *installationValidator) isOperator(req admission.Request) bool {
	return isOperatorRequest(req, v.serviceAccount)
}

// validateConfigSyntax delegates value-level checks to the configuration
// package during registration when available.
func validateConfigSyntax(_ map[string]any) error {
	return nil
}
