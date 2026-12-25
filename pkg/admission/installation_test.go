package admission

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	admissionwebhook "sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestInstallationCreateAdmission(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		object      *unstructured.Unstructured
		wantAllowed bool
		wantMessage string
	}{
		{name: "fresh installation", object: testInstallation(testClusterUID, ""), wantAllowed: true},
		{name: "adopt without config", object: testAdoptInstallation(testClusterUID), wantAllowed: true},
		{name: "non-singleton", object: installationNamed("other"), wantMessage: "NonSingletonInstallation"},
		{name: "adopt with empty config", object: adoptWithConfig(map[string]any{}), wantMessage: "ConfigImportRequired"},
		{name: "adopt with config", object: adoptWithConfig(map[string]any{"namespace": "kube-system"}), wantMessage: "ConfigImportRequired"},
		{name: "adopt missing release", object: adoptionWithoutRelease(), wantMessage: "InvalidConfiguration"},
		{name: "fresh missing config", object: freshWithoutConfig(), wantMessage: "InvalidConfiguration"},
		{name: "fresh null config", object: freshNullConfig(), wantMessage: "InvalidConfiguration"},
		{name: "invalid adoption mode", object: withAdoptionMode("Unknown"), wantMessage: "InvalidConfiguration"},
		{name: "namespace set on cluster-scoped CR", object: namespacedInstallation(), wantMessage: "InvalidAdmissionRequest"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &installationValidator{reader: newAdmissionClient(t), serviceAccount: testOperatorSA}
			resp := validator.Handle(t.Context(), admissionRequest(admissionv1.Create, tt.object.GetName(), "", tt.object, nil, nil))
			assertResponse(t, resp, tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestInstallationUpdateAdmission(t *testing.T) {
	t.Parallel()
	old := testInstallation(testClusterUID, "")
	changedSelector := testInstallation(testClusterUID, "")
	if err := unstructured.SetNestedMap(changedSelector.Object, map[string]any{"kube-ovn/role": "worker"}, "spec", "config", "central", "nodeSelector"); err != nil {
		t.Fatal(err)
	}
	oldAdopt := testAdoptInstallation(testClusterUID)
	operatorImport := testAdoptInstallation(testClusterUID)
	operatorImport.Object["spec"].(map[string]any)["config"] = map[string]any{"namespace": "kube-system"}
	removedConfig := testInstallation(testClusterUID, "")
	delete(removedConfig.Object["spec"].(map[string]any), "config")

	tests := []struct {
		name        string
		old, new    *unstructured.Unstructured
		user        string
		wantAllowed bool
		wantMessage string
	}{
		{name: "admin config edit reaches controller safety checks", old: old, new: changedSelector, user: "admin", wantAllowed: true},
		{name: "admin imports config on adopt", old: oldAdopt, new: operatorImport, user: "admin", wantMessage: "ConfigImportRequired"},
		{name: "operator imports config on adopt", old: oldAdopt, new: operatorImport, user: testOperatorSA, wantAllowed: true},
		{name: "remove existing config", old: old, new: removedConfig, user: "admin", wantMessage: "InvalidConfiguration"},
		{name: "non-singleton update", old: old, new: installationNamed("other"), user: "admin", wantMessage: "NonSingletonInstallation"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &installationValidator{reader: newAdmissionClient(t), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Update, tt.new.GetName(), "", tt.new, tt.old, nil)
			req.UserInfo.Username = tt.user
			resp := validator.Handle(t.Context(), req)
			assertResponse(t, resp, tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestInstallationDeleteAdmission(t *testing.T) {
	t.Parallel()
	validOptions := map[string]any{"gracePeriodSeconds": int64(0), "propagationPolicy": string(metav1.DeletePropagationBackground)}
	tests := []struct {
		name         string
		installation *unstructured.Unstructured
		extra        []client.Object
		collection   bool
		options      any
		wantAllowed  bool
		wantMessage  string
	}{
		{name: "authorized settled uninstall", installation: testInstallation(testClusterUID, "kube-system"), options: validOptions, wantAllowed: true},
		{name: "missing options", installation: testInstallation(testClusterUID, "kube-system"), wantMessage: "ProtectedNetworkUninstall"},
		{name: "positive grace", installation: testInstallation(testClusterUID, "kube-system"), options: map[string]any{"gracePeriodSeconds": int64(1), "propagationPolicy": string(metav1.DeletePropagationBackground)}, wantMessage: "ProtectedNetworkUninstall"},
		{name: "missing propagation", installation: testInstallation(testClusterUID, "kube-system"), options: map[string]any{"gracePeriodSeconds": int64(0)}, wantMessage: "ProtectedNetworkUninstall"},
		{name: "foreground propagation", installation: testInstallation(testClusterUID, "kube-system"), options: map[string]any{"gracePeriodSeconds": int64(0), "propagationPolicy": string(metav1.DeletePropagationForeground)}, wantMessage: "ProtectedNetworkUninstall"},
		{name: "orphan dependents", installation: testInstallation(testClusterUID, "kube-system"), options: map[string]any{"gracePeriodSeconds": int64(0), "propagationPolicy": string(metav1.DeletePropagationBackground), "orphanDependents": true}, wantMessage: "ProtectedNetworkUninstall"},
		{name: "collection deletion", installation: testInstallation(testClusterUID, "kube-system"), collection: true, options: validOptions, wantMessage: "ProtectedNetworkUninstall"},
		{name: "unmanaged", installation: unmanagedInstallation(), options: validOptions, wantMessage: "ManagementStateUnmanaged"},
		{name: "pending network action", installation: testInstallation(testClusterUID, "kube-system"), extra: []client.Object{testRecord(t, "kube-system", testClusterUID, &model.Intent{Key: "Deployment/kube-system/ovn-central", Action: "scale"}, nil)}, options: validOptions, wantMessage: "PendingNetworkAction"},
		{name: "corrupt journal", installation: testInstallation(testClusterUID, "kube-system"), extra: []client.Object{corruptRecord(t, "kube-system", testClusterUID)}, options: validOptions, wantMessage: "InvalidOperatorJournal"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			objs := append([]client.Object{tt.installation}, tt.extra...)
			validator := &installationValidator{reader: newAdmissionClient(t, objs...), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Delete, model.Name, "", nil, tt.installation, tt.options)
			if tt.collection {
				req.Name = ""
			}
			resp := validator.Handle(t.Context(), req)
			assertResponse(t, resp, tt.wantAllowed, tt.wantMessage)
			if tt.wantMessage == "ProtectedNetworkUninstall" || tt.wantAllowed {
				if len(resp.Warnings) == 0 {
					t.Fatal("network deletion response has no disruption warning")
				}
			}
		})
	}
}

func TestInstallationDeleteReadsLiveObjectAndJournalByLabel(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "")
	record := testRecord(t, "kube-system", testClusterUID, nil, nil)
	validator := &installationValidator{reader: newAdmissionClient(t, installation, record), serviceAccount: testOperatorSA}
	opts := map[string]any{"gracePeriodSeconds": int64(0), "propagationPolicy": string(metav1.DeletePropagationBackground)}
	req := admissionRequest(admissionv1.Delete, model.Name, "", nil, nil, opts)
	resp := validator.Handle(t.Context(), req)
	if !resp.Allowed {
		t.Fatalf("settled delete was denied: %s", responseMessage(resp))
	}

	record = testRecord(t, "kube-system", testClusterUID, &model.Intent{Key: "Deployment/kube-system/ovn-central", Action: "create"}, nil)
	validator.reader = newAdmissionClient(t, installation, record)
	resp = validator.Handle(t.Context(), req)
	if resp.Allowed || !strings.Contains(responseMessage(resp), "PendingNetworkAction") {
		t.Fatalf("pending journal response = allowed %v message %q", resp.Allowed, responseMessage(resp))
	}
}

func TestInstallationDeleteRejectsJournalForDifferentUID(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "kube-system")
	record := testRecord(t, "kube-system", types.UID("different-uid"), nil, nil)
	validator := &installationValidator{reader: newAdmissionClient(t, installation, record), serviceAccount: testOperatorSA}
	opts := map[string]any{"gracePeriodSeconds": int64(0), "propagationPolicy": string(metav1.DeletePropagationBackground)}
	resp := validator.Handle(t.Context(), admissionRequest(admissionv1.Delete, model.Name, "", nil, installation, opts))
	if resp.Allowed || !strings.Contains(responseMessage(resp), "InvalidOperatorJournal") {
		t.Fatalf("response = allowed %v message %q", resp.Allowed, responseMessage(resp))
	}
}

func TestRegisterServesInstallationWebhook(t *testing.T) {
	t.Parallel()
	server := webhook.NewServer(webhook.Options{})
	Register(server, newAdmissionClient(t), testOperatorSA)
	obj := installationNamed("not-cluster")
	review := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request: &admissionv1.AdmissionRequest{
			UID:       "review-1",
			Operation: admissionv1.Create,
			Name:      "not-cluster",
			Kind:      metav1.GroupVersionKind{Group: model.Group, Version: "v1alpha1", Kind: "KubeOVNInstallation"},
			Object:    rawObject(t, obj),
		},
	}
	body, err := json.Marshal(review)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, InstallationPath, bytes.NewReader(body))
	httpReq.Header.Set("Content-Type", "application/json")
	server.WebhookMux().ServeHTTP(recorder, httpReq)
	if recorder.Code != http.StatusOK {
		t.Fatalf("webhook HTTP status = %d, body=%s", recorder.Code, recorder.Body.String())
	}
	var response admissionv1.AdmissionReview
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode AdmissionReview: %v", err)
	}
	if response.Response == nil || response.Response.Allowed || response.Response.UID != "review-1" {
		t.Fatalf("unexpected AdmissionReview response: %#v", response.Response)
	}
	if !strings.Contains(response.Response.Result.Message, "NonSingletonInstallation") {
		t.Fatalf("message = %q, want NonSingletonInstallation", response.Response.Result.Message)
	}
}

func assertResponse(t *testing.T, resp admissionwebhook.Response, wantAllowed bool, wantMessage string) {
	t.Helper()
	if resp.Allowed != wantAllowed {
		t.Fatalf("Allowed = %v, want %v; message=%q", resp.Allowed, wantAllowed, responseMessage(resp))
	}
	if wantMessage != "" && !strings.Contains(responseMessage(resp), wantMessage) {
		t.Fatalf("message = %q, want it to contain %q", responseMessage(resp), wantMessage)
	}
}

func responseMessage(resp admissionwebhook.Response) string {
	if resp.Result == nil {
		return ""
	}
	return resp.Result.Message
}

func installationNamed(name string) *unstructured.Unstructured {
	obj := testInstallation(testClusterUID, "")
	obj.SetName(name)
	return obj
}

func adoptWithConfig(config map[string]any) *unstructured.Unstructured {
	obj := testAdoptInstallation(testClusterUID)
	obj.Object["spec"].(map[string]any)["config"] = config
	return obj
}

func adoptionWithoutRelease() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.Object["spec"] = map[string]any{"adoption": map[string]any{"mode": "Adopt"}}
	return obj
}

func freshWithoutConfig() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.Object["spec"] = map[string]any{}
	return obj
}

func freshNullConfig() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.Object["spec"] = map[string]any{"config": nil}
	return obj
}

func withAdoptionMode(mode string) *unstructured.Unstructured {
	obj := testInstallation(testClusterUID, "")
	obj.Object["spec"].(map[string]any)["adoption"] = map[string]any{"mode": mode}
	return obj
}

func namespacedInstallation() *unstructured.Unstructured {
	obj := testInstallation(testClusterUID, "")
	obj.SetNamespace("kube-system")
	return obj
}

func unmanagedInstallation() *unstructured.Unstructured {
	obj := testInstallation(testClusterUID, "kube-system")
	obj.Object["spec"].(map[string]any)["managementState"] = "Unmanaged"
	return obj
}

func corruptRecord(t *testing.T, namespace string, uid types.UID) *corev1.ConfigMap {
	t.Helper()
	record := testRecord(t, namespace, uid, nil, nil)
	record.Data["state"] = "not-base64"
	return record
}
