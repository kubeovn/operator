package admission

import (
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestRecordWriteAdmission(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "kube-system")
	existing := testRecord(t, "kube-system", testClusterUID, nil, nil)
	updated := testRecord(t, "kube-system", testClusterUID, nil, func(state *model.State) {
		state.Bootstrap["phase"] = "Progressing"
	})
	updated.SetResourceVersion("2")
	unrelated := &corev1.ConfigMap{}
	unrelated.Name = "unrelated"
	unrelated.Namespace = "kube-system"

	tests := []struct {
		name        string
		operation   admissionv1.Operation
		object      *corev1.ConfigMap
		old         *corev1.ConfigMap
		user        string
		wantAllowed bool
		wantMessage string
	}{
		{name: "operator creates journal", operation: admissionv1.Create, object: existing, user: testOperatorSA, wantAllowed: true},
		{name: "administrator creates journal", operation: admissionv1.Create, object: existing, user: "admin", wantMessage: "ProtectedOperatorRecord"},
		{name: "operator updates journal", operation: admissionv1.Update, object: updated, old: existing, user: testOperatorSA, wantAllowed: true},
		{name: "administrator updates journal", operation: admissionv1.Update, object: updated, old: existing, user: "admin", wantMessage: "ProtectedOperatorRecord"},
		{name: "wrong state UID", operation: admissionv1.Create, object: testRecord(t, "kube-system", types.UID("other"), nil, nil), user: testOperatorSA, wantMessage: "InvalidOperatorRecord"},
		{name: "wrong namespace", operation: admissionv1.Create, object: testRecord(t, "other", testClusterUID, nil, nil), user: testOperatorSA, wantMessage: "InvalidOperatorRecord"},
		{name: "unrelated configmap allowed", operation: admissionv1.Create, object: unrelated, user: "admin", wantAllowed: true},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &recordValidator{reader: newAdmissionClient(t, installation), serviceAccount: testOperatorSA}
			req := admissionRequest(tt.operation, tt.object.Name, tt.object.Namespace, tt.object, tt.old, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestRecordCannotBeReboundOrCorrupted(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "kube-system")
	existing := testRecord(t, "kube-system", testClusterUID, nil, nil)
	rebound := testRecord(t, "kube-system", types.UID("new-installation-uid"), nil, nil)
	corrupt := existing.DeepCopy()
	corrupt.Data[journal.StateKey] = "invalid-base64"
	missingInstallation := testRecord(t, "kube-system", testClusterUID, nil, nil)

	tests := []struct {
		name        string
		objects     []client.Object
		object      *corev1.ConfigMap
		wantMessage string
	}{
		{name: "change bound UID", objects: []client.Object{installation, existing}, object: rebound, wantMessage: "ProtectedOperatorRecord"},
		{name: "corrupt state", objects: []client.Object{installation}, object: corrupt, wantMessage: "InvalidOperatorRecord"},
		{name: "no owning installation", objects: nil, object: missingInstallation, wantMessage: "InvalidOperatorRecord"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &recordValidator{reader: newAdmissionClient(t, tt.objects...), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Update, model.RecordName, "kube-system", tt.object, existing, nil)
			assertResponse(t, validator.Handle(t.Context(), req), false, tt.wantMessage)
		})
	}
}

func TestRecordDeleteAndUnrelatedConfigMap(t *testing.T) {
	t.Parallel()
	validator := &recordValidator{reader: newAdmissionClient(t), serviceAccount: testOperatorSA}
	req := admissionRequest(admissionv1.Delete, model.RecordName, "kube-system", nil, nil, nil)
	req.UserInfo.Username = "admin"
	assertResponse(t, validator.Handle(t.Context(), req), false, "ProtectedOperatorRecord")
	req.UserInfo.Username = testOperatorSA
	assertResponse(t, validator.Handle(t.Context(), req), true, "")

	req = admissionRequest(admissionv1.Delete, "", "kube-system", nil, nil, nil)
	assertResponse(t, validator.Handle(t.Context(), req), false, "ProtectedOperatorRecord")

	req = admissionRequest(admissionv1.Delete, "unrelated", "kube-system", nil, nil, nil)
	req.UserInfo.Username = "admin"
	assertResponse(t, validator.Handle(t.Context(), req), true, "")
}

func TestRecordUpdateReadsExistingRecordWhenOldObjectIsAbsent(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "kube-system")
	existing := testRecord(t, "kube-system", testClusterUID, nil, nil)
	updated := testRecord(t, "kube-system", testClusterUID, nil, func(state *model.State) {
		state.Bootstrap["phase"] = "Progressing"
	})
	validator := &recordValidator{reader: newAdmissionClient(t, installation, existing), serviceAccount: testOperatorSA}
	req := admissionRequest(admissionv1.Update, model.RecordName, "kube-system", updated, nil, nil)
	assertResponse(t, validator.Handle(t.Context(), req), true, "")
}
