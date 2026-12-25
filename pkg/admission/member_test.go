package admission

import (
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestMemberCreateAdmission(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "")
	tests := []struct {
		name        string
		object      *unstructured.Unstructured
		user        string
		wantAllowed bool
		wantMessage string
	}{
		{name: "operator creates member", object: testMember("central-0", testClusterUID, "node-a"), user: testOperatorSA, wantAllowed: true},
		{name: "administrator creates member", object: testMember("central-0", testClusterUID, "node-a"), user: "admin", wantMessage: "MemberManagedByOperator"},
		{name: "invalid position", object: testMember("central-3", testClusterUID, "node-a"), user: testOperatorSA, wantMessage: "InvalidCentralMember"},
		{name: "installation UID mismatch", object: testMember("central-0", types.UID("old-uid"), "node-a"), user: testOperatorSA, wantMessage: "InvalidCentralMember"},
		{name: "missing nodeName", object: memberWithoutNode(), user: testOperatorSA, wantMessage: "InvalidCentralMember"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &memberValidator{reader: newAdmissionClient(t, installation), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Create, tt.object.GetName(), "", tt.object, nil, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestMemberUpdateAdmission(t *testing.T) {
	t.Parallel()
	old := testMember("central-0", testClusterUID, "node-a")
	changedNode := testMember("central-0", testClusterUID, "node-b")
	changedNode.SetOwnerReferences(old.GetOwnerReferences())
	changedRef := testMember("central-0", testClusterUID, "node-a")
	changedRef.Object["spec"].(map[string]any)["installationRef"] = map[string]any{"name": model.Name, "uid": "other-uid"}
	changedFinalizer := changedNode.DeepCopy()
	changedFinalizer.SetFinalizers([]string{"example.test/hold"})
	changedOwner := changedNode.DeepCopy()
	changedOwner.SetOwnerReferences([]metav1.OwnerReference{})
	deletingInstallation := testInstallation(testClusterUID, "")
	now := metav1.Now()
	deletingInstallation.SetDeletionTimestamp(&now)
	deletingInstallation.SetFinalizers([]string{model.Finalizer})

	tests := []struct {
		name         string
		installation *unstructured.Unstructured
		new          *unstructured.Unstructured
		user         string
		wantAllowed  bool
		wantMessage  string
	}{
		{name: "admin changes placement", installation: testInstallation(testClusterUID, ""), new: changedNode, user: "admin", wantAllowed: true},
		{name: "admin changes installationRef", installation: testInstallation(testClusterUID, ""), new: changedRef, user: "admin", wantMessage: "InvalidCentralMember"},
		{name: "admin changes finalizer", installation: testInstallation(testClusterUID, ""), new: changedFinalizer, user: "admin", wantMessage: "InvalidCentralMember"},
		{name: "admin changes ownership", installation: testInstallation(testClusterUID, ""), new: changedOwner, user: "admin", wantMessage: "InvalidCentralMember"},
		{name: "admin changes placement during deletion", installation: deletingInstallation, new: changedNode, user: "admin", wantMessage: "InstallationDeleting"},
		{name: "operator updates status-adjacent object during deletion", installation: deletingInstallation, new: changedNode, user: testOperatorSA, wantAllowed: true},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &memberValidator{reader: newAdmissionClient(t, tt.installation), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Update, "central-0", "", tt.new, old, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestMemberDeleteAdmission(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		requestName string
		user        string
		wantAllowed bool
		wantMessage string
	}{
		{name: "operator deletes member", requestName: "central-0", user: testOperatorSA, wantAllowed: true},
		{name: "administrator deletes member", requestName: "central-0", user: "admin", wantMessage: "MemberManagedByOperator"},
		{name: "collection deletion", requestName: "", user: testOperatorSA, wantMessage: "MemberProtected"},
		{name: "invalid slot", requestName: "central-3", user: testOperatorSA, wantMessage: "InvalidCentralMember"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &memberValidator{reader: newAdmissionClient(t), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Delete, tt.requestName, "", nil, nil, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestMemberUpdateReadsExistingObjectWhenOldObjectIsAbsent(t *testing.T) {
	t.Parallel()
	installation := testInstallation(testClusterUID, "")
	old := testMember("central-1", testClusterUID, "node-a")
	updated := testMember("central-1", testClusterUID, "node-b")
	validator := &memberValidator{reader: newAdmissionClient(t, installation, old), serviceAccount: testOperatorSA}
	req := admissionRequest(admissionv1.Update, "central-1", "", updated, nil, nil)
	req.UserInfo.Username = "admin"
	// The real API server always supplies OldObject. This also exercises the
	// admission reader fallback used by direct unit harnesses.
	validator.reader = newAdmissionClient(t, installation, old)
	assertResponse(t, validator.Handle(t.Context(), req), true, "")
}

func memberWithoutNode() *unstructured.Unstructured {
	obj := testMember("central-0", testClusterUID, "node-a")
	delete(obj.Object["spec"].(map[string]any), "nodeName")
	return obj
}
