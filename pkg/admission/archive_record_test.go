package admission

import (
	"context"
	"errors"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestArchivedRecordWriteAndDeleteProtection(t *testing.T) {
	t.Parallel()
	archive := testArchivedRecord(t, testClusterUID)
	updated := archive.DeepCopy()
	updated.Data[journal.StateKey] = "changed"
	validator := &recordValidator{reader: newAdmissionClient(t), serviceAccount: testOperatorSA}

	tests := []struct {
		name        string
		operation   admissionv1.Operation
		object      *corev1.ConfigMap
		old         *corev1.ConfigMap
		user        string
		wantAllowed bool
		wantMessage string
	}{
		{name: "operator creates immutable archive", operation: admissionv1.Create, object: archive, user: testOperatorSA, wantAllowed: true},
		{name: "administrator creates archive", operation: admissionv1.Create, object: archive, user: "admin", wantMessage: "ProtectedOperatorRecord"},
		{name: "operator updates archive", operation: admissionv1.Update, object: updated, old: archive, user: testOperatorSA, wantMessage: "ProtectedOperatorRecord"},
		{name: "administrator updates archive", operation: admissionv1.Update, object: updated, old: archive, user: "admin", wantMessage: "ProtectedOperatorRecord"},
		{name: "operator deletes archive", operation: admissionv1.Delete, user: testOperatorSA, wantMessage: "ProtectedOperatorRecord"},
		{name: "administrator deletes archive", operation: admissionv1.Delete, user: "admin", wantMessage: "ProtectedOperatorRecord"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := admissionRequest(tt.operation, archive.Name, archive.Namespace, tt.object, tt.old, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestArchivedRecordDeleteDuringNamespaceTermination(t *testing.T) {
	t.Parallel()
	archive := testArchivedRecord(t, testClusterUID)
	normalNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: archive.Namespace}}
	deletingAt := metav1.Now()
	terminatingNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:              archive.Namespace,
		DeletionTimestamp: &deletingAt,
		Finalizers:        []string{"kubernetes"},
	}}
	const namespaceCleanupSA = "system:serviceaccount:kube-system:namespace-controller"

	tests := []struct {
		name          string
		reader        func(*testing.T) client.Reader
		configMapName string
		user          string
		wantAllowed   bool
		wantMessage   string
	}{
		{
			name:          "normal namespace administrator cannot delete archive",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, normalNamespace) },
			configMapName: archive.Name,
			user:          "admin",
			wantMessage:   "ProtectedOperatorRecord",
		},
		{
			name:          "normal namespace cleanup cannot delete archive",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, normalNamespace) },
			configMapName: archive.Name,
			user:          namespaceCleanupSA,
			wantMessage:   "ProtectedOperatorRecord",
		},
		{
			name:          "terminating namespace administrator deletes archive",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: archive.Name,
			user:          "admin",
			wantAllowed:   true,
		},
		{
			name:          "terminating namespace cleanup deletes archive",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: archive.Name,
			user:          namespaceCleanupSA,
			wantAllowed:   true,
		},
		{
			name:          "missing namespace keeps archive protected",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t) },
			configMapName: archive.Name,
			user:          "admin",
			wantMessage:   "ProtectedOperatorRecord",
		},
		{
			name:          "failed namespace read keeps archive protected",
			reader:        func(*testing.T) client.Reader { return failingNamespaceReader{} },
			configMapName: archive.Name,
			user:          "admin",
			wantMessage:   "read Namespace",
		},
		{
			name:          "nil reader keeps archive protected",
			reader:        func(*testing.T) client.Reader { return nil },
			configMapName: archive.Name,
			user:          "admin",
			wantMessage:   "admission reader is nil",
		},
		{
			name:          "administrator cannot delete active journal in terminating namespace",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: model.RecordName,
			user:          "admin",
			wantMessage:   "ProtectedOperatorRecord",
		},
		{
			name:          "namespace cleanup cannot delete active journal in terminating namespace",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: model.RecordName,
			user:          namespaceCleanupSA,
			wantMessage:   "ProtectedOperatorRecord",
		},
		{
			name:          "operator deletes active journal in terminating namespace",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: model.RecordName,
			user:          testOperatorSA,
			wantAllowed:   true,
		},
		{
			name:          "operator cannot collection-delete journals in terminating namespace",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: "",
			user:          testOperatorSA,
			wantMessage:   "collection deletion",
		},
		{
			name:          "unrelated ConfigMap remains allowed in terminating namespace",
			reader:        func(t *testing.T) client.Reader { return newAdmissionClient(t, terminatingNamespace) },
			configMapName: "unrelated",
			user:          "admin",
			wantAllowed:   true,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			validator := &recordValidator{reader: tt.reader(t), serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Delete, tt.configMapName, archive.Namespace, nil, nil, nil)
			req.UserInfo.Username = tt.user
			assertResponse(t, validator.Handle(t.Context(), req), tt.wantAllowed, tt.wantMessage)
		})
	}
}

func TestArchivedRecordValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*corev1.ConfigMap)
	}{
		{
			name: "mutable archive",
			mutate: func(record *corev1.ConfigMap) {
				record.Immutable = nil
			},
		},
		{
			name: "owner reference",
			mutate: func(record *corev1.ConfigMap) {
				record.OwnerReferences = []metav1.OwnerReference{{APIVersion: model.APIVersion, Kind: "KubeOVNInstallation", Name: model.Name}}
			},
		},
		{
			name: "name does not match UID",
			mutate: func(record *corev1.ConfigMap) {
				record.Name = journal.ArchiveName(types.UID("another-uid"))
			},
		},
		{
			name: "missing UID label",
			mutate: func(record *corev1.ConfigMap) {
				delete(record.Labels, journal.InstallationUIDLabel)
			},
		},
		{
			name: "state UID mismatch",
			mutate: func(record *corev1.ConfigMap) {
				record.Labels[journal.InstallationUIDLabel] = string(types.UID("another-uid"))
				record.Name = journal.ArchiveName(types.UID("another-uid"))
			},
		},
		{
			name: "corrupt state",
			mutate: func(record *corev1.ConfigMap) {
				record.Data[journal.StateKey] = "invalid-base64"
			},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			archive := testArchivedRecord(t, testClusterUID)
			tt.mutate(archive)
			validator := &recordValidator{serviceAccount: testOperatorSA}
			req := admissionRequest(admissionv1.Create, archive.Name, archive.Namespace, archive, nil, nil)
			assertResponse(t, validator.Handle(t.Context(), req), false, "InvalidOperatorRecord")
		})
	}
}

func TestActiveRecordCreationIgnoresHistoricalArchive(t *testing.T) {
	t.Parallel()
	oldUID := types.UID("old-installation-uid")
	newUID := types.UID("new-installation-uid")
	installation := testInstallation(newUID, "kube-system")
	archive := testArchivedRecord(t, oldUID)
	active := testRecord(t, "kube-system", newUID, nil, nil)
	validator := &recordValidator{reader: newAdmissionClient(t, installation, archive), serviceAccount: testOperatorSA}

	req := admissionRequest(admissionv1.Create, model.RecordName, "kube-system", active, nil, nil)
	assertResponse(t, validator.Handle(t.Context(), req), true, "")
}

func testArchivedRecord(t *testing.T, uid types.UID) *corev1.ConfigMap {
	t.Helper()
	record := testRecord(t, "kube-system", uid, nil, nil)
	record.Name = journal.ArchiveName(uid)
	immutable := true
	record.Immutable = &immutable
	return record
}

type failingNamespaceReader struct{}

func (failingNamespaceReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("namespace API unavailable")
}

func (failingNamespaceReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("namespace API unavailable")
}
