//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const recreationWorkloadNamespace = "kube-system"

type recreationDatabase struct{}

func (recreationDatabase) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, errors.New("uninstall without Central members must not observe databases")
}

func (recreationDatabase) Inspect(context.Context, string, model.Binding) (model.Host, error) {
	return model.Host{}, errors.New("uninstall without Central members must not inspect databases")
}

func (recreationDatabase) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return errors.New("uninstall without Central members must not remove database members")
}

// TestInstallationRecreationAgainstAPI drives deletion, finalizer removal and
// same-name recreation through a real API server, admission webhooks and the
// Operator ServiceAccount's RBAC identity.
func TestInstallationRecreationAgainstAPI(t *testing.T) {
	fixtures := admissionTestRenderChart(t)
	local := false
	env := &envtest.Environment{
		UseExistingCluster:    &local,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "charts", "kube-ovn-operator", "crds")},
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			ValidatingWebhooks: []*admissionregistrationv1.ValidatingWebhookConfiguration{fixtures.webhooks},
		},
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		env.DownloadBinaryAssets = true
		env.DownloadBinaryAssetsVersion = "1.34.1"
		env.BinaryAssetsDirectory = filepath.Join("..", "..", "bin", "envtest")
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})

	warnings := &admissionTestWarningRecorder{}
	adminConfig := rest.CopyConfig(cfg)
	adminConfig.WarningHandler = warnings
	adminClient, err := client.New(adminConfig, client.Options{Scheme: admissionTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	typedAdmin, err := kubernetes.NewForConfig(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	admissionTestInstallManagementPlane(ctx, t, adminClient, fixtures)
	if err := adminClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: recreationWorkloadNamespace}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create workload namespace: %v", err)
	}

	token, err := typedAdmin.CoreV1().ServiceAccounts(admissionTestNamespace).CreateToken(ctx, fixtures.serviceAccount.Name,
		&authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("request Operator ServiceAccount token: %v", err)
	}
	operatorConfig := rest.CopyConfig(adminConfig)
	operatorConfig.BearerToken = token.Status.Token
	operatorConfig.BearerTokenFile = ""
	operatorConfig.CertData = nil
	operatorConfig.CertFile = ""
	operatorConfig.KeyData = nil
	operatorConfig.KeyFile = ""
	operatorConfig.Username = ""
	operatorConfig.Password = ""
	operatorConfig.Impersonate = rest.ImpersonationConfig{}
	typedOperator, err := kubernetes.NewForConfig(operatorConfig)
	if err != nil {
		t.Fatal(err)
	}
	selfReview, err := typedOperator.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("verify Operator ServiceAccount identity: %v", err)
	}
	if got := selfReview.Status.UserInfo.Username; got != admissionTestOperatorSA {
		t.Fatalf("Operator token username = %q, want %q", got, admissionTestOperatorSA)
	}
	operatorClient, err := client.New(operatorConfig, client.Options{Scheme: admissionTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	admissionTestStartServer(ctx, t, env, operatorClient)

	var oldUID, newUID types.UID
	var originalData map[string]string
	t.Run("authorized uninstall completes through the reconciler", func(t *testing.T) {
		config := admissionTestConfig()
		config["namespace"] = recreationWorkloadNamespace
		installation := admissionTestFreshInstallation(model.Name, config, []string{model.Finalizer})
		if err := adminClient.Create(ctx, installation); err != nil {
			t.Fatalf("create original Installation: %v", err)
		}
		if installation.GetUID() == "" {
			t.Fatal("original Installation has no API-assigned UID")
		}
		oldUID = installation.GetUID()

		record := recreationRecord(t, oldUID)
		originalData = maps.Clone(record.Data)
		if err := operatorClient.Create(ctx, record); err != nil {
			t.Fatalf("create protected journal through Operator identity: %v", err)
		}

		live := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
			t.Fatal(err)
		}
		warnings.reset()
		if err := adminClient.Delete(ctx, live,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized Installation delete: %v", err)
		}
		requireAdmissionWarning(t, warnings)

		deleting := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, deleting); err != nil {
			t.Fatal(err)
		}
		if deleting.GetDeletionTimestamp() == nil || !slices.Contains(deleting.GetFinalizers(), model.Finalizer) {
			t.Fatalf("terminating Installation = timestamp %v finalizers %#v, want deletion timestamp and %q",
				deleting.GetDeletionTimestamp(), deleting.GetFinalizers(), model.Finalizer)
		}

		reconciler := controller.New(operatorClient, workflowBundle(), recreationDatabase{})
		request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("reconcile original Installation deletion: %v", err)
		}
		err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
			err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation())
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		})
		if err != nil {
			t.Fatalf("wait for finalizer removal and original Installation deletion: %v", err)
		}

		preserved := recreationJournalRecordsForUID(ctx, t, adminClient, oldUID)
		if len(preserved) != 1 {
			t.Fatalf("protected journal records for original UID %q = %d, want exactly one preserved record", oldUID, len(preserved))
		}
		if !reflect.DeepEqual(preserved[0].Data, originalData) {
			t.Fatalf("protected evidence changed during uninstall: got %#v, want %#v", preserved[0].Data, originalData)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("same-name Adopt archives the old UID and releases the active name", func(t *testing.T) {
		replacement := admissionTestAdoptInstallation()
		if err := adminClient.Create(ctx, replacement); err != nil {
			t.Fatalf("create same-name Adopt Installation after cleanup: %v", err)
		}
		newUID = replacement.GetUID()
		if newUID == "" || newUID == oldUID {
			t.Fatalf("replacement UID = %q, want a new API-assigned UID distinct from %q", newUID, oldUID)
		}

		reconciler := controller.New(operatorClient, workflowBundle(), recreationDatabase{})
		request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("reconcile replacement Installation: %v", err)
		}

		active := &corev1.ConfigMap{}
		err := operatorClient.Get(ctx, client.ObjectKey{Namespace: recreationWorkloadNamespace, Name: model.RecordName}, active)
		if !apierrors.IsNotFound(err) {
			t.Fatalf("stale active journal after replacement reconcile: %v", err)
		}
		archive := &corev1.ConfigMap{}
		archiveKey := client.ObjectKey{Namespace: recreationWorkloadNamespace, Name: journal.ArchiveName(oldUID)}
		if err := operatorClient.Get(ctx, archiveKey, archive); err != nil {
			t.Fatalf("read archived journal for old UID %q: %v", oldUID, err)
		}
		if archive.Labels[journal.InstallationUIDLabel] != string(oldUID) {
			t.Fatalf("archived journal UID label = %q, want %q", archive.Labels[journal.InstallationUIDLabel], oldUID)
		}
		if archive.Immutable == nil || !*archive.Immutable || len(archive.OwnerReferences) != 0 {
			t.Fatalf("archived journal must be immutable and outside the owner tree: %#v", archive)
		}
		if !reflect.DeepEqual(archive.Data, originalData) {
			t.Fatalf("archived journal data = %#v, want original evidence %#v", archive.Data, originalData)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("new journal lifecycle and admission protections", func(t *testing.T) {
		stale := recreationRecord(t, oldUID)
		err := operatorClient.Create(ctx, stale)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "InvalidOperatorRecord")

		store, err := journal.Open(ctx, operatorClient, recreationWorkloadNamespace, newUID)
		if err != nil {
			t.Fatalf("open journal for replacement UID %q: %v", newUID, err)
		}
		if store.Exists {
			t.Fatalf("replacement journal already exists before first save")
		}
		store.State.Inputs = map[string]any{"evidence": "replacement-installation"}
		if err := store.Save(ctx); err != nil {
			t.Fatalf("save replacement journal through Operator identity: %v", err)
		}

		active := &corev1.ConfigMap{}
		activeKey := client.ObjectKey{Namespace: recreationWorkloadNamespace, Name: model.RecordName}
		if err := operatorClient.Get(ctx, activeKey, active); err != nil {
			t.Fatalf("read replacement active journal: %v", err)
		}
		if active.Labels[journal.InstallationUIDLabel] != string(newUID) {
			t.Fatalf("replacement active journal UID = %q, want %q", active.Labels[journal.InstallationUIDLabel], newUID)
		}

		tampered := active.DeepCopy()
		tampered.Data["tampered"] = "true"
		err = adminClient.Update(ctx, tampered)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")
		err = adminClient.Delete(ctx, active.DeepCopy())
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		rebound := active.DeepCopy()
		oldRecord := recreationRecord(t, oldUID)
		rebound.Labels[journal.InstallationUIDLabel] = string(oldUID)
		rebound.Data[journal.StateKey] = oldRecord.Data[journal.StateKey]
		err = operatorClient.Update(ctx, rebound)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		archive := &corev1.ConfigMap{}
		archiveKey := client.ObjectKey{Namespace: recreationWorkloadNamespace, Name: journal.ArchiveName(oldUID)}
		if err := operatorClient.Get(ctx, archiveKey, archive); err != nil {
			t.Fatalf("read archived journal with Operator identity: %v", err)
		}
		archivedTamper := archive.DeepCopy()
		archivedTamper.Annotations = map[string]string{"tampered": "true"}
		err = operatorClient.Update(ctx, archivedTamper)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")
		err = operatorClient.Delete(ctx, archive.DeepCopy())
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		if err := adminClient.Get(ctx, archiveKey, archive); err != nil {
			t.Fatalf("archived evidence disappeared after rejected writes: %v", err)
		}
		if !reflect.DeepEqual(archive.Data, originalData) {
			t.Fatalf("archived evidence changed after rejected writes: got %#v, want %#v", archive.Data, originalData)
		}
	})
}

func recreationRecord(t *testing.T, uid types.UID) *corev1.ConfigMap {
	t.Helper()
	state := model.NewState(uid)
	state.Inputs = map[string]any{
		"revision": int64(7),
		"evidence": "installation-" + string(uid),
	}
	packed, err := journal.Pack(state)
	if err != nil {
		t.Fatalf("pack journal state for %q: %v", uid, err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: recreationWorkloadNamespace,
			Name:      model.RecordName,
			Labels:    map[string]string{journal.InstallationUIDLabel: string(uid)},
		},
		Data: map[string]string{journal.StateKey: base64.StdEncoding.EncodeToString(packed)},
	}
}

func recreationJournalRecordsForUID(ctx context.Context, t *testing.T, c client.Client, uid types.UID) []*corev1.ConfigMap {
	t.Helper()
	records := &corev1.ConfigMapList{}
	if err := c.List(ctx, records, client.InNamespace(recreationWorkloadNamespace), client.MatchingLabels{journal.InstallationUIDLabel: string(uid)}); err != nil {
		t.Fatalf("list journal records for UID %q: %v", uid, err)
	}
	matches := make([]*corev1.ConfigMap, 0, len(records.Items))
	for i := range records.Items {
		record := &records.Items[i]
		if record.Name == model.RecordName || journal.IsArchiveName(record.Name) {
			matches = append(matches, record)
		}
	}
	return matches
}
