//go:build integration

package integration

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/kubeovn/kube-ovn-operator/pkg/admission"
	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	admissionTestNamespace           = "kube-ovn-system"
	admissionTestOperatorSA          = "system:serviceaccount:kube-ovn-system:kube-ovn-operator"
	admissionTestInstallationWebhook = "validate-installation.operator.kubeovn.io"
	admissionTestMemberWebhook       = "validate-member.operator.kubeovn.io"
	admissionTestConfigMapWebhook    = "validate-configmap.operator.kubeovn.io"
	admissionTestNetworkWarning      = "Deleting KubeOVNInstallation/cluster removes the primary CNI and can interrupt Pod networking across the cluster."
)

type admissionTestFixtures struct {
	webhooks       *admissionregistrationv1.ValidatingWebhookConfiguration
	serviceAccount *corev1.ServiceAccount
	clusterRole    *rbacv1.ClusterRole
	binding        *rbacv1.ClusterRoleBinding
}

type admissionTestWarningRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *admissionTestWarningRecorder) HandleWarningHeader(_ int, _, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, text)
}

func (r *admissionTestWarningRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = nil
}

func (r *admissionTestWarningRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.messages...)
}

func TestAdmissionWebhooksAgainstAPI(t *testing.T) {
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

	token, err := typedAdmin.CoreV1().ServiceAccounts(admissionTestNamespace).CreateToken(ctx, fixtures.serviceAccount.Name,
		&authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("request ServiceAccount token: %v", err)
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

	var installationUID types.UID
	t.Run("installation create and update admission", func(t *testing.T) {
		adoptWithConfig := admissionTestAdoptInstallation()
		adoptWithConfig.Object["spec"].(map[string]any)["config"] = admissionTestConfig()
		err := adminClient.Create(ctx, adoptWithConfig)
		requireAdmissionDenied(t, err, admissionTestInstallationWebhook, "ConfigImportRequired")

		adopt := admissionTestAdoptInstallation()
		if err := adminClient.Create(ctx, adopt); err != nil {
			t.Fatalf("create Adopt Installation: %v", err)
		}
		liveAdopt := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, liveAdopt); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedMap(liveAdopt.Object, admissionTestConfig(), "spec", "config"); err != nil {
			t.Fatal(err)
		}
		err = adminClient.Update(ctx, liveAdopt)
		requireAdmissionDenied(t, err, admissionTestInstallationWebhook, "ConfigImportRequired")

		warnings.reset()
		err = adminClient.Delete(ctx, liveAdopt, client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		if err != nil {
			t.Fatalf("delete settled Adopt Installation: %v", err)
		}
		requireAdmissionWarning(t, warnings)
		missing := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, missing); !apierrors.IsNotFound(err) {
			t.Fatalf("deleted Adopt Installation Get error = %v, want NotFound", err)
		}

		fresh := admissionTestFreshInstallation(model.Name, admissionTestConfig(), []string{model.Finalizer})
		if err := adminClient.Create(ctx, fresh); err != nil {
			t.Fatalf("create fresh Installation: %v", err)
		}
		if fresh.GetUID() == "" {
			t.Fatal("fresh Installation has no API-assigned UID")
		}
		installationUID = fresh.GetUID()

		protectedDeletes := []struct {
			name string
			opts []client.DeleteOption
		}{
			{name: "missing explicit uninstall options"},
			{name: "positive grace", opts: []client.DeleteOption{client.GracePeriodSeconds(1), client.PropagationPolicy(metav1.DeletePropagationBackground)}},
			{name: "foreground propagation", opts: []client.DeleteOption{client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationForeground)}},
			{name: "orphan propagation", opts: []client.DeleteOption{client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationOrphan)}},
		}
		for _, tt := range protectedDeletes {
			installation := model.Installation()
			installation.SetName(model.Name)
			warnings.reset()
			err := adminClient.Delete(ctx, installation, tt.opts...)
			requireAdmissionDenied(t, err, admissionTestInstallationWebhook, "ProtectedNetworkUninstall")
			requireAdmissionWarning(t, warnings)
		}
		stillLive := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, stillLive); err != nil {
			t.Fatalf("read Installation after rejected protected deletes: %v", err)
		}
		if stillLive.GetDeletionTimestamp() != nil {
			t.Fatal("rejected protected delete set deletionTimestamp")
		}

		live := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(live.Object, int64(4), "spec", "config", "global", "logging", "level"); err != nil {
			t.Fatal(err)
		}
		generation := live.GetGeneration()
		if err := adminClient.Update(ctx, live); err != nil {
			t.Fatalf("ordinary administration update was rejected: %v", err)
		}
		if live.GetGeneration() <= generation {
			t.Fatalf("accepted configuration update did not advance generation: before=%d after=%d", generation, live.GetGeneration())
		}

		if err := unstructured.SetNestedField(live.Object, "Unmanaged", "spec", "managementState"); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Update(ctx, live); err != nil {
			t.Fatalf("switch Installation to Unmanaged: %v", err)
		}
		warnings.reset()
		err = adminClient.Delete(ctx, live, client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		requireAdmissionDenied(t, err, admissionTestInstallationWebhook, "ManagementStateUnmanaged")
		requireAdmissionWarning(t, warnings)

		if err := unstructured.SetNestedField(live.Object, "Managed", "spec", "managementState"); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Update(ctx, live); err != nil {
			t.Fatalf("switch Installation back to Managed: %v", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("central member administration boundaries", func(t *testing.T) {
		member := admissionTestMember(model.SlotName(0), installationUID, "node-a")
		err := adminClient.Create(ctx, member)
		requireAdmissionDenied(t, err, admissionTestMemberWebhook, "MemberManagedByOperator")

		if err := operatorClient.Create(ctx, member); err != nil {
			t.Fatalf("Operator create OVNCentralMember: %v", err)
		}
		if member.GetUID() == "" {
			t.Fatal("OVNCentralMember has no API-assigned UID")
		}

		live := model.Member()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, live); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(live.Object, "node-b", "spec", "nodeName"); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Update(ctx, live); err != nil {
			t.Fatalf("administrator nodeName-only Member update was rejected: %v", err)
		}
		if got, _, err := unstructured.NestedString(live.Object, "spec", "nodeName"); err != nil || got != "node-b" {
			t.Fatalf("Member nodeName = %q, err=%v, want node-b", got, err)
		}

		tampered := model.Member()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, tampered); err != nil {
			t.Fatal(err)
		}
		tampered.SetOwnerReferences(nil)
		err = adminClient.Update(ctx, tampered)
		requireAdmissionDenied(t, err, admissionTestMemberWebhook, "InvalidCentralMember")

		liveDelete := model.Member()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, liveDelete); err != nil {
			t.Fatal(err)
		}
		err = adminClient.Delete(ctx, liveDelete)
		requireAdmissionDenied(t, err, admissionTestMemberWebhook, "MemberManagedByOperator")
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("operator journal write boundaries", func(t *testing.T) {
		record := admissionTestRecord(t, installationUID, nil)
		err := adminClient.Create(ctx, record)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		if err := operatorClient.Create(ctx, record); err != nil {
			t.Fatalf("Operator create protected journal: %v", err)
		}
		unrelated := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: admissionTestNamespace, Name: "unrelated"},
			Data:       map[string]string{"value": "allowed"},
		}
		if err := adminClient.Create(ctx, unrelated); err != nil {
			t.Fatalf("unrelated ConfigMap was rejected: %v", err)
		}

		live := &corev1.ConfigMap{}
		if err := adminClient.Get(ctx, client.ObjectKey{Namespace: admissionTestNamespace, Name: model.RecordName}, live); err != nil {
			t.Fatal(err)
		}
		if live.Data == nil {
			live.Data = map[string]string{}
		}
		live.Data["note"] = "tampered"
		err = adminClient.Update(ctx, live)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		liveDelete := &corev1.ConfigMap{}
		if err := adminClient.Get(ctx, client.ObjectKey{Namespace: admissionTestNamespace, Name: model.RecordName}, liveDelete); err != nil {
			t.Fatal(err)
		}
		err = adminClient.Delete(ctx, liveDelete)
		requireAdmissionDenied(t, err, admissionTestConfigMapWebhook, "ProtectedOperatorRecord")

		pending := admissionTestRecord(t, installationUID, &model.Intent{Key: "Deployment/kube-ovn-system/ovn-central1", Action: "update"})
		pending.ResourceVersion = liveDelete.ResourceVersion
		if err := operatorClient.Update(ctx, pending); err != nil {
			t.Fatalf("Operator write pending intent to journal: %v", err)
		}
	})
	if t.Failed() {
		t.FailNow()
	}

	t.Run("authorized uninstall waits for journal and keeps finalizer", func(t *testing.T) {
		installation := model.Installation()
		installation.SetName(model.Name)
		warnings.reset()
		err := adminClient.Delete(ctx, installation,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		requireAdmissionDenied(t, err, admissionTestInstallationWebhook, "PendingNetworkAction")
		requireAdmissionWarning(t, warnings)

		live := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
			t.Fatalf("Installation changed after rejected delete: %v", err)
		}
		if live.GetDeletionTimestamp() != nil {
			t.Fatal("rejected deletion set deletionTimestamp")
		}

		record := &corev1.ConfigMap{}
		if err := adminClient.Get(ctx, client.ObjectKey{Namespace: admissionTestNamespace, Name: model.RecordName}, record); err != nil {
			t.Fatal(err)
		}
		cleared := admissionTestRecord(t, installationUID, nil)
		cleared.ResourceVersion = record.ResourceVersion
		if err := operatorClient.Update(ctx, cleared); err != nil {
			t.Fatalf("Operator clear pending intent: %v", err)
		}

		liveInstallation := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, liveInstallation); err != nil {
			t.Fatal(err)
		}
		warnings.reset()
		if err := adminClient.Delete(ctx, liveInstallation,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatalf("authorized Installation delete: %v", err)
		}
		requireAdmissionWarning(t, warnings)

		deleting := model.Installation()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.Name}, deleting); err != nil {
			t.Fatalf("read terminating Installation: %v", err)
		}
		if deleting.GetDeletionTimestamp() == nil {
			t.Fatal("authorized delete did not set deletionTimestamp")
		}
		if len(deleting.GetFinalizers()) != 1 || deleting.GetFinalizers()[0] != model.Finalizer {
			t.Fatalf("terminating Installation finalizers = %#v, want %q", deleting.GetFinalizers(), model.Finalizer)
		}

		blockedNewMember := admissionTestMember(model.SlotName(1), installationUID, "node-c")
		err = operatorClient.Create(ctx, blockedNewMember)
		requireAdmissionDenied(t, err, admissionTestMemberWebhook, "InvalidCentralMember")

		member := model.Member()
		if err := adminClient.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, member); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(member.Object, "node-c", "spec", "nodeName"); err != nil {
			t.Fatal(err)
		}
		err = adminClient.Update(ctx, member)
		requireAdmissionDenied(t, err, admissionTestMemberWebhook, "InstallationDeleting")

		if err := operatorClient.Delete(ctx, member); err != nil {
			t.Fatalf("Operator delete member during uninstall: %v", err)
		}
		if err := operatorClient.Delete(ctx, cleared); err != nil {
			t.Fatalf("Operator delete journal during uninstall: %v", err)
		}
	})
}

func admissionTestRenderChart(t *testing.T) admissionTestFixtures {
	t.Helper()
	ctx := t.Context()
	out, err := exec.CommandContext(ctx, "helm", "template", "kube-ovn-operator",
		filepath.Join("..", "..", "charts", "kube-ovn-operator"), "--namespace", admissionTestNamespace).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}

	var fixtures admissionTestFixtures
	decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(string(out)), 64*1024)
	for {
		raw := map[string]any{}
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered Chart YAML: %v", err)
		}
		if len(raw) == 0 {
			continue
		}
		object := &unstructured.Unstructured{Object: raw}
		switch {
		case object.GetAPIVersion() == admissionregistrationv1.SchemeGroupVersion.String() && object.GetKind() == "ValidatingWebhookConfiguration":
			var webhookConfig admissionregistrationv1.ValidatingWebhookConfiguration
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &webhookConfig); err != nil {
				t.Fatalf("decode rendered ValidatingWebhookConfiguration: %v", err)
			}
			fixtures.webhooks = &webhookConfig
		case object.GetAPIVersion() == "v1" && object.GetKind() == "ServiceAccount" && object.GetName() == "kube-ovn-operator":
			var account corev1.ServiceAccount
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &account); err != nil {
				t.Fatalf("decode rendered ServiceAccount: %v", err)
			}
			fixtures.serviceAccount = &account
		case object.GetAPIVersion() == rbacv1.SchemeGroupVersion.String() && object.GetKind() == "ClusterRole" && object.GetName() == "kube-ovn-operator":
			var role rbacv1.ClusterRole
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &role); err != nil {
				t.Fatalf("decode rendered ClusterRole: %v", err)
			}
			fixtures.clusterRole = &role
		case object.GetAPIVersion() == rbacv1.SchemeGroupVersion.String() && object.GetKind() == "ClusterRoleBinding" && object.GetName() == "kube-ovn-operator":
			var binding rbacv1.ClusterRoleBinding
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &binding); err != nil {
				t.Fatalf("decode rendered ClusterRoleBinding: %v", err)
			}
			fixtures.binding = &binding
		}
	}
	if fixtures.webhooks == nil || len(fixtures.webhooks.Webhooks) != 3 {
		t.Fatalf("rendered ValidatingWebhookConfiguration = %#v, want three webhooks", fixtures.webhooks)
	}
	if fixtures.serviceAccount == nil || fixtures.clusterRole == nil || fixtures.binding == nil {
		t.Fatalf("rendered Operator RBAC/service account missing: %#v", fixtures)
	}
	return fixtures
}

func admissionTestInstallManagementPlane(ctx context.Context, t *testing.T, c client.Client, fixtures admissionTestFixtures) {
	t.Helper()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: admissionTestNamespace}}
	if err := c.Create(ctx, namespace); err != nil {
		t.Fatalf("create admission namespace: %v", err)
	}
	if err := c.Create(ctx, fixtures.serviceAccount); err != nil {
		t.Fatalf("create Operator ServiceAccount: %v", err)
	}
	if err := c.Create(ctx, fixtures.clusterRole); err != nil {
		t.Fatalf("create Operator ClusterRole: %v", err)
	}
	if err := c.Create(ctx, fixtures.binding); err != nil {
		t.Fatalf("create Operator ClusterRoleBinding: %v", err)
	}
}

func admissionTestStartServer(ctx context.Context, t *testing.T, env *envtest.Environment, reader client.Reader) {
	t.Helper()
	server := webhook.NewServer(webhook.Options{
		Host:    env.WebhookInstallOptions.LocalServingHost,
		Port:    env.WebhookInstallOptions.LocalServingPort,
		CertDir: env.WebhookInstallOptions.LocalServingCertDir,
	})
	admission.Register(server, reader, admissionTestOperatorSA)
	serverCtx, cancel := context.WithCancel(ctx)
	started := make(chan struct{})
	var startErr error
	go func() {
		startErr = server.Start(serverCtx)
		close(started)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
			if startErr != nil {
				t.Errorf("webhook server stopped with error: %v", startErr)
			}
		case <-time.After(10 * time.Second):
			t.Error("webhook server did not stop")
		}
	})

	check := server.StartedChecker()
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case <-started:
			t.Fatalf("webhook server exited before becoming ready: %v", startErr)
		default:
		}
		if err := check(nil); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("webhook server did not become ready within 10s")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func admissionTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := operatorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func admissionTestFreshInstallation(name string, config map[string]any, finalizers []string) *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(name)
	spec := map[string]any{"managementState": "Managed"}
	if config != nil {
		spec["config"] = config
	}
	obj.Object["spec"] = spec
	if len(finalizers) > 0 {
		obj.SetFinalizers(finalizers)
	}
	return obj
}

func admissionTestAdoptInstallation() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.Object["spec"] = map[string]any{
		"managementState": "Managed",
		"adoption": map[string]any{
			"mode":             "Adopt",
			"releaseName":      "kube-ovn",
			"releaseNamespace": "kube-system",
		},
	}
	return obj
}

func admissionTestConfig() map[string]any {
	return map[string]any{
		"namespace":  admissionTestNamespace,
		"central":    map[string]any{"replicas": int64(3)},
		"networking": map[string]any{"stack": "IPv4"},
	}
}

func admissionTestMember(name string, installationUID types.UID, nodeName string) *unstructured.Unstructured {
	obj := model.Member()
	obj.SetName(name)
	obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(installationUID)})
	obj.Object["spec"] = map[string]any{
		"installationRef": map[string]any{"name": model.Name, "uid": string(installationUID)},
		"nodeName":        nodeName,
	}
	return obj
}

func admissionTestRecord(t *testing.T, installationUID types.UID, pending *model.Intent) *corev1.ConfigMap {
	t.Helper()
	state := model.NewState(installationUID)
	state.Pending = pending
	packed, err := journal.Pack(state)
	if err != nil {
		t.Fatalf("pack journal state: %v", err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: admissionTestNamespace,
			Name:      model.RecordName,
			Labels:    map[string]string{journal.InstallationUIDLabel: string(installationUID)},
		},
		Data: map[string]string{journal.StateKey: base64.StdEncoding.EncodeToString(packed)},
	}
}

func requireAdmissionDenied(t *testing.T, err error, webhookName, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("admission request succeeded, want %s denial from %s", code, webhookName)
	}
	if !apierrors.IsForbidden(err) {
		t.Fatalf("admission error = %v, want Forbidden from validating webhook %s", err, webhookName)
	}
	message := err.Error()
	if !strings.Contains(message, `admission webhook "`+webhookName+`" denied the request`) {
		t.Fatalf("error = %q, want denial from webhook %s", message, webhookName)
	}
	if !strings.Contains(message, code) {
		t.Fatalf("error = %q, want reason code %s", message, code)
	}
}

func requireAdmissionWarning(t *testing.T, recorder *admissionTestWarningRecorder) {
	t.Helper()
	messages := recorder.snapshot()
	for _, message := range messages {
		if strings.Contains(message, admissionTestNetworkWarning) {
			return
		}
	}
	t.Fatalf("network disruption warning missing; received %#v", messages)
}
