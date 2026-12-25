package manager

import (
	"context"
	"testing"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type recordingManager struct {
	ctrlmanager.Manager
	scheme *runtime.Scheme
	added  []ctrlmanager.Runnable
}

func (m *recordingManager) Add(r ctrlmanager.Runnable) error {
	m.added = append(m.added, r)
	return nil
}

func (m *recordingManager) GetCache() cache.Cache {
	return nil
}

func (m *recordingManager) GetScheme() *runtime.Scheme {
	return m.scheme
}

func (m *recordingManager) GetControllerOptions() config.Controller {
	return config.Controller{}
}

func (m *recordingManager) GetLogger() logr.Logger {
	return klog.NewKlogr()
}

func TestRegisterNetworkController(t *testing.T) {
	mgr := &recordingManager{scheme: testScheme(t)}
	err := registerNetworkController(mgr, reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		return reconcile.Result{}, nil
	}))
	if err != nil {
		t.Fatalf("registerNetworkController() error = %v", err)
	}
	if len(mgr.added) != 2 {
		t.Fatalf("manager added %d runnables, want controller and scheduler closer", len(mgr.added))
	}
}

func TestWatchedGVKsCoverRequiredInputs(t *testing.T) {
	got := make(map[schema.GroupVersionKind]bool)
	for _, gvk := range watchedGVKs() {
		got[gvk] = true
	}
	want := []schema.GroupVersionKind{
		schema.FromAPIVersionAndKind(model.APIVersion, "KubeOVNInstallation"),
		schema.FromAPIVersionAndKind(model.APIVersion, "OVNCentralMember"),
		schema.FromAPIVersionAndKind("v1", "Node"),
		schema.FromAPIVersionAndKind("apps/v1", "Deployment"),
		schema.FromAPIVersionAndKind("apps/v1", "DaemonSet"),
		schema.FromAPIVersionAndKind("apps/v1", "ReplicaSet"),
		schema.FromAPIVersionAndKind("v1", "ServiceAccount"),
		schema.FromAPIVersionAndKind("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "ClusterRole"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "ClusterRoleBinding"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "Role"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "RoleBinding"),
		schema.FromAPIVersionAndKind("v1", "Pod"),
		schema.FromAPIVersionAndKind("v1", "Service"),
		schema.FromAPIVersionAndKind("discovery.k8s.io/v1", "EndpointSlice"),
		schema.FromAPIVersionAndKind("v1", "ConfigMap"),
		schema.FromAPIVersionAndKind("v1", "Secret"),
	}
	for _, gvk := range want {
		if !got[gvk] {
			t.Errorf("required watch %v is missing", gvk)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("watched %d unique GVKs, want %d", len(got), len(want))
	}
}

func TestMetadataObjectCarriesGVK(t *testing.T) {
	gvk := schema.FromAPIVersionAndKind("v1", "Secret")
	obj := metadataObject(gvk)
	if obj.GroupVersionKind() != gvk {
		t.Fatalf("metadata object GVK = %v, want %v", obj.GroupVersionKind(), gvk)
	}
}

func TestSingletonRequest(t *testing.T) {
	req := singletonRequest()
	if req.NamespacedName != (types.NamespacedName{Name: model.Name}) {
		t.Fatalf("singleton request = %v", req.NamespacedName)
	}
}

func TestManagerOptions(t *testing.T) {
	scheme := testScheme(t)
	opts := Options{
		Namespace:              "operator-system",
		WebhookCertDir:         "/certs",
		WebhookPort:            10443,
		HealthProbeBindAddress: "127.0.0.1:9091",
		LeaderElection:         true,
	}
	got := managerOptions(opts, scheme)
	if got.Scheme != scheme || got.LeaderElectionNamespace != "operator-system" || !got.LeaderElection {
		t.Fatalf("manager options did not carry identity and election settings: %+v", got)
	}
	if got.LeaderElectionID != LeaderElectionID || got.LeaderElectionResourceLock != "leases" || !got.LeaderElectionReleaseOnCancel {
		t.Fatalf("leader election settings = %q/%q/%v", got.LeaderElectionID, got.LeaderElectionResourceLock, got.LeaderElectionReleaseOnCancel)
	}
	if got.HealthProbeBindAddress != "127.0.0.1:9091" || got.LivenessEndpointName != "/healthz" || got.ReadinessEndpointName != "/readyz" {
		t.Fatalf("health endpoints = %q/%q/%q", got.HealthProbeBindAddress, got.LivenessEndpointName, got.ReadinessEndpointName)
	}
	if got.Metrics.BindAddress != "0" {
		t.Fatalf("metrics bind address = %q, want disabled", got.Metrics.BindAddress)
	}
	if !got.Cache.ReaderFailOnMissingInformer || got.Cache.DefaultTransform == nil {
		t.Fatalf("cache settings = %+v", got.Cache)
	}
	server, ok := got.WebhookServer.(*webhook.DefaultServer)
	if !ok {
		t.Fatalf("webhook server type = %T", got.WebhookServer)
	}
	if server.Options.CertDir != "/certs" || server.Options.Port != 10443 {
		t.Fatalf("webhook server options = %+v", server.Options)
	}
	if got.Logger.GetSink() == nil {
		t.Fatal("manager logger is not configured")
	}
}
