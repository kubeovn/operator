package installer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const freshManifest = `apiVersion: operator.kubeovn.io/v1alpha1
kind: KubeOVNInstallation
metadata:
  name: cluster
  labels:
    example.test/install: chart
spec:
  config:
    networking:
      stack: IPv4
    central:
      replicas: 3
      nodeSelector:
        kube-ovn/role: master
`

func TestCreateFreshInstallation(t *testing.T) {
	t.Parallel()
	c := newFakeClient(t)
	path := writeManifest(t, freshManifest)

	if err := Create(context.Background(), c, path); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	live := model.Installation()
	if err := c.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatalf("get created installation: %v", err)
	}
	if got := live.GetLabels()["example.test/install"]; got != "chart" {
		t.Fatalf("label = %q, want chart", got)
	}
	if got, found, _ := unstructured.NestedString(live.Object, "spec", "config", "networking", "stack"); !found || got != "IPv4" {
		t.Fatalf("network stack = %q (found=%v), want IPv4", got, found)
	}
	if _, found := live.Object["status"]; found {
		t.Fatal("created installation unexpectedly retained status")
	}
}

func TestCreatePreservesExistingMatchingInstallation(t *testing.T) {
	t.Parallel()
	existing := freshInstallation()
	existing.SetUID(types.UID("existing-uid"))
	existing.SetResourceVersion("42")
	if err := unstructured.SetNestedField(existing.Object, "Managed", "spec", "managementState"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(existing.Object, defaultTimeout, "spec", "rolloutProgressTimeoutSeconds"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(existing.Object, map[string]any{"mode": "Disabled"}, "spec", "adoption"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(existing.Object, map[string]any{"paused": false}, "spec", "upgrade"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(existing.Object, map[string]any{}, "spec", "config", "controller"); err != nil {
		t.Fatal(err)
	}
	c := newFakeClient(t, existing)
	path := writeManifest(t, freshManifest)

	if err := Create(context.Background(), c, path); err != nil {
		t.Fatalf("Create() retry error = %v", err)
	}
	live := model.Installation()
	if err := c.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	if live.GetUID() != existing.GetUID() || live.GetResourceVersion() != existing.GetResourceVersion() {
		t.Fatalf("existing object was modified: UID=%q RV=%q", live.GetUID(), live.GetResourceVersion())
	}
}

func TestCreateRejectsConflictingExistingInstallation(t *testing.T) {
	t.Parallel()
	existing := freshInstallation()
	existing.SetUID(types.UID("existing-uid"))
	if err := unstructured.SetNestedField(existing.Object, int64(1), "spec", "config", "central", "replicas"); err != nil {
		t.Fatal(err)
	}
	c := newFakeClient(t, existing)

	err := Create(context.Background(), c, writeManifest(t, freshManifest))
	if !errors.Is(err, ErrConflictingInstallation) {
		t.Fatalf("Create() error = %v, want ErrConflictingInstallation", err)
	}
	live := model.Installation()
	if err := c.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "config", "central", "replicas"); got != int64(1) {
		t.Fatalf("existing replica count overwritten: %#v", got)
	}
}

func TestCreateRecoversLostResponse(t *testing.T) {
	t.Parallel()
	base := newFakeClient(t)
	c := &lostResponseClient{Client: base}
	path := writeManifest(t, freshManifest)

	if err := Create(context.Background(), c, path); err == nil {
		t.Fatal("first Create() unexpectedly succeeded despite lost response")
	}
	if c.createCalls != 1 {
		t.Fatalf("first Create() calls = %d, want 1", c.createCalls)
	}
	if err := Create(context.Background(), c, path); err != nil {
		t.Fatalf("retry Create() error = %v", err)
	}
	if c.createCalls != 1 {
		t.Fatalf("retry wrote existing singleton; create calls = %d", c.createCalls)
	}
}

func TestCreateHandlesAlreadyExistsRace(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		replicas  int64
		wantError error
	}{
		{name: "matching request", replicas: 3},
		{name: "conflicting request", replicas: 1, wantError: ErrConflictingInstallation},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			racer := freshInstallation()
			racer.SetUID(types.UID("racer-uid"))
			if err := unstructured.SetNestedField(racer.Object, tt.replicas, "spec", "config", "central", "replicas"); err != nil {
				t.Fatal(err)
			}
			base := newFakeClient(t)
			c := &alreadyExistsClient{Client: base, hidden: true, racer: racer}
			err := Create(context.Background(), c, writeManifest(t, freshManifest))
			if !errors.Is(err, tt.wantError) {
				t.Fatalf("Create() error = %v, want %v", err, tt.wantError)
			}
		})
	}
}

func TestCreateAcceptsAdoptWithoutConfig(t *testing.T) {
	t.Parallel()
	c := newFakeClient(t)
	manifest := `apiVersion: operator.kubeovn.io/v1alpha1
kind: KubeOVNInstallation
metadata:
  name: cluster
spec:
  adoption:
    mode: Adopt
    releaseName: kube-ovn
    releaseNamespace: kube-system
`
	if err := Create(context.Background(), c, writeManifest(t, manifest)); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
}

func TestCreateAcceptsJSONManifest(t *testing.T) {
	t.Parallel()
	manifest := `{"apiVersion":"operator.kubeovn.io/v1alpha1","kind":"KubeOVNInstallation","metadata":{"name":"cluster"},"spec":{"config":{}}}`
	c := newFakeClient(t)
	if err := Create(context.Background(), c, writeManifest(t, manifest)); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
}

func TestCreateRejectsInvalidManifest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		manifest string
	}{
		{name: "empty", manifest: "\n"},
		{name: "wrong kind", manifest: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cluster\n"},
		{name: "non-singleton", manifest: strings.Replace(freshManifest, "name: cluster", "name: other", 1)},
		{name: "namespaced", manifest: strings.Replace(freshManifest, "name: cluster\n", "name: cluster\n  namespace: kube-system\n", 1)},
		{name: "owner reference", manifest: strings.Replace(freshManifest, "name: cluster\n", "name: cluster\n  ownerReferences:\n  - apiVersion: apps/v1\n    kind: Deployment\n    name: operator\n    uid: x\n", 1)},
		{name: "fresh missing config", manifest: "apiVersion: operator.kubeovn.io/v1alpha1\nkind: KubeOVNInstallation\nmetadata:\n  name: cluster\nspec: {}\n"},
		{name: "adopt with empty config", manifest: "apiVersion: operator.kubeovn.io/v1alpha1\nkind: KubeOVNInstallation\nmetadata:\n  name: cluster\nspec:\n  adoption:\n    mode: Adopt\n    releaseName: kube-ovn\n    releaseNamespace: kube-system\n  config: {}\n"},
		{name: "adopt missing release", manifest: "apiVersion: operator.kubeovn.io/v1alpha1\nkind: KubeOVNInstallation\nmetadata:\n  name: cluster\nspec:\n  adoption:\n    mode: Adopt\n"},
		{name: "multiple documents", manifest: freshManifest + "\n---\n" + freshManifest},
		{name: "invalid yaml", manifest: "apiVersion: [\n"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := Create(context.Background(), newFakeClient(t), writeManifest(t, tt.manifest))
			if !errors.Is(err, ErrInvalidManifest) {
				t.Fatalf("Create() error = %v, want ErrInvalidManifest", err)
			}
		})
	}
}

func TestCreateChecksPathContextAndClient(t *testing.T) {
	t.Parallel()
	c := newFakeClient(t)
	if err := Create(context.Background(), nil, "x"); err == nil {
		t.Fatal("Create() with nil client succeeded")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Create(ctx, c, "x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Create() canceled error = %v, want context.Canceled", err)
	}
	if err := Create(context.Background(), c, filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("Create() with missing path succeeded")
	}
	if err := Create(context.Background(), c, ""); !errors.Is(err, ErrInvalidManifest) {
		t.Fatalf("Create() empty path error = %v, want ErrInvalidManifest", err)
	}
}

func freshInstallation() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	_ = unstructured.SetNestedMap(obj.Object, map[string]any{
		"config": map[string]any{
			"networking": map[string]any{"stack": "IPv4"},
			"central": map[string]any{
				"replicas":     int64(3),
				"nodeSelector": map[string]any{"kube-ovn/role": "master"},
			},
		},
	}, "spec")
	obj.SetLabels(map[string]string{"example.test/install": "chart"})
	return obj
}

func newFakeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	metav1.AddToGroupVersion(scheme, schema.GroupVersion{Version: "v1"})
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func writeManifest(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "installation.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

type lostResponseClient struct {
	client.Client
	createCalls int
}

func (c *lostResponseClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	c.createCalls++
	if err := c.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	return errors.New("simulated lost create response")
}

type alreadyExistsClient struct {
	client.Client
	hidden bool
	racer  *unstructured.Unstructured
}

func (c *alreadyExistsClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.hidden && obj.GetObjectKind().GroupVersionKind().Kind == "KubeOVNInstallation" {
		c.hidden = false
		return apierrors.NewNotFound(schema.GroupResource{Group: model.Group, Resource: "kubeovninstallations"}, key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *alreadyExistsClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := c.Client.Create(ctx, c.racer, opts...); err != nil {
		return err
	}
	return apierrors.NewAlreadyExists(schema.GroupResource{Group: model.Group, Resource: "kubeovninstallations"}, obj.GetName())
}
