package manager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const testInstallationManifest = `apiVersion: operator.kubeovn.io/v1alpha1
kind: KubeOVNInstallation
metadata:
  name: cluster
spec:
  config:
    networking:
      stack: IPv4
    central:
      replicas: 3
      nodeSelector:
        kube-ovn/role: master
`

func TestInitializeInstallationCreatesSingletonAfterCRDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "installation.yaml")
	if err := os.WriteFile(path, []byte(testInstallationManifest), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(testManagementCRDs(true, true)...).Build()

	if err := initializeInstallation(context.Background(), c, path); err != nil {
		t.Fatalf("initializeInstallation() error = %v", err)
	}
	live := model.Installation()
	if err := c.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatalf("get initialized installation: %v", err)
	}
	replicas, found, err := unstructured.NestedInt64(live.Object, "spec", "config", "central", "replicas")
	if err != nil || !found || replicas != 3 {
		t.Fatalf("central replicas = %d (found=%v, err=%v), want 3", replicas, found, err)
	}
}

func TestInitializeInstallationWaitsForManagementCRDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "installation.yaml")
	if err := os.WriteFile(path, []byte(testInstallationManifest), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(testManagementCRDs(true, false)...).Build()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := initializeInstallation(ctx, c, path); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("initializeInstallation() error = %v, want context.DeadlineExceeded", err)
	}
	live := model.Installation()
	if err := c.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); !apierrors.IsNotFound(err) {
		t.Fatalf("installation lookup error = %v, want NotFound", err)
	}
}
