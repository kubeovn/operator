//go:build integration

package integration

import (
	"os"
	"path/filepath"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// The API server installs the very same CRDs that ship with the Operator chart.
// Keep the API boundary test isolated from local kubeconfig and any live cluster.
func TestInstallationAndMemberAPI(t *testing.T) {
	local := false
	env := &envtest.Environment{
		UseExistingCluster:    &local,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "charts", "kube-ovn-operator", "crds")},
		ErrorIfCRDPathMissing: true,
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
	scheme := runtime.NewScheme()
	if err = operatorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	installation := model.Installation()
	installation.SetName("wrong")
	installation.Object["spec"] = map[string]any{"config": map[string]any{"central": map[string]any{"replicas": int64(3)}}}
	if err := c.Create(ctx, installation); !apierrors.IsInvalid(err) {
		t.Fatalf("wrong Installation name accepted or unexpected error: %v", err)
	}
	installation.SetName(model.Name)
	if err := c.Create(ctx, installation); err != nil {
		t.Fatal(err)
	}
	var typed operatorv1alpha1.KubeOVNInstallation
	if err := c.Get(ctx, client.ObjectKey{Name: model.Name}, &typed); err != nil {
		t.Fatal(err)
	}
	if typed.UID == "" || typed.Spec.ManagementState == nil || *typed.Spec.ManagementState != "Managed" {
		t.Fatal("expected API-assigned UID and Managed default")
	}
	if typed.Spec.Config == nil || typed.Spec.Config.Central == nil {
		t.Fatal("typed API lost Central configuration")
	}
	generation := installation.GetGeneration()
	installation.Object["status"] = map[string]any{"observedGeneration": generation, "operatorVersion": "v0.1.0"}
	if err := c.Status().Update(ctx, installation); err != nil {
		t.Fatal(err)
	}
	if installation.GetGeneration() != generation {
		t.Fatal("status write changed generation")
	}
	if err := unstructured.SetNestedField(installation.Object, int64(2), "spec", "config", "central", "replicas"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, installation); !apierrors.IsInvalid(err) {
		t.Fatalf("invalid voter count: %v", err)
	}

	member := model.Member()
	member.SetName(model.SlotName(0))
	member.Object["spec"] = map[string]any{"nodeName": "node-a", "installationRef": map[string]any{"name": model.Name, "uid": string(typed.UID)}}
	if err := c.Create(ctx, member); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(member.Object, "node-b", "spec", "nodeName"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, member); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(member.Object, "foreign", "spec", "installationRef", "uid"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, member); !apierrors.IsInvalid(err) {
		t.Fatalf("immutable Installation UID: %v", err)
	}
}
