package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type bootstrapDB struct{ inspections int }

func establishTestCRD(mapper *meta.DefaultRESTMapper, crd *apiextv1.CustomResourceDefinition) {
	crd.Status.Conditions = []apiextv1.CustomResourceDefinitionCondition{{Type: apiextv1.Established, Status: apiextv1.ConditionTrue}}
	for _, version := range crd.Spec.Versions {
		if version.Served {
			mapper.Add(schema.GroupVersionKind{Group: crd.Spec.Group, Version: version.Name, Kind: crd.Spec.Names.Kind}, meta.RESTScopeRoot)
		}
	}
}

func TestCRDReadyWaitsForNewVersionDiscovery(t *testing.T) {
	mapper := meta.NewDefaultRESTMapper(nil)
	current := &apiextv1.CustomResourceDefinition{Spec: apiextv1.CustomResourceDefinitionSpec{
		Group:    "policy.networking.k8s.io",
		Names:    apiextv1.CustomResourceDefinitionNames{Kind: "ClusterNetworkPolicy"},
		Versions: []apiextv1.CustomResourceDefinitionVersion{{Name: "v1alpha2", Served: true, Storage: true}},
	}}
	establishTestCRD(mapper, current)
	desired := current.DeepCopy()
	desired.Spec.Versions[0].Storage = false
	desired.Spec.Versions = append(desired.Spec.Versions, apiextv1.CustomResourceDefinitionVersion{Name: "v1beta1", Served: true, Storage: true})
	if ready, err := crdReady(mapper, desired, current); ready || err != nil {
		t.Fatalf("CRD before update ready = %t, err = %v", ready, err)
	}
	current = desired.DeepCopy()
	if ready, err := crdReady(mapper, desired, current); ready || err != nil {
		t.Fatalf("CRD before v1beta1 discovery ready = %t, err = %v", ready, err)
	}
	establishTestCRD(mapper, current)
	if ready, err := crdReady(mapper, desired, current); !ready || err != nil {
		t.Fatalf("CRD after v1beta1 discovery ready = %t, err = %v", ready, err)
	}
	current.Spec.Versions[0].Storage, current.Spec.Versions[1].Storage = true, false
	if ready, err := crdReady(mapper, desired, current); ready || err != nil {
		t.Fatalf("CRD still storing v1alpha2 ready = %t, err = %v", ready, err)
	}
	current = desired.DeepCopy()
	current.Spec.Versions[0].Served = false
	if ready, err := crdReady(mapper, desired, current); ready || err != nil {
		t.Fatalf("CRD with stale discovery ready = %t, err = %v", ready, err)
	}
	current = desired.DeepCopy()
	current.Status.Conditions = nil
	if ready, err := crdReady(mapper, desired, current); ready || err != nil {
		t.Fatalf("CRD without Established ready = %t, err = %v", ready, err)
	}
}

func (db *bootstrapDB) Inspect(context.Context, string, model.Binding) (model.Host, error) {
	db.inspections++
	return model.Host{StorageID: "original-disk", Idle: true, Clean: true}, nil
}

func (*bootstrapDB) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, errors.New("no Pod running during bootstrap test")
}

func (*bootstrapDB) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return errors.New("bootstrap must not remove voters")
}

func TestPausedReleaseAllowsBootstrapAndQuietRetry(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := apiextv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("bootstrap-owner")
	install.SetGeneration(1)
	install.Object["spec"] = map[string]any{"upgrade": map[string]any{"paused": true}, "config": map[string]any{
		"namespace": "kube-system", "central": map[string]any{"replicas": int64(1)},
	}}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node", UID: "node-uid", Labels: map[string]string{"kube-ovn/role": "master"}},
		Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.1"}}, NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64"}},
	}
	writes := []string{}
	var sequence int
	mapper := meta.NewDefaultRESTMapper(nil)
	c := fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithStatusSubresource(install, model.Member()).WithObjects(install, node).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			writes = append(writes, "create "+obj.GetName())
			sequence++
			obj.SetUID(types.UID(fmt.Sprintf("uid-%d", sequence)))
			switch v := obj.(type) {
			case *apiextv1.CustomResourceDefinition:
				establishTestCRD(mapper, v)
			case *corev1.Service:
				v.Spec.ClusterIP = fmt.Sprintf("10.96.0.%d", sequence)
			case *appsv1.Deployment, *appsv1.DaemonSet:
				obj.SetGeneration(1)
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes = append(writes, "update "+obj.GetName())
			return c.Update(ctx, obj, opts...)
		},
	}).Build()
	db := &bootstrapDB{}
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	run := func() {
		t.Helper()
		// Each pass starts a new leader with only the live objects and journal.
		if _, err := New(c, contractBundle(), db).Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	run() // install finalizer
	run() // record placement
	run() // submit dependencies, clients and seed
	for _, obj := range []client.Object{
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "ovn-central1", Namespace: "kube-system"}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-controller", Namespace: "kube-system"}},
		&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "ovs-ovn", Namespace: "kube-system"}},
		&appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-cni", Namespace: "kube-system"}},
	} {
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatalf("missing %s: %v", obj.GetName(), err)
		}
	}
	run() // observe the first submitted generation
	writes = nil
	run()
	if db.inspections != 1 || len(writes) != 0 {
		t.Fatalf("bootstrap retry inspected the seed %d times, writes %v", db.inspections, writes)
	}
	w := openPass(t, New(c, contractBundle(), db), installationFor(t, c))
	if w.State.Pending != nil || w.State.Applied != nil || w.State.Release != nil || len(w.Bindings) != 1 || w.Bindings[0].StorageID != "original-disk" {
		t.Fatal("unexpected commit, transition or placement")
	}
	setManagement := func(mode string) {
		t.Helper()
		current := installationFor(t, c)
		current.SetGeneration(current.GetGeneration() + 1)
		section(current.Object, "spec")["managementState"] = mode
		if err := c.Update(ctx, current); err != nil {
			t.Fatal(err)
		}
		writes = nil
	}
	key := client.ObjectKey{Namespace: w.Namespace, Name: "ovn-vpc-nat-gw-config"}
	nat := &corev1.ConfigMap{}
	if err := c.Get(ctx, key, nat); err != nil {
		t.Fatal(err)
	}
	originalUID := nat.UID
	setManagement("Unmanaged")
	if err := c.Delete(ctx, nat); err != nil {
		t.Fatal(err)
	}
	run()
	if err := c.Get(ctx, key, nat); !apierrors.IsNotFound(err) || len(writes) != 0 {
		t.Fatalf("Unmanaged repair: err=%v writes=%v", err, writes)
	}
	paused := installationFor(t, c)
	checkCondition(t, section(paused.Object, "status"), "ReconciliationPaused", "True", "ReconciliationPaused")
	setManagement("Managed")
	run() // accept the new generation
	run() // restore only the deleted dependency
	if err := c.Get(ctx, key, nat); err != nil || nat.UID == originalUID {
		t.Fatalf("missing repair: %v, UID %s", err, nat.UID)
	}
	for _, action := range writes {
		if action != "update "+model.RecordName && action != "create "+key.Name {
			t.Fatalf("unrelated change on resume: %s", action)
		}
	}
	current := openPass(t, New(c, contractBundle(), db), installationFor(t, c))
	if db.inspections != 1 || current.Bindings[0].NBSID != w.Bindings[0].NBSID || current.Bindings[0].SBSID != w.Bindings[0].SBSID {
		t.Fatal("resume did not reuse the original seed")
	}
}
