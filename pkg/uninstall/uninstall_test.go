package uninstall

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const testNamespace = "kube-system"

type recordingWriter struct {
	client        client.Client
	pass          *model.Pass
	actions       []string
	fail          map[string]error
	keepPending   bool
	saves         int
	saveErr       error
	failSaveCalls []int
	store         *journal.Store
}

func (w *recordingWriter) Ensure(context.Context, client.Object) (bool, error) { return false, nil }
func (w *recordingWriter) Save(ctx context.Context) error {
	w.saves++
	if w.saveErr != nil && (len(w.failSaveCalls) == 0 || slices.Contains(w.failSaveCalls, w.saves)) {
		return w.saveErr
	}
	if w.store == nil {
		return nil
	}
	w.store.State = w.pass.State
	return w.store.Save(ctx)
}
func (w *recordingWriter) Check(context.Context) error { return nil }

func (w *recordingWriter) Delete(ctx context.Context, entry model.Entry) (bool, error) {
	if entry.Retain || entry.UID == "" {
		return false, fmt.Errorf("refusing unverified delete of %s", display(entry))
	}
	key := model.Key(entry.Kind, entry.Namespace, entry.Name)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.FromAPIVersionAndKind(entry.APIVersion, entry.Kind))
	if err := w.client.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			delete(w.pass.State.Inventory, key)
			return false, nil
		}
		return false, err
	}
	if obj.GetUID() != entry.UID {
		return false, fmt.Errorf("unexpected UID for %s", key)
	}
	w.actions = append(w.actions, display(entry))
	if err := w.fail[key]; err != nil {
		return false, err
	}
	if err := w.client.Delete(ctx, obj); err != nil {
		return false, err
	}
	if w.keepPending {
		w.pass.State.Pending = &model.Intent{Key: key, Action: "delete", UID: entry.UID}
		return true, fmt.Errorf("%s is still terminating", key)
	}
	after := &unstructured.Unstructured{}
	after.SetGroupVersionKind(obj.GroupVersionKind())
	if err := w.client.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, after); apierrors.IsNotFound(err) {
		delete(w.pass.State.Inventory, key)
	} else if err != nil {
		return false, err
	}
	return true, nil
}

type databaseStub struct {
	hosts map[string]model.Host
	err   error
	calls int
}

func (d *databaseStub) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, nil
}

func (d *databaseStub) Remove(context.Context, *corev1.Pod, string, string, string) error { return nil }

func (d *databaseStub) Inspect(_ context.Context, _ string, binding model.Binding) (model.Host, error) {
	d.calls++
	if d.err != nil {
		return model.Host{}, d.err
	}
	return d.hosts[binding.Node], nil
}

func schemeForTest(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme, appsv1.AddToScheme, batchv1.AddToScheme, rbacv1.AddToScheme,
		apiextv1.AddToScheme, operatorv1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

func installationForTest() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.SetUID("installation-a")
	obj.SetFinalizers([]string{model.Finalizer})
	now := metav1.Now()
	obj.SetDeletionTimestamp(&now)
	return obj
}

func ownedMeta(namespace, name string, uid types.UID) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Namespace:       namespace,
		Name:            name,
		UID:             uid,
		OwnerReferences: []metav1.OwnerReference{model.Owner("installation-a")},
	}
}

func entry(apiVersion, kind, namespace, name string, uid types.UID) model.Entry {
	return model.Entry{APIVersion: apiVersion, Kind: kind, Namespace: namespace, Name: name, UID: uid}
}

func inventoryFor(entries ...model.Entry) map[string]model.Entry {
	inventory := map[string]model.Entry{}
	for _, item := range entries {
		inventory[model.Key(item.Kind, item.Namespace, item.Name)] = item
	}
	return inventory
}

func newPass(install *unstructured.Unstructured, c client.Client, entries map[string]model.Entry) (*model.Pass, *recordingWriter) {
	p := &model.Pass{
		RenderInput:  model.RenderInput{Namespace: testNamespace, UID: "installation-a"},
		Installation: install,
		Client:       c,
		State:        model.NewState("installation-a"),
		Status:       map[string]any{},
		Managed:      true,
	}
	p.State.Inventory = entries
	p.State.Bindings = []model.Binding{{Node: "node-a", NodeUID: "node-uid-a", StorageID: "disk-a", Address: "10.0.0.11"}}
	p.Bindings = p.State.Bindings
	w := &recordingWriter{client: c, pass: p, fail: map[string]error{}}
	p.Writer = w
	return p, w
}

func TestReconcileRemovesVerifiedInventoryInDependencyOrder(t *testing.T) {
	ctx := t.Context()
	install := installationForTest()
	objects := []client.Object{
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")},
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-monitor", "uid-monitor")},
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "ovs-ovn", "uid-ovs")},
		&corev1.ConfigMap{ObjectMeta: ownedMeta(testNamespace, "ovn-config", "uid-config")},
		&corev1.Service{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-service")},
		&rbacv1.ClusterRoleBinding{ObjectMeta: ownedMeta("", "kube-ovn-controller", "uid-crb")},
		&rbacv1.RoleBinding{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-rb")},
		&rbacv1.ClusterRole{ObjectMeta: ownedMeta("", "kube-ovn-controller", "uid-cr")},
		&rbacv1.Role{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-role")},
		&corev1.ServiceAccount{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-sa")},
		memberForTest("central-0", "uid-member"),
		&apiextv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "vpcs.kubeovn.io", UID: "uid-crd"}},
	}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(objects...).Build()
	entries := inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-monitor", "uid-monitor"),
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
		entry("apps/v1", "DaemonSet", testNamespace, "ovs-ovn", "uid-ovs"),
		entry("v1", "ConfigMap", testNamespace, "ovn-config", "uid-config"),
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
		entry("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "kube-ovn-controller", "uid-crb"),
		entry("rbac.authorization.k8s.io/v1", "RoleBinding", testNamespace, "kube-ovn-controller", "uid-rb"),
		entry("rbac.authorization.k8s.io/v1", "ClusterRole", "", "kube-ovn-controller", "uid-cr"),
		entry("rbac.authorization.k8s.io/v1", "Role", testNamespace, "kube-ovn-controller", "uid-role"),
		entry("v1", "ServiceAccount", testNamespace, "kube-ovn-controller", "uid-sa"),
		entry(model.APIVersion, "OVNCentralMember", "", "central-0", "uid-member"),
		entry("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "vpcs.kubeovn.io", "uid-crd"),
		entry("kubeovn.io/v1", "Subnet", "", "ovn-default", "uid-subnet"),
	)
	crdKey := model.Key("CustomResourceDefinition", "", "vpcs.kubeovn.io")
	crdEntry := entries[crdKey]
	crdEntry.Retain = true
	entries[crdKey] = crdEntry
	p, writer := newPass(install, c, entries)
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Clean: false, Idle: true}}}
	p.DB = db

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Done {
		t.Fatalf("result = %+v", result)
	}
	expected := []string{
		"Deployment/" + testNamespace + "/kube-ovn-controller",
		"Deployment/" + testNamespace + "/kube-ovn-monitor",
		"Deployment/" + testNamespace + "/ovn-central1",
		"DaemonSet/" + testNamespace + "/kube-ovn-cni",
		"DaemonSet/" + testNamespace + "/ovs-ovn",
		"ConfigMap/" + testNamespace + "/ovn-config",
		"Service/" + testNamespace + "/ovn-central1",
		"ClusterRoleBinding/kube-ovn-controller",
		"RoleBinding/" + testNamespace + "/kube-ovn-controller",
		"ClusterRole/kube-ovn-controller",
		"Role/" + testNamespace + "/kube-ovn-controller",
		"ServiceAccount/" + testNamespace + "/kube-ovn-controller",
		"OVNCentralMember/central-0",
	}
	if !reflect.DeepEqual(writer.actions, expected) {
		t.Fatalf("delete order = %#v, want %#v", writer.actions, expected)
	}
	if db.calls != 1 {
		t.Fatalf("database inspections = %d", db.calls)
	}
	assertStatusPhase(t, p, "Completed")
	assertExists(t, c, &apiextv1.CustomResourceDefinition{}, "", "vpcs.kubeovn.io")
	if len(p.State.Inventory) != 2 {
		t.Fatalf("inventory retained = %#v", p.State.Inventory)
	}
}

func memberForTest(name string, uid types.UID) *operatorv1alpha1.OVNCentralMember {
	return &operatorv1alpha1.OVNCentralMember{ObjectMeta: metav1.ObjectMeta{
		Name:            name,
		UID:             uid,
		OwnerReferences: []metav1.OwnerReference{model.Owner("installation-a")},
	}}
}

func TestReconcileWaitsForCentralProcessesBeforeRemovingCNI(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")},
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
		&corev1.Service{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-service")},
	).Build()
	entries := inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
	)
	p, writer := newPass(installationForTest(), c, entries)
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Idle: false}}}
	p.DB = db

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result.Done || result.Reason != "WaitingForCentralExit" {
		t.Fatalf("result = %+v", result)
	}
	if slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
		t.Fatalf("CNI was removed before Central exit: %v", writer.actions)
	}
	if got := statusBlockers(p); !slices.Contains(got, "Host/node-a") {
		t.Fatalf("blocking resources = %v", got)
	}
	assertStatusPhase(t, p, "Deleting")

	db.hosts["node-a"] = model.Host{StorageID: "disk-a", Idle: true}
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("resume result=%+v err=%v", result, err)
	}
	if !slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
		t.Fatalf("CNI was not cleaned after Central exit: %v", writer.actions)
	}
}

func TestReconcilePersistsCleanupPlanAcrossRestart(t *testing.T) {
	ctx := t.Context()
	central := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")}
	cni := &appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(central, cni).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
	))
	store, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	writer.store = store
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Idle: false}}}
	p.DB = db

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result.Done || result.Reason != "WaitingForCentralExit" {
		t.Fatalf("first pass result = %+v", result)
	}
	if writer.saves == 0 {
		t.Fatal("cleanup plan was not persisted before mutation")
	}

	restored, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	p, writer = newPass(installationForTest(), c, nil)
	p.State = restored.State
	p.Bindings = p.State.Bindings
	writer.pass = p
	writer.store = restored
	writer.saves = 0
	db.calls = 0
	p.DB = db

	result, err = Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result.Done || result.Reason != "WaitingForCentralExit" || db.calls != 1 {
		t.Fatalf("restored pass result=%+v inspections=%d", result, db.calls)
	}
	if slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
		t.Fatalf("CNI was removed while restored cleanup waited for Central exit: %v", writer.actions)
	}

	db.hosts["node-a"] = model.Host{StorageID: "disk-a", Idle: true}
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("final pass result=%+v err=%v", result, err)
	}
	if !slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
		t.Fatalf("CNI was not removed after restored Central exit check: %v", writer.actions)
	}
}

func TestReconcileResumesAfterCentralCheckpointWithoutObserver(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
	).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
	))
	store, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	writer.store = store
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Idle: true}}}
	p.DB = db
	writer.fail[model.Key("DaemonSet", testNamespace, "kube-ovn-cni")] = errors.New("stop after Central checkpoint")

	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "stop after Central checkpoint") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if result.Reason != "CleanupBlocked" || db.calls != 1 {
		t.Fatalf("result=%+v inspections=%d", result, db.calls)
	}
	if p.State.Cleanup == nil || p.State.Cleanup.NextStage != stageCNI {
		t.Fatalf("cleanup checkpoint = %#v, want stage %d", p.State.Cleanup, stageCNI)
	}
	assertExists(t, c, &appsv1.DaemonSet{}, testNamespace, "kube-ovn-cni")

	// Central hostPID helpers may disappear after their verification. A new
	// process must resume at CNI without consulting the Central observer again.
	restored, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	if restored.State.Cleanup == nil || restored.State.Cleanup.NextStage != stageCNI {
		t.Fatalf("restored cleanup checkpoint = %#v", restored.State.Cleanup)
	}
	p, writer = newPass(installationForTest(), c, nil)
	p.State = restored.State
	p.Bindings = p.State.Bindings
	writer.pass = p
	writer.store = restored
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("resume result=%+v err=%v", result, err)
	}
	assertNotExists(t, c, &appsv1.DaemonSet{}, testNamespace, "kube-ovn-cni")
}

func TestReconcileBlocksNextStageWhenCheckpointCannotPersist(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
	).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
	))
	store, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	writer.store = store
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Idle: true}}}
	p.DB = db
	writer.saveErr = errors.New("journal unavailable")
	writer.failSaveCalls = []int{2}

	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "journal unavailable") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if result.Reason != "CleanupBlocked" || p.State.Cleanup == nil || p.State.Cleanup.NextStage != stageCentral {
		t.Fatalf("result=%+v cleanup=%#v", result, p.State.Cleanup)
	}
	if slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
		t.Fatalf("CNI was removed after checkpoint failure: %v", writer.actions)
	}
	assertNotExists(t, c, &appsv1.Deployment{}, testNamespace, "ovn-central1")
	assertExists(t, c, &appsv1.DaemonSet{}, testNamespace, "kube-ovn-cni")

	restored, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	if restored.State.Cleanup == nil || restored.State.Cleanup.NextStage != stageCentral {
		t.Fatalf("persisted cleanup checkpoint = %#v", restored.State.Cleanup)
	}
	p, writer = newPass(installationForTest(), c, nil)
	p.State = restored.State
	p.Bindings = p.State.Bindings
	writer.pass = p
	writer.store = restored
	p.DB = db
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done || db.calls != 2 {
		t.Fatalf("retry result=%+v inspections=%d err=%v", result, db.calls, err)
	}
	assertNotExists(t, c, &appsv1.DaemonSet{}, testNamespace, "kube-ovn-cni")
}

func TestReconcileRetainsCleanupPlanAcrossPasses(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
	).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
	))
	db := &databaseStub{hosts: map[string]model.Host{"node-a": {StorageID: "disk-a", Idle: false}}}
	p.DB = db

	for pass := 1; pass <= 2; pass++ {
		result, err := Reconcile(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		if result.Done || result.Reason != "WaitingForCentralExit" {
			t.Fatalf("pass %d result = %+v", pass, result)
		}
		if slices.Contains(writer.actions, "DaemonSet/"+testNamespace+"/kube-ovn-cni") {
			t.Fatalf("pass %d removed CNI before Central exit: %v", pass, writer.actions)
		}
	}
	if db.calls != 2 {
		t.Fatalf("database inspections = %d, want 2", db.calls)
	}

	db.hosts["node-a"] = model.Host{StorageID: "disk-a", Idle: true}
	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("final pass result=%+v err=%v", result, err)
	}
}

func TestReconcileRetainsWorkloadEvidenceAcrossPasses(t *testing.T) {
	ctx := t.Context()
	controller := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "kube-ovn-controller-rs", UID: "uid-rs",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: controller.Name, UID: controller.UID, Controller: ptr(true)}},
	}}
	ownedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "controller-pod", UID: "uid-owned-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: ptr(true)}},
	}}
	tenantPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "tenant-pod", UID: "uid-tenant"}}
	monitor := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-monitor", "uid-monitor")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(controller, replicaSet, ownedPod, tenantPod, monitor).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-monitor", "uid-monitor"),
	))

	for pass := 1; pass <= 2; pass++ {
		result, err := Reconcile(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		if result.Done || result.Reason != "WaitingForPodExit" {
			t.Fatalf("pass %d result = %+v", pass, result)
		}
		if slices.Contains(writer.actions, "Deployment/"+testNamespace+"/kube-ovn-monitor") {
			t.Fatalf("pass %d advanced before owned Pod exit: %v", pass, writer.actions)
		}
		if !slices.Contains(statusBlockers(p), "Pod/"+testNamespace+"/controller-pod") {
			t.Fatalf("pass %d blockers = %v", pass, statusBlockers(p))
		}
	}

	if err := c.Delete(ctx, ownedPod); err != nil {
		t.Fatal(err)
	}
	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("final pass result=%+v err=%v", result, err)
	}
	assertExists(t, c, &corev1.Pod{}, testNamespace, "tenant-pod")
}

func TestReconcileRetainsReplicaSetEvidenceAfterCollectionAndRestart(t *testing.T) {
	ctx := t.Context()
	controller := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "kube-ovn-controller-rs", UID: "uid-rs",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: controller.Name, UID: controller.UID, Controller: ptr(true)}},
	}}
	ownedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "controller-pod", UID: "uid-owned-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: ptr(true)}},
	}}
	foreignPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "foreign-pod", UID: "uid-foreign-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: "uid-other-rs", Controller: ptr(true)}},
	}}
	monitor := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-monitor", "uid-monitor")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(controller, replicaSet, ownedPod, foreignPod, monitor).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-monitor", "uid-monitor"),
	))
	store, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	writer.store = store

	result, err := Reconcile(ctx, p)
	if err != nil || result.Done || result.Reason != "WaitingForPodExit" {
		t.Fatalf("first pass result=%+v err=%v", result, err)
	}
	wantOwners := []model.WorkloadOwner{{Namespace: testNamespace, ParentUID: controller.UID, UID: replicaSet.UID}}
	if p.State.Cleanup == nil || !reflect.DeepEqual(p.State.Cleanup.WorkloadOwners, wantOwners) {
		t.Fatalf("workload owners = %#v", p.State.Cleanup)
	}

	// Background deletion removes the Deployment and ReplicaSet before their Pod.
	if err := c.Delete(ctx, replicaSet); err != nil {
		t.Fatal(err)
	}
	restored, err := journal.Open(ctx, c, testNamespace, p.UID)
	if err != nil {
		t.Fatal(err)
	}
	p, writer = newPass(installationForTest(), c, nil)
	p.State = restored.State
	p.Bindings = p.State.Bindings
	writer.pass = p
	writer.store = restored
	result, err = Reconcile(ctx, p)
	if err != nil || result.Done || result.Reason != "WaitingForPodExit" {
		t.Fatalf("restored pass result=%+v err=%v", result, err)
	}
	if !slices.Contains(statusBlockers(p), "Pod/"+testNamespace+"/controller-pod") {
		t.Fatalf("blocking resources = %v", statusBlockers(p))
	}
	assertExists(t, c, &appsv1.Deployment{}, testNamespace, "kube-ovn-monitor")

	if err := c.Delete(ctx, ownedPod); err != nil {
		t.Fatal(err)
	}
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("final pass result=%+v err=%v", result, err)
	}
	assertNotExists(t, c, &appsv1.Deployment{}, testNamespace, "kube-ovn-monitor")
	assertExists(t, c, &corev1.Pod{}, testNamespace, "foreign-pod")
}

func TestReconcileRetainsCronJobEvidenceAfterJobCollection(t *testing.T) {
	ctx := t.Context()
	cronJob := &batchv1.CronJob{ObjectMeta: ownedMeta(testNamespace, "periodic-cleanup", "uid-cronjob")}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "periodic-cleanup-job", UID: "uid-job",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "CronJob", Name: cronJob.Name, UID: cronJob.UID, Controller: ptr(true)}},
	}}
	ownedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "periodic-cleanup-pod", UID: "uid-job-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: ptr(true)}},
	}}
	tenantPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "tenant-pod", UID: "uid-tenant"}}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(cronJob, job, ownedPod, tenantPod).Build()
	p, _ := newPass(installationForTest(), c, inventoryFor(
		entry("batch/v1", "CronJob", testNamespace, "periodic-cleanup", "uid-cronjob"),
	))

	for pass := 1; pass <= 2; pass++ {
		result, err := Reconcile(ctx, p)
		if err != nil || result.Done || result.Reason != "WaitingForPodExit" {
			t.Fatalf("pass %d result=%+v err=%v", pass, result, err)
		}
		if pass == 1 {
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := c.Delete(ctx, ownedPod); err != nil {
		t.Fatal(err)
	}
	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("final pass result=%+v err=%v", result, err)
	}
	assertExists(t, c, &corev1.Pod{}, testNamespace, "tenant-pod")
}

func TestReconcileSavesWorkloadOwnersBeforeDeletingParent(t *testing.T) {
	ctx := t.Context()
	controller := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "kube-ovn-controller-rs", UID: "uid-rs",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: controller.Name, UID: controller.UID, Controller: ptr(true)}},
	}}
	ownedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "controller-pod", UID: "uid-owned-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: ptr(true)}},
	}}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(controller, replicaSet, ownedPod).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
	))
	writer.saveErr = errors.New("journal unavailable")
	writer.failSaveCalls = []int{2}

	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "journal unavailable") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(writer.actions) != 0 || p.State.Cleanup == nil || len(p.State.Cleanup.WorkloadOwners) != 0 {
		t.Fatalf("actions=%v cleanup=%#v", writer.actions, p.State.Cleanup)
	}
	assertExists(t, c, &appsv1.Deployment{}, testNamespace, "kube-ovn-controller")

	writer.saveErr = nil
	result, err = Reconcile(ctx, p)
	if err != nil || result.Done || result.Reason != "WaitingForPodExit" {
		t.Fatalf("retry result=%+v err=%v", result, err)
	}
	if !slices.Contains(writer.actions, "Deployment/"+testNamespace+"/kube-ovn-controller") {
		t.Fatalf("actions after owner checkpoint = %v", writer.actions)
	}
}

func TestReconcileDoesNotDeleteWhenCleanupPlanCannotPersist(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(
		&appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")},
		&appsv1.DaemonSet{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-cni", "uid-cni")},
	).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
		entry("apps/v1", "DaemonSet", testNamespace, "kube-ovn-cni", "uid-cni"),
	))
	writer.saveErr = errors.New("journal unavailable")

	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "journal unavailable") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if result.Reason != "CleanupBlocked" || len(writer.actions) != 0 || p.State.Cleanup != nil {
		t.Fatalf("result=%+v actions=%v cleanup=%#v", result, writer.actions, p.State.Cleanup)
	}
	assertExists(t, c, &appsv1.Deployment{}, testNamespace, "ovn-central1")
	assertExists(t, c, &appsv1.DaemonSet{}, testNamespace, "kube-ovn-cni")
}

func TestReconcileWaitsForOwnedPodsAndIgnoresTenantPods(t *testing.T) {
	ctx := t.Context()
	controller := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "kube-ovn-controller-rs", UID: "uid-rs",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: controller.Name, UID: controller.UID, Controller: ptr(true)}},
	}}
	ownedPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "controller-pod", UID: "uid-owned-pod",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: ptr(true)}},
	}}
	tenantPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "tenant-pod", UID: "uid-tenant"}}
	monitor := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-monitor", "uid-monitor")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(controller, replicaSet, ownedPod, tenantPod, monitor).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-monitor", "uid-monitor"),
	))

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result.Done || result.Reason != "WaitingForPodExit" {
		t.Fatalf("result = %+v", result)
	}
	if !reflect.DeepEqual(writer.actions, []string{"Deployment/" + testNamespace + "/kube-ovn-controller"}) {
		t.Fatalf("actions = %v", writer.actions)
	}
	blockers := statusBlockers(p)
	if !slices.Contains(blockers, "Pod/"+testNamespace+"/controller-pod") {
		t.Fatalf("blocking resources = %v", blockers)
	}
	if slices.Contains(blockers, "Pod/"+testNamespace+"/tenant-pod") {
		t.Fatalf("tenant Pod blocked cleanup: %v", blockers)
	}

	if err := c.Delete(ctx, ownedPod); err != nil {
		t.Fatal(err)
	}
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("resume result=%+v err=%v", result, err)
	}
	// The tenant Pod is never removed.
	assertExists(t, c, &corev1.Pod{}, testNamespace, "tenant-pod")
}

func TestReconcileBlocksOnForeignUIDAndResumesAfterCorrection(t *testing.T) {
	ctx := t.Context()
	service := &corev1.Service{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-service")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(service, memberForTest("central-0", "uid-member")).Build()
	entries := inventoryFor(
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
		entry(model.APIVersion, "OVNCentralMember", "", "central-0", "uid-member"),
	)
	// Replace the recorded Service with a foreign object of the same name.
	live := &corev1.Service{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(service), live); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, live); err != nil {
		t.Fatal(err)
	}
	foreign := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: service.Name, UID: "foreign-uid",
		OwnerReferences: []metav1.OwnerReference{model.Owner("installation-a")},
	}}
	if err := c.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	p, writer := newPass(installationForTest(), c, entries)

	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "UID changed") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if result.Reason != "CleanupBlocked" {
		t.Fatalf("reason = %q", result.Reason)
	}
	assertStatusPhase(t, p, "Blocked")
	if len(writer.actions) != 0 {
		t.Fatalf("foreign resource was deleted: %v", writer.actions)
	}
	if !slices.Contains(statusBlockers(p), "Service/"+testNamespace+"/ovn-central1") {
		t.Fatalf("blocking resources = %v", statusBlockers(p))
	}

	if err := c.Delete(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	result, err = Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("resume result=%+v err=%v", result, err)
	}
	assertNotExists(t, c, &corev1.Service{}, testNamespace, "ovn-central1")
	assertNotExists(t, c, &operatorv1alpha1.OVNCentralMember{}, "", "central-0")
}

func TestReconcileRejectsOwnershipConflictBeforeWriter(t *testing.T) {
	ctx := t.Context()
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "ovn-central1", UID: "uid-service",
		OwnerReferences: []metav1.OwnerReference{model.Owner("someone-else")},
	}}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(service).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
	))

	_, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "not controlled by") {
		t.Fatalf("err = %v", err)
	}
	if len(writer.actions) != 0 {
		t.Fatalf("unowned resource was passed to writer: %v", writer.actions)
	}
	assertStatusPhase(t, p, "Blocked")
	assertExists(t, c, &corev1.Service{}, testNamespace, "ovn-central1")
}

func TestReconcilePreservesHelmHistoryAndRetainedObjects(t *testing.T) {
	ctx := t.Context()
	helm := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "sh.helm.release.v1.kube-ovn.v1", UID: "uid-helm",
		Labels: map[string]string{"owner": "helm", "name": "kube-ovn", "status": "deployed"},
	}, Type: "helm.sh/release.v1"}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(helm).Build()
	keep := entry("v1", "Secret", testNamespace, helm.Name, helm.UID)
	retained := entry("v1", "Namespace", "", testNamespace, "uid-namespace")
	retained.Retain = true
	p, writer := newPass(installationForTest(), c, inventoryFor(keep, retained))

	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(writer.actions) != 0 {
		t.Fatalf("preserved objects were deleted: %v", writer.actions)
	}
	assertExists(t, c, &corev1.Secret{}, testNamespace, helm.Name)
	assertStatusPhase(t, p, "Completed")
}

func TestReconcileReturnsDeleteFailureAndResumes(t *testing.T) {
	ctx := t.Context()
	service := &corev1.Service{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-service")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(service).Build()
	entries := inventoryFor(
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
		entry(model.APIVersion, "OVNCentralMember", "", "central-0", "uid-member"),
	)
	p, writer := newPass(installationForTest(), c, entries)
	key := model.Key("Service", testNamespace, "ovn-central1")
	writer.fail[key] = errors.New("api unavailable")

	_, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "api unavailable") {
		t.Fatalf("err = %v", err)
	}
	assertStatusPhase(t, p, "Blocked")
	delete(writer.fail, key)
	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done {
		t.Fatalf("resume result=%+v err=%v", result, err)
	}
	assertNotExists(t, c, &corev1.Service{}, testNamespace, "ovn-central1")
}

func TestReconcileReportsDatabaseInspectionFailure(t *testing.T) {
	ctx := t.Context()
	central := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-central")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(central).Build()
	p, _ := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "ovn-central1", "uid-central"),
	))
	p.DB = &databaseStub{err: errors.New("host unreachable")}

	_, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "host unreachable") {
		t.Fatalf("err = %v", err)
	}
	assertStatusPhase(t, p, "Blocked")
}

func TestReconcileUsesRecordedUIDsAndHandlesFinalizingDelete(t *testing.T) {
	ctx := t.Context()
	deployment := &appsv1.Deployment{ObjectMeta: ownedMeta(testNamespace, "kube-ovn-controller", "uid-controller")}
	deployment.Finalizers = []string{"external.example.com/hold"}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(deployment).Build()
	p, writer := newPass(installationForTest(), c, inventoryFor(
		entry("apps/v1", "Deployment", testNamespace, "kube-ovn-controller", "uid-controller"),
	))
	writer.keepPending = true

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if result.Done || result.Reason != "DeletingResources" {
		t.Fatalf("result = %+v", result)
	}
	if len(writer.actions) != 1 {
		t.Fatalf("actions = %v", writer.actions)
	}
	live := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(deployment), live); err != nil {
		t.Fatal(err)
	}
	if live.DeletionTimestamp == nil {
		t.Fatal("delete was not accepted")
	}
}

func TestReconcileNoopsWithoutDeletionTimestamp(t *testing.T) {
	ctx := t.Context()
	install := installationForTest()
	install.SetDeletionTimestamp(nil)
	service := &corev1.Service{ObjectMeta: ownedMeta(testNamespace, "ovn-central1", "uid-service")}
	c := fake.NewClientBuilder().WithScheme(schemeForTest(t)).WithObjects(service).Build()
	p, writer := newPass(install, c, inventoryFor(
		entry("v1", "Service", testNamespace, "ovn-central1", "uid-service"),
	))
	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done || len(writer.actions) != 0 {
		t.Fatalf("result=%+v err=%v actions=%v", result, err, writer.actions)
	}
	if _, found := p.Status["uninstall"]; found {
		t.Fatalf("uninstall status set before deletion: %v", p.Status)
	}
}

func assertStatusPhase(t *testing.T, p *model.Pass, phase string) {
	t.Helper()
	status, ok := p.Status["uninstall"].(map[string]any)
	if !ok {
		t.Fatalf("uninstall status = %#v", p.Status)
	}
	if status["phase"] != phase {
		t.Fatalf("phase = %v, want %s (status=%#v)", status["phase"], phase, status)
	}
}

func statusBlockers(p *model.Pass) []string {
	status, _ := p.Status["uninstall"].(map[string]any)
	raw, _ := status["blockingResources"].([]any)
	out := make([]string, 0, len(raw))
	for _, value := range raw {
		if text, ok := value.(string); ok {
			out = append(out, text)
		}
	}
	return out
}

func assertExists(t *testing.T, c client.Client, obj client.Object, namespace, name string) {
	t.Helper()
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		t.Fatalf("%T %s/%s missing: %v", obj, namespace, name, err)
	}
}

func assertNotExists(t *testing.T, c client.Client, obj client.Object, namespace, name string) {
	t.Helper()
	err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, obj)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("%T %s/%s still exists: %v", obj, namespace, name, err)
	}
}

func ptr[T any](value T) *T { return &value }
