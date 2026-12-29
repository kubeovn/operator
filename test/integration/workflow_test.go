//go:build integration

package integration

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	workflowNamespace = "kube-ovn"
	workflowNodeName  = "node-a"
	workflowNodeIP    = "192.0.2.10"
)

type workflowDatabase struct {
	mu           sync.Mutex
	inspectCalls map[string]int
}

func newWorkflowDatabase() *workflowDatabase {
	return &workflowDatabase{inspectCalls: map[string]int{}}
}

func (d *workflowDatabase) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, nil
}

func (d *workflowDatabase) Inspect(_ context.Context, _ string, binding model.Binding) (model.Host, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inspectCalls[binding.Node]++
	return model.Host{StorageID: "local-" + binding.Node, Clean: true, Idle: true}, nil
}

func (d *workflowDatabase) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return errors.New("fresh installation must not remove database members")
}

func (d *workflowDatabase) inspections(node string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inspectCalls[node]
}

// TestFreshInstallationRendersAndResumes covers the integrated reconcile path
// against a real API server with native admission policies and the real
// Operator ServiceAccount without starting Kubernetes workload controllers.
func TestFreshInstallationRendersAndResumes(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()
	createWorkflowObjects(ctx, t, env.admin)
	db := newWorkflowDatabase()
	reconciler := controller.New(env.operator, workflowBundle(), db)
	request := reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}

	driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
		installation := getWorkflowInstallation(ctx, env.admin, t)
		record, found, err := unstructured.NestedMap(installation.Object, "status", "reconciliation")
		if err != nil || !found {
			return false, err
		}
		if got, _ := record["installationUID"].(string); got != string(installation.GetUID()) {
			return false, nil
		}
		started, _, err := unstructured.NestedBool(installation.Object, "status", "bootstrap", "operandWriteStarted")
		return started, err
	}, "durable reconciliation checkpoint before bootstrap writes")

	// A fresh Reconciler simulates a leader restart after durable state was
	// recorded but before the remaining dependencies had been rendered.
	reconciler = controller.New(env.operator, workflowBundle(), db)
	driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
		var crd apiextensionsv1.CustomResourceDefinition
		if err := env.admin.Get(ctx, client.ObjectKey{Name: "subnets.kubeovn.io"}, &crd); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		var role rbacv1.ClusterRole
		if err := env.admin.Get(ctx, client.ObjectKey{Name: "system:ovn"}, &role); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}, "initial CRD and RBAC rendering")

	// Restart once more from a partially rendered installation and require the
	// complete primary network resource set to converge.
	reconciler = controller.New(env.operator, workflowBundle(), db)
	driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
		return workflowResourcesRendered(ctx, env.admin)
	}, "rendered network resources")

	assertWorkflowRendered(ctx, t, env, db)
	installation := getWorkflowInstallation(ctx, env.admin, t)
	assertWorkflowStatus(t, installation)
	before := captureWorkflowResources(ctx, env.admin, t)
	beforeReconciliation := runtime.DeepCopyJSON(installationReconciliation(t, installation))
	beforeConfigMapUID := workflowConfigMapUID(ctx, env.admin, t)
	beforeBinding := workflowSavedBinding(ctx, t, env.operator, installation)

	// A new pass without a desired-state change must observe only and leave the
	// managed API objects untouched.
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("idempotent Reconcile() error = %v", err)
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, env.admin, t), before)
	idle := getWorkflowInstallation(ctx, env.admin, t)
	if afterReconciliation := installationReconciliation(t, idle); !reflect.DeepEqual(afterReconciliation, beforeReconciliation) {
		t.Fatalf("idempotent reconciliation changed status.reconciliation:\n before=%#v\n after=%#v", beforeReconciliation, afterReconciliation)
	}

	// Pause managed writes, delete a repairable base object, and verify status
	// still advances while managed objects and durable reconciliation remain untouched.
	installation = getWorkflowInstallation(ctx, env.admin, t)
	if err := unstructured.SetNestedField(installation.Object, "Unmanaged", "spec", "managementState"); err != nil {
		t.Fatal(err)
	}
	if err := env.admin.Update(ctx, installation); err != nil {
		t.Fatalf("pause Installation: %v", err)
	}
	pausedResources := captureWorkflowResources(ctx, env.admin, t)
	pausedReconciliation := runtime.DeepCopyJSON(installationReconciliation(t, getWorkflowInstallation(ctx, env.admin, t)))
	vpcNAT := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ovn-vpc-nat-gw-config", Namespace: workflowNamespace}}
	if err := env.admin.Delete(ctx, vpcNAT.DeepCopy()); err != nil {
		t.Fatalf("delete repairable ConfigMap: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("paused Reconcile() error = %v", err)
	}
	paused := getWorkflowInstallation(ctx, env.admin, t)
	workflowRequireCondition(t, paused, "ReconciliationPaused", "True")
	workflowRequireCondition(t, paused, "Progressing", "False")
	if err := env.admin.Get(ctx, client.ObjectKey{Name: "ovn-vpc-nat-gw-config", Namespace: workflowNamespace}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("paused reconciliation recreated ConfigMap: %v", err)
	}
	assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, env.admin, t), pausedResources)
	if afterReconciliation := installationReconciliation(t, paused); !reflect.DeepEqual(afterReconciliation, pausedReconciliation) {
		t.Fatalf("paused reconciliation changed status.reconciliation:\n before=%#v\n after=%#v", pausedReconciliation, afterReconciliation)
	}

	// Resume with another fresh Reconciler. The deleted support ConfigMap must
	// be recreated while existing allocations and Central placement stay put.
	installation = getWorkflowInstallation(ctx, env.admin, t)
	if err := unstructured.SetNestedField(installation.Object, "Managed", "spec", "managementState"); err != nil {
		t.Fatal(err)
	}
	if err := env.admin.Update(ctx, installation); err != nil {
		t.Fatalf("resume Installation: %v", err)
	}
	reconciler = controller.New(env.operator, workflowBundle(), db)
	driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
		if err := env.admin.Get(ctx, client.ObjectKey{Name: "ovn-vpc-nat-gw-config", Namespace: workflowNamespace}, &corev1.ConfigMap{}); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		current := getWorkflowInstallation(ctx, env.admin, t)
		return workflowConditionStatus(current, "ReconciliationPaused") == "False", nil
	}, "resumed reconciliation")
	assertWorkflowRendered(ctx, t, env, db)
	resumed := captureWorkflowResources(ctx, env.admin, t)
	if resumed.services["ovn-central1"].uid != before.services["ovn-central1"].uid ||
		resumed.services["ovn-nb"].uid != before.services["ovn-nb"].uid {
		t.Fatal("resume replaced allocated member Services")
	}
	if resumed.deployments["ovn-central1"].uid != before.deployments["ovn-central1"].uid {
		t.Fatal("resume replaced the independent Central Deployment")
	}
	if workflowConfigMapUID(ctx, env.admin, t) == beforeConfigMapUID {
		t.Fatal("resume did not recreate the deleted support ConfigMap")
	}
	resumedInstallation := getWorkflowInstallation(ctx, env.admin, t)
	if afterBinding := workflowSavedBinding(ctx, t, env.operator, resumedInstallation); !reflect.DeepEqual(afterBinding, beforeBinding) {
		t.Fatalf("resume changed persisted Central binding:\n before=%#v\n after=%#v", beforeBinding, afterBinding)
	}
	if got := db.inspections(workflowNodeName); got != 1 {
		t.Fatalf("storage inspections = %d, want exactly one across restarts and resume", got)
	}
}

func createWorkflowObjects(ctx context.Context, t *testing.T, c client.Client) {
	t.Helper()
	createWorkflowObjectsWithSpec(ctx, t, c, workflowSpec())
}

func createWorkflowObjectsWithSpec(ctx context.Context, t *testing.T, c client.Client, spec map[string]any) {
	t.Helper()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: workflowNamespace}}
	if err := c.Create(ctx, namespace); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: workflowNodeName,
			Labels: map[string]string{
				"kube-ovn/role":    "master",
				"kubernetes.io/os": "linux",
			},
		},
	}
	if err := c.Create(ctx, node); err != nil {
		t.Fatalf("create Node: %v", err)
	}
	var live corev1.Node
	if err := c.Get(ctx, client.ObjectKeyFromObject(node), &live); err != nil {
		t.Fatalf("get created Node: %v", err)
	}
	live.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: workflowNodeIP}}
	live.Status.NodeInfo = corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"}
	if err := c.Status().Update(ctx, &live); err != nil {
		t.Fatalf("update Node status: %v", err)
	}

	installation := model.Installation()
	installation.SetName(model.Name)
	installation.Object["spec"] = spec
	if err := c.Create(ctx, installation); err != nil {
		t.Fatalf("create Installation: %v", err)
	}
}

func workflowSpec() map[string]any {
	return map[string]any{
		"managementState": "Managed",
		"config": map[string]any{
			"namespace": workflowNamespace,
			"image": map[string]any{
				"registry": "registry.example.test:5000",
				"repositories": map[string]any{
					"kubeovn": "kubeovn/kube-ovn",
					"natGw":   "kubeovn/vpc-nat-gateway",
				},
			},
			"central": map[string]any{
				"replicas":     int64(1),
				"nodeSelector": map[string]any{"kube-ovn/role": "master"},
			},
		},
	}
}

func workflowBundle() model.Bundle {
	return model.Bundle{
		OperatorVersion:     "v0.1.0",
		Version:             "v1.18.0",
		Architectures:       []string{"amd64"},
		UpgradeFrom:         []string{"v1.17.2"},
		MinimumAdoptVersion: "v1.16.23",
	}
}

func driveWorkflow(
	ctx context.Context,
	t *testing.T,
	r *controller.Reconciler,
	request reconcile.Request,
	ready func(context.Context) (bool, error),
	description string,
) {
	t.Helper()
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		if _, err := r.Reconcile(ctx, request); err != nil {
			return false, err
		}
		return ready(ctx)
	})
	if err != nil {
		t.Fatalf("wait for %s: %v", description, err)
	}
}

func getWorkflowInstallation(ctx context.Context, c client.Client, t *testing.T) *unstructured.Unstructured {
	t.Helper()
	installation := model.Installation()
	if err := c.Get(ctx, client.ObjectKey{Name: model.Name}, installation); err != nil {
		t.Fatalf("get Installation: %v", err)
	}
	return installation
}

func workflowSavedBinding(ctx context.Context, t *testing.T, c client.Client, installation *unstructured.Unstructured) model.Binding {
	t.Helper()
	store := openTestJournal(ctx, t, c, installation, workflowNamespace)
	if !store.Exists || len(store.State.Bindings) != 1 {
		t.Fatalf("status reconciliation has exists=%v bindings=%#v", store.Exists, store.State.Bindings)
	}
	return store.State.Bindings[0]
}

func workflowResourcesRendered(ctx context.Context, c client.Client) (bool, error) {
	for _, name := range []string{"kube-ovn-controller", "ovn-central1"} {
		deployment := &appsv1.Deployment{}
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, deployment); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
	}
	for _, name := range []string{"ovs-ovn", "kube-ovn-cni"} {
		daemonSet := &appsv1.DaemonSet{}
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, daemonSet); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
	}
	for _, name := range []string{"ovn-central1", "ovn-nb", "ovn-sb", "ovn-northd", "kube-ovn-controller"} {
		service := &corev1.Service{}
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, service); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if service.Spec.ClusterIP == "" {
			return false, nil
		}
	}
	var clusterRole rbacv1.ClusterRole
	if err := c.Get(ctx, client.ObjectKey{Name: "system:ovn"}, &clusterRole); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	var role rbacv1.Role
	if err := c.Get(ctx, client.ObjectKey{Name: "kube-ovn-controller-secrets", Namespace: workflowNamespace}, &role); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	member := model.Member()
	if err := c.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, member); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	installation := model.Installation()
	if err := c.Get(ctx, client.ObjectKey{Name: model.Name}, installation); err != nil {
		return false, err
	}
	if _, found, err := unstructured.NestedMap(installation.Object, "status", "reconciliation"); err != nil || !found {
		return false, err
	}
	return true, nil
}

func assertWorkflowRendered(ctx context.Context, t *testing.T, env *testEnvironment, db *workflowDatabase) {
	t.Helper()
	c := env.admin
	installation := getWorkflowInstallation(ctx, c, t)
	if !workflowHasFinalizer(installation) {
		t.Fatal("Installation is missing the primary CNI finalizer")
	}
	store := openTestJournal(ctx, t, env.operator, installation, workflowNamespace)
	if !store.Exists || store.State.Pending != nil || len(store.State.Bindings) != 1 {
		t.Fatalf("status reconciliation state has exists=%v pending=%#v bindings=%#v",
			store.Exists, store.State.Pending, store.State.Bindings)
	}
	record := requireReconciliationIdentity(t, installation, workflowNamespace)
	requireNoPending(t, record)
	binding := store.State.Bindings[0]
	if binding.Node != workflowNodeName || binding.Address != workflowNodeIP ||
		binding.StorageID != "local-"+workflowNodeName || binding.StoragePath == "" || binding.NodeUID == "" {
		t.Fatalf("reconciliation binding = %#v", binding)
	}
	if !binding.Standalone || binding.HasRaftIDs() {
		t.Fatalf("unexpected fresh standalone identities: %+v", binding)
	}
	if started, _ := store.State.Bootstrap["startedCentral0"].(bool); !started {
		t.Fatalf("reconciliation bootstrap state = %#v", store.State.Bootstrap)
	}
	assertNoLegacyJournalConfigMaps(t, c, workflowNamespace)

	coreCRDs := 0
	var crds apiextensionsv1.CustomResourceDefinitionList
	if err := c.List(ctx, &crds); err != nil {
		t.Fatalf("list CRDs: %v", err)
	}
	for i := range crds.Items {
		crd := &crds.Items[i]
		if crd.Spec.Group != "kubeovn.io" {
			continue
		}
		coreCRDs++
		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		if !established {
			t.Fatalf("CRD %s is not Established", crd.Name)
		}
	}
	if coreCRDs != 25 {
		t.Fatalf("Kube-OVN CRDs = %d, want 25", coreCRDs)
	}
	requirePolicyAPIsAbsent(t, c)

	for _, name := range []string{"system:ovn", "system:ovn-ovs", "system:kube-ovn-cni"} {
		var role rbacv1.ClusterRole
		if err := c.Get(ctx, client.ObjectKey{Name: name}, &role); err != nil {
			t.Fatalf("get ClusterRole %s: %v", name, err)
		}
	}
	var bindingObject rbacv1.ClusterRoleBinding
	if err := c.Get(ctx, client.ObjectKey{Name: "ovn"}, &bindingObject); err != nil {
		t.Fatalf("get ovn ClusterRoleBinding: %v", err)
	}
	var role rbacv1.Role
	if err := c.Get(ctx, client.ObjectKey{Name: "kube-ovn-controller-secrets", Namespace: workflowNamespace}, &role); err != nil {
		t.Fatalf("get controller secrets Role: %v", err)
	}

	for _, name := range []string{"ovn-central1", "ovn-nb", "ovn-sb", "ovn-northd", "kube-ovn-controller"} {
		var service corev1.Service
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, &service); err != nil {
			t.Fatalf("get Service %s: %v", name, err)
		}
		if service.Spec.ClusterIP == "" {
			t.Fatalf("Service %s has no allocated ClusterIP", name)
		}
	}
	var sharedCentral appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Name: "ovn-central", Namespace: workflowNamespace}, &sharedCentral); !apierrors.IsNotFound(err) {
		t.Fatalf("shared Central Deployment lookup = %v, want NotFound", err)
	}
	var central appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Name: "ovn-central1", Namespace: workflowNamespace}, &central); err != nil {
		t.Fatalf("get independent Central Deployment: %v", err)
	}
	if central.Spec.Replicas == nil || *central.Spec.Replicas != 1 {
		t.Fatalf("Central Deployment replicas = %v, want 1", central.Spec.Replicas)
	}
	if central.Spec.Template.Spec.NodeName != workflowNodeName {
		t.Fatalf("Central Deployment nodeName = %q, want %q", central.Spec.Template.Spec.NodeName, workflowNodeName)
	}
	if !metav1.IsControlledBy(&central, installation) {
		t.Fatal("Central Deployment is not controlled by the Installation")
	}
	deploymentEnv := workflowDeploymentEnv(&central)
	if deploymentEnv["NODE_IPS"] != binding.Address {
		t.Fatalf("Central NODE_IPS = %q, want %q", deploymentEnv["NODE_IPS"], binding.Address)
	}
	for _, key := range []string{"KUBE_OVN_OPERATOR", "OVN_START_MODE", "OVN_STORAGE_ID", "OVN_NB_CID", "OVN_NB_SID", "OVN_SB_CID", "OVN_SB_SID"} {
		if _, found := deploymentEnv[key]; found {
			t.Fatalf("unexpected managed-image variable %s in native Central", key)
		}
	}
	var controllerDeployment appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Name: "kube-ovn-controller", Namespace: workflowNamespace}, &controllerDeployment); err != nil {
		t.Fatalf("get Controller Deployment: %v", err)
	}
	image := "registry.example.test:5000/kubeovn/kube-ovn:" + workflowBundle().Version
	for _, deployment := range []*appsv1.Deployment{&controllerDeployment, &central} {
		if !workflowHasImage(deployment, image) {
			t.Fatalf("Deployment %s does not use %s", deployment.Name, image)
		}
	}
	var natConfig corev1.ConfigMap
	if err := c.Get(ctx, client.ObjectKey{Name: "ovn-vpc-nat-config", Namespace: workflowNamespace}, &natConfig); err != nil {
		t.Fatalf("read NAT gateway config: %v", err)
	}
	if want := "registry.example.test:5000/kubeovn/vpc-nat-gateway:" + workflowBundle().Version; natConfig.Data["image"] != want {
		t.Fatalf("NAT gateway image = %q, want %q", natConfig.Data["image"], want)
	}
	if !workflowHasContainerArg(&controllerDeployment, "--enable-anp=false") ||
		workflowHasContainerArg(&controllerDeployment, "--enable-anp=true") {
		t.Fatalf("default Controller Deployment args = %#v, want --enable-anp=false", lifecycleDeploymentArgs(&controllerDeployment))
	}
	for _, name := range []string{"ovs-ovn", "kube-ovn-cni"} {
		var daemonSet appsv1.DaemonSet
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, &daemonSet); err != nil {
			t.Fatalf("get DaemonSet %s: %v", name, err)
		}
		if len(daemonSet.Spec.Template.Spec.Containers) == 0 {
			t.Fatalf("DaemonSet %s has no containers", name)
		}
	}
	member := model.Member()
	if err := c.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, member); err != nil {
		t.Fatalf("get Central Member: %v", err)
	}
	if node, _, _ := unstructured.NestedString(member.Object, "spec", "nodeName"); node != workflowNodeName {
		t.Fatalf("Central Member nodeName = %q, want %q", node, workflowNodeName)
	}
	if uid, _, _ := unstructured.NestedString(member.Object, "spec", "installationRef", "uid"); uid != string(installation.GetUID()) {
		t.Fatalf("Central Member Installation UID = %q, want %q", uid, installation.GetUID())
	}
	if !metav1.IsControlledBy(member, installation) {
		t.Fatal("Central Member is not controlled by the Installation")
	}
	if got := db.inspections(workflowNodeName); got != 1 {
		t.Fatalf("storage inspections = %d, want 1", got)
	}
}

func assertWorkflowStatus(t *testing.T, installation *unstructured.Unstructured) {
	t.Helper()
	generation, found, err := unstructured.NestedInt64(installation.Object, "status", "observedGeneration")
	if err != nil || !found || generation != installation.GetGeneration() {
		t.Fatalf("observedGeneration = %d found=%v err=%v, want %d", generation, found, err, installation.GetGeneration())
	}
	started, found, err := unstructured.NestedBool(installation.Object, "status", "bootstrap", "operandWriteStarted")
	if err != nil || !found || !started {
		t.Fatalf("bootstrap.operandWriteStarted = %v found=%v err=%v", started, found, err)
	}
	phase, found, err := unstructured.NestedString(installation.Object, "status", "bootstrap", "phase")
	if err != nil || !found || phase != "Applying" {
		t.Fatalf("bootstrap.phase = %q found=%v err=%v, want Applying", phase, found, err)
	}
	record := requireReconciliationIdentity(t, installation, workflowNamespace)
	requireNoPending(t, record)
	bindings, found, err := unstructured.NestedSlice(record, "bindings")
	if err != nil || !found || len(bindings) != 1 {
		t.Fatalf("status.reconciliation.bindings = %#v found=%v err=%v, want 1", bindings, found, err)
	}
	workflowRequireCondition(t, installation, "Progressing", "True")
	workflowRequireCondition(t, installation, "Available", "False")
	workflowRequireCondition(t, installation, "Degraded", "False")
}

type workflowSnapshot struct {
	services    map[string]workflowObject
	deployments map[string]workflowObject
	daemonSets  map[string]workflowObject
}

type workflowObject struct {
	uid             types.UID
	resourceVersion string
}

func captureWorkflowResources(ctx context.Context, c client.Client, t *testing.T) workflowSnapshot {
	t.Helper()
	snapshot := workflowSnapshot{
		services:    map[string]workflowObject{},
		deployments: map[string]workflowObject{},
		daemonSets:  map[string]workflowObject{},
	}
	for _, name := range []string{"ovn-central1", "ovn-nb", "ovn-sb", "ovn-northd"} {
		var service corev1.Service
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, &service); err != nil {
			t.Fatalf("capture Service %s: %v", name, err)
		}
		snapshot.services[name] = workflowObject{uid: service.UID, resourceVersion: service.ResourceVersion}
	}
	for _, name := range []string{"ovn-central1", "kube-ovn-controller"} {
		var deployment appsv1.Deployment
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, &deployment); err != nil {
			t.Fatalf("capture Deployment %s: %v", name, err)
		}
		snapshot.deployments[name] = workflowObject{uid: deployment.UID, resourceVersion: deployment.ResourceVersion}
	}
	for _, name := range []string{"ovs-ovn", "kube-ovn-cni"} {
		var daemonSet appsv1.DaemonSet
		if err := c.Get(ctx, client.ObjectKey{Name: name, Namespace: workflowNamespace}, &daemonSet); err != nil {
			t.Fatalf("capture DaemonSet %s: %v", name, err)
		}
		snapshot.daemonSets[name] = workflowObject{uid: daemonSet.UID, resourceVersion: daemonSet.ResourceVersion}
	}
	return snapshot
}

func workflowConfigMapUID(ctx context.Context, c client.Client, t *testing.T) types.UID {
	t.Helper()
	var configMap corev1.ConfigMap
	if err := c.Get(ctx, client.ObjectKey{Name: "ovn-vpc-nat-gw-config", Namespace: workflowNamespace}, &configMap); err != nil {
		t.Fatalf("capture support ConfigMap: %v", err)
	}
	return configMap.UID
}

func assertWorkflowResourcesUnchanged(t *testing.T, after, before workflowSnapshot) {
	t.Helper()
	if !reflect.DeepEqual(after.services, before.services) {
		t.Fatalf("Services changed:\n before=%#v\n after=%#v", before.services, after.services)
	}
	if !reflect.DeepEqual(after.deployments, before.deployments) {
		t.Fatalf("Deployments changed:\n before=%#v\n after=%#v", before.deployments, after.deployments)
	}
	if !reflect.DeepEqual(after.daemonSets, before.daemonSets) {
		t.Fatalf("DaemonSets changed:\n before=%#v\n after=%#v", before.daemonSets, after.daemonSets)
	}
}

func workflowDeploymentEnv(deployment *appsv1.Deployment) map[string]string {
	out := map[string]string{}
	for _, container := range deployment.Spec.Template.Spec.Containers {
		for _, env := range container.Env {
			out[env.Name] = env.Value
		}
	}
	return out
}

func workflowHasImage(deployment *appsv1.Deployment, image string) bool {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Image == image {
			return true
		}
	}
	return false
}

func workflowHasContainerArg(deployment *appsv1.Deployment, want string) bool {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		for _, arg := range container.Args {
			if arg == want {
				return true
			}
		}
	}
	return false
}

func workflowHasFinalizer(installation *unstructured.Unstructured) bool {
	for _, finalizer := range installation.GetFinalizers() {
		if finalizer == model.Finalizer {
			return true
		}
	}
	return false
}

func workflowRequireCondition(t *testing.T, installation *unstructured.Unstructured, conditionType, status string) {
	t.Helper()
	conditions, found, err := unstructured.NestedSlice(installation.Object, "status", "conditions")
	if err != nil || !found {
		t.Fatalf("read Installation conditions: found=%v err=%v", found, err)
	}
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != conditionType {
			continue
		}
		if condition["status"] != status {
			t.Fatalf("condition %s = %v, want %s", conditionType, condition["status"], status)
		}
		return
	}
	t.Fatalf("condition %s is missing", conditionType)
}

func workflowConditionStatus(installation *unstructured.Unstructured, conditionType string) string {
	conditions, _, _ := unstructured.NestedSlice(installation.Object, "status", "conditions")
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != conditionType {
			continue
		}
		status, _ := condition["status"].(string)
		return status
	}
	return ""
}
