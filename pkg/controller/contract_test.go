package controller_test

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const contractNamespace = "kube-ovn"

func TestControllerContractIgnoresWrongKeys(t *testing.T) {
	tests := []struct {
		name string
		key  client.ObjectKey
	}{
		{name: "non-singleton name", key: client.ObjectKey{Name: "other"}},
		{name: "namespaced singleton", key: client.ObjectKey{Namespace: "other-system", Name: model.Name}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			installation := contractInstallation(contractManagedSpec(1))
			installation.SetName(test.key.Name)
			installation.SetNamespace(test.key.Namespace)
			c := contractClient(t, installation)
			r := controller.New(c, contractBundle(), nil)

			result, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: test.key})
			if err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if result != (reconcile.Result{}) {
				t.Fatalf("Reconcile() result = %+v, want no requeue", result)
			}

			current := contractGetInstallation(t, c, test.key)
			if len(current.GetFinalizers()) != 0 {
				t.Fatalf("wrong key added finalizers: %v", current.GetFinalizers())
			}
			if _, found, err := unstructured.NestedMap(current.Object, "status"); err != nil {
				t.Fatal(err)
			} else if found {
				t.Fatal("wrong key updated Installation status")
			}
		})
	}
}

func TestControllerContractMissingInstallationIsNoOp(t *testing.T) {
	c := contractClient(t)
	r := controller.New(c, contractBundle(), nil)

	result, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result != (reconcile.Result{}) {
		t.Fatalf("Reconcile() result = %+v, want no requeue", result)
	}

	installations := &unstructured.UnstructuredList{}
	installations.SetGroupVersionKind(model.Object("KubeOVNInstallationList").GroupVersionKind())
	if err := c.List(t.Context(), installations); err != nil {
		t.Fatalf("list Installations: %v", err)
	}
	if len(installations.Items) != 0 {
		t.Fatalf("missing Installation created %d objects", len(installations.Items))
	}
}

func TestControllerContractUnmanagedSuspendsWrites(t *testing.T) {
	spec := contractManagedSpec(1)
	spec["managementState"] = "Unmanaged"
	installation := contractInstallation(spec)
	replicas := int32(7)
	foreign := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: contractNamespace,
			Name:      "ovn-central",
			Labels:    map[string]string{"source": "external"},
		},
		Spec: appsv1.DeploymentSpec{Replicas: &replicas},
	}
	c := contractClient(t, installation, foreign)
	r := controller.New(c, contractBundle(), nil)

	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	current := contractGetInstallation(t, c, client.ObjectKeyFromObject(installation))
	if len(current.GetFinalizers()) != 0 {
		t.Fatalf("unmanaged Installation gained finalizers: %v", current.GetFinalizers())
	}
	contractRequireCondition(t, current, "ReconciliationPaused", "True", "ReconciliationPaused")
	contractRequireCondition(t, current, "Progressing", "False", "ReconciliationPaused")
	contractRequireCondition(t, current, "Available", "False", "ReconciliationPaused")
	contractRequireCondition(t, current, "Degraded", "False", "ReconciliationPaused")

	live := &appsv1.Deployment{}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(foreign), live); err != nil {
		t.Fatalf("get foreign Deployment: %v", err)
	}
	if live.Labels["source"] != "external" || live.Spec.Replicas == nil || *live.Spec.Replicas != replicas || len(live.OwnerReferences) != 0 {
		t.Fatalf("unmanaged reconciliation mutated foreign Deployment: %#v", live)
	}
	contractRequireNoJournal(t, c)
}

func TestControllerContractInsufficientCentralNodes(t *testing.T) {
	installation := contractInstallation(contractManagedSpec(3))
	nodes := []client.Object{
		contractNode("node-a", "192.0.2.10"),
		contractNode("node-b", "192.0.2.11"),
	}
	c := contractClient(t, append([]client.Object{installation}, nodes...)...)
	r := controller.New(c, contractBundle(), nil)

	if _, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	current := contractGetInstallation(t, c, client.ObjectKeyFromObject(installation))
	if phase := contractNestedString(t, current, "status", "bootstrap", "phase"); phase != "Blocked" {
		t.Fatalf("bootstrap phase = %q, want Blocked", phase)
	}
	if reason := contractNestedString(t, current, "status", "bootstrap", "reason"); reason != "InsufficientCentralNodes" {
		t.Fatalf("bootstrap reason = %q, want InsufficientCentralNodes", reason)
	}
	message := contractNestedString(t, current, "status", "bootstrap", "message")
	if !regexp.MustCompile(`\b3\b`).MatchString(message) || !regexp.MustCompile(`\b2\b`).MatchString(message) {
		t.Fatalf("bootstrap message %q does not report required and available counts", message)
	}
	contractRequireCondition(t, current, "Degraded", "True", "InsufficientCentralNodes")
	contractRequireCondition(t, current, "Progressing", "False", "InsufficientCentralNodes")
	contractRequireNoJournal(t, c)

	deployments := &appsv1.DeploymentList{}
	if err := c.List(t.Context(), deployments); err != nil {
		t.Fatalf("list Deployments: %v", err)
	}
	if len(deployments.Items) != 0 {
		t.Fatalf("insufficient nodes created %d Deployments", len(deployments.Items))
	}
	for slot := range 3 {
		contractRequireNotFound(t, c, client.ObjectKey{Name: model.SlotName(slot)}, model.Member())
	}
}

func TestControllerContractRejectsForeignInstallation(t *testing.T) {
	tests := []struct {
		name     string
		conflict client.Object
	}{
		{
			name: "foreign Central Deployment",
			conflict: &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
				Namespace: contractNamespace,
				Name:      "ovn-central",
				Labels:    map[string]string{"source": "external"},
			}},
		},
		{
			name: "foreign TLS Secret",
			conflict: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Namespace: contractNamespace,
				Name:      "kube-ovn-tls",
				Labels:    map[string]string{"source": "external"},
			}},
		},
		{
			name: "deployed Helm release",
			conflict: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Namespace: contractNamespace,
				Name:      "sh.helm.release.v1.kube-ovn.v1",
				Labels: map[string]string{
					"owner":  "helm",
					"name":   "kube-ovn",
					"status": "deployed",
				},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			installation := contractInstallation(contractManagedSpec(1))
			nodes := []client.Object{
				contractNode("node-a", "192.0.2.10"),
			}
			c := contractClient(t, append([]client.Object{installation, test.conflict}, nodes...)...)
			r := controller.New(c, contractBundle(), nil)
			request := reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}

			before := test.conflict.DeepCopyObject().(client.Object)
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(test.conflict), before); err != nil {
				t.Fatalf("get conflict before reconcile: %v", err)
			}
			var current *unstructured.Unstructured
			for range 3 {
				if _, err := r.Reconcile(t.Context(), request); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				current = contractGetInstallation(t, c, client.ObjectKeyFromObject(installation))
				if phase, found, _ := unstructured.NestedString(current.Object, "status", "bootstrap", "phase"); found && phase == "Blocked" {
					break
				}
			}
			if phase := contractNestedString(t, current, "status", "bootstrap", "phase"); phase != "Blocked" {
				t.Fatalf("bootstrap phase = %q, want Blocked", phase)
			}
			if reason := contractNestedString(t, current, "status", "bootstrap", "reason"); reason != "ExistingInstallationDetected" {
				t.Fatalf("bootstrap reason = %q, want ExistingInstallationDetected", reason)
			}
			contractRequireCondition(t, current, "Degraded", "True", "ExistingInstallationDetected")

			after := test.conflict.DeepCopyObject().(client.Object)
			if err := c.Get(t.Context(), client.ObjectKeyFromObject(test.conflict), after); err != nil {
				t.Fatalf("get conflict after reconcile: %v", err)
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("conflicting object changed:\n before: %#v\n after:  %#v", before, after)
			}

			contractRequireNotFound(t, c, client.ObjectKey{Namespace: contractNamespace, Name: "kube-ovn-controller"}, &appsv1.Deployment{})
			contractRequireNotFound(t, c, client.ObjectKey{Name: model.SlotName(0)}, model.Member())
			contractRequireNoJournal(t, c)
		})
	}
}

func contractScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add Kubernetes types to scheme: %v", err)
	}
	return scheme
}

func contractClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	builder := fake.NewClientBuilder().
		WithScheme(contractScheme(t)).
		WithObjects(objects...)
	for _, object := range objects {
		if object.GetObjectKind().GroupVersionKind().Group == model.Group {
			builder = builder.WithStatusSubresource(object)
		}
	}
	return builder.Build()
}

func contractInstallation(spec map[string]any) *unstructured.Unstructured {
	installation := model.Installation()
	installation.SetName(model.Name)
	installation.SetUID("contract-installation-uid")
	installation.SetGeneration(1)
	installation.Object["spec"] = spec
	return installation
}

func contractManagedSpec(replicas int64) map[string]any {
	return map[string]any{
		"managementState": "Managed",
		"config": map[string]any{
			"namespace": contractNamespace,
			"image": map[string]any{
				"registry": "registry.example.test",
				"repositories": map[string]any{
					"kubeovn": "kubeovn/kube-ovn",
					"natGw":   "kubeovn/vpc-nat-gateway",
				},
			},
			"central": map[string]any{
				"replicas":     replicas,
				"nodeSelector": map[string]any{"kube-ovn/role": "master"},
			},
		},
	}
}

func contractBundle() model.Bundle {
	return model.Bundle{
		OperatorVersion:  "v0.1.0",
		Version:          "v1.18.0",
		TemplateRevision: "contract-revision",
		ProfileID:        "contract-profile",
		Digests: map[string]string{
			"kubeovn": "sha256:" + strings.Repeat("a", 64),
			"natGw":   "sha256:" + strings.Repeat("b", 64),
			"dpdk":    "sha256:" + strings.Repeat("c", 64),
		},
		Architectures:       []string{"amd64"},
		UpgradeFrom:         []string{"v1.17.2"},
		MinimumAdoptVersion: "v1.16.23",
	}
}

func contractNode(name, address string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			UID:    types.UID(name + "-uid"),
			Labels: map[string]string{"kube-ovn/role": "master"},
		},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: address}},
			NodeInfo:  corev1.NodeSystemInfo{Architecture: "amd64"},
		},
	}
}

func contractGetInstallation(t *testing.T, c client.Client, key client.ObjectKey) *unstructured.Unstructured {
	t.Helper()
	installation := model.Installation()
	if err := c.Get(t.Context(), key, installation); err != nil {
		t.Fatalf("get Installation %s: %v", key, err)
	}
	return installation
}

func contractNestedString(t *testing.T, object *unstructured.Unstructured, fields ...string) string {
	t.Helper()
	value, found, err := unstructured.NestedString(object.Object, fields...)
	if err != nil {
		t.Fatalf("read %s: %v", strings.Join(fields, "."), err)
	}
	if !found {
		t.Fatalf("field %s is missing", strings.Join(fields, "."))
	}
	return value
}

func contractRequireCondition(t *testing.T, installation *unstructured.Unstructured, conditionType, status, reason string) {
	t.Helper()
	conditions, found, err := unstructured.NestedSlice(installation.Object, "status", "conditions")
	if err != nil {
		t.Fatalf("read status conditions: %v", err)
	}
	if !found {
		t.Fatal("status conditions are missing")
	}
	for _, item := range conditions {
		condition, ok := item.(map[string]any)
		if !ok || condition["type"] != conditionType {
			continue
		}
		if condition["status"] != status || condition["reason"] != reason {
			t.Fatalf("condition %s = status %v reason %v, want status %s reason %s", conditionType, condition["status"], condition["reason"], status, reason)
		}
		return
	}
	t.Fatalf("condition %s is missing", conditionType)
}

func contractRequireNoJournal(t *testing.T, c client.Client) {
	t.Helper()
	configMaps := &corev1.ConfigMapList{}
	if err := c.List(t.Context(), configMaps); err != nil {
		t.Fatalf("list ConfigMaps: %v", err)
	}
	for _, configMap := range configMaps.Items {
		if strings.HasPrefix(configMap.Name, "kube-ovn-operator-applied-config") ||
			strings.HasPrefix(configMap.Name, "kube-ovn-operator-plan-") ||
			configMap.Labels["operator.kubeovn.io/adoption-plan"] == "true" ||
			configMap.Data["plan.json"] != "" {
			t.Fatalf("operator state ConfigMap %s/%s exists", configMap.Namespace, configMap.Name)
		}
	}
	installation := contractGetInstallation(t, c, client.ObjectKey{Name: model.Name})
	if _, found, err := unstructured.NestedFieldNoCopy(installation.Object, "status", "reconciliation"); err != nil || found {
		t.Fatalf("unexpected status.reconciliation: found=%v err=%v status=%#v", found, err, installation.Object["status"])
	}
}

func contractRequireNotFound(t *testing.T, c client.Client, key client.ObjectKey, object client.Object) {
	t.Helper()
	if err := c.Get(t.Context(), key, object); !apierrors.IsNotFound(err) {
		t.Fatalf("GET %T %s error = %v, want NotFound", object, key, err)
	}
}
