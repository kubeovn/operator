//go:build integration

package integration

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	policyAPIGroup              = "policy.networking.k8s.io"
	reasonPolicyAPIsUnavailable = "PolicyAPIsUnavailable"
)

type policyAPIFixture struct {
	kind, plural, version string
}

var policyAPIFixtures = []policyAPIFixture{
	{kind: "AdminNetworkPolicy", plural: "adminnetworkpolicies", version: "v1alpha1"},
	{kind: "BaselineAdminNetworkPolicy", plural: "baselineadminnetworkpolicies", version: "v1alpha1"},
	{kind: "ClusterNetworkPolicy", plural: "clusternetworkpolicies", version: "v1beta1"},
}

func (f policyAPIFixture) crdName() string {
	return f.plural + "." + policyAPIGroup
}

func (f policyAPIFixture) diagnostic() string {
	return policyAPIGroup + "/" + f.version + " " + f.kind
}

func policyAPIFixtureCRD(f policyAPIFixture) *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		TypeMeta: metav1.TypeMeta{APIVersion: apiextensionsv1.SchemeGroupVersion.String(), Kind: "CustomResourceDefinition"},
		ObjectMeta: metav1.ObjectMeta{
			Name:   f.crdName(),
			Labels: map[string]string{"integration.test/external-policy-api": "preinstalled"},
			Annotations: map[string]string{
				"api-approved.kubernetes.io": "unapproved, experimental-only",
			},
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: policyAPIGroup,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Kind: f.kind, ListKind: f.kind + "List", Plural: f.plural, Singular: strings.ToLower(f.kind),
			},
			Scope: apiextensionsv1.ClusterScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: f.version, Served: true, Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type: "object", XPreserveUnknownFields: &preserve,
					},
				},
			}},
		},
	}
}

func installPolicyAPIFixture(ctx context.Context, t *testing.T, c client.Client, f policyAPIFixture) {
	t.Helper()
	if err := c.Create(ctx, policyAPIFixtureCRD(f)); err != nil {
		t.Fatalf("create external policy API fixture %s: %v", f.crdName(), err)
	}
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 20*time.Second, true, func(ctx context.Context) (bool, error) {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := c.Get(ctx, client.ObjectKey{Name: f.crdName()}, crd); err != nil {
			return false, err
		}
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("wait for external policy CRD %s to be Established: %v", f.crdName(), err)
	}
}

func requirePolicyAPIDiscovery(ctx context.Context, t *testing.T, typed kubernetes.Interface) {
	t.Helper()
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 20*time.Second, true, func(context.Context) (bool, error) {
		for _, fixture := range policyAPIFixtures {
			list, err := typed.Discovery().ServerResourcesForGroupVersion(policyAPIGroup + "/" + fixture.version)
			if err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			found := false
			for _, resource := range list.APIResources {
				if resource.Name == fixture.plural && resource.Kind == fixture.kind {
					found = true
					break
				}
			}
			if !found {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("required policy APIs were not discoverable: %v", err)
	}
}

func requirePolicyAPIsAbsent(t *testing.T, c client.Client) {
	t.Helper()
	crds := &apiextensionsv1.CustomResourceDefinitionList{}
	if err := c.List(t.Context(), crds); err != nil {
		t.Fatalf("list CRDs: %v", err)
	}
	for i := range crds.Items {
		if crds.Items[i].Spec.Group == policyAPIGroup {
			t.Fatalf("policy API CRD %s exists when ANP is disabled", crds.Items[i].Name)
		}
	}
}

func snapshotPolicyCRDs(ctx context.Context, t *testing.T, c client.Client) map[string]*apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	list := &apiextensionsv1.CustomResourceDefinitionList{}
	if err := c.List(ctx, list); err != nil {
		t.Fatalf("list CRDs: %v", err)
	}
	snapshots := map[string]*apiextensionsv1.CustomResourceDefinition{}
	for i := range list.Items {
		if list.Items[i].Spec.Group == policyAPIGroup {
			snapshots[list.Items[i].Name] = list.Items[i].DeepCopy()
		}
	}
	if len(snapshots) != len(policyAPIFixtures) {
		t.Fatalf("external policy CRDs = %v, want exactly %d fixtures", snapshots, len(policyAPIFixtures))
	}
	for _, fixture := range policyAPIFixtures {
		if snapshots[fixture.crdName()] == nil {
			t.Fatalf("external policy CRD %s is missing", fixture.crdName())
		}
	}
	return snapshots
}

func requirePolicyCRDsUnchanged(ctx context.Context, t *testing.T, c client.Client, before map[string]*apiextensionsv1.CustomResourceDefinition) {
	t.Helper()
	for name, old := range before {
		current := &apiextensionsv1.CustomResourceDefinition{}
		if err := c.Get(ctx, client.ObjectKey{Name: name}, current); err != nil {
			t.Fatalf("preexisting policy CRD %s disappeared: %v", name, err)
		}
		if !reflect.DeepEqual(current, old) {
			t.Fatalf("preexisting policy CRD %s was rewritten or taken over", name)
		}
	}
}

func externalPolicyInstanceName(f policyAPIFixture) string {
	return "external-" + strings.ToLower(f.kind)
}

func createExternalPolicyInstances(ctx context.Context, t *testing.T, c client.Client) map[string]*unstructured.Unstructured {
	t.Helper()
	snapshots := map[string]*unstructured.Unstructured{}
	for _, fixture := range policyAPIFixtures {
		name := externalPolicyInstanceName(fixture)
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(schema.GroupVersionKind{Group: policyAPIGroup, Version: fixture.version, Kind: fixture.kind})
		obj.SetName(name)
		obj.SetLabels(map[string]string{"integration.test/external-policy-instance": "preinstalled"})
		obj.Object["spec"] = map[string]any{"priority": int64(10)}
		if err := c.Create(ctx, obj); err != nil {
			t.Fatalf("create preexisting %s/%s: %v", fixture.kind, name, err)
		}
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(obj.GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
			t.Fatalf("read preexisting %s/%s: %v", fixture.kind, name, err)
		}
		snapshots[name] = live.DeepCopy()
	}
	return snapshots
}

func requirePolicyInstancesUnchanged(ctx context.Context, t *testing.T, c client.Client, before map[string]*unstructured.Unstructured) {
	t.Helper()
	for _, fixture := range policyAPIFixtures {
		name := externalPolicyInstanceName(fixture)
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{Group: policyAPIGroup, Version: fixture.version, Kind: fixture.kind + "List"})
		if err := c.List(ctx, list); err != nil {
			t.Fatalf("list %s: %v", fixture.kind, err)
		}
		if len(list.Items) != 1 || list.Items[0].GetName() != name {
			t.Fatalf("%s instances = %#v, want only preexisting %s", fixture.kind, list.Items, name)
		}
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(schema.GroupVersionKind{Group: policyAPIGroup, Version: fixture.version, Kind: fixture.kind})
		if err := c.Get(ctx, client.ObjectKey{Name: name}, current); err != nil {
			t.Fatalf("read preexisting %s/%s: %v", fixture.kind, name, err)
		}
		if !reflect.DeepEqual(current.Object, before[name].Object) {
			t.Fatalf("preexisting policy instance %s was rewritten or taken over", name)
		}
	}
}

func policyCondition(installation *unstructured.Unstructured, conditionType string) (status, reason, message string, found bool) {
	conditions, ok, err := unstructured.NestedSlice(installation.Object, "status", "conditions")
	if err != nil || !ok {
		return "", "", "", false
	}
	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok || condition["type"] != conditionType {
			continue
		}
		status, _ = condition["status"].(string)
		reason, _ = condition["reason"].(string)
		message, _ = condition["message"].(string)
		return status, reason, message, true
	}
	return "", "", "", false
}

func policyAPIsUnavailable(installation *unstructured.Unstructured, fixture policyAPIFixture) bool {
	status, reason, message, found := policyCondition(installation, "Degraded")
	return found && status == "True" && reason == reasonPolicyAPIsUnavailable &&
		strings.Contains(message, fixture.diagnostic())
}

func requirePolicyAPIsUnavailable(t *testing.T, installation *unstructured.Unstructured, fixture policyAPIFixture) {
	t.Helper()
	status, reason, message, found := policyCondition(installation, "Degraded")
	if !found || status != "True" || reason != reasonPolicyAPIsUnavailable ||
		!strings.Contains(message, fixture.diagnostic()) {
		t.Fatalf("Degraded condition = status %q reason %q message %q found=%v, want True/%s containing %q",
			status, reason, message, found, reasonPolicyAPIsUnavailable, fixture.diagnostic())
	}
}

func requireNoPolicyAPIsUnavailable(t *testing.T, installation *unstructured.Unstructured) {
	t.Helper()
	status, reason, message, found := policyCondition(installation, "Degraded")
	if found && reason == reasonPolicyAPIsUnavailable {
		t.Fatalf("Degraded condition still reports %s: status %q message %q", reason, status, message)
	}
}

func requireEnableAnpSpec(t *testing.T, installation *unstructured.Unstructured, want bool) {
	t.Helper()
	value, found, err := unstructured.NestedBool(installation.Object, "spec", "config", "features", "enableAnp")
	if err != nil || !found || value != want {
		t.Fatalf("spec.config.features.enableAnp = %v found=%v err=%v, want %v", value, found, err, want)
	}
}

func requireNoNetworkWrites(ctx context.Context, t *testing.T, c client.Client) {
	t.Helper()
	crds := &apiextensionsv1.CustomResourceDefinitionList{}
	if err := c.List(ctx, crds); err != nil {
		t.Fatalf("list CRDs: %v", err)
	}
	for i := range crds.Items {
		if crds.Items[i].Spec.Group == "kubeovn.io" {
			t.Fatalf("kubeovn.io CRD %s was created before policy APIs were supplied", crds.Items[i].Name)
		}
	}
	members := &unstructured.UnstructuredList{}
	members.SetGroupVersionKind(schema.GroupVersionKind{Group: model.Group, Version: "v1alpha1", Kind: "OVNCentralMemberList"})
	if err := c.List(ctx, members); err != nil {
		t.Fatalf("list OVNCentralMembers: %v", err)
	}
	if len(members.Items) != 0 {
		t.Fatalf("OVNCentralMember was created before policy APIs were supplied: %d found", len(members.Items))
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "system:ovn"}, &rbacv1.ClusterRole{}); !apierrors.IsNotFound(err) {
		t.Fatalf("system:ovn ClusterRole lookup = %v, want NotFound", err)
	}
	for _, check := range []struct {
		name string
		list client.ObjectList
	}{
		{"Deployment", &appsv1.DeploymentList{}},
		{"DaemonSet", &appsv1.DaemonSetList{}},
		{"Service", &corev1.ServiceList{}},
		{"ConfigMap", &corev1.ConfigMapList{}},
		{"Secret", &corev1.SecretList{}},
	} {
		if err := c.List(ctx, check.list, client.InNamespace(workflowNamespace)); err != nil {
			t.Fatalf("list %ss: %v", check.name, err)
		}
		items, err := apimeta.ExtractList(check.list)
		if err != nil {
			t.Fatalf("extract %ss: %v", check.name, err)
		}
		if len(items) != 0 {
			t.Fatalf("%s was created before policy APIs were supplied: %d found", check.name, len(items))
		}
	}
}

func workflowControllerDeployment(ctx context.Context, t *testing.T, c client.Client) *appsv1.Deployment {
	t.Helper()
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}, deployment); err != nil {
		t.Fatalf("read Controller Deployment: %v", err)
	}
	return deployment
}

func requireControllerANPFlag(t *testing.T, deployment *appsv1.Deployment, enabled bool) {
	t.Helper()
	want, opposite := "--enable-anp=false", "--enable-anp=true"
	if enabled {
		want, opposite = opposite, want
	}
	if !workflowHasContainerArg(deployment, want) || workflowHasContainerArg(deployment, opposite) {
		t.Fatalf("Controller Deployment args = %v, want %s", lifecycleDeploymentArgs(deployment), want)
	}
}

func TestNetworkPolicyAPIPrerequisites(t *testing.T) {
	t.Run("explicitly enabled fresh installation", func(t *testing.T) {
		env := startTestEnvironment(t)
		ctx := t.Context()
		spec := workflowSpec()
		spec["config"].(map[string]any)["features"] = map[string]any{"enableAnp": true}
		createWorkflowObjectsWithSpec(ctx, t, env.admin, spec)
		db := newWorkflowDatabase()
		reconciler := controller.New(env.operator, workflowBundle(), db)
		request := reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}

		for i, fixture := range policyAPIFixtures {
			driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
				return policyAPIsUnavailable(getWorkflowInstallation(ctx, env.admin, t), fixture), nil
			}, "PolicyAPIsUnavailable for "+fixture.kind)
			installation := getWorkflowInstallation(ctx, env.admin, t)
			requirePolicyAPIsUnavailable(t, installation, fixture)
			requireEnableAnpSpec(t, installation, true)
			if i == 0 {
				requirePolicyAPIsAbsent(t, env.admin)
			}
			requireNoNetworkWrites(ctx, t, env.admin)
			installPolicyAPIFixture(ctx, t, env.admin, fixture)
		}

		requirePolicyAPIDiscovery(ctx, t, env.typedAdmin)
		crdsBefore := snapshotPolicyCRDs(ctx, t, env.admin)
		instancesBefore := createExternalPolicyInstances(ctx, t, env.admin)
		driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
			installation := getWorkflowInstallation(ctx, env.admin, t)
			if _, reason, _, found := policyCondition(installation, "Degraded"); found && reason == reasonPolicyAPIsUnavailable {
				return false, nil
			}
			return workflowResourcesRendered(ctx, env.admin)
		}, "network rendering after policy APIs were supplied")
		installation := getWorkflowInstallation(ctx, env.admin, t)
		requireNoPolicyAPIsUnavailable(t, installation)
		requireEnableAnpSpec(t, installation, true)
		requirePolicyCRDsUnchanged(ctx, t, env.admin, crdsBefore)
		requirePolicyInstancesUnchanged(ctx, t, env.admin, instancesBefore)
		requireControllerANPFlag(t, workflowControllerDeployment(ctx, t, env.admin), true)
	})

	t.Run("later enabling on existing installation", func(t *testing.T) {
		env := startTestEnvironment(t)
		ctx := t.Context()
		createWorkflowObjects(ctx, t, env.admin)
		db := newWorkflowDatabase()
		reconciler := controller.New(env.operator, workflowBundle(), db)
		request := reconcile.Request{NamespacedName: types.NamespacedName{Name: model.Name}}

		driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
			return workflowResourcesRendered(ctx, env.admin)
		}, "default fresh render without ANP")
		before := captureWorkflowResources(ctx, env.admin, t)
		requireControllerANPFlag(t, workflowControllerDeployment(ctx, t, env.admin), false)

		installation := getWorkflowInstallation(ctx, env.admin, t)
		config, found, err := unstructured.NestedMap(installation.Object, "spec", "config")
		if err != nil || !found {
			t.Fatalf("read Installation config: found=%v err=%v", found, err)
		}
		config["features"] = map[string]any{"enableAnp": true}
		if err := unstructured.SetNestedMap(installation.Object, config, "spec", "config"); err != nil {
			t.Fatal(err)
		}
		if err := env.admin.Update(ctx, installation); err != nil {
			t.Fatalf("enable ANP on existing Installation: %v", err)
		}

		driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
			return policyAPIsUnavailable(getWorkflowInstallation(ctx, env.admin, t), policyAPIFixtures[0]), nil
		}, "PolicyAPIsUnavailable for AdminNetworkPolicy")
		requirePolicyAPIsUnavailable(t, getWorkflowInstallation(ctx, env.admin, t), policyAPIFixtures[0])
		requireEnableAnpSpec(t, getWorkflowInstallation(ctx, env.admin, t), true)

		for _, fixture := range policyAPIFixtures[:2] {
			installPolicyAPIFixture(ctx, t, env.admin, fixture)
		}
		driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
			return policyAPIsUnavailable(getWorkflowInstallation(ctx, env.admin, t), policyAPIFixtures[2]), nil
		}, "PolicyAPIsUnavailable for ClusterNetworkPolicy")
		requirePolicyAPIsUnavailable(t, getWorkflowInstallation(ctx, env.admin, t), policyAPIFixtures[2])
		requireEnableAnpSpec(t, getWorkflowInstallation(ctx, env.admin, t), true)
		assertWorkflowResourcesUnchanged(t, captureWorkflowResources(ctx, env.admin, t), before)
		requireControllerANPFlag(t, workflowControllerDeployment(ctx, t, env.admin), false)

		installPolicyAPIFixture(ctx, t, env.admin, policyAPIFixtures[2])
		requirePolicyAPIDiscovery(ctx, t, env.typedAdmin)
		crdsBefore := snapshotPolicyCRDs(ctx, t, env.admin)
		instancesBefore := createExternalPolicyInstances(ctx, t, env.admin)
		driveWorkflow(ctx, t, reconciler, request, func(ctx context.Context) (bool, error) {
			installation := getWorkflowInstallation(ctx, env.admin, t)
			if _, reason, _, found := policyCondition(installation, "Degraded"); found && reason == reasonPolicyAPIsUnavailable {
				return false, nil
			}
			rendered, err := workflowResourcesRendered(ctx, env.admin)
			if err != nil || !rendered {
				return false, err
			}
			deployment := &appsv1.Deployment{}
			if err := env.admin.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}, deployment); err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			return workflowHasContainerArg(deployment, "--enable-anp=true") &&
				!workflowHasContainerArg(deployment, "--enable-anp=false"), nil
		}, "Controller rollout after policy APIs were supplied")
		installation = getWorkflowInstallation(ctx, env.admin, t)
		requireNoPolicyAPIsUnavailable(t, installation)
		requireEnableAnpSpec(t, installation, true)
		requirePolicyCRDsUnchanged(ctx, t, env.admin, crdsBefore)
		requirePolicyInstancesUnchanged(ctx, t, env.admin, instancesBefore)
		requireControllerANPFlag(t, workflowControllerDeployment(ctx, t, env.admin), true)
	})
}
