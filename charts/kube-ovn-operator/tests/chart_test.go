package chart_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/diff"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
)

const (
	chartDir    = ".."
	releaseName = "kube-ovn-operator"
	releaseNS   = "kube-ovn-operator"
)

func TestManagementCRDs(t *testing.T) {
	expected := map[string]string{
		"kubeovninstallations.operator.kubeovn.io.yaml": "kubeovninstallations.operator.kubeovn.io",
		"ovncentralmembers.operator.kubeovn.io.yaml":    "ovncentralmembers.operator.kubeovn.io",
	}
	entries, err := os.ReadDir(filepath.Join(chartDir, "crds"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(expected) {
		t.Fatalf("expected %d bundled CRDs, got %d", len(expected), len(entries))
	}
	for name, crdName := range expected {
		data, err := os.ReadFile(filepath.Join(chartDir, "crds", name))
		if err != nil {
			t.Fatal(err)
		}
		objects := decodeObjects(t, string(data))
		if len(objects) != 1 {
			t.Fatalf("%s must contain exactly one CRD, got %d", name, len(objects))
		}
		var crd apiextensionsv1.CustomResourceDefinition
		decodeObject(t, objects[0], &crd)
		if crd.Name != crdName || crd.Spec.Group != "operator.kubeovn.io" || crd.Spec.Scope != apiextensionsv1.ClusterScoped {
			t.Errorf("unexpected scope/name/group for %s: %s %s/%s", name, crd.Name, crd.Spec.Group, crd.Spec.Scope)
		}
		if len(crd.Spec.Versions) == 0 || crd.Spec.Versions[0].Name != "v1alpha1" || !crd.Spec.Versions[0].Served || !crd.Spec.Versions[0].Storage {
			t.Errorf("unexpected version contract for %s", name)
		}
		if crd.Spec.Versions[0].Subresources == nil || crd.Spec.Versions[0].Subresources.Status == nil {
			t.Errorf("%s must expose the status subresource", name)
		}
	}
}

func TestDefaultManagementPlaneRender(t *testing.T) {
	t.Setenv("HELM_NAMESPACE", "default")
	out, err := runHelm(t, "template", releaseName, chartDir, "--kube-version", "1.30.0", "--include-crds")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	objects := decodeObjects(t, out)
	ns := findObject(t, objects, "v1", "Namespace", releaseNS)
	if ns.GetAnnotations()["helm.sh/resource-policy"] != "keep" {
		t.Fatal("uninstall must preserve the Operator namespace")
	}
	assertOperatorServiceAccount(t, findObject(t, objects, "v1", "ServiceAccount", releaseName))

	for _, name := range []string{
		"kubeovninstallations.operator.kubeovn.io",
		"ovncentralmembers.operator.kubeovn.io",
	} {
		crdObject := findObject(t, objects, "apiextensions.k8s.io/v1", "CustomResourceDefinition", name)
		var crd apiextensionsv1.CustomResourceDefinition
		decodeObject(t, crdObject, &crd)
		if crd.Spec.Group != "operator.kubeovn.io" || crd.Spec.Scope != apiextensionsv1.ClusterScoped {
			t.Errorf("unexpected scope/group for %s: %s/%s", name, crd.Spec.Group, crd.Spec.Scope)
		}
		if len(crd.Spec.Versions) == 0 || crd.Spec.Versions[0].Name != "v1alpha1" || !crd.Spec.Versions[0].Served || !crd.Spec.Versions[0].Storage {
			t.Errorf("unexpected version contract for %s", name)
		}
	}

	deploymentCount := 0
	roleCount := 0
	roleBindingCount := 0
	for _, object := range objects {
		switch object.GetKind() {
		case "KubeOVNInstallation", "OVNCentralMember", "DaemonSet", "Job", "StatefulSet", "ConfigMap", "Service", "Secret", "ValidatingWebhookConfiguration":
			t.Errorf("management-only default render unexpectedly contains %s/%s", object.GetKind(), object.GetName())
		case "Deployment":
			deploymentCount++
		case "Role":
			roleCount++
		case "RoleBinding":
			roleBindingCount++
		}
	}
	if deploymentCount != 1 {
		t.Fatalf("expected only the Operator Deployment, got %d Deployments", deploymentCount)
	}
	if roleCount != 1 || roleBindingCount != 1 {
		t.Fatalf("expected one namespaced Role and RoleBinding for events, got Role=%d RoleBinding=%d", roleCount, roleBindingCount)
	}

	depObject := findObject(t, objects, "apps/v1", "Deployment", releaseName)
	var dep appsv1.Deployment
	decodeObject(t, depObject, &dep)
	assertOperatorDeployment(t, &dep, releaseNS)

	roleObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "ClusterRole", releaseName)
	var role rbacv1.ClusterRole
	decodeObject(t, roleObject, &role)
	assertOperatorRBAC(t, &role)

	bindingObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "ClusterRoleBinding", releaseName)
	var binding rbacv1.ClusterRoleBinding
	decodeObject(t, bindingObject, &binding)
	if binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != releaseName || len(binding.Subjects) != 1 ||
		binding.Subjects[0].Kind != "ServiceAccount" || binding.Subjects[0].Name != "kube-ovn-operator" || binding.Subjects[0].Namespace != releaseNS {
		t.Fatalf("unexpected ClusterRoleBinding: %#v", binding)
	}

	eventsRoleName := releaseName + "-events"
	eventsRoleObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "Role", eventsRoleName)
	var eventsRole rbacv1.Role
	decodeObject(t, eventsRoleObject, &eventsRole)
	if eventsRole.Namespace != releaseNS {
		t.Fatalf("events Role namespace = %q, want %q", eventsRole.Namespace, releaseNS)
	}
	assertEventsRole(t, &eventsRole)

	eventsRoleBindingObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "RoleBinding", eventsRoleName)
	var eventsRoleBinding rbacv1.RoleBinding
	decodeObject(t, eventsRoleBindingObject, &eventsRoleBinding)
	if eventsRoleBinding.Namespace != releaseNS ||
		eventsRoleBinding.RoleRef.APIGroup != "rbac.authorization.k8s.io" || eventsRoleBinding.RoleRef.Kind != "Role" || eventsRoleBinding.RoleRef.Name != eventsRoleName ||
		len(eventsRoleBinding.Subjects) != 1 || eventsRoleBinding.Subjects[0].Kind != "ServiceAccount" ||
		eventsRoleBinding.Subjects[0].Name != "kube-ovn-operator" || eventsRoleBinding.Subjects[0].Namespace != releaseNS {
		t.Fatalf("unexpected events RoleBinding: %#v", eventsRoleBinding)
	}
}

func TestIndependentNamespaces(t *testing.T) {
	for _, tc := range []struct {
		name, release, operator, workload string
		args                              []string
	}{
		{"defaults", "default", releaseNS, "kube-system", nil},
		{
			"custom release", "network-operators", "network-operators", "network-components",
			[]string{"--set", "cluster.spec.config.namespace=network-components"},
		},
		{"custom Operator", "default", "ops", "kube-system", []string{"--set", "operator.namespace=ops"}},
		{"explicit default", "default", "default", "kube-system", []string{"--set", "operator.namespace=default"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{
				"template", releaseName, chartDir, "--namespace", tc.release, "--kube-version", "1.30.0",
				"--set", "cluster.create=true,cluster.spec.config.central.replicas=1",
			}
			out, err := runHelm(t, append(args, tc.args...)...)
			if err != nil {
				t.Fatalf("helm template failed: %v\n%s", err, out)
			}
			objects := decodeObjects(t, out)
			for _, obj := range objects {
				switch obj.GetKind() {
				case "Namespace":
					if tc.release == tc.operator || obj.GetName() != tc.operator {
						t.Errorf("unexpected Namespace %q", obj.GetName())
					}
				case "Deployment", "ServiceAccount", "Role", "RoleBinding":
					if obj.GetNamespace() != tc.operator {
						t.Errorf("%s namespace = %q, want %q", obj.GetKind(), obj.GetNamespace(), tc.operator)
					}
				}
			}
			installation := findObject(t, objects, "operator.kubeovn.io/v1alpha1", "KubeOVNInstallation", "cluster")
			ns, _, err := unstructured.NestedString(installation.Object, "spec", "config", "namespace")
			if err != nil || ns != tc.workload {
				t.Errorf("spec.config.namespace = %q, want %q, err=%v", ns, tc.workload, err)
			}
			if n := strings.Count(out, "system:serviceaccount:"+tc.operator+":kube-ovn-operator"); n != len(admissionPolicyNames) {
				t.Errorf("found %d Operator identities in %s, want %d", n, tc.operator, len(admissionPolicyNames))
			}
		})
	}
}

func TestInvalidOperatorNamespace(t *testing.T) {
	out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", "default", "--kube-version", "1.30.0", "--set", "operator.namespace=Bad_NS")
	if err == nil || !strings.Contains(out, "operator.namespace must be a valid Kubernetes namespace") {
		t.Fatalf("invalid Operator namespace should fail clearly, err=%v output=%s", err, out)
	}
}

func TestDefaultRollingUpdateLimits(t *testing.T) {
	out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	dep := decodeDeployment(t, out)
	if dep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		t.Fatalf("default strategy type = %q, want RollingUpdate", dep.Spec.Strategy.Type)
	}
	assertRollingUpdateLimits(t, dep.Spec.Strategy.RollingUpdate, 0, 1)
}

func TestOperatorTolerations(t *testing.T) {
	defaultOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0")
	if err != nil {
		t.Fatalf("default helm template failed: %v\n%s", err, defaultOut)
	}
	defaultDep := decodeDeployment(t, defaultOut)
	assertDefaultTolerations(t, defaultDep.Spec.Template.Spec.Tolerations)

	replacementPath := writeValues(t, `
operator:
  tolerations:
    - key: dedicated.example.test/control-plane
      operator: Equal
      value: "true"
      effect: NoSchedule
`)
	replacementOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", replacementPath)
	if err != nil {
		t.Fatalf("replacement helm template failed: %v\n%s", err, replacementOut)
	}
	replacementDep := decodeDeployment(t, replacementOut)
	wantReplacement := []corev1.Toleration{{
		Key:      "dedicated.example.test/control-plane",
		Operator: corev1.TolerationOpEqual,
		Value:    "true",
		Effect:   corev1.TaintEffectNoSchedule,
	}}
	if got := replacementDep.Spec.Template.Spec.Tolerations; !reflect.DeepEqual(got, wantReplacement) {
		t.Fatalf("replacement tolerations = %#v, want %#v", got, wantReplacement)
	}

	clearedPath := writeValues(t, "operator:\n  tolerations: []\n")
	clearedOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", clearedPath)
	if err != nil {
		t.Fatalf("cleared helm template failed: %v\n%s", err, clearedOut)
	}
	clearedDep := decodeDeployment(t, clearedOut)
	if got := clearedDep.Spec.Template.Spec.Tolerations; len(got) != 0 {
		t.Fatalf("cleared tolerations = %#v, want none", got)
	}
}

func TestOperatorOverridesAndNativeStrategy(t *testing.T) {
	baseValues := `
operator:
  replicas: 1
  healthProbe:
    port: 18081
  image:
    repository: example.test/custom/operator
    tag: v9.9.9
    pullPolicy: Always
  imagePullSecrets:
    - name: operator-pull
  nodeSelector:
    node-role.kubernetes.io/control-plane: ""
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      memory: 256Mi
  tolerations:
    - key: node.kubernetes.io/not-ready
      operator: Exists
      effect: NoSchedule
  strategy:
    type: %s
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
`
	rollingPath := writeValues(t, strings.Replace(baseValues, "%s", "RollingUpdate", 1))
	recreatePath := writeValues(t, strings.Replace(baseValues, "%s", "Recreate", 1))

	rollingOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", rollingPath)
	if err != nil {
		t.Fatalf("rolling helm template failed: %v\n%s", err, rollingOut)
	}
	recreateOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", recreatePath)
	if err != nil {
		t.Fatalf("recreate helm template failed: %v\n%s", err, recreateOut)
	}

	rollingDep := decodeDeployment(t, rollingOut)
	recreateDep := decodeDeployment(t, recreateOut)
	if recreateDep.Spec.Replicas == nil || *recreateDep.Spec.Replicas != 1 {
		t.Fatalf("expected one replica after override, got %#v", recreateDep.Spec.Replicas)
	}
	if recreateDep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || recreateDep.Spec.Strategy.RollingUpdate != nil {
		t.Fatalf("Recreate must drop rollingUpdate, got %#v", recreateDep.Spec.Strategy)
	}
	if rollingDep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		t.Fatalf("RollingUpdate limits were not rendered: %#v", rollingDep.Spec.Strategy)
	}
	assertRollingUpdateLimits(t, rollingDep.Spec.Strategy.RollingUpdate, 1, 0)
	if !reflect.DeepEqual(rollingDep.Spec.Template, recreateDep.Spec.Template) {
		t.Fatal("changing only operator.strategy changed the Deployment Pod template")
	}

	podSpec := recreateDep.Spec.Template.Spec
	if !reflect.DeepEqual(podSpec.NodeSelector, map[string]string{"kubernetes.io/os": "linux", "node-role.kubernetes.io/control-plane": ""}) {
		t.Fatalf("nodeSelector override missing: %#v", podSpec.NodeSelector)
	}
	if len(podSpec.Tolerations) != 1 || podSpec.Tolerations[0].Key != "node.kubernetes.io/not-ready" {
		t.Fatalf("tolerations override missing: %#v", podSpec.Tolerations)
	}
	if len(podSpec.ImagePullSecrets) != 1 || podSpec.ImagePullSecrets[0].Name != "operator-pull" {
		t.Fatalf("imagePullSecrets override missing: %#v", podSpec.ImagePullSecrets)
	}
	container := findContainer(t, podSpec.Containers, "operator")
	if container.Image != "example.test/custom/operator:v9.9.9" || container.ImagePullPolicy != corev1.PullAlways {
		t.Fatalf("image override not applied: %s %s", container.Image, container.ImagePullPolicy)
	}
	if container.Resources.Requests.Cpu().String() != "100m" || container.Resources.Limits.Memory().String() != "256Mi" {
		t.Fatalf("resource override not applied: %#v", container.Resources)
	}
	assertOperatorProbes(t, container, 18081)

	badPath := writeValues(t, "operator:\n  strategy:\n    type: Canary\n")
	badOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", badPath)
	if err == nil || !strings.Contains(badOut, "operator.strategy.type must be RollingUpdate or Recreate") {
		t.Fatalf("invalid strategy should fail clearly, err=%v output=%s", err, badOut)
	}
}

func TestInvalidOperatorValues(t *testing.T) {
	for key, values := range map[string][]string{
		"operator.healthProbe.port": {"0", "-1", "65536", "1.5", "http"},
		"operator.replicas":         {"-1", "2147483648", "1.5", "two"},
	} {
		for _, value := range values {
			out, err := runHelm(t, "template", releaseName, chartDir, "--kube-version", "1.30.0", "--set", key+"="+value)
			if err == nil || !strings.Contains(out, key) {
				t.Errorf("expected invalid %s=%q to fail, err=%v output=%s", key, value, err, out)
			}
		}
	}
}

func TestClusterCreateEmptyCentralSelector(t *testing.T) {
	for _, selector := range []string{"", "nodeSelector: null", "nodeSelector: {}"} {
		values := writeValues(t, "cluster:\n  create: true\n  spec:\n    config:\n      central:\n        replicas: 3\n        "+selector+"\n")
		out, err := runHelm(t, "template", releaseName, chartDir, "--kube-version", "1.30.0", "-f", values)
		if err != nil {
			t.Fatalf("helm template: %v\n%s", err, out)
		}
		cr := findObject(t, decodeObjects(t, out), "operator.kubeovn.io/v1alpha1", "KubeOVNInstallation", "cluster")
		got, _, err := unstructured.NestedFieldNoCopy(cr.Object, "spec", "config", "central", "nodeSelector")
		var want any
		if selector == "nodeSelector: {}" {
			want = map[string]any{}
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("selector %q rendered as %#v: %v", selector, got, err)
		}
	}
}

func TestClusterCreateStaticDefaults(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(chartDir, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err := k8syaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	spec, found, err := unstructured.NestedMap(values, "cluster", "spec")
	if err != nil || !found {
		t.Fatalf("missing cluster.spec in values.yaml: %v", err)
	}

	// The Chart shows both address families even though IPv4 is selected initially.
	defaults, err := config.Resolve(map[string]any{"networking": map[string]any{"stack": "Dual"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(defaults, "IPv4", "networking", "stack"); err != nil {
		t.Fatal(err)
	}
	// Leave inherited scheduling, replica counts and native rollout strategies unset.
	for _, path := range []string{
		"central.nodeSelector", "controller.replicas", "controller.strategy", "monitor.strategy",
		"agent.updateStrategy", "ovsOvn.updateStrategy", "pinger.updateStrategy",
	} {
		unstructured.RemoveNestedField(defaults, strings.Split(path, ".")...)
	}
	want := map[string]any{
		"managementState":               "Managed",
		"rolloutProgressTimeoutSeconds": int64(600),
		"adoption":                      map[string]any{"mode": "Disabled"},
		"upgrade":                       map[string]any{"paused": false, "allowDowngrade": false},
		"config":                        defaults,
	}
	if delta := diff.Diff(want, spec); delta != "" {
		t.Errorf("cluster.spec in values.yaml differs from the static defaults (-want +got):\n%s", delta)
	}
}

func TestClusterCreateDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, overrides string
	}{
		{"defaults", ""},
		{"single node", `{"central":{"replicas":1,"nodeSelector":{}}}`},
		{"inherited selector", `{"global":{"nodeSelector":{"pool":"network"}}}`},
		{"IPv6", `{"networking":{"stack":"IPv6"}}`},
		{"dual stack", `{"networking":{"stack":"Dual"}}`},
		{"custom strategies", `{"controller":{"strategy":{"type":"Recreate"}},"ovsOvn":{"updateStrategy":{"type":"OnDelete"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{
				"template", releaseName, chartDir, "--kube-version", "1.30.0",
				"--set", "cluster.create=true", "--show-only", "templates/cluster-create.yaml",
			}
			overrides := map[string]any{}
			if tc.overrides != "" {
				args = append(args, "--set-json", "cluster.spec.config="+tc.overrides)
				if err := k8syaml.Unmarshal([]byte(tc.overrides), &overrides); err != nil {
					t.Fatal(err)
				}
			}
			out, err := runHelm(t, args...)
			if err != nil {
				t.Fatalf("helm template: %v\n%s", err, out)
			}
			var installation map[string]any
			if err := k8syaml.Unmarshal([]byte(out), &installation); err != nil {
				t.Fatal(err)
			}
			raw, found, err := unstructured.NestedMap(installation, "spec", "config")
			if err != nil || !found {
				t.Fatalf("missing fresh configuration: %v", err)
			}
			want, err := config.Resolve(overrides)
			if err != nil {
				t.Fatal(err)
			}
			got, err := config.Resolve(raw)
			if err != nil {
				t.Fatal(err)
			}
			if delta := diff.Diff(want, got); delta != "" {
				t.Errorf("resolved Chart config differs from Operator defaults with overrides (-want +got):\n%s", delta)
			}
		})
	}
}

func TestClusterCreatePostInstallHook(t *testing.T) {
	valuesPath := writeValues(t, `
cluster:
  create: true
  spec:
    managementState: Unmanaged
    config:
      namespace: kube-ovn
      central:
        replicas: 1
        nodeSelector:
          pool: central
`)
	out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", valuesPath)
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	if strings.Contains(out, "post-upgrade") {
		t.Fatal("cluster creation must not run on upgrade")
	}
	objects := decodeObjects(t, out)
	for _, object := range objects {
		switch object.GetKind() {
		case "ConfigMap", "Job", "Service", "Secret", "DaemonSet", "StatefulSet":
			t.Errorf("cluster.create render unexpectedly contains %s/%s", object.GetKind(), object.GetName())
		}
	}

	hookObject := findObject(t, objects, "operator.kubeovn.io/v1alpha1", "KubeOVNInstallation", "cluster")
	if hookObject.GetNamespace() != "" {
		t.Fatalf("KubeOVNInstallation must be cluster-scoped, got namespace %q", hookObject.GetNamespace())
	}
	annotations := hookObject.GetAnnotations()
	if annotations["helm.sh/hook"] != "post-install" {
		t.Fatalf("unexpected hook annotation: %q", annotations["helm.sh/hook"])
	}
	if annotations["helm.sh/resource-policy"] != "keep" {
		t.Fatalf("hook Installation must have an explicit keep resource policy: %q", annotations["helm.sh/resource-policy"])
	}
	deletePolicy := annotations["helm.sh/hook-delete-policy"]
	if deletePolicy == "" || strings.Contains(deletePolicy, "before-hook-creation") || strings.Contains(deletePolicy, "hook-succeeded") {
		t.Fatalf("hook Installation delete policy must avoid default pre-creation deletion and success deletion: %q", deletePolicy)
	}
	state, _, _ := unstructured.NestedString(hookObject.Object, "spec", "managementState")
	namespace, _, _ := unstructured.NestedString(hookObject.Object, "spec", "config", "namespace")
	selector, _, _ := unstructured.NestedStringMap(hookObject.Object, "spec", "config", "central", "nodeSelector")
	if state != "Unmanaged" || namespace != "kube-ovn" || !reflect.DeepEqual(selector, map[string]string{"pool": "central"}) {
		t.Fatalf("cluster.spec overrides lost: state=%q namespace=%q selector=%v", state, namespace, selector)
	}

	noHooks, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", valuesPath, "--no-hooks")
	if err != nil {
		t.Fatalf("helm template --no-hooks failed: %v\n%s", err, noHooks)
	}
	for _, object := range decodeObjects(t, noHooks) {
		if object.GetKind() == "KubeOVNInstallation" || object.GetKind() == "Job" || object.GetKind() == "ConfigMap" {
			t.Fatalf("hook resource %s/%s rendered as a normal release resource", object.GetKind(), object.GetName())
		}
	}

	adoptPath := writeValues(t, `
cluster:
  create: true
  spec:
    config: null
    adoption:
      mode: Adopt
      releaseName: kube-ovn
      releaseNamespace: kube-system
`)
	adoptOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", adoptPath)
	if err != nil {
		t.Fatalf("adopt helm template failed: %v\n%s", err, adoptOut)
	}
	adoptObjects := decodeObjects(t, adoptOut)
	adoption := findObject(t, adoptObjects, "operator.kubeovn.io/v1alpha1", "KubeOVNInstallation", "cluster")
	adoptSpec, found, err := unstructured.NestedMap(adoption.Object, "spec")
	if err != nil || !found {
		t.Fatalf("adopt spec missing: %#v err=%v", adoption.Object, err)
	}
	if _, hasConfig := adoptSpec["config"]; hasConfig {
		t.Fatalf("adopt render unexpectedly contains config: %#v", adoptSpec)
	}
	if mode, _, _ := unstructured.NestedString(adoptSpec, "adoption", "mode"); mode != "Adopt" {
		t.Fatalf("adopt mode = %q", mode)
	}
}

func TestClusterCreateSkippedOnUpgrade(t *testing.T) {
	for _, tc := range []struct{ name, values string }{
		{"fresh", "cluster.create=true"},
		// Reusing Adopt values can restore the config key removed at install time.
		{"adopt", "cluster.create=true,cluster.spec.adoption.mode=Adopt,cluster.spec.adoption.releaseName=kube-ovn,cluster.spec.adoption.releaseNamespace=kube-system"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runHelm(t, "template", releaseName, chartDir, "--kube-version", "1.30.0", "--is-upgrade", "--set", tc.values)
			if err != nil {
				t.Fatalf("helm template --is-upgrade: %v\n%s", err, out)
			}
			objects := decodeObjects(t, out)
			findObject(t, objects, "apps/v1", "Deployment", releaseName)
			for _, object := range objects {
				if object.GetKind() == "KubeOVNInstallation" {
					t.Fatal("upgrade rendered the one-time Installation hook")
				}
			}
		})
	}
}

func TestClusterCreateValidation(t *testing.T) {
	cases := []struct {
		name   string
		values string
		want   string
	}{
		{
			name:   "removed spec",
			values: "cluster:\n  create: true\n  spec: null\n",
			want:   "cluster.spec is required when cluster.create is true",
		},
		{
			name:   "non-object spec",
			values: "cluster:\n  create: true\n  spec: invalid\n",
			want:   "cluster.spec must be an object when cluster.create is true",
		},
		{
			name:   "fresh without config",
			values: "cluster:\n  create: true\n  spec:\n    config: null\n",
			want:   "spec.config is required for a fresh or committed installation",
		},
		{
			name:   "fresh with non-object config",
			values: "cluster:\n  create: true\n  spec:\n    config: invalid\n",
			want:   "spec.config must be an object",
		},
		{
			name:   "adopt inherits fresh defaults unless explicitly removed",
			values: "cluster:\n  create: true\n  spec:\n    adoption: {mode: Adopt, releaseName: kube-ovn, releaseNamespace: kube-system}\n",
			want:   "cluster.spec.config=null",
		},
		{
			name: "adopt with config",
			values: `
cluster:
  create: true
  spec:
    adoption:
      mode: Adopt
      releaseName: kube-ovn
      releaseNamespace: kube-system
    config: {}
`,
			want: "ConfigImportRequired",
		},
		{
			name: "adopt without release name",
			values: `
cluster:
  create: true
  spec:
    config: null
    adoption:
      mode: Adopt
      releaseNamespace: kube-system
`,
			want: "adoption requires spec.adoption.releaseName and releaseNamespace",
		},
		{
			name: "unsupported adoption mode",
			values: `
cluster:
  create: true
  spec:
    adoption:
      mode: Auto
    config: {}
`,
			want: `unsupported spec.adoption.mode "Auto"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeValues(t, tc.values)
			out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0", "-f", path)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("expected failure containing %q, err=%v output=%s", tc.want, err, out)
			}
		})
	}
}

func TestNoSelfHostedWebhookOrInitArtifacts(t *testing.T) {
	for _, name := range []string{"webhook-service.yaml", "webhook-tls.yaml"} {
		if _, err := os.Stat(filepath.Join(chartDir, "templates", name)); !os.IsNotExist(err) {
			t.Fatalf("obsolete template %s must be removed (stat error %v)", name, err)
		}
	}
	entries, err := os.ReadDir(filepath.Join(chartDir, "templates"))
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"ValidatingWebhookConfiguration",
		"kind: Job",
		"cluster-init",
		"init --file",
		"--webhook-",
		"/etc/webhook",
		"webhook-certs",
		"genCA",
		"genSignedCert",
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == "admission-policy.yaml" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(chartDir, "templates", entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		for _, token := range forbidden {
			if strings.Contains(string(data), token) {
				t.Errorf("template %s still contains self-hosted webhook or init artifact %q", entry.Name(), token)
			}
		}
	}
	clusterCreate, err := os.ReadFile(filepath.Join(chartDir, "templates", "cluster-create.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(clusterCreate), "lookup") {
		t.Error("cluster-create.yaml must use lookup to guard an existing Installation")
	}
	if strings.Contains(string(clusterCreate), "before-hook-creation") {
		t.Error("cluster-create.yaml must not use Helm's default before-hook-creation deletion")
	}
}

func TestFixedServiceAccountAcrossReleaseNames(t *testing.T) {
	out, err := runHelm(t, "template", "operator", chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0")
	if err != nil {
		t.Fatalf("helm template with alternate release name failed: %v\n%s", err, out)
	}
	objects := decodeObjects(t, out)
	findObject(t, objects, "v1", "ServiceAccount", "kube-ovn-operator")
	depObject := findObject(t, objects, "apps/v1", "Deployment", "operator-kube-ovn-operator")
	var dep appsv1.Deployment
	decodeObject(t, depObject, &dep)
	if dep.Spec.Template.Spec.ServiceAccountName != "kube-ovn-operator" {
		t.Fatalf("alternate release name changed the Operator identity: %q", dep.Spec.Template.Spec.ServiceAccountName)
	}
	eventsRoleName := "operator-kube-ovn-operator-events"
	eventsRoleObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "Role", eventsRoleName)
	var eventsRole rbacv1.Role
	decodeObject(t, eventsRoleObject, &eventsRole)
	assertEventsRole(t, &eventsRole)
	eventsRoleBindingObject := findObject(t, objects, "rbac.authorization.k8s.io/v1", "RoleBinding", eventsRoleName)
	var eventsRoleBinding rbacv1.RoleBinding
	decodeObject(t, eventsRoleBindingObject, &eventsRoleBinding)
	if eventsRoleBinding.RoleRef.Kind != "Role" || eventsRoleBinding.RoleRef.Name != eventsRoleName ||
		len(eventsRoleBinding.Subjects) != 1 || eventsRoleBinding.Subjects[0].Name != "kube-ovn-operator" || eventsRoleBinding.Subjects[0].Namespace != releaseNS {
		t.Fatalf("unexpected alternate-release events RoleBinding: %#v", eventsRoleBinding)
	}
	for _, object := range objects {
		if object.GetKind() == "Service" || object.GetKind() == "Secret" || object.GetKind() == "ValidatingWebhookConfiguration" {
			t.Fatalf("render unexpectedly contains %s/%s", object.GetKind(), object.GetName())
		}
	}
}

func TestKubeVersionContract(t *testing.T) {
	chartYAML, err := os.ReadFile(filepath.Join(chartDir, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(chartYAML), `kubeVersion: ">=1.30.0-0"`) {
		t.Fatal("Chart.yaml must require Kubernetes >=1.30.0-0")
	}
	if out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0"); err != nil {
		t.Fatalf("Kubernetes 1.30 must be accepted: %v\n%s", err, out)
	}
	if out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.29.0"); err == nil || !strings.Contains(out, ">=1.30.0-0") {
		t.Fatalf("Kubernetes 1.29 must be rejected, err=%v output=%s", err, out)
	}
	if out, err := runHelm(t, "lint", chartDir, "--kube-version", "1.30.0"); err != nil {
		t.Fatalf("helm lint with Kubernetes 1.30 failed: %v\n%s", err, out)
	}
}

func TestHelmLint(t *testing.T) {
	if out, err := runHelm(t, "lint", chartDir, "--kube-version", "1.30.0"); err != nil {
		t.Fatalf("helm lint failed: %v\n%s", err, out)
	}
	valuesPath := writeValues(t, `
operator:
  nodeSelector:
    kubernetes.io/os: linux
  strategy:
    type: Recreate
cluster:
  create: true
  spec:
    config:
      namespace: kube-ovn
`)
	if out, err := runHelm(t, "lint", chartDir, "--kube-version", "1.30.0", "-f", valuesPath); err != nil {
		t.Fatalf("helm lint with overrides failed: %v\n%s", err, out)
	}
}

func assertOperatorServiceAccount(t *testing.T, obj *unstructured.Unstructured) {
	t.Helper()
	if obj.GetNamespace() != releaseNS {
		t.Fatalf("Operator ServiceAccount namespace = %q, want %q", obj.GetNamespace(), releaseNS)
	}
	if obj.Object["automountServiceAccountToken"] != false {
		t.Error("Operator ServiceAccount must disable automatic token mounting by default")
	}
}

func assertOperatorDeployment(t *testing.T, dep *appsv1.Deployment, namespace string) {
	t.Helper()
	if dep.Namespace != namespace || dep.Spec.Replicas == nil || *dep.Spec.Replicas != 2 {
		t.Fatalf("unexpected Operator Deployment identity/replicas: ns=%s replicas=%v", dep.Namespace, dep.Spec.Replicas)
	}
	if dep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		t.Fatalf("default strategy type = %q, want RollingUpdate", dep.Spec.Strategy.Type)
	}
	assertRollingUpdateLimits(t, dep.Spec.Strategy.RollingUpdate, 0, 1)
	podSpec := dep.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || !*podSpec.AutomountServiceAccountToken {
		t.Error("Operator Pod must explicitly request its ServiceAccount token")
	}
	if !podSpec.HostNetwork || podSpec.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("Operator must be host-networked before CNI: hostNetwork=%v dns=%s", podSpec.HostNetwork, podSpec.DNSPolicy)
	}
	if podSpec.PriorityClassName != "system-cluster-critical" || podSpec.ServiceAccountName != "kube-ovn-operator" {
		t.Fatalf("unexpected scheduling identity: priority=%q serviceAccount=%q", podSpec.PriorityClassName, podSpec.ServiceAccountName)
	}
	if !reflect.DeepEqual(podSpec.NodeSelector, map[string]string{"kubernetes.io/os": "linux"}) {
		t.Fatalf("unexpected default node selector: %#v", podSpec.NodeSelector)
	}
	assertDefaultTolerations(t, podSpec.Tolerations)
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.SeccompProfile == nil || podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("unexpected pod security context: %#v", podSpec.SecurityContext)
	}
	if len(podSpec.Volumes) != 0 {
		t.Fatalf("Operator must not mount admission TLS volumes: %#v", podSpec.Volumes)
	}
	if dep.Spec.Template.Labels["app.kubernetes.io/component"] != "operator" {
		t.Fatalf("unexpected Operator pod labels: %#v", dep.Spec.Template.Labels)
	}
	container := findContainer(t, podSpec.Containers, "operator")
	assertOperatorProbes(t, container, 8081)
	if len(container.VolumeMounts) != 0 {
		t.Fatalf("Operator must not mount admission TLS certificates: %#v", container.VolumeMounts)
	}
	if container.SecurityContext == nil || container.SecurityContext.RunAsNonRoot == nil || !*container.SecurityContext.RunAsNonRoot ||
		container.SecurityContext.ReadOnlyRootFilesystem == nil || !*container.SecurityContext.ReadOnlyRootFilesystem ||
		container.SecurityContext.AllowPrivilegeEscalation == nil || *container.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("unexpected container security context: %#v", container.SecurityContext)
	}
}

func assertOperatorProbes(t *testing.T, container corev1.Container, port int32) {
	t.Helper()
	expectedArgs := []string{
		"--namespace=$(POD_NAMESPACE)",
		fmt.Sprintf("--health-probe-bind-address=[$(POD_IP)]:%d", port),
		"--leader-elect=true",
	}
	if !reflect.DeepEqual(container.Args, expectedArgs) {
		t.Fatalf("unexpected Operator args: %#v", container.Args)
	}
	fields := map[string]string{}
	for _, env := range container.Env {
		if env.ValueFrom != nil && env.ValueFrom.FieldRef != nil {
			fields[env.Name] = env.ValueFrom.FieldRef.FieldPath
		}
	}
	if fields["POD_NAMESPACE"] != "metadata.namespace" || fields["POD_IP"] != "status.podIP" {
		t.Fatalf("unexpected Downward API fields: %v", fields)
	}
	// Kubelet expands POD_IP before the Go listener parses the address.
	for _, ip := range []string{"192.0.2.1", "2001:db8::1"} {
		address := strings.ReplaceAll(strings.TrimPrefix(container.Args[1], "--health-probe-bind-address="), "$(POD_IP)", ip)
		addr, err := net.ResolveTCPAddr("tcp", address)
		if err != nil || addr.IP.String() != ip || addr.Port != int(port) {
			t.Fatalf("unexpected health listener for %s: %v, err=%v", ip, addr, err)
		}
	}
	if len(container.Ports) != 1 || container.Ports[0].Name != "health" || container.Ports[0].ContainerPort != port || container.Ports[0].Protocol != corev1.ProtocolTCP {
		t.Fatalf("expected only the health port, got %#v", container.Ports)
	}
	for path, probe := range map[string]*corev1.Probe{"/healthz": container.LivenessProbe, "/readyz": container.ReadinessProbe} {
		if probe == nil || probe.HTTPGet == nil || probe.HTTPGet.Host != "" || probe.HTTPGet.Path != path || probe.HTTPGet.Port != intstr.FromString("health") {
			t.Fatalf("expected %s on the Pod IP and named health port, got %#v", path, probe)
		}
	}
}

func assertDefaultTolerations(t *testing.T, tolerations []corev1.Toleration) {
	t.Helper()
	var want []corev1.Toleration
	for _, key := range []string{
		"node.kubernetes.io/not-ready",
		"node.kubernetes.io/network-unavailable",
		"node-role.kubernetes.io/control-plane",
		"node-role.kubernetes.io/master",
		"CriticalAddonsOnly",
	} {
		want = append(want, corev1.Toleration{
			Key: key, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
	}
	if !reflect.DeepEqual(tolerations, want) {
		t.Fatalf("default tolerations = %#v, want %#v", tolerations, want)
	}
}

func assertRollingUpdateLimits(t *testing.T, limits *appsv1.RollingUpdateDeployment, maxSurge, maxUnavailable int32) {
	t.Helper()
	if limits == nil {
		t.Fatal("RollingUpdate limits are missing")
	}
	if limits.MaxSurge.Type != intstr.Int || limits.MaxSurge.IntVal != maxSurge ||
		limits.MaxUnavailable.Type != intstr.Int || limits.MaxUnavailable.IntVal != maxUnavailable {
		t.Fatalf("rollingUpdate limits = maxSurge:%#v maxUnavailable:%#v, want integers %d/%d", limits.MaxSurge, limits.MaxUnavailable, maxSurge, maxUnavailable)
	}
}

func assertOperatorRBAC(t *testing.T, role *rbacv1.ClusterRole) {
	t.Helper()
	for _, rule := range role.Rules {
		for _, values := range [][]string{rule.APIGroups, rule.Resources, rule.Verbs} {
			for _, value := range values {
				if value == "*" {
					t.Errorf("ClusterRole must not use wildcard permissions: %#v", rule)
				}
			}
		}
	}
	required := []struct {
		group, resource, verb string
	}{
		{"discovery.k8s.io", "endpointslices", "watch"},
		{"", "pods/exec", "create"},
		{"", "pods", "patch"},
		{"", "nodes", "patch"},
		{"coordination.k8s.io", "leases", "update"},
		{"apiextensions.k8s.io", "customresourcedefinitions", "create"},
		{"rbac.authorization.k8s.io", "clusterroles", "update"},
		{"rbac.authorization.k8s.io", "clusterroles", "escalate"},
		{"apps", "deployments", "patch"},
		{"apps", "daemonsets", "create"},
		{"apps", "replicasets", "list"},
		{"batch", "jobs", "list"},
		{"kubeovn.io", "vpcs", "get"},
		{"kubeovn.io", "subnets", "watch"},
		{"operator.kubeovn.io", "kubeovninstallations", "update"},
		{"operator.kubeovn.io", "kubeovninstallations/status", "update"},
		{"operator.kubeovn.io", "ovncentralmembers", "create"},
		{"operator.kubeovn.io", "ovncentralmembers", "delete"},
		{"operator.kubeovn.io", "ovncentralmembers/status", "update"},
		{"", "configmaps", "update"},
		{"", "configmaps", "delete"},
		{"", "secrets", "create"},
		{"", "secrets", "get"},
		{"", "serviceaccounts", "patch"},
		{"", "services", "delete"},
	}
	for _, item := range required {
		if !roleAllows(role, item.group, item.resource, item.verb) {
			t.Errorf("ClusterRole lacks %s/%s %s", item.group, item.resource, item.verb)
		}
	}
	forbidden := []struct {
		group, resource, verb string
	}{
		{"operator.kubeovn.io", "kubeovninstallations", "create"},
		{"operator.kubeovn.io", "kubeovninstallations", "delete"},
		{"admissionregistration.k8s.io", "validatingadmissionpolicies", "update"},
		{"admissionregistration.k8s.io", "validatingadmissionpolicies", "delete"},
		{"admissionregistration.k8s.io", "validatingadmissionpolicybindings", "create"},
		{"", "pods/log", "get"},
		{"", "endpoints", "get"},
		{"", "events", "create"},
		{"", "events", "patch"},
		{"", "events", "update"},
		{"apps", "statefulsets", "create"},
		{"apps", "deployments/scale", "update"},
		{"batch", "jobs", "create"},
		{"batch", "jobs", "delete"},
		{"batch", "jobs/status", "update"},
	}
	for _, item := range forbidden {
		if roleAllows(role, item.group, item.resource, item.verb) {
			t.Errorf("ClusterRole unexpectedly permits %s/%s %s", item.group, item.resource, item.verb)
		}
	}
	assertAdmissionPolicyReadOnlyRBAC(t, role)
}

func assertEventsRole(t *testing.T, role *rbacv1.Role) {
	t.Helper()
	if role.Namespace == "" || len(role.Rules) != 1 {
		t.Fatalf("events Role must have one namespaced rule, got %#v", role)
	}
	rule := role.Rules[0]
	if len(rule.APIGroups) != 1 || rule.APIGroups[0] != "" ||
		len(rule.Resources) != 1 || rule.Resources[0] != "events" ||
		len(rule.ResourceNames) != 0 ||
		len(rule.Verbs) != 2 || !matches(rule.Verbs, "create", false) || !matches(rule.Verbs, "patch", false) {
		t.Fatalf("events Role must only allow create and patch on core events: %#v", rule)
	}
}

func assertAdmissionPolicyReadOnlyRBAC(t *testing.T, role *rbacv1.ClusterRole) {
	t.Helper()
	wantNames := []string{
		"kube-ovn-operator-installation",
		"kube-ovn-operator-member",
		"kube-ovn-operator-member-delete",
		"kube-ovn-operator-status",
		"kube-ovn-operator-network-warning",
	}
	allowedNames := map[string]bool{}
	for _, name := range wantNames {
		allowedNames[name] = true
	}
	resources := []string{"validatingadmissionpolicies", "validatingadmissionpolicybindings"}
	found := map[string]bool{}
	for _, rule := range role.Rules {
		if !matches(rule.APIGroups, "admissionregistration.k8s.io", false) {
			continue
		}
		for _, resource := range resources {
			if !matches(rule.Resources, resource, false) {
				continue
			}
			found[resource] = true
			if len(rule.Verbs) != 1 || rule.Verbs[0] != "get" {
				t.Errorf("admission policy rule for %s must be get-only: %#v", resource, rule)
			}
			if len(rule.ResourceNames) != len(wantNames) {
				t.Errorf("admission policy rule for %s must name exactly the five readiness policies: %#v", resource, rule)
				continue
			}
			for _, name := range rule.ResourceNames {
				if !allowedNames[name] {
					t.Errorf("admission policy rule for %s names unexpected object %q", resource, name)
				}
			}
			for _, name := range wantNames {
				if !matches(rule.ResourceNames, name, false) {
					t.Errorf("admission policy rule for %s does not name %q", resource, name)
				}
			}
		}
	}
	for _, resource := range resources {
		if !found[resource] {
			t.Errorf("ClusterRole lacks read-only %s access for readiness", resource)
		}
	}
}

func roleAllows(role *rbacv1.ClusterRole, group, resource, verb string) bool {
	for _, rule := range role.Rules {
		if !matches(rule.APIGroups, group, false) || !matches(rule.Resources, resource, true) || !matches(rule.Verbs, verb, false) {
			continue
		}
		return true
	}
	return false
}

func matches(values []string, want string, allowAll bool) bool {
	for _, value := range values {
		if value == want || (allowAll && value == "*") {
			return true
		}
	}
	return false
}

func decodeDeployment(t *testing.T, rendered string) *appsv1.Deployment {
	t.Helper()
	object := findObject(t, decodeObjects(t, rendered), "apps/v1", "Deployment", releaseName)
	var dep appsv1.Deployment
	decodeObject(t, object, &dep)
	return &dep
}

func findContainer(t *testing.T, containers []corev1.Container, name string) corev1.Container {
	t.Helper()
	for _, container := range containers {
		if container.Name == name {
			return container
		}
	}
	t.Fatalf("container %q not found", name)
	return corev1.Container{}
}

func decodeObjects(t *testing.T, document string) []*unstructured.Unstructured {
	t.Helper()
	decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(document), 64*1024)
	var objects []*unstructured.Unstructured
	for {
		raw := map[string]interface{}{}
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered YAML: %v", err)
		}
		if len(raw) == 0 {
			continue
		}
		objects = append(objects, &unstructured.Unstructured{Object: raw})
	}
	return objects
}

func findObject(t *testing.T, objects []*unstructured.Unstructured, apiVersion, kind, name string) *unstructured.Unstructured {
	t.Helper()
	for _, object := range objects {
		if object.GetAPIVersion() == apiVersion && object.GetKind() == kind && object.GetName() == name {
			return object
		}
	}
	t.Fatalf("rendered object %s %s/%s not found", apiVersion, kind, name)
	return nil
}

func decodeObject(t *testing.T, object *unstructured.Unstructured, target interface{}) {
	t.Helper()
	encoded, err := json.Marshal(object.Object)
	if err != nil {
		t.Fatalf("marshal %s/%s: %v", object.GetKind(), object.GetName(), err)
	}
	if err := json.Unmarshal(encoded, target); err != nil {
		t.Fatalf("decode %s/%s: %v", object.GetKind(), object.GetName(), err)
	}
}

func writeValues(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func runHelm(t *testing.T, args ...string) (string, error) {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		helm = "/opt/homebrew/bin/helm"
		if _, statErr := os.Stat(helm); statErr != nil {
			t.Skip("helm is not available")
		}
	}
	command := exec.Command(helm, args...)
	output, err := command.CombinedOutput()
	return string(output), err
}
