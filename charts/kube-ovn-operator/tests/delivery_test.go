package chart_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

const (
	deliveryRepoRoot        = "../../.."
	deliveryCustomNamespace = "custom-operators"
	deliveryOperatorSA      = "kube-ovn-operator"
)

func deliveryMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestDeliveryCRDParity(t *testing.T) {
	var concatenated []byte
	for _, plural := range []string{"kubeovninstallations", "ovncentralmembers"} {
		got, err := os.ReadFile(filepath.Join(deliveryRepoRoot, "config", "crd", "bases", "operator.kubeovn.io_"+plural+".yaml"))
		deliveryMust(t, err)
		want, err := os.ReadFile(filepath.Join(chartDir, "crds", plural+".operator.kubeovn.io.yaml"))
		deliveryMust(t, err)
		if string(got) != string(want) {
			t.Errorf("config/crd/bases %s CRD differs from Chart CRD", plural)
		}
		concatenated = append(concatenated, want...)
	}
	objects := decodeObjects(t, string(concatenated))
	if len(objects) != 2 {
		t.Fatalf("concatenated CRDs decoded %d objects, want 2", len(objects))
	}
	for _, name := range []string{"kubeovninstallations.operator.kubeovn.io", "ovncentralmembers.operator.kubeovn.io"} {
		findObject(t, objects, "apiextensions.k8s.io/v1", "CustomResourceDefinition", name)
	}
}

func deliveryAssertOLMPolicies(t *testing.T, chartDocument, olmDocument string) {
	t.Helper()
	chartObjects, olmObjects := decodeObjects(t, chartDocument), decodeObjects(t, olmDocument)
	if len(chartObjects) != 2*len(admissionPolicyNames) || len(olmObjects) != 2*len(admissionPolicyNames) {
		t.Fatalf("got %d Chart and %d OLM admission objects, want %d each", len(chartObjects), len(olmObjects), 2*len(admissionPolicyNames))
	}
	for _, name := range admissionPolicyNames {
		for _, kind := range []string{"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"} {
			want := findObject(t, chartObjects, admissionPolicyAPIVersion, kind, name)
			got := findObject(t, olmObjects, admissionPolicyAPIVersion, kind, name)
			if !reflect.DeepEqual(got.Object["spec"], want.Object["spec"]) {
				t.Errorf("%s %s spec differs from Helm render", kind, name)
			}
			labels, annotations := got.GetLabels(), got.GetAnnotations()
			if labels["helm.sh/chart"] != "" || labels["app.kubernetes.io/managed-by"] == "Helm" ||
				annotations["helm.sh/resource-policy"] != "" || annotations["meta.helm.sh/release-name"] != "" ||
				annotations["meta.helm.sh/release-namespace"] != "" {
				t.Errorf("%s %s carries Helm markers: labels=%v annotations=%v", kind, name, labels, annotations)
			}
		}
	}
}

func deliveryChartPolicies(t *testing.T, namespace string) string {
	t.Helper()
	rendered, err := runHelm(t, "template", releaseName, chartDir,
		"--namespace", namespace, "--kube-version", "1.30.0", "--show-only", "templates/admission-policy.yaml")
	if err != nil {
		t.Fatalf("render Chart admission policies in %s: %v\n%s", namespace, err, rendered)
	}
	return rendered
}

func deliveryRenderPrerequisites(t *testing.T, args ...string) (string, error) {
	t.Helper()
	script := filepath.Join(deliveryRepoRoot, "hack", "olm", "render-prerequisites.sh")
	output, err := exec.Command("bash", append([]string{script}, args...)...).CombinedOutput()
	return string(output), err
}

func TestDeliveryOLMAdmissionParity(t *testing.T) {
	source, err := os.ReadFile(filepath.Join(deliveryRepoRoot, "config", "olm", "prerequisites.yaml"))
	deliveryMust(t, err)
	deliveryAssertOLMPolicies(t, deliveryChartPolicies(t, releaseNS), string(source))
	scripted, err := deliveryRenderPrerequisites(t, deliveryCustomNamespace)
	deliveryMust(t, err)
	deliveryAssertOLMPolicies(t, deliveryChartPolicies(t, deliveryCustomNamespace), scripted)
	for _, args := range [][]string{{}, {releaseNS, "extra"}, {"Bad_NS"}, {strings.Repeat("a", 64)}} {
		output, err := deliveryRenderPrerequisites(t, args...)
		if err == nil || !strings.Contains(output, "error:") {
			t.Errorf("render prerequisites accepted %q: err=%v output=%s", args, err, output)
		}
	}
}

type deliveryPermission struct {
	Rules              []rbacv1.PolicyRule `json:"rules"`
	ServiceAccountName string              `json:"serviceAccountName"`
}

type deliveryInstallSpec struct {
	ClusterPermissions []deliveryPermission `json:"clusterPermissions"`
	Permissions        []deliveryPermission `json:"permissions"`
	Deployments        []struct {
		Name string                `json:"name"`
		Spec appsv1.DeploymentSpec `json:"spec"`
	} `json:"deployments"`
}

func TestDeliveryCSVParity(t *testing.T) {
	rendered, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--kube-version", "1.30.0")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, rendered)
	}
	objects := decodeObjects(t, rendered)
	var clusterRole rbacv1.ClusterRole
	decodeObject(t, findObject(t, objects, "rbac.authorization.k8s.io/v1", "ClusterRole", releaseName), &clusterRole)
	var role rbacv1.Role
	decodeObject(t, findObject(t, objects, "rbac.authorization.k8s.io/v1", "Role", releaseName+"-events"), &role)
	deployment := decodeDeployment(t, rendered)
	csvData, err := os.ReadFile(filepath.Join(deliveryRepoRoot, "bundle", "manifests", "kube-ovn-operator.clusterserviceversion.yaml"))
	deliveryMust(t, err)
	csvObjects := decodeObjects(t, string(csvData))
	if len(csvObjects) != 1 {
		t.Fatalf("expected one generated CSV, got %d", len(csvObjects))
	}
	annotations := csvObjects[0].GetAnnotations()
	if ns := annotations["operatorframework.io/suggested-namespace"]; ns != releaseNS {
		t.Errorf("CSV suggested namespace = %q, want %q", ns, releaseNS)
	}
	var examples []*unstructured.Unstructured
	deliveryMust(t, json.Unmarshal([]byte(annotations["alm-examples"]), &examples))
	installation := findObject(t, examples, "operator.kubeovn.io/v1alpha1", "KubeOVNInstallation", "cluster")
	ns, _, err := unstructured.NestedString(installation.Object, "spec", "config", "namespace")
	if err != nil || ns != "kube-system" {
		t.Errorf("CSV example workload namespace = %q, want kube-system, err=%v", ns, err)
	}
	install, found, err := unstructured.NestedMap(csvObjects[0].Object, "spec", "install", "spec")
	if err != nil || !found {
		t.Fatalf("read CSV install.spec: found=%v err=%v", found, err)
	}
	var csvInstall deliveryInstallSpec
	decodeObject(t, &unstructured.Unstructured{Object: install}, &csvInstall)
	if !reflect.DeepEqual(csvInstall.ClusterPermissions, []deliveryPermission{{
		Rules: clusterRole.Rules, ServiceAccountName: deliveryOperatorSA,
	}}) {
		t.Error("CSV clusterPermissions differ from Helm ClusterRole")
	}
	if !reflect.DeepEqual(csvInstall.Permissions, []deliveryPermission{{
		Rules: role.Rules, ServiceAccountName: deliveryOperatorSA,
	}}) {
		t.Error("CSV permissions differ from Helm events Role")
	}
	if len(csvInstall.Deployments) != 1 || csvInstall.Deployments[0].Name != releaseName {
		t.Fatalf("expected generated CSV deployment %s", releaseName)
	}
	csvDeployment := csvInstall.Deployments[0].Spec
	csvPod := csvDeployment.Template.Spec
	helmPod := deployment.Spec.Template.Spec
	manifest, err := release.Load(filepath.Join(deliveryRepoRoot, "config", "kube-ovn", "release.json"))
	deliveryMust(t, err)
	manager, err := os.ReadFile(filepath.Join(deliveryRepoRoot, "config", "manager", "manager.yaml"))
	deliveryMust(t, err)
	account, err := os.ReadFile(filepath.Join(deliveryRepoRoot, "config", "rbac", "service_account.yaml"))
	deliveryMust(t, err)
	assertOperatorServiceAccount(t, findObject(t, decodeObjects(t, string(account)), "v1", "ServiceAccount", deliveryOperatorSA))
	wantImage := "docker.io/kubeovn/operator:" + manifest.OperatorVersion
	managerPod := decodeDeployment(t, string(manager)).Spec.Template.Spec
	if managerPod.AutomountServiceAccountToken == nil || !*managerPod.AutomountServiceAccountToken ||
		csvPod.AutomountServiceAccountToken == nil || !*csvPod.AutomountServiceAccountToken {
		t.Error("manager and generated CSV Pods must explicitly request the ServiceAccount token")
	}
	assertOperatorProbes(t, findContainer(t, managerPod.Containers, "operator"), 8081)
	assertOperatorProbes(t, findContainer(t, csvPod.Containers, "operator"), 8081)
	for source, image := range map[string]string{
		"Helm": findContainer(t, helmPod.Containers, "operator").Image,
		"OLM":  findContainer(t, managerPod.Containers, "operator").Image,
	} {
		if image != wantImage {
			t.Errorf("%s default image = %q, want %q", source, image, wantImage)
		}
	}
	// Bundle builds may override the default image, but both CSV references must agree.
	if image := findContainer(t, csvPod.Containers, "operator").Image; image != annotations["containerImage"] {
		t.Errorf("CSV deployment image %q differs from containerImage %q", image, annotations["containerImage"])
	}
	if !reflect.DeepEqual(csvDeployment.Selector, deployment.Spec.Selector) ||
		!reflect.DeepEqual(csvDeployment.Strategy, deployment.Spec.Strategy) ||
		csvPod.ServiceAccountName != helmPod.ServiceAccountName ||
		csvPod.HostNetwork != helmPod.HostNetwork ||
		!reflect.DeepEqual(csvPod.NodeSelector, helmPod.NodeSelector) ||
		!reflect.DeepEqual(csvPod.Tolerations, helmPod.Tolerations) {
		t.Error("CSV deployment differs from Helm render")
	}
	assertDefaultTolerations(t, csvPod.Tolerations)
}
