package chart_test

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

const (
	chartDir    = ".."
	releaseName = "kube-ovn-operator"
	releaseNS   = "kube-ovn-system"
)

var expectedArgs = []string{
	"--namespace=$(POD_NAMESPACE)",
	"--webhook-cert-dir=/etc/webhook",
	"--webhook-port=9443",
	"--health-probe-bind-address=:8081",
	"--leader-elect=true",
	"--bundle=/etc/kube-ovn-operator/bundle.json",
}

func TestFrozenCRDsMatchSpec(t *testing.T) {
	expected := map[string]string{
		"kubeovninstallations.operator.kubeovn.io.yaml": "8657e8e59de51664fecd29bdaced9d550701899368fdd02d131bc8739af04ad3",
		"ovncentralmembers.operator.kubeovn.io.yaml":    "7747c0c057f68531c07ed9f1d546dd590acef63e435a84c0160c67f943192c18",
	}
	entries, err := os.ReadDir(filepath.Join(chartDir, "crds"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(expected) {
		t.Fatalf("expected %d bundled CRDs, got %d", len(expected), len(entries))
	}
	for name, want := range expected {
		data, err := os.ReadFile(filepath.Join(chartDir, "crds", name))
		if err != nil {
			t.Fatal(err)
		}
		got := sha256.Sum256(data)
		if hex.EncodeToString(got[:]) != want {
			t.Errorf("%s differs from the frozen reference CRD", name)
		}
	}
}

func TestDefaultManagementPlaneRender(t *testing.T) {
	out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "--include-crds")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	objects := decodeObjects(t, out)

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
	for _, object := range objects {
		switch object.GetKind() {
		case "KubeOVNInstallation", "OVNCentralMember", "DaemonSet", "Job", "StatefulSet":
			t.Errorf("management-only default render unexpectedly contains %s/%s", object.GetKind(), object.GetName())
		case "Deployment":
			deploymentCount++
		case "ConfigMap":
			t.Errorf("default render unexpectedly contains ConfigMap/%s", object.GetName())
		}
	}
	if deploymentCount != 1 {
		t.Fatalf("expected only the Operator Deployment, got %d Deployments", deploymentCount)
	}

	depObject := findObject(t, objects, "apps/v1", "Deployment", releaseName)
	var dep appsv1.Deployment
	decodeObject(t, depObject, &dep)
	assertOperatorDeployment(t, &dep, releaseNS)

	svcObject := findObject(t, objects, "v1", "Service", releaseName+"-webhook")
	var svc corev1.Service
	decodeObject(t, svcObject, &svc)
	if svc.Namespace != releaseNS || len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 443 || svc.Spec.Ports[0].TargetPort.String() != "webhook" {
		t.Fatalf("unexpected webhook Service: %#v", svc.Spec)
	}
	for key, value := range dep.Spec.Selector.MatchLabels {
		if svc.Spec.Selector[key] != value {
			t.Errorf("webhook Service selector %s=%q does not match Deployment", key, svc.Spec.Selector[key])
		}
	}

	secretObject := findObject(t, objects, "v1", "Secret", releaseName+"-webhook-cert")
	var secret corev1.Secret
	decodeObject(t, secretObject, &secret)
	if secret.Namespace != releaseNS || secret.Type != corev1.SecretTypeTLS {
		t.Fatalf("unexpected admission TLS Secret type %q in %q", secret.Type, secret.Namespace)
	}
	for _, key := range []string{"ca.crt", "tls.crt", "tls.key"} {
		if len(secret.Data[key]) == 0 {
			t.Fatalf("admission TLS Secret missing %s", key)
		}
	}
	assertAdmissionCertificate(t, &secret, releaseName+"-webhook", releaseNS)

	webhookObject := findObject(t, objects, "admissionregistration.k8s.io/v1", "ValidatingWebhookConfiguration", releaseName+"-validating")
	var webhooks admissionregistrationv1.ValidatingWebhookConfiguration
	decodeObject(t, webhookObject, &webhooks)
	if len(webhooks.Webhooks) != 3 {
		t.Fatalf("expected three validating webhooks, got %d", len(webhooks.Webhooks))
	}
	byPath := make(map[string]admissionregistrationv1.ValidatingWebhook)
	for _, webhook := range webhooks.Webhooks {
		if webhook.ClientConfig.Service == nil {
			t.Fatalf("webhook %s has no Service client config", webhook.Name)
		}
		if webhook.ClientConfig.Service.Path == nil {
			t.Fatalf("webhook %s has no path", webhook.Name)
		}
		byPath[*webhook.ClientConfig.Service.Path] = webhook
		assertFailClosedWebhook(t, webhook, releaseName+"-webhook", releaseNS, secret.Data["ca.crt"])
	}
	assertWebhookRules(t, byPath)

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
}

func TestOperatorOverridesAndNativeStrategy(t *testing.T) {
	baseValues := `
operator:
  image:
    repository: example.test/custom/operator
    tag: v9.9.9
    pullPolicy: Always
  imagePullSecrets:
    - name: operator-pull
  nodeSelector:
    kubernetes.io/os: linux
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

	rollingOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", rollingPath)
	if err != nil {
		t.Fatalf("rolling helm template failed: %v\n%s", err, rollingOut)
	}
	recreateOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", recreatePath)
	if err != nil {
		t.Fatalf("recreate helm template failed: %v\n%s", err, recreateOut)
	}

	rollingDep := decodeDeployment(t, rollingOut)
	recreateDep := decodeDeployment(t, recreateOut)
	if recreateDep.Spec.Replicas == nil || *recreateDep.Spec.Replicas != 1 {
		t.Fatalf("Operator deployment must keep one replica: %#v", recreateDep.Spec.Replicas)
	}
	if recreateDep.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || recreateDep.Spec.Strategy.RollingUpdate != nil {
		t.Fatalf("Recreate must drop rollingUpdate, got %#v", recreateDep.Spec.Strategy)
	}
	if rollingDep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || rollingDep.Spec.Strategy.RollingUpdate == nil {
		t.Fatalf("RollingUpdate limits were not rendered: %#v", rollingDep.Spec.Strategy)
	}
	if rollingDep.Spec.Strategy.RollingUpdate.MaxSurge.IntVal != 1 || rollingDep.Spec.Strategy.RollingUpdate.MaxUnavailable.IntVal != 0 {
		t.Fatalf("unexpected rollingUpdate values: %#v", rollingDep.Spec.Strategy.RollingUpdate)
	}
	if !reflect.DeepEqual(rollingDep.Spec.Template, recreateDep.Spec.Template) {
		t.Fatal("changing only operator.strategy changed the Deployment Pod template")
	}

	podSpec := recreateDep.Spec.Template.Spec
	if podSpec.NodeSelector["kubernetes.io/os"] != "linux" || podSpec.NodeSelector["node-role.kubernetes.io/control-plane"] != "" {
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
	if !reflect.DeepEqual(container.Args, expectedArgs) {
		t.Fatalf("fixed Operator args changed: %#v", container.Args)
	}

	badPath := writeValues(t, "operator:\n  strategy:\n    type: Canary\n")
	badOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", badPath)
	if err == nil || !strings.Contains(badOut, "operator.strategy.type must be RollingUpdate or Recreate") {
		t.Fatalf("invalid strategy should fail clearly, err=%v output=%s", err, badOut)
	}
}

func TestClusterCreatePostInstallHook(t *testing.T) {
	valuesPath := writeValues(t, `
cluster:
  create: true
  spec:
    config:
      namespace: kube-ovn
      central:
        replicas: 3
        nodeSelector:
          kube-ovn/role: master
`)
	out, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", valuesPath)
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	if strings.Contains(out, "post-upgrade") {
		t.Fatal("cluster creation must not run on upgrade")
	}
	objects := decodeObjects(t, out)

	cmObject := findObject(t, objects, "v1", "ConfigMap", releaseName+"-cluster-init")
	var cm corev1.ConfigMap
	decodeObject(t, cmObject, &cm)
	if cm.Namespace != releaseNS || cm.Annotations["helm.sh/hook"] != "post-install" || !strings.Contains(cm.Annotations["helm.sh/hook-delete-policy"], "hook-succeeded") {
		t.Fatalf("unexpected singleton init ConfigMap metadata: %#v", cm.ObjectMeta)
	}
	installationObjects := decodeObjects(t, cm.Data["installation.yaml"])
	if len(installationObjects) != 1 {
		t.Fatalf("installation.yaml must contain one object, got %d", len(installationObjects))
	}
	installation := installationObjects[0]
	if installation.GetAPIVersion() != "operator.kubeovn.io/v1alpha1" || installation.GetKind() != "KubeOVNInstallation" || installation.GetName() != "cluster" {
		t.Fatalf("unexpected Installation identity: %s/%s %s", installation.GetAPIVersion(), installation.GetKind(), installation.GetName())
	}
	namespace, found, err := unstructured.NestedString(installation.Object, "spec", "config", "namespace")
	if err != nil || !found || namespace != "kube-ovn" {
		t.Fatalf("cluster.spec was not rendered fully: namespace=%q found=%v err=%v", namespace, found, err)
	}

	jobObject := findObject(t, objects, "batch/v1", "Job", releaseName+"-cluster-init")
	var job batchv1.Job
	decodeObject(t, jobObject, &job)
	if job.Namespace != releaseNS || job.Annotations["helm.sh/hook"] != "post-install" || !strings.Contains(job.Annotations["helm.sh/hook-delete-policy"], "hook-succeeded") {
		t.Fatalf("unexpected init Job metadata: %#v", job.ObjectMeta)
	}
	jobPod := job.Spec.Template.Spec
	if !jobPod.HostNetwork || jobPod.DNSPolicy != corev1.DNSClusterFirstWithHostNet || jobPod.PriorityClassName != "system-cluster-critical" {
		t.Fatalf("init Job must reach the API before CNI: hostNetwork=%v dns=%s priority=%s", jobPod.HostNetwork, jobPod.DNSPolicy, jobPod.PriorityClassName)
	}
	if jobPod.ServiceAccountName != "kube-ovn-operator" || len(jobPod.Containers) != 1 {
		t.Fatalf("unexpected init Job Pod spec: %#v", jobPod)
	}
	initContainer := jobPod.Containers[0]
	if len(initContainer.Command) != 0 || !reflect.DeepEqual(initContainer.Args, []string{"init", "--file=/etc/kube-ovn-operator/installation.yaml"}) {
		t.Fatalf("init Job must invoke only the binary subcommand: command=%#v args=%#v", initContainer.Command, initContainer.Args)
	}
	if len(jobPod.Volumes) != 1 || jobPod.Volumes[0].ConfigMap == nil || jobPod.Volumes[0].ConfigMap.Name != releaseName+"-cluster-init" {
		t.Fatalf("unexpected init Job volumes: %#v", jobPod.Volumes)
	}

	noHooks, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", valuesPath, "--no-hooks")
	if err != nil {
		t.Fatalf("helm template --no-hooks failed: %v\n%s", err, noHooks)
	}
	for _, object := range decodeObjects(t, noHooks) {
		if object.GetName() == releaseName+"-cluster-init" {
			t.Fatalf("hook resource %s/%s rendered as a normal release resource", object.GetKind(), object.GetName())
		}
	}

	emptyPath := writeValues(t, "cluster:\n  create: true\n")
	emptyOut, err := runHelm(t, "template", releaseName, chartDir, "--namespace", releaseNS, "-f", emptyPath)
	if err == nil || !strings.Contains(emptyOut, "cluster.spec is required when cluster.create is true") {
		t.Fatalf("empty cluster.spec should fail clearly, err=%v output=%s", err, emptyOut)
	}
}

func TestFixedServiceAccountAcrossReleaseNames(t *testing.T) {
	out, err := runHelm(t, "template", "operator", chartDir, "--namespace", releaseNS)
	if err != nil {
		t.Fatalf("helm template with alternate release name failed: %v\n%s", err, out)
	}
	objects := decodeObjects(t, out)
	findObject(t, objects, "v1", "ServiceAccount", "kube-ovn-operator")
	depObject := findObject(t, objects, "apps/v1", "Deployment", "operator-kube-ovn-operator")
	var dep appsv1.Deployment
	decodeObject(t, depObject, &dep)
	if dep.Spec.Template.Spec.ServiceAccountName != "kube-ovn-operator" {
		t.Fatalf("alternate release name changed the admission identity: %q", dep.Spec.Template.Spec.ServiceAccountName)
	}
}

func TestHelmLint(t *testing.T) {
	if out, err := runHelm(t, "lint", chartDir); err != nil {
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
	if out, err := runHelm(t, "lint", chartDir, "-f", valuesPath); err != nil {
		t.Fatalf("helm lint with overrides failed: %v\n%s", err, out)
	}
}

func assertOperatorDeployment(t *testing.T, dep *appsv1.Deployment, namespace string) {
	t.Helper()
	if dep.Namespace != namespace || dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("unexpected Operator Deployment identity/replicas: ns=%s replicas=%v", dep.Namespace, dep.Spec.Replicas)
	}
	if dep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || dep.Spec.Strategy.RollingUpdate != nil {
		t.Fatalf("default strategy should use native RollingUpdate defaults: %#v", dep.Spec.Strategy)
	}
	podSpec := dep.Spec.Template.Spec
	if !podSpec.HostNetwork || podSpec.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
		t.Fatalf("Operator must be host-networked before CNI: hostNetwork=%v dns=%s", podSpec.HostNetwork, podSpec.DNSPolicy)
	}
	if podSpec.PriorityClassName != "system-cluster-critical" || podSpec.ServiceAccountName != "kube-ovn-operator" {
		t.Fatalf("unexpected scheduling identity: priority=%q serviceAccount=%q", podSpec.PriorityClassName, podSpec.ServiceAccountName)
	}
	container := findContainer(t, podSpec.Containers, "operator")
	if !reflect.DeepEqual(container.Args, expectedArgs) {
		t.Fatalf("unexpected Operator args: %#v", container.Args)
	}
	foundNamespace := false
	for _, env := range container.Env {
		if env.Name == "POD_NAMESPACE" && env.ValueFrom != nil && env.ValueFrom.FieldRef != nil && env.ValueFrom.FieldRef.FieldPath == "metadata.namespace" {
			foundNamespace = true
		}
	}
	if !foundNamespace {
		t.Fatal("POD_NAMESPACE must come from metadata.namespace")
	}
	if container.LivenessProbe == nil || container.LivenessProbe.HTTPGet == nil || container.LivenessProbe.HTTPGet.Path != "/healthz" {
		t.Fatalf("unexpected liveness probe: %#v", container.LivenessProbe)
	}
	if container.ReadinessProbe == nil || container.ReadinessProbe.HTTPGet == nil || container.ReadinessProbe.HTTPGet.Path != "/readyz" {
		t.Fatalf("unexpected readiness probe: %#v", container.ReadinessProbe)
	}
	if len(container.Ports) != 2 {
		t.Fatalf("expected webhook and health ports, got %#v", container.Ports)
	}
	mounted := false
	for _, mount := range container.VolumeMounts {
		if mount.Name == "webhook-certs" && mount.MountPath == "/etc/webhook" && mount.ReadOnly {
			mounted = true
		}
	}
	if !mounted {
		t.Fatalf("admission TLS volume is not mounted read-only at /etc/webhook: %#v", container.VolumeMounts)
	}
	if len(podSpec.Volumes) != 1 || podSpec.Volumes[0].Secret == nil || podSpec.Volumes[0].Secret.SecretName != releaseName+"-webhook-cert" {
		t.Fatalf("unexpected TLS volume: %#v", podSpec.Volumes)
	}
}

func assertAdmissionCertificate(t *testing.T, secret *corev1.Secret, serviceName, namespace string) {
	t.Helper()
	caBlock, _ := pem.Decode(secret.Data["ca.crt"])
	if caBlock == nil {
		t.Fatal("ca.crt is not PEM")
	}
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("parse CA: %v", err)
	}
	leafBlock, _ := pem.Decode(secret.Data["tls.crt"])
	if leafBlock == nil {
		t.Fatal("tls.crt is not PEM")
	}
	leaf, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("parse leaf certificate: %v", err)
	}
	if err := leaf.CheckSignatureFrom(ca); err != nil {
		t.Fatalf("leaf is not signed by ca.crt: %v", err)
	}
	host := serviceName + "." + namespace + ".svc"
	if err := leaf.VerifyHostname(host); err != nil {
		t.Fatalf("admission certificate does not cover %s: %v", host, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secret.Data["ca.crt"]) {
		t.Fatal("failed to build CA pool")
	}
}

func assertFailClosedWebhook(t *testing.T, webhook admissionregistrationv1.ValidatingWebhook, serviceName, namespace string, ca []byte) {
	t.Helper()
	service := webhook.ClientConfig.Service
	if service.Name != serviceName || service.Namespace != namespace || service.Port == nil || *service.Port != 443 {
		t.Fatalf("unexpected webhook Service reference for %s: %#v", webhook.Name, service)
	}
	if !bytes.Equal(webhook.ClientConfig.CABundle, ca) {
		t.Fatalf("webhook %s CA bundle differs from the admission Secret", webhook.Name)
	}
	if webhook.FailurePolicy == nil || *webhook.FailurePolicy != admissionregistrationv1.Fail {
		t.Fatalf("webhook %s must fail closed", webhook.Name)
	}
	if webhook.SideEffects == nil || *webhook.SideEffects != admissionregistrationv1.SideEffectClassNone {
		t.Fatalf("webhook %s must have sideEffects None", webhook.Name)
	}
	if len(webhook.AdmissionReviewVersions) != 1 || webhook.AdmissionReviewVersions[0] != "v1" {
		t.Fatalf("webhook %s must accept admissionReviewVersions v1", webhook.Name)
	}
	if webhook.TimeoutSeconds == nil || *webhook.TimeoutSeconds <= 0 || *webhook.TimeoutSeconds > 30 {
		t.Fatalf("webhook %s has invalid timeout", webhook.Name)
	}
}

func assertWebhookRules(t *testing.T, byPath map[string]admissionregistrationv1.ValidatingWebhook) {
	t.Helper()
	for _, path := range []string{"/validate-installation", "/validate-member", "/validate-configmap"} {
		if _, ok := byPath[path]; !ok {
			t.Fatalf("missing webhook path %s", path)
		}
	}
	assertWebhookRuleSet(t, byPath["/validate-installation"], "operator.kubeovn.io", "kubeovninstallations", admissionregistrationv1.ClusterScope)
	assertWebhookRuleSet(t, byPath["/validate-member"], "operator.kubeovn.io", "ovncentralmembers", admissionregistrationv1.ClusterScope)
	assertWebhookRuleSet(t, byPath["/validate-configmap"], "", "configmaps", admissionregistrationv1.NamespacedScope)

	for _, path := range []string{"/validate-installation", "/validate-member"} {
		webhook := byPath[path]
		if len(webhook.MatchConditions) != 0 || webhook.ObjectSelector != nil {
			t.Fatalf("%s must not use matchConditions or objectSelector", path)
		}
	}
	configMapWebhook := byPath["/validate-configmap"]
	if len(configMapWebhook.MatchConditions) != 1 || configMapWebhook.ObjectSelector != nil {
		t.Fatalf("ConfigMap webhook must select the protected record only through matchConditions: %#v", configMapWebhook.MatchConditions)
	}
	expression := configMapWebhook.MatchConditions[0].Expression
	for _, token := range []string{"request.operation", "DELETE", "oldObject", "object", "kube-ovn-operator-applied-config", "startsWith"} {
		if !strings.Contains(expression, token) {
			t.Fatalf("ConfigMap match condition missing %q: %s", token, expression)
		}
	}
}

func assertWebhookRuleSet(t *testing.T, webhook admissionregistrationv1.ValidatingWebhook, group, resource string, scope admissionregistrationv1.ScopeType) {
	t.Helper()
	if len(webhook.Rules) != 1 {
		t.Fatalf("%s must have one rule, got %#v", webhook.Name, webhook.Rules)
	}
	rule := webhook.Rules[0]
	if rule.Scope == nil || *rule.Scope != scope {
		t.Fatalf("%s has unexpected scope %#v", webhook.Name, rule.Scope)
	}
	if !contains(rule.APIGroups, group) || !contains(rule.Resources, resource) {
		t.Fatalf("%s targets wrong resource: %#v", webhook.Name, rule)
	}
	for _, operation := range []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete} {
		if !containsOperations(rule.Operations, operation) {
			t.Fatalf("%s does not intercept %s", webhook.Name, operation)
		}
	}
}

func assertOperatorRBAC(t *testing.T, role *rbacv1.ClusterRole) {
	t.Helper()
	required := []struct {
		group, resource, verb string
	}{
		{"discovery.k8s.io", "endpointslices", "watch"},
		{"", "pods/exec", "create"},
		{"", "nodes", "patch"},
		{"coordination.k8s.io", "leases", "update"},
		{"apiextensions.k8s.io", "customresourcedefinitions", "create"},
		{"rbac.authorization.k8s.io", "clusterroles", "update"},
		{"rbac.authorization.k8s.io", "clusterroles", "escalate"},
		{"apps", "deployments", "patch"},
		{"apps", "daemonsets", "create"},
		{"batch", "jobs", "create"},
		{"kubeovn.io", "subnets", "watch"},
		{"operator.kubeovn.io", "kubeovninstallations", "patch"},
		{"operator.kubeovn.io", "ovncentralmembers/status", "update"},
		{"", "configmaps", "update"},
		{"", "secrets", "get"},
		{"", "services", "delete"},
	}
	for _, item := range required {
		if !roleAllows(role, item.group, item.resource, item.verb) {
			t.Errorf("ClusterRole lacks %s/%s %s", item.group, item.resource, item.verb)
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

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func containsOperations(values []admissionregistrationv1.OperationType, wanted admissionregistrationv1.OperationType) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
