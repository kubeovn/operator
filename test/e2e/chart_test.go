//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const chartE2EChartName = "kube-ovn-operator"

var _ = ginkgo.Describe("Kube-OVN Operator management chart", ginkgo.Label("chart"), ginkgo.Serial, func() {
	ginkgo.It("installs the singleton once and changes only the Operator strategy on upgrade", func(ctx ginkgo.SpecContext) {
		valuesPath := chartE2ERequireValuesPath()
		values := chartE2ELoadValues(valuesPath)
		chartPath := chartE2EChartPath()
		releaseName := chartE2EChartName
		operatorNamespace := f.OperatorNamespace
		fullname := chartE2EChartName

		ginkgo.By("verifying the target is an empty disposable cluster")
		for _, crdName := range []string{
			"kubeovninstallations.operator.kubeovn.io",
			"ovncentralmembers.operator.kubeovn.io",
		} {
			chartE2EExpectNotFound(ctx, client.ObjectKey{Name: crdName}, &apiextensionsv1.CustomResourceDefinition{})
		}

		ginkgo.By("installing the management chart with post-install singleton creation")
		chartE2ERunHelm(ctx,
			"install", releaseName, chartPath,
			"--namespace", operatorNamespace,
			"--create-namespace",
			"--kubeconfig", f.Kubeconfig,
			"--kube-context", f.KubeContext,
			"-f", valuesPath,
			"--wait",
			"--wait-for-jobs",
			"--timeout", timeout.String(),
		)

		ginkgo.By("waiting for both management CRDs to be established")
		for _, crdName := range []string{
			"kubeovninstallations.operator.kubeovn.io",
			"ovncentralmembers.operator.kubeovn.io",
		} {
			chartE2EWaitForCRD(ctx, crdName, timeout, poll)
		}

		ginkgo.By("waiting for the host-networked Operator Deployment")
		deployment := chartE2EWaitForOperatorDeployment(ctx, operatorNamespace, fullname, timeout, poll)
		chartE2EExpectOperatorDeployment(deployment, operatorNamespace, fullname, values.Operator)

		ginkgo.By("verifying the post-install hook created exactly the requested singleton")
		currentInstallation := chartE2EWaitForInstallation(ctx, timeout, poll)
		chartE2EExpectSpecContains(currentInstallation.Spec, values.Cluster.Spec)
		chartE2EExpectExactlyOneInstallation(ctx)
		chartE2EExpectHookResourcesRemoved(ctx, operatorNamespace, fullname, timeout, poll)
		chartE2EExpectManagementReleaseBoundary(ctx, releaseName, operatorNamespace, true)

		ginkgo.By("verifying admission is serving before relying on the managed network")
		chartE2EExpectAdmissionActive(ctx, currentInstallation)

		ginkgo.By("waiting for the managed Installation to converge")
		currentInstallation = waitReady(ctx)

		trustBefore := chartE2EInspectAdmissionTrust(ctx, operatorNamespace, fullname)
		chartE2EValidateAdmissionCertificate(ctx, operatorNamespace, fullname)

		ginkgo.By("changing only operator.strategy from RollingUpdate to Recreate through the same release")
		overridePath := filepath.Join(ginkgo.GinkgoT().TempDir(), "recreate-strategy.yaml")
		err := os.WriteFile(overridePath, []byte("operator:\n  strategy:\n    type: Recreate\n"), 0o600)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		installationBeforeUpgrade := currentInstallation.DeepCopy()
		templateBeforeUpgrade := deployment.Spec.Template.DeepCopy()
		generationBeforeUpgrade := deployment.Generation
		podUIDsBeforeUpgrade := chartE2EOperatorPodUIDs(ctx, deployment)
		gomega.Expect(podUIDsBeforeUpgrade).To(gomega.HaveLen(1), "the single-replica Operator Deployment must own exactly one Pod before upgrade")

		chartE2ERunHelm(ctx,
			"upgrade", releaseName, chartPath,
			"--namespace", operatorNamespace,
			"--kubeconfig", f.Kubeconfig,
			"--kube-context", f.KubeContext,
			"-f", valuesPath,
			"-f", overridePath,
			"--wait",
			"--wait-for-jobs",
			"--timeout", timeout.String(),
		)

		ginkgo.By("verifying the native Deployment strategy changed without a Pod template change")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &appsv1.Deployment{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: operatorNamespace, Name: fullname}, current)).To(gomega.Succeed())
			g.Expect(current.Generation).To(gomega.BeNumerically(">", generationBeforeUpgrade))
			g.Expect(current.Spec.Strategy.Type).To(gomega.Equal(appsv1.RecreateDeploymentStrategyType))
			g.Expect(current.Spec.Strategy.RollingUpdate).To(gomega.BeNil())
			g.Expect(current.Status.ObservedGeneration).To(gomega.BeNumerically(">=", current.Generation))
			g.Expect(current.Spec.Template).To(gomega.Equal(*templateBeforeUpgrade), "a strategy-only chart upgrade must not change the Operator Pod template")
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			uids, listErr := chartE2EListOperatorPodUIDs(ctx, deployment)
			g.Expect(listErr).NotTo(gomega.HaveOccurred())
			g.Expect(uids).To(gomega.Equal(podUIDsBeforeUpgrade), "a strategy-only chart upgrade must not recycle the Operator Pod")
		}, 4*time.Second, poll).WithContext(ctx).Should(gomega.Succeed())

		ginkgo.By("verifying the existing Installation intent, admission trust, and single release identity are preserved")
		installationAfterUpgrade := installation(ctx)
		gomega.Expect(installationAfterUpgrade.UID).To(gomega.Equal(installationBeforeUpgrade.UID))
		gomega.Expect(installationAfterUpgrade.Spec).To(gomega.Equal(installationBeforeUpgrade.Spec), "a management-chart upgrade must not overwrite the existing Installation spec")
		chartE2EExpectExactlyOneInstallation(ctx)
		chartE2EExpectHookResourcesRemoved(ctx, operatorNamespace, fullname, timeout, poll)
		chartE2EExpectManagementReleaseBoundary(ctx, releaseName, operatorNamespace, false)

		trustAfter := chartE2EInspectAdmissionTrust(ctx, operatorNamespace, fullname)
		gomega.Expect(trustAfter).To(gomega.Equal(trustBefore), "the admission certificate and trust bundle must be reused across a management-chart upgrade")
		chartE2EValidateAdmissionCertificate(ctx, operatorNamespace, fullname)
		chartE2EExpectAdmissionActive(ctx, installationAfterUpgrade)

		ginkgo.By("confirming the preserved Installation remains available")
		waitReady(ctx)
	})
})

type chartE2EValues struct {
	Operator map[string]any `json:"operator"`
	Cluster  struct {
		Create bool           `json:"create"`
		Spec   map[string]any `json:"spec"`
	} `json:"cluster"`
}

func chartE2ERequireValuesPath() string {
	ginkgo.GinkgoHelper()
	value := strings.TrimSpace(os.Getenv("E2E_CHART_VALUES"))
	gomega.Expect(value).NotTo(gomega.BeEmpty(), "E2E_CHART_VALUES must point to a Helm values file for a fresh disposable cluster")
	absolute, err := filepath.Abs(value)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	info, err := os.Stat(absolute)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "stat E2E_CHART_VALUES %s", absolute)
	gomega.Expect(info.Mode().IsRegular()).To(gomega.BeTrue(), "E2E_CHART_VALUES %s must be a regular file", absolute)
	return absolute
}

func chartE2ELoadValues(path string) chartE2EValues {
	ginkgo.GinkgoHelper()
	data, err := os.ReadFile(path)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	values := chartE2EValues{}
	gomega.Expect(yaml.Unmarshal(data, &values)).To(gomega.Succeed(), "decode E2E_CHART_VALUES %s", path)

	gomega.Expect(values.Cluster.Create).To(gomega.BeTrue(), "E2E_CHART_VALUES must set cluster.create: true for the management-chart E2E flow")
	gomega.Expect(values.Cluster.Spec).NotTo(gomega.BeEmpty(), "E2E_CHART_VALUES must provide cluster.spec when cluster.create is true")
	config, ok := values.Cluster.Spec["config"].(map[string]any)
	gomega.Expect(ok && config != nil).To(gomega.BeTrue(), "a fresh installation requires cluster.spec.config in E2E_CHART_VALUES")
	if adoption, ok := values.Cluster.Spec["adoption"].(map[string]any); ok {
		mode, _ := adoption["mode"].(string)
		gomega.Expect(mode == "" || mode == string(operatorv1.AdoptionModeDisabled)).To(gomega.BeTrue(), "the management-chart fresh-install flow requires adoption.mode Disabled or omitted, got %q", mode)
	}

	strategyType := chartE2EStringField(values.Operator, "strategy", "type")
	gomega.Expect(strategyType == "" || strategyType == "RollingUpdate").To(gomega.BeTrue(), "E2E_CHART_VALUES must start with operator.strategy.type RollingUpdate, got %q", strategyType)
	return values
}

func chartE2EChartPath() string {
	ginkgo.GinkgoHelper()
	if value := strings.TrimSpace(os.Getenv("E2E_CHART_PATH")); value != "" {
		absolute, err := filepath.Abs(value)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(filepath.Join(absolute, "Chart.yaml")).To(gomega.BeAnExistingFile())
		return absolute
	}

	candidates := []string{
		filepath.Join("charts", chartE2EChartName),
		filepath.Join("..", "..", "charts", chartE2EChartName),
	}
	if _, source, _, ok := runtime.Caller(0); ok {
		candidates = append([]string{filepath.Clean(filepath.Join(filepath.Dir(source), "..", "..", "charts", chartE2EChartName))}, candidates...)
	}
	for _, candidate := range candidates {
		absolute, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		if info, err := os.Stat(filepath.Join(absolute, "Chart.yaml")); err == nil && info.Mode().IsRegular() {
			return absolute
		}
	}
	ginkgo.Fail("cannot locate charts/kube-ovn-operator; set E2E_CHART_PATH to the local chart directory")
	return ""
}

func chartE2ERunHelm(ctx context.Context, args ...string) string {
	ginkgo.GinkgoHelper()
	_, err := exec.LookPath("helm")
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "helm command is required for the chart E2E suite")
	command := exec.CommandContext(ctx, "helm", args...)
	output, err := command.CombinedOutput()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "helm %s failed: %s", strings.Join(args, " "), strings.TrimSpace(string(output)))
	return string(output)
}

func chartE2EExpectAdmissionActive(ctx context.Context, current *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	err := f.Client.Delete(ctx, current.DeepCopy(), client.DryRunAll,
		client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationForeground))
	admissionE2EExpectWebhookDenied(err, "validate-installation.operator.kubeovn.io", "ProtectedNetworkUninstall")
}

func chartE2EExpectNotFound(ctx context.Context, key client.ObjectKey, object client.Object) {
	ginkgo.GinkgoHelper()
	err := f.Client.Get(ctx, key, object)
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "the chart E2E flow requires an empty disposable cluster; %s was found or lookup failed: %v", key, err)
}

func chartE2EWaitForCRD(ctx context.Context, name string, timeout, poll time.Duration) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed())
		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		g.Expect(established).To(gomega.BeTrue(), "CRD %s is not Established", name)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func chartE2EWaitForOperatorDeployment(ctx context.Context, namespace, name string, timeout, poll time.Duration) *appsv1.Deployment {
	ginkgo.GinkgoHelper()
	deployment := &appsv1.Deployment{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)).To(gomega.Succeed())
		g.Expect(deployment.Spec.Replicas).NotTo(gomega.BeNil())
		g.Expect(*deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
		g.Expect(deployment.Status.ObservedGeneration).To(gomega.BeNumerically(">=", deployment.Generation))
		g.Expect(deployment.Status.ReadyReplicas).To(gomega.Equal(int32(1)))
		g.Expect(deployment.Status.AvailableReplicas).To(gomega.Equal(int32(1)))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return deployment
}

func chartE2EExpectOperatorDeployment(deployment *appsv1.Deployment, namespace, name string, values map[string]any) {
	ginkgo.GinkgoHelper()
	gomega.Expect(deployment.Namespace).To(gomega.Equal(namespace))
	gomega.Expect(deployment.Name).To(gomega.Equal(name))
	podSpec := deployment.Spec.Template.Spec
	gomega.Expect(podSpec.HostNetwork).To(gomega.BeTrue())
	gomega.Expect(podSpec.DNSPolicy).To(gomega.Equal(corev1.DNSClusterFirstWithHostNet))

	if len(values) == 0 {
		gomega.Expect(deployment.Spec.Strategy.Type).To(gomega.Equal(appsv1.RollingUpdateDeploymentStrategyType))
		return
	}

	podJSON, err := chartE2EJSONValue(podSpec)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	podMap, ok := podJSON.(map[string]any)
	gomega.Expect(ok).To(gomega.BeTrue())

	if desired, exists := values["nodeSelector"]; exists {
		chartE2EExpectDesiredSubset(desired, podMap["nodeSelector"], "operator.nodeSelector")
	}
	if desired, exists := values["imagePullSecrets"]; exists {
		chartE2EExpectDesiredSubset(desired, podMap["imagePullSecrets"], "operator.imagePullSecrets")
	}
	if desired, exists := values["tolerations"]; exists {
		chartE2EExpectDesiredSubset(desired, podMap["tolerations"], "operator.tolerations")
	}

	containersJSON, err := chartE2EJSONValue(podSpec.Containers)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	containers, ok := containersJSON.([]any)
	gomega.Expect(ok).To(gomega.BeTrue())
	var operatorContainer map[string]any
	for _, item := range containers {
		container, ok := item.(map[string]any)
		if ok && container["name"] == "operator" {
			operatorContainer = container
			break
		}
	}
	gomega.Expect(operatorContainer).NotTo(gomega.BeNil(), "Operator Deployment has no operator container")

	if desired, exists := values["resources"]; exists {
		chartE2EExpectDesiredSubset(desired, operatorContainer["resources"], "operator.resources")
	}
	if image, ok := values["image"].(map[string]any); ok {
		repository, _ := image["repository"].(string)
		tag, _ := image["tag"].(string)
		pullPolicy, _ := image["pullPolicy"].(string)
		actualImage, _ := operatorContainer["image"].(string)
		switch {
		case repository != "" && tag != "":
			gomega.Expect(actualImage).To(gomega.Equal(repository + ":" + tag))
		case repository != "":
			gomega.Expect(strings.HasPrefix(actualImage, repository+":")).To(gomega.BeTrue(), "operator.image.repository was not applied: %s", actualImage)
		case tag != "":
			gomega.Expect(strings.HasSuffix(actualImage, ":"+tag)).To(gomega.BeTrue(), "operator.image.tag was not applied: %s", actualImage)
		}
		if pullPolicy != "" {
			gomega.Expect(operatorContainer["imagePullPolicy"]).To(gomega.Equal(pullPolicy), "operator.image.pullPolicy was not applied")
		}
	}

	strategyValues, _ := values["strategy"].(map[string]any)
	strategyType, _ := strategyValues["type"].(string)
	if strategyType == "" {
		strategyType = string(appsv1.RollingUpdateDeploymentStrategyType)
	}
	gomega.Expect(string(deployment.Spec.Strategy.Type)).To(gomega.Equal(strategyType))
	gomega.Expect(strategyType).To(gomega.Equal(string(appsv1.RollingUpdateDeploymentStrategyType)), "the chart E2E flow requires a RollingUpdate starting strategy")
	if desired, exists := strategyValues["rollingUpdate"]; exists {
		actual, actualErr := chartE2EJSONValue(deployment.Spec.Strategy.RollingUpdate)
		gomega.Expect(actualErr).NotTo(gomega.HaveOccurred())
		chartE2EExpectDesiredSubset(desired, actual, "operator.strategy.rollingUpdate")
	}
}

func chartE2EWaitForInstallation(ctx context.Context, timeout, poll time.Duration) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	current := &operatorv1.KubeOVNInstallation{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: "cluster"}, current)).To(gomega.Succeed())
		g.Expect(current.UID).NotTo(gomega.BeEmpty())
		g.Expect(current.Generation).To(gomega.BeNumerically(">", 0))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return current
}

func chartE2EExpectExactlyOneInstallation(ctx context.Context) {
	ginkgo.GinkgoHelper()
	list := &operatorv1.KubeOVNInstallationList{}
	gomega.Expect(f.Client.List(ctx, list)).To(gomega.Succeed())
	gomega.Expect(list.Items).To(gomega.HaveLen(1), "the management chart must create exactly one KubeOVNInstallation")
	gomega.Expect(list.Items[0].Name).To(gomega.Equal("cluster"))
}

func chartE2EExpectHookResourcesRemoved(ctx context.Context, namespace, fullname string, timeout, poll time.Duration) {
	ginkgo.GinkgoHelper()
	hookName := fullname + "-cluster-init"
	gomega.Eventually(func(g gomega.Gomega) {
		configMap := &corev1.ConfigMap{}
		err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: hookName}, configMap)
		g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "post-install ConfigMap %s/%s should be removed after hook success, got %v", namespace, hookName, err)

		job := &batchv1.Job{}
		err = f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: hookName}, job)
		g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "post-install Job %s/%s should be removed after hook success, got %v", namespace, hookName, err)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func chartE2EExpectManagementReleaseBoundary(ctx context.Context, releaseName, namespace string, expectPostInstall bool) {
	ginkgo.GinkgoHelper()
	manifest := chartE2ERunHelm(ctx,
		"get", "manifest", releaseName,
		"--namespace", namespace,
		"--kubeconfig", f.Kubeconfig,
		"--kube-context", f.KubeContext,
	)
	gomega.Expect(manifest).NotTo(gomega.ContainSubstring("kind: KubeOVNInstallation"), "the management release must not own KubeOVNInstallation/cluster")

	hooks := chartE2ERunHelm(ctx,
		"get", "hooks", releaseName,
		"--namespace", namespace,
		"--kubeconfig", f.Kubeconfig,
		"--kube-context", f.KubeContext,
	)
	if expectPostInstall {
		gomega.Expect(hooks).To(gomega.ContainSubstring("post-install"), "the Chart must define the one-time singleton creation as a post-install hook")
	}
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("post-upgrade"), "a management-chart upgrade must not execute singleton creation again")
}

type chartE2EAdmissionTrust struct {
	SecretUID        types.UID
	SecretDataDigest string
	WebhookUID       types.UID
	CABundleDigest   string
}

func chartE2EInspectAdmissionTrust(ctx context.Context, namespace, fullname string) chartE2EAdmissionTrust {
	ginkgo.GinkgoHelper()
	secret := &corev1.Secret{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-webhook-cert"}, secret)).To(gomega.Succeed())
	for _, key := range []string{"ca.crt", "tls.crt", "tls.key"} {
		gomega.Expect(secret.Data[key]).NotTo(gomega.BeEmpty(), "admission Secret is missing %s", key)
	}

	webhooks := &admissionregistrationv1.ValidatingWebhookConfiguration{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: fullname + "-validating"}, webhooks)).To(gomega.Succeed())
	gomega.Expect(webhooks.Webhooks).To(gomega.HaveLen(3))
	var caBundle bytes.Buffer
	for _, webhook := range webhooks.Webhooks {
		gomega.Expect(webhook.ClientConfig.Service).NotTo(gomega.BeNil(), "webhook %s has no Service client configuration", webhook.Name)
		gomega.Expect(webhook.ClientConfig.Service.Name).To(gomega.Equal(fullname + "-webhook"))
		gomega.Expect(webhook.ClientConfig.Service.Namespace).To(gomega.Equal(namespace))
		gomega.Expect(bytes.Equal(webhook.ClientConfig.CABundle, secret.Data["ca.crt"])).To(gomega.BeTrue(), "webhook %s CA bundle differs from the admission Secret", webhook.Name)
		caBundle.Write(webhook.ClientConfig.CABundle)
	}

	return chartE2EAdmissionTrust{
		SecretUID:        secret.UID,
		SecretDataDigest: chartE2EHashSecretData(secret.Data),
		WebhookUID:       webhooks.UID,
		CABundleDigest:   chartE2EHashBytes(caBundle.Bytes()),
	}
}

func chartE2EValidateAdmissionCertificate(ctx context.Context, namespace, fullname string) {
	ginkgo.GinkgoHelper()
	secret := &corev1.Secret{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-webhook-cert"}, secret)).To(gomega.Succeed())
	pair, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "admission certificate and private key do not match")
	gomega.Expect(pair.Certificate).NotTo(gomega.BeEmpty())
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "parse admission certificate")

	block, _ := pem.Decode(secret.Data["ca.crt"])
	gomega.Expect(block).NotTo(gomega.BeNil(), "admission ca.crt is not PEM")
	authority, err := x509.ParseCertificate(block.Bytes)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "parse admission CA")
	gomega.Expect(leaf.CheckSignatureFrom(authority)).To(gomega.Succeed(), "admission certificate is not signed by the admission CA")
	serviceDNS := fmt.Sprintf("%s-webhook.%s.svc", fullname, namespace)
	gomega.Expect(leaf.VerifyHostname(serviceDNS)).To(gomega.Succeed(), "admission certificate does not cover %s", serviceDNS)
}

func chartE2EHashSecretData(data map[string][]byte) string {
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	hash := sha256.New()
	for _, key := range keys {
		hash.Write([]byte(key))
		hash.Write([]byte{0})
		hash.Write(data[key])
		hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func chartE2EHashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func chartE2EOperatorPodUIDs(ctx context.Context, deployment *appsv1.Deployment) []types.UID {
	ginkgo.GinkgoHelper()
	uids, err := chartE2EListOperatorPodUIDs(ctx, deployment)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return uids
}

func chartE2EListOperatorPodUIDs(ctx context.Context, deployment *appsv1.Deployment) ([]types.UID, error) {
	pods, err := deploymentPods(ctx, f.Client, deployment)
	if err != nil {
		return nil, err
	}
	uids := make([]types.UID, 0, len(pods))
	for _, pod := range pods {
		uids = append(uids, pod.UID)
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	return uids, nil
}

func chartE2EExpectSpecContains(actual operatorv1.KubeOVNInstallationSpec, desired map[string]any) {
	ginkgo.GinkgoHelper()
	actualValue, err := chartE2EJSONValue(actual)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	chartE2EExpectDesiredSubset(desired, actualValue, "KubeOVNInstallation.spec")
}

func chartE2EExpectDesiredSubset(desired, actual any, path string) {
	ginkgo.GinkgoHelper()
	normalized, err := chartE2EJSONValue(desired)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	if chartE2EIsEmptyValue(normalized) {
		return
	}
	err = chartE2ESubset(normalized, actual, path)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func chartE2ESubset(desired, actual any, path string) error {
	switch expected := desired.(type) {
	case map[string]any:
		observed, ok := actual.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: expected an object, got %T", path, actual)
		}
		for key, value := range expected {
			if chartE2EIsEmptyValue(value) {
				continue
			}
			actualValue, exists := observed[key]
			if !exists {
				return fmt.Errorf("%s.%s: desired value is missing", path, key)
			}
			if err := chartE2ESubset(value, actualValue, path+"."+key); err != nil {
				return err
			}
		}
	case []any:
		observed, ok := actual.([]any)
		if !ok {
			return fmt.Errorf("%s: expected an array, got %T", path, actual)
		}
		if len(observed) != len(expected) {
			return fmt.Errorf("%s: expected %d items, got %d", path, len(expected), len(observed))
		}
		for index := range expected {
			if err := chartE2ESubset(expected[index], observed[index], fmt.Sprintf("%s[%d]", path, index)); err != nil {
				return err
			}
		}
	default:
		if !reflect.DeepEqual(expected, actual) {
			return fmt.Errorf("%s: expected %#v, got %#v", path, expected, actual)
		}
	}
	return nil
}

func chartE2EIsEmptyValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return true
	case map[string]any:
		return len(typed) == 0
	case []any:
		return len(typed) == 0
	default:
		return false
	}
}

func chartE2EJSONValue(value any) (any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

func chartE2EStringField(values map[string]any, path ...string) string {
	var current any = values
	for _, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return ""
		}
		current, ok = object[key]
		if !ok {
			return ""
		}
	}
	value, _ := current.(string)
	return value
}
