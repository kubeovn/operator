//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	chartE2EChartName = "kube-ovn-operator"
	chartE2EHoldLabel = "kube-ovn-e2e-hold"
	chartE2EHoldValue = "absent"
)

var _ = ginkgo.Describe("Kube-OVN Operator management chart", ginkgo.Label("chart"), ginkgo.Serial, func() {
	ginkgo.It("creates the singleton once before Operator readiness and changes only the Operator strategy on upgrade", func(ctx ginkgo.SpecContext) {
		valuesPath := chartE2ERequireValuesPath()
		values := chartE2ELoadValues(valuesPath)
		replicas, err := chartE2EOperatorReplicas(values.Operator)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		chartPath := chartE2EChartPath()
		releaseName := chartE2EChartName
		operatorNamespace := f.OperatorNamespace
		fullname := chartE2EChartName

		ginkgo.By("verifying the target is an empty disposable cluster with no Node matching the temporary hold selector")
		for _, crdName := range []string{
			"kubeovninstallations.operator.kubeovn.io",
			"ovncentralmembers.operator.kubeovn.io",
		} {
			chartE2EExpectNotFound(ctx, client.ObjectKey{Name: crdName}, &apiextensionsv1.CustomResourceDefinition{})
		}
		holdSelector := map[string]string{chartE2EHoldLabel: chartE2EHoldValue}
		nodes := &corev1.NodeList{}
		gomega.Expect(f.Client.List(ctx, nodes)).To(gomega.Succeed())
		gomega.Expect(nodes.Items).NotTo(gomega.BeEmpty(), "the chart E2E flow requires at least one Node")
		for i := range nodes.Items {
			node := &nodes.Items[i]
			gomega.Expect(installE2ENodeMatches(node, holdSelector)).To(gomega.BeFalse(),
				"Node/%s must not match the temporary hold selector %v", node.Name, holdSelector)
		}

		ginkgo.By("installing the management chart without --wait and with an unmatched temporary nodeSelector to hold the Operator Deployment")
		chartE2ERunHelm(ctx,
			"install", releaseName, chartPath,
			"--namespace", operatorNamespace,
			"--create-namespace",
			"--kubeconfig", f.Kubeconfig,
			"--kube-context", f.KubeContext,
			"-f", valuesPath,
			"--set-string", "operator.nodeSelector."+chartE2EHoldLabel+"="+chartE2EHoldValue,
			"--timeout", timeout.String(),
		)

		ginkgo.By("verifying every requested Operator Pod is held by the unmatched selector")
		heldDeployment := &appsv1.Deployment{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: operatorNamespace, Name: fullname}, heldDeployment)).To(gomega.Succeed())
		chartE2EExpectOperatorDeployment(heldDeployment, operatorNamespace, fullname, values.Operator)
		gomega.Expect(heldDeployment.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(replicas)))
		gomega.Expect(heldDeployment.Spec.Template.Spec.NodeSelector).To(gomega.HaveKeyWithValue(chartE2EHoldLabel, chartE2EHoldValue))
		gomega.Expect(heldDeployment.Status.ReadyReplicas).To(gomega.Equal(int32(0)), "the held Operator Deployment must have zero ready replicas")
		gomega.Expect(heldDeployment.Status.AvailableReplicas).To(gomega.Equal(int32(0)), "the held Operator Deployment must have zero available replicas")
		var heldPods []corev1.Pod
		gomega.Eventually(func(g gomega.Gomega) {
			pods, err := deploymentPods(ctx, f.Client, heldDeployment)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(pods).To(gomega.HaveLen(int(replicas)))
			for i := range pods {
				pod := &pods[i]
				g.Expect(pod.Spec.NodeName).To(gomega.BeEmpty(), "held Operator Pod %s/%s must remain unscheduled", pod.Namespace, pod.Name)
				g.Expect(pod.Status.Phase).To(gomega.Equal(corev1.PodPending), "held Operator Pod %s/%s must remain Pending", pod.Namespace, pod.Name)
				g.Expect(frameworkPodReady(pod)).To(gomega.BeFalse(), "held Operator Pod %s/%s must not be Ready", pod.Namespace, pod.Name)
			}
			heldPods = pods
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("verifying the post-install hook stored the singleton before any Operator readiness or reconciliation")
		currentInstallation := &operatorv1.KubeOVNInstallation{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, currentInstallation)).To(gomega.Succeed())
		gomega.Expect(currentInstallation.UID).NotTo(gomega.BeEmpty())
		gomega.Expect(currentInstallation.Generation).To(gomega.BeNumerically(">", 0))
		heldUID := currentInstallation.UID
		heldSpec := currentInstallation.Spec.DeepCopy()
		gomega.Expect(currentInstallation.Status).To(gomega.BeZero(), "held Installation must not publish any status before the Operator runs")
		chartE2EExpectSpecContains(currentInstallation.Spec, values.Cluster.Spec)
		chartE2EExpectDirectInstallationHook(ctx, operatorNamespace, fullname, currentInstallation, true)
		chartE2EExpectExactlyOneInstallation(ctx)
		chartE2EExpectManagementReleaseBoundary(ctx, releaseName, operatorNamespace, true)
		blockedE2EAssertNoResources(ctx)
		frameworkAssertNoOperatorStateConfigMap(ctx, operandNamespace(ctx))
		for i := range heldPods {
			pod := &heldPods[i]
			_, _ = fmt.Fprintf(ginkgo.GinkgoWriter, "held Operator Deployment desiredReplicas=%d readyReplicas=%d pod=%s/%s phase=%s nodeName=%q, KubeOVNInstallation UID=%s\n",
				replicas, heldDeployment.Status.ReadyReplicas, pod.Namespace, pod.Name, pod.Status.Phase, pod.Spec.NodeName, heldUID)
		}

		ginkgo.By("waiting for both management CRDs to be established")
		for _, crdName := range []string{
			"kubeovninstallations.operator.kubeovn.io",
			"ovncentralmembers.operator.kubeovn.io",
		} {
			chartE2EWaitForCRD(ctx, crdName, timeout, poll)
		}

		ginkgo.By("verifying native admission policies are installed without a self-hosted webhook, CA, or Service and enforce deletion protection")
		chartE2EExpectNoLegacyAdmission(ctx, operatorNamespace, fullname)
		chartE2EExpectNativeAdmissionContract(ctx, operatorNamespace)
		heldNative := chartE2ESnapshotNativeAdmission(ctx)
		chartE2EExpectAdmissionActive(ctx, currentInstallation)

		ginkgo.By("restoring Operator scheduling with the original chart values and no extra selector")
		chartE2ERunHelm(ctx,
			"upgrade", releaseName, chartPath,
			"--namespace", operatorNamespace,
			"--kubeconfig", f.Kubeconfig,
			"--kube-context", f.KubeContext,
			"--reset-values",
			"-f", valuesPath,
			"--wait",
			"--timeout", timeout.String(),
		)

		ginkgo.By("verifying the restored Operator Deployment becomes Ready with the original selector")
		deployment := chartE2EWaitForOperatorDeployment(ctx, operatorNamespace, fullname, replicas, timeout, poll)
		chartE2EExpectOperatorDeployment(deployment, operatorNamespace, fullname, values.Operator)
		gomega.Expect(deployment.Spec.Template.Spec.NodeSelector).NotTo(gomega.HaveKey(chartE2EHoldLabel), "the restore upgrade must remove the temporary hold selector")

		ginkgo.By("verifying the same Installation UID and spec converge without resubmission")
		restored := installation(ctx)
		gomega.Expect(restored.UID).To(gomega.Equal(heldUID))
		gomega.Expect(restored.Spec).To(gomega.Equal(*heldSpec), "the restore upgrade must not alter the existing Installation spec")
		chartE2EExpectExactlyOneInstallation(ctx)
		chartE2EExpectDirectInstallationHook(ctx, operatorNamespace, fullname, restored, false)
		chartE2EExpectManagementReleaseBoundary(ctx, releaseName, operatorNamespace, false)
		chartE2EExpectNoLegacyAdmission(ctx, operatorNamespace, fullname)
		chartE2EExpectNativeAdmissionContract(ctx, operatorNamespace)
		nativeBefore := chartE2ESnapshotNativeAdmission(ctx)
		gomega.Expect(nativeBefore).To(gomega.Equal(heldNative), "native admission policies and bindings must be reused across the restore upgrade")
		chartE2EExpectAdmissionActive(ctx, restored)

		currentInstallation = waitReady(ctx)
		gomega.Expect(currentInstallation.UID).To(gomega.Equal(heldUID))
		gomega.Expect(currentInstallation.Spec).To(gomega.Equal(*heldSpec))
		reconciliation, _ := frameworkAssertReconciliationReady(ctx, currentInstallation)
		gomega.Expect(reconciliation.Applied.ConfigHash).NotTo(gomega.BeEmpty())
		gomega.Expect(reconciliation.Inventory).NotTo(gomega.BeEmpty())
		frameworkAssertNoOperatorStateConfigMap(ctx, operandNamespace(ctx))
		_, _ = fmt.Fprintf(ginkgo.GinkgoWriter, "restored Operator Deployment readyReplicas=%d, KubeOVNInstallation UID=%s appliedRevision=%d topologyRevision=%d\n",
			deployment.Status.ReadyReplicas, currentInstallation.UID, reconciliation.Applied.Revision, reconciliation.Applied.TopologyRevision)

		ginkgo.By("changing only operator.strategy from RollingUpdate to Recreate through the same release")
		overridePath := filepath.Join(ginkgo.GinkgoT().TempDir(), "recreate-strategy.yaml")
		err = os.WriteFile(overridePath, []byte("operator:\n  strategy:\n    type: Recreate\n"), 0o600)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		installationBeforeUpgrade := currentInstallation.DeepCopy()
		templateBeforeUpgrade := deployment.Spec.Template.DeepCopy()
		generationBeforeUpgrade := deployment.Generation
		podUIDsBeforeUpgrade := chartE2EOperatorPodUIDs(ctx, deployment)
		gomega.Expect(podUIDsBeforeUpgrade).To(gomega.HaveLen(int(replicas)))

		chartE2ERunHelm(ctx,
			"upgrade", releaseName, chartPath,
			"--namespace", operatorNamespace,
			"--kubeconfig", f.Kubeconfig,
			"--kube-context", f.KubeContext,
			"-f", valuesPath,
			"-f", overridePath,
			"--wait",
			"--timeout", timeout.String(),
		)

		ginkgo.By("verifying the native Deployment strategy changed without a Pod template change")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &appsv1.Deployment{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: operatorNamespace, Name: fullname}, current)).To(gomega.Succeed())
			g.Expect(current.Generation).To(gomega.BeNumerically(">", generationBeforeUpgrade))
			g.Expect(current.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(replicas)))
			g.Expect(current.Spec.Strategy.Type).To(gomega.Equal(appsv1.RecreateDeploymentStrategyType))
			g.Expect(current.Spec.Strategy.RollingUpdate).To(gomega.BeNil())
			g.Expect(current.Status.ObservedGeneration).To(gomega.BeNumerically(">=", current.Generation))
			g.Expect(current.Spec.Template).To(gomega.Equal(*templateBeforeUpgrade), "a strategy-only chart upgrade must not change the Operator Pod template")
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			uids, listErr := chartE2EListOperatorPodUIDs(ctx, deployment)
			g.Expect(listErr).NotTo(gomega.HaveOccurred())
			g.Expect(uids).To(gomega.Equal(podUIDsBeforeUpgrade), "a strategy-only chart upgrade must not recycle any Operator Pod")
		}, 4*time.Second, poll).WithContext(ctx).Should(gomega.Succeed())

		ginkgo.By("verifying the existing Installation intent, native policy identities, and single release identity are preserved")
		installationAfterUpgrade := installation(ctx)
		gomega.Expect(installationAfterUpgrade.UID).To(gomega.Equal(installationBeforeUpgrade.UID))
		gomega.Expect(installationAfterUpgrade.Spec).To(gomega.Equal(installationBeforeUpgrade.Spec), "a management-chart upgrade must not overwrite the existing Installation spec")
		chartE2EExpectExactlyOneInstallation(ctx)
		chartE2EExpectDirectInstallationHook(ctx, operatorNamespace, fullname, installationAfterUpgrade, false)
		chartE2EExpectManagementReleaseBoundary(ctx, releaseName, operatorNamespace, false)
		chartE2EExpectNoLegacyAdmission(ctx, operatorNamespace, fullname)
		chartE2EExpectNativeAdmissionContract(ctx, operatorNamespace)
		nativeAfter := chartE2ESnapshotNativeAdmission(ctx)
		gomega.Expect(nativeAfter).To(gomega.Equal(nativeBefore), "native admission policies and bindings must be reused across a management-chart upgrade")
		chartE2EExpectAdmissionActive(ctx, installationAfterUpgrade)

		ginkgo.By("confirming the preserved Installation remains available")
		final := waitReady(ctx)
		gomega.Expect(final.UID).To(gomega.Equal(installationBeforeUpgrade.UID))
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
	if selector, ok := values.Operator["nodeSelector"].(map[string]any); ok {
		_, exists := selector[chartE2EHoldLabel]
		gomega.Expect(exists).To(gomega.BeFalse(), "E2E_CHART_VALUES must not define the temporary hold label %s", chartE2EHoldLabel)
	}
	return values
}

func chartE2EOperatorReplicas(operator map[string]any) (int32, error) {
	value, ok := operator["replicas"]
	if !ok {
		return 2, nil
	}
	raw := fmt.Sprint(value)
	if number, ok := value.(float64); ok {
		raw = strconv.FormatFloat(number, 'f', -1, 64)
	}
	count, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || count < 1 || strconv.FormatInt(count, 10) != raw {
		return 0, fmt.Errorf("the chart readiness test requires operator.replicas to be a positive 32-bit integer, got %v", value)
	}
	return int32(count), nil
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
	warningClient, warnings := frameworkWarningClient()
	var denial error
	gomega.Eventually(func(g gomega.Gomega) {
		warnings.reset()
		denial = warningClient.Delete(ctx, current.DeepCopy(), client.DryRunAll)
		g.Expect(denial).To(gomega.HaveOccurred(), "the dry-run Installation deletion must be denied once native admission policies are active")
		g.Expect(apierrors.IsForbidden(denial)).To(gomega.BeTrue(), "expected Forbidden from ValidatingAdmissionPolicy %s, got %v", e2ePolicyInstallation, denial)
		g.Expect(warnings.contains(e2eNetworkWarningDelete, e2eNetworkWarningImpact)).To(gomega.BeTrue(), "a rejected network deletion must include the disruption warning")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	e2eExpectVAPDenied(denial, e2ePolicyInstallation, "ProtectedNetworkUninstall")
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

func chartE2EWaitForOperatorDeployment(ctx context.Context, namespace, name string, replicas int32, timeout, poll time.Duration) *appsv1.Deployment {
	ginkgo.GinkgoHelper()
	deployment := &appsv1.Deployment{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)).To(gomega.Succeed())
		g.Expect(deployment.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(replicas)))
		g.Expect(deployment.Status.ObservedGeneration).To(gomega.BeNumerically(">=", deployment.Generation))
		g.Expect(deployment.Status.UpdatedReplicas).To(gomega.Equal(replicas))
		g.Expect(deployment.Status.ReadyReplicas).To(gomega.Equal(replicas))
		g.Expect(deployment.Status.AvailableReplicas).To(gomega.Equal(replicas))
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
	gomega.Expect(podSpec.ServiceAccountName).To(gomega.Equal("kube-ovn-operator"))
	for _, volume := range podSpec.Volumes {
		gomega.Expect(volume.Name).NotTo(gomega.Equal("webhook-certs"))
		gomega.Expect(volume.Secret).To(gomega.BeNil(), "the Operator must not mount a self-hosted webhook certificate Secret")
	}
	operatorGoContainer := installE2EContainer(&podSpec, "operator")
	gomega.Expect(operatorGoContainer).NotTo(gomega.BeNil())
	for _, arg := range operatorGoContainer.Args {
		gomega.Expect(arg).NotTo(gomega.ContainSubstring("webhook"))
	}
	for _, port := range operatorGoContainer.Ports {
		gomega.Expect(port.Name).NotTo(gomega.Equal("webhook"))
		gomega.Expect(port.ContainerPort).NotTo(gomega.Equal(int32(9443)))
	}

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

func chartE2EExpectExactlyOneInstallation(ctx context.Context) {
	ginkgo.GinkgoHelper()
	list := &operatorv1.KubeOVNInstallationList{}
	gomega.Expect(f.Client.List(ctx, list)).To(gomega.Succeed())
	gomega.Expect(list.Items).To(gomega.HaveLen(1), "the management chart must create exactly one KubeOVNInstallation")
	gomega.Expect(list.Items[0].Name).To(gomega.Equal("cluster"))
}

func chartE2EExpectDirectInstallationHook(ctx context.Context, namespace, fullname string, current *operatorv1.KubeOVNInstallation, expectHookInRelease bool) {
	ginkgo.GinkgoHelper()
	hooks := chartE2ERunHelm(ctx,
		"get", "hooks", fullname,
		"--namespace", namespace,
		"--kubeconfig", f.Kubeconfig,
		"--kube-context", f.KubeContext,
	)
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("post-upgrade"), "a management-chart upgrade must not execute singleton creation again")
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("kind: Job"))
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("kind: ConfigMap"))
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("- init"))
	if expectHookInRelease {
		gomega.Expect(hooks).To(gomega.ContainSubstring("post-install"), "the Chart must define the one-time singleton creation as a post-install hook")
		gomega.Expect(hooks).To(gomega.ContainSubstring("kind: KubeOVNInstallation"))
		gomega.Expect(hooks).To(gomega.ContainSubstring("name: cluster"))
	}

	for _, kind := range []client.Object{
		&corev1.ConfigMap{},
		&batchv1.Job{},
	} {
		err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-cluster-init"}, kind)
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "post-install init %T %s/%s must be absent, got %v", kind, namespace, fullname, err)
	}

	gomega.Expect(current.Annotations).To(gomega.HaveKeyWithValue("helm.sh/hook", "post-install"))
	gomega.Expect(current.Annotations).To(gomega.HaveKeyWithValue("helm.sh/resource-policy", "keep"))
	gomega.Expect(current.Annotations["helm.sh/hook-delete-policy"]).To(gomega.ContainSubstring("hook-failed"))
	gomega.Expect(current.Annotations["helm.sh/hook-delete-policy"]).NotTo(gomega.ContainSubstring("hook-succeeded"))
	gomega.Expect(current.Annotations["helm.sh/hook-delete-policy"]).NotTo(gomega.ContainSubstring("before-hook-creation"))
}

func chartE2EDecodeYAMLObjects(data string) []*unstructured.Unstructured {
	ginkgo.GinkgoHelper()
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(data), 4096)
	objects := []*unstructured.Unstructured{}
	for {
		obj := &unstructured.Unstructured{}
		err := decoder.Decode(obj)
		if errors.Is(err, io.EOF) {
			break
		}
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "decode Helm output as YAML objects")
		if len(obj.Object) == 0 {
			continue
		}
		objects = append(objects, obj)
	}
	return objects
}

func chartE2EExpectManagementReleaseBoundary(ctx context.Context, releaseName, namespace string, expectPostInstall bool) {
	ginkgo.GinkgoHelper()
	manifest := chartE2ERunHelm(ctx,
		"get", "manifest", releaseName,
		"--namespace", namespace,
		"--kubeconfig", f.Kubeconfig,
		"--kube-context", f.KubeContext,
	)
	manifestObjects := chartE2EDecodeYAMLObjects(manifest)
	gomega.Expect(manifestObjects).NotTo(gomega.BeEmpty())
	policyCount, bindingCount := 0, 0
	for _, object := range manifestObjects {
		switch object.GetKind() {
		case "KubeOVNInstallation":
			gomega.ExpectWithOffset(1, false).To(gomega.BeTrue(), "the management release must not own KubeOVNInstallation/%s", object.GetName())
		case "Job", "ConfigMap", "Service", "Secret", "ValidatingWebhookConfiguration":
			gomega.ExpectWithOffset(1, false).To(gomega.BeTrue(), "the management release must not render %s/%s", object.GetKind(), object.GetName())
		case "ValidatingAdmissionPolicy":
			policyCount++
		case "ValidatingAdmissionPolicyBinding":
			bindingCount++
		}
	}
	gomega.ExpectWithOffset(1, policyCount).To(gomega.Equal(5), "the management release must render five ValidatingAdmissionPolicies")
	gomega.ExpectWithOffset(1, bindingCount).To(gomega.Equal(5), "the management release must render five ValidatingAdmissionPolicyBindings")

	hooks := chartE2ERunHelm(ctx,
		"get", "hooks", releaseName,
		"--namespace", namespace,
		"--kubeconfig", f.Kubeconfig,
		"--kube-context", f.KubeContext,
	)
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("post-upgrade"), "a management-chart upgrade must not execute singleton creation again")
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("kind: Job"))
	gomega.Expect(hooks).NotTo(gomega.ContainSubstring("kind: ConfigMap"))
	if expectPostInstall {
		gomega.Expect(hooks).To(gomega.ContainSubstring("post-install"), "the Chart must define the one-time singleton creation as a post-install hook")
		gomega.Expect(hooks).To(gomega.ContainSubstring("kind: KubeOVNInstallation"))
	}
}

func chartE2EExpectNoLegacyAdmission(ctx context.Context, namespace, fullname string) {
	ginkgo.GinkgoHelper()
	for _, object := range []client.Object{
		&corev1.Service{},
		&corev1.Secret{},
		&admissionregistrationv1.ValidatingWebhookConfiguration{},
	} {
		err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-webhook"}, object)
		if _, ok := object.(*corev1.Secret); ok {
			err = f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-webhook-cert"}, object)
		}
		if _, ok := object.(*admissionregistrationv1.ValidatingWebhookConfiguration); ok {
			err = f.Client.Get(ctx, client.ObjectKey{Name: fullname + "-validating"}, object)
		}
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "legacy admission resource %T must be absent, got %v", object, err)
	}

	jobs := &batchv1.JobList{}
	gomega.Expect(f.Client.List(ctx, jobs, client.InNamespace(namespace))).To(gomega.Succeed())
	gomega.Expect(jobs.Items).To(gomega.BeEmpty(), "the management Chart must not create Jobs")
	services := &corev1.ServiceList{}
	gomega.Expect(f.Client.List(ctx, services, client.InNamespace(namespace))).To(gomega.Succeed())
	gomega.Expect(services.Items).To(gomega.BeEmpty(), "the management Chart must not create an admission Service")
	secrets := &corev1.SecretList{}
	gomega.Expect(f.Client.List(ctx, secrets, client.InNamespace(namespace))).To(gomega.Succeed())
	for i := range secrets.Items {
		gomega.Expect(secrets.Items[i].Type).NotTo(gomega.Equal(corev1.SecretTypeTLS), "the management Chart must not create an admission TLS Secret")
	}
	err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fullname + "-cluster-init"}, &corev1.ConfigMap{})
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "the management Chart must not create an init ConfigMap")
}

type chartE2ENativeAdmissionSnapshot struct {
	Policies map[string]chartE2EPolicySnapshot
	Bindings map[string]chartE2EBindingSnapshot
}

type chartE2EPolicySnapshot struct {
	UID         types.UID
	Spec        admissionregistrationv1.ValidatingAdmissionPolicySpec
	Labels      map[string]string
	Annotations map[string]string
}

type chartE2EBindingSnapshot struct {
	UID         types.UID
	Spec        admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec
	Labels      map[string]string
	Annotations map[string]string
}

func chartE2ESnapshotNativeAdmission(ctx context.Context) chartE2ENativeAdmissionSnapshot {
	ginkgo.GinkgoHelper()
	snapshot := chartE2ENativeAdmissionSnapshot{
		Policies: map[string]chartE2EPolicySnapshot{},
		Bindings: map[string]chartE2EBindingSnapshot{},
	}
	for _, name := range []string{
		e2ePolicyInstallation,
		e2ePolicyMember,
		e2ePolicyMemberDelete,
		e2ePolicyStatus,
		e2ePolicyNetworkWarning,
	} {
		policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
		err := f.Client.Get(ctx, client.ObjectKey{Name: name}, policy)
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, binding)).To(gomega.Succeed())
		snapshot.Policies[name] = chartE2EPolicySnapshot{
			UID:         policy.UID,
			Spec:        *policy.Spec.DeepCopy(),
			Labels:      policy.Labels,
			Annotations: policy.Annotations,
		}
		snapshot.Bindings[name] = chartE2EBindingSnapshot{
			UID:         binding.UID,
			Spec:        *binding.Spec.DeepCopy(),
			Labels:      binding.Labels,
			Annotations: binding.Annotations,
		}
	}
	return snapshot
}

func chartE2EExpectNativeAdmissionContract(ctx context.Context, namespace string) {
	ginkgo.GinkgoHelper()
	frameworkAssertNativePolicies(ctx, namespace)

	installationPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyInstallation}, installationPolicy)).To(gomega.Succeed())
	gomega.Expect(chartE2EPolicyCovers(installationPolicy, "kubeovninstallations", "CREATE", "UPDATE", "DELETE")).To(gomega.BeTrue(), "installation policy must guard CREATE, UPDATE and DELETE")
	encoded, err := json.Marshal(installationPolicy.Spec)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(string(encoded)).To(gomega.ContainSubstring("status.reconciliation.pending"), "installation delete policy must check oldObject.status.reconciliation.pending")
	gomega.Expect(string(encoded)).To(gomega.ContainSubstring("status.reconciliation.installationUID"), "installation delete policy must validate the published reconciliation UID")

	memberPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyMember}, memberPolicy)).To(gomega.Succeed())
	gomega.Expect(chartE2EPolicyCovers(memberPolicy, "ovncentralmembers", "CREATE", "UPDATE")).To(gomega.BeTrue(), "member policy must guard CREATE and UPDATE")
	memberDelete := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyMemberDelete}, memberDelete)).To(gomega.Succeed())
	gomega.Expect(chartE2EPolicyCovers(memberDelete, "ovncentralmembers", "DELETE")).To(gomega.BeTrue(), "member delete policy must guard DELETE")

	statusPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyStatus}, statusPolicy)).To(gomega.Succeed())
	gomega.Expect(chartE2EPolicyCovers(statusPolicy, "kubeovninstallations/status", "UPDATE")).To(gomega.BeTrue(), "status policy must guard Installation status")
	gomega.Expect(chartE2EPolicyCovers(statusPolicy, "ovncentralmembers/status", "UPDATE")).To(gomega.BeTrue(), "status policy must guard Member status")

	warningPolicy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyNetworkWarning}, warningPolicy)).To(gomega.Succeed())
	gomega.Expect(chartE2EPolicyCovers(warningPolicy, "kubeovninstallations", "DELETE")).To(gomega.BeTrue(), "network warning policy must match Installation DELETE")
	warningBinding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: e2ePolicyNetworkWarning}, warningBinding)).To(gomega.Succeed())
	gomega.Expect(warningBinding.Spec.ValidationActions).To(gomega.ContainElement(admissionregistrationv1.Warn))
	for _, name := range []string{e2ePolicyInstallation, e2ePolicyMember, e2ePolicyMemberDelete, e2ePolicyStatus} {
		binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, binding)).To(gomega.Succeed())
		gomega.ExpectWithOffset(1, binding.Spec.ValidationActions).To(gomega.ContainElement(admissionregistrationv1.Deny), "%s binding must deny", name)
	}
}

func chartE2EPolicyCovers(policy *admissionregistrationv1.ValidatingAdmissionPolicy, resource string, operations ...string) bool {
	if policy == nil || policy.Spec.MatchConstraints == nil {
		return false
	}
	for _, rule := range policy.Spec.MatchConstraints.ResourceRules {
		if !slicesContains(rule.Resources, resource) {
			continue
		}
		matched := true
		for _, operation := range operations {
			found := false
			for _, candidate := range rule.Operations {
				if string(candidate) == operation {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func slicesContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func chartE2EOperatorPodUIDs(ctx context.Context, deployment *appsv1.Deployment) []types.UID {
	ginkgo.GinkgoHelper()
	uids, err := chartE2EListOperatorPodUIDs(ctx, deployment)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return uids
}

func chartE2EListOperatorPodUIDs(ctx context.Context, deployment *appsv1.Deployment) ([]types.UID, error) {
	pods, err := activeDeploymentPods(ctx, deployment)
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
