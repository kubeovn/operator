//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	envSuite             = "E2E_SUITE"
	envKubeconfig        = "KUBECONFIG"
	envContext           = "E2E_CONTEXT"
	envDisposable        = "E2E_DISPOSABLE"
	envTimeout           = "E2E_TIMEOUT"
	envOperatorNamespace = "E2E_OPERATOR_NAMESPACE"
	envOperatorName      = "E2E_OPERATOR_NAME"

	defaultOperatorNamespace = "kube-ovn-system"
	defaultOperatorName      = "kube-ovn-operator"
	defaultE2ESuite          = "smoke"
	defaultE2ETimeout        = 10 * time.Minute
	defaultPollInterval      = 2 * time.Second
	e2eUserAgent             = "kube-ovn-operator-e2e"
)

var (
	f       *Framework
	timeout = defaultE2ETimeout
	poll    = defaultPollInterval
)

// Framework holds the direct API client and target identity selected for this
// E2E invocation. The client is intentionally uncached so assertions read the
// API server directly after writes.
type Framework struct {
	Client            client.Client
	Config            *rest.Config
	Kubeconfig        string
	KubeContext       string
	OperatorNamespace string
	OperatorName      string
}

func frameworkLoadTimeout() (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(envTimeout))
	if raw == "" {
		return defaultE2ETimeout, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a Go duration such as 10m: %q: %w", envTimeout, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s must be positive: %q", envTimeout, raw)
	}
	return value, nil
}

func frameworkLoad() (*Framework, error) {
	kubeconfigPath, err := frameworkKubeconfigPath()
	if err != nil {
		return nil, err
	}
	expectedContext := os.Getenv(envContext)
	if expectedContext == "" {
		return nil, fmt.Errorf("%s must name the exact current context in %s", envContext, envKubeconfig)
	}

	rawConfig, err := (&clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfigPath}).Load()
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", envKubeconfig, err)
	}
	if rawConfig.CurrentContext == "" {
		return nil, fmt.Errorf("%s has no current-context", envKubeconfig)
	}
	if rawConfig.CurrentContext != expectedContext {
		return nil, fmt.Errorf("%s must exactly match current-context %q in %s, got %q", envContext, rawConfig.CurrentContext, envKubeconfig, expectedContext)
	}
	contextConfig, ok := rawConfig.Contexts[expectedContext]
	if !ok || contextConfig == nil {
		return nil, fmt.Errorf("context %q does not exist in %s", expectedContext, envKubeconfig)
	}
	if strings.TrimSpace(contextConfig.Cluster) == "" {
		return nil, fmt.Errorf("context %q in %s does not name a cluster", expectedContext, envKubeconfig)
	}

	restConfig, err := clientcmd.NewNonInteractiveClientConfig(
		*rawConfig,
		expectedContext,
		&clientcmd.ConfigOverrides{},
		nil,
	).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("build client configuration for context %q: %w", expectedContext, err)
	}
	restConfig.QPS = 50
	restConfig.Burst = 100
	restConfig.UserAgent = e2eUserAgent

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register Kubernetes API types: %w", err)
	}
	if err := apiextensionsv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register apiextensions API types: %w", err)
	}
	if err := operatorv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("register Operator API types: %w", err)
	}
	directClient, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("build direct controller-runtime client: %w", err)
	}

	return &Framework{
		Client:            directClient,
		Config:            restConfig,
		Kubeconfig:        kubeconfigPath,
		KubeContext:       expectedContext,
		OperatorNamespace: frameworkEnvOrDefault(envOperatorNamespace, defaultOperatorNamespace),
		OperatorName:      frameworkEnvOrDefault(envOperatorName, defaultOperatorName),
	}, nil
}

func frameworkKubeconfigPath() (string, error) {
	value := os.Getenv(envKubeconfig)
	if value == "" {
		return "", fmt.Errorf("%s must be set explicitly to one kubeconfig file", envKubeconfig)
	}
	paths := filepath.SplitList(value)
	if len(paths) != 1 || paths[0] == "" {
		return "", fmt.Errorf("%s must contain exactly one kubeconfig file, got %d entries", envKubeconfig, len(paths))
	}
	info, err := os.Stat(paths[0])
	if err != nil {
		return "", fmt.Errorf("stat %s %q: %w", envKubeconfig, paths[0], err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s %q is not a regular file", envKubeconfig, paths[0])
	}
	return paths[0], nil
}

func frameworkEnvOrDefault(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}

// installation returns the singleton Installation and fails the calling spec on error.
func installation(ctx context.Context) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	current := &operatorv1.KubeOVNInstallation{}
	gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
	return current
}

// operandNamespace returns spec.config.namespace from the singleton Installation.
func operandNamespace(ctx context.Context) string {
	ginkgo.GinkgoHelper()
	current := installation(ctx)
	if current.Spec.Config == nil || current.Spec.Config.Namespace == nil || strings.TrimSpace(*current.Spec.Config.Namespace) == "" {
		ginkgo.Fail("KubeOVNInstallation/cluster does not define spec.config.namespace")
	}
	return *current.Spec.Config.Namespace
}

// patchInstallation applies a JSON merge patch to KubeOVNInstallation/cluster.
func patchInstallation(ctx context.Context, patch string) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	current := installation(ctx)
	gomega.ExpectWithOffset(1, f.Client.Patch(
		ctx,
		current,
		client.RawPatch(types.MergePatchType, []byte(patch)),
	)).To(gomega.Succeed())
	return current
}

func dryRunInstallationPatch(ctx context.Context, current *operatorv1.KubeOVNInstallation, patch string) error {
	ginkgo.GinkgoHelper()
	return f.Client.Patch(
		ctx,
		current.DeepCopy(),
		client.RawPatch(types.MergePatchType, []byte(patch)),
		client.DryRunAll,
	)
}

// waitReady waits until the Installation has committed and reconciled the
// latest generation and all health conditions are settled.
func waitReady(ctx context.Context) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	var latest *operatorv1.KubeOVNInstallation
	lastIssue := "installation has not been observed"
	err := wait.PollUntilContextTimeout(ctx, poll, timeout, true, func(pollCtx context.Context) (bool, error) {
		current := &operatorv1.KubeOVNInstallation{}
		err := f.Client.Get(pollCtx, client.ObjectKey{Name: operatorv1.InstallationName}, current)
		if apierrors.IsNotFound(err) {
			lastIssue = "KubeOVNInstallation/cluster is not present yet"
			return false, nil
		}
		if err != nil {
			return false, err
		}
		latest = current
		ready, issue := frameworkInstallationReady(current)
		if !ready {
			lastIssue = issue
		}
		return ready, nil
	})
	if err != nil {
		ginkgo.Fail(fmt.Sprintf("wait for KubeOVNInstallation/cluster readiness: %v; last observed state: %s", err, frameworkInstallationState(latest, lastIssue)))
	}
	return latest
}

func frameworkInstallationReady(in *operatorv1.KubeOVNInstallation) (bool, string) {
	if in == nil {
		return false, "installation is nil"
	}
	if !in.DeletionTimestamp.IsZero() {
		return false, "installation is being deleted"
	}
	if in.Generation == 0 || in.Status.ObservedGeneration == nil || *in.Status.ObservedGeneration != in.Generation {
		return false, fmt.Sprintf("observedGeneration is %s, want %d", frameworkInt64Pointer(in.Status.ObservedGeneration), in.Generation)
	}
	for _, want := range []struct {
		name   string
		status metav1.ConditionStatus
	}{
		{"Available", metav1.ConditionTrue},
		{"Progressing", metav1.ConditionFalse},
		{"Degraded", metav1.ConditionFalse},
	} {
		if got := conditionStatus(in, want.name); got != want.status {
			return false, fmt.Sprintf("%s is %s, want %s", want.name, got, want.status)
		}
	}
	if in.Status.CurrentVersion == nil || strings.TrimSpace(*in.Status.CurrentVersion) == "" {
		return false, "status.currentVersion is empty"
	}
	if in.Status.AppliedRevision == nil || *in.Status.AppliedRevision <= 0 {
		return false, fmt.Sprintf("status.appliedRevision is not committed: %s", frameworkInt64Pointer(in.Status.AppliedRevision))
	}
	return true, ""
}

func frameworkInstallationState(in *operatorv1.KubeOVNInstallation, issue string) string {
	if in == nil {
		return issue
	}
	return fmt.Sprintf(
		"generation=%d observedGeneration=%s available=%s progressing=%s degraded=%s currentVersion=%s appliedRevision=%s (%s)",
		in.Generation,
		frameworkInt64Pointer(in.Status.ObservedGeneration),
		conditionStatus(in, "Available"),
		conditionStatus(in, "Progressing"),
		conditionStatus(in, "Degraded"),
		frameworkStringPointer(in.Status.CurrentVersion),
		frameworkInt64Pointer(in.Status.AppliedRevision),
		issue,
	)
}

// Preserve negative conditions explicitly. Missing, stale and Unknown
// conditions must never satisfy an assertion for False.
func conditionStatus(in *operatorv1.KubeOVNInstallation, name string) metav1.ConditionStatus {
	if in == nil {
		return "missing"
	}
	cond := apimeta.FindStatusCondition(in.Status.Conditions, name)
	if cond == nil {
		return "missing"
	}
	if cond.ObservedGeneration != in.Generation {
		return "stale"
	}
	return cond.Status
}

func frameworkStringPointer(value *string) string {
	if value == nil || *value == "" {
		return "<unset>"
	}
	return *value
}

func frameworkInt64Pointer(value *int64) string {
	if value == nil {
		return "<unset>"
	}
	return strconv.FormatInt(*value, 10)
}

// deploymentPods includes terminating Pods so a restart can wait for the old
// process to exit. A matching label alone never establishes ownership.
func deploymentPods(ctx context.Context, reader client.Reader, deployment *appsv1.Deployment) ([]corev1.Pod, error) {
	if deployment == nil || deployment.UID == "" {
		return nil, errors.New("a live Deployment with a UID is required")
	}
	key := client.ObjectKeyFromObject(deployment)
	selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("Deployment %s selector: %w", key, err)
	}
	if deployment.Spec.Selector == nil || selector.Empty() {
		return nil, fmt.Errorf("Deployment %s has no selector", key)
	}
	opts := []client.ListOption{client.InNamespace(key.Namespace), client.MatchingLabelsSelector{Selector: selector}}
	var sets appsv1.ReplicaSetList
	if err := reader.List(ctx, &sets, opts...); err != nil {
		return nil, fmt.Errorf("list ReplicaSets for Deployment %s: %w", key, err)
	}
	owned := make(map[types.UID]string)
	for i := range sets.Items {
		rs := &sets.Items[i]
		if owner := metav1.GetControllerOfNoCopy(rs); owner != nil && owner.Kind == "Deployment" && owner.UID == deployment.UID && owner.Name == deployment.Name {
			owned[rs.UID] = rs.Name
		}
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, opts...); err != nil {
		return nil, fmt.Errorf("list Pods for Deployment %s: %w", key, err)
	}
	result := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOfNoCopy(pod)
		if owner == nil || owner.Kind != "ReplicaSet" {
			continue
		}
		if name, ok := owned[owner.UID]; ok && name == owner.Name {
			result = append(result, *pod)
		}
	}
	return result, nil
}

func activeDeploymentPods(ctx context.Context, deployment *appsv1.Deployment) ([]corev1.Pod, error) {
	pods, err := deploymentPods(ctx, f.Client, deployment)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(pods, func(pod corev1.Pod) bool { return pod.DeletionTimestamp != nil }), nil
}

// restartOperator deletes only Pods controlled by the Operator Deployment.
func restartOperator(ctx context.Context) {
	ginkgo.GinkgoHelper()
	deploymentKey := client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}
	deployment := &appsv1.Deployment{}
	gomega.ExpectWithOffset(1, f.Client.Get(ctx, deploymentKey, deployment)).To(gomega.Succeed(),
		"read Operator Deployment %s/%s", f.OperatorNamespace, f.OperatorName)
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	gomega.ExpectWithOffset(1, desired).To(gomega.BeNumerically(">", 0), "Operator Deployment %s/%s has no desired replicas", f.OperatorNamespace, f.OperatorName)

	pods, err := deploymentPods(ctx, f.Client, deployment)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	oldUIDs := make(map[types.UID]struct{}, len(pods))
	toDelete := make([]*corev1.Pod, 0, len(pods))
	for i := range pods {
		pod := &pods[i]
		oldUIDs[pod.UID] = struct{}{}
		if pod.DeletionTimestamp.IsZero() {
			toDelete = append(toDelete, pod)
		}
	}
	gomega.ExpectWithOffset(1, toDelete).NotTo(gomega.BeEmpty(), "Operator Deployment %s/%s has no active Pods to restart", f.OperatorNamespace, f.OperatorName)
	sort.Slice(toDelete, func(i, j int) bool { return toDelete[i].Name < toDelete[j].Name })

	for _, pod := range toDelete {
		err := f.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})
		if err != nil && !apierrors.IsNotFound(err) {
			gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "delete old Operator Pod %s/%s", pod.Namespace, pod.Name)
		}
	}

	gomega.Eventually(func(g gomega.Gomega) {
		liveDeployment := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, deploymentKey, liveDeployment)).To(gomega.Succeed())
		g.Expect(liveDeployment.UID).To(gomega.Equal(deployment.UID))
		g.Expect(liveDeployment.Status.ObservedGeneration).To(gomega.Equal(liveDeployment.Generation))
		g.Expect(liveDeployment.Status.ReadyReplicas).To(gomega.BeNumerically(">=", desired))
		livePods, err := deploymentPods(ctx, f.Client, liveDeployment)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		readyReplacements := int32(0)
		for i := range livePods {
			pod := &livePods[i]
			g.Expect(oldUIDs).NotTo(gomega.HaveKey(pod.UID), "waiting for old Operator Pod %s to exit", pod.Name)
			if frameworkPodReady(pod) {
				readyReplacements++
			}
		}
		g.Expect(readyReplacements).To(gomega.BeNumerically(">=", desired), "waiting for replacement Operator Pods to become Ready")
		// Pod readiness can precede webhook Service routing. Probe admission
		// through the API server before issuing any real writes after a restart.
		probe := &operatorv1.KubeOVNInstallation{ObjectMeta: metav1.ObjectMeta{Name: operatorv1.InstallationName}}
		g.Expect(dryRunInstallationPatch(ctx, probe, `{"metadata":{"annotations":{"e2e.operator.kubeovn.io/dry-run":"true"}}}`)).
			To(gomega.Succeed(), "waiting for the Installation webhook after Operator restart")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func frameworkPodIPs(pod *corev1.Pod) []string {
	if pod == nil {
		return nil
	}
	ips := make([]string, 0, len(pod.Status.PodIPs)+1)
	for _, podIP := range pod.Status.PodIPs {
		if net.ParseIP(podIP.IP) != nil {
			ips = append(ips, podIP.IP)
		}
	}
	if len(ips) == 0 && net.ParseIP(pod.Status.PodIP) != nil {
		ips = append(ips, pod.Status.PodIP)
	}
	return ips
}

func frameworkPodReady(pod *corev1.Pod) bool {
	if pod == nil || !pod.DeletionTimestamp.IsZero() || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// requiredEnv fails the current spec when an expected environment variable is absent.
func requiredEnv(name string) string {
	ginkgo.GinkgoHelper()
	value := strings.TrimSpace(os.Getenv(name))
	gomega.ExpectWithOffset(1, value).NotTo(gomega.BeEmpty(), "required environment variable %s must be set", name)
	return value
}
