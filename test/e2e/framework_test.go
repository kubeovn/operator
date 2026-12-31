//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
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

	defaultOperatorNamespace = "kube-ovn-operator"
	defaultOperatorName      = "kube-ovn-operator"
	defaultE2ESuite          = "smoke"
	defaultE2ETimeout        = 10 * time.Minute
	defaultPollInterval      = 2 * time.Second
	e2eUserAgent             = "kube-ovn-operator-e2e"

	e2ePolicyInstallation    = "kube-ovn-operator-installation"
	e2ePolicyMember          = "kube-ovn-operator-member"
	e2ePolicyMemberDelete    = "kube-ovn-operator-member-delete"
	e2ePolicyStatus          = "kube-ovn-operator-status"
	e2ePolicyNetworkWarning  = "kube-ovn-operator-network-warning"
	e2eNetworkWarningDelete  = "Deleting KubeOVNInstallation/cluster"
	e2eNetworkWarningImpact  = "interrupt Pod networking"
	e2eOperatorStateCMName   = "kube-ovn-operator-applied-config"
	e2eOperatorStateCMPrefix = e2eOperatorStateCMName + "-"
	e2eOperatorPlanCMPrefix  = "kube-ovn-operator-plan-"
	e2eAdoptionPlanLabel     = "operator.kubeovn.io/adoption-plan"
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

// A fresh manifest may omit the namespace before API defaulting.
func installationNamespace(in *operatorv1.KubeOVNInstallation) (string, error) {
	if in.Spec.Config == nil {
		return "", errors.New("Installation spec.config is missing")
	}
	namespace := strings.TrimSpace(ptr.Deref(in.Spec.Config.Namespace, metav1.NamespaceSystem))
	if namespace == "" {
		return "", errors.New("Installation spec.config.namespace is empty")
	}
	return namespace, nil
}

func operandNamespace(ctx context.Context) string {
	ginkgo.GinkgoHelper()
	namespace, err := installationNamespace(installation(ctx))
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return namespace
}

// Pod admission requires the default ServiceAccount even when token mounting
// is disabled. The controller creates it asynchronously after the namespace.
func waitForDefaultServiceAccount(ctx context.Context, reader client.Reader, namespace string, interval, limit time.Duration) error {
	key := client.ObjectKey{Namespace: namespace, Name: "default"}
	return wait.PollUntilContextTimeout(ctx, interval, limit, true, func(ctx context.Context) (bool, error) {
		err := reader.Get(ctx, key, &corev1.ServiceAccount{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return err == nil, err
	})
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
			return false, nil
		}
		_, reconciliation, err := frameworkFetchReconciliation(pollCtx)
		if err != nil {
			lastIssue = err.Error()
			return false, nil
		}
		if issue := frameworkReconciliationReadyIssue(current, reconciliation); issue != "" {
			lastIssue = issue
			return false, nil
		}
		return true, nil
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
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

// scaleOperator changes the Operator Deployment replica count and waits until
// the matching Pods exist, are Ready, or have fully exited for zero replicas.
func scaleOperator(ctx context.Context, deployment *appsv1.Deployment, replicas int32) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(deployment), current)).To(gomega.Succeed())
		g.Expect(current.UID).To(gomega.Equal(deployment.UID), "Operator Deployment changed during the test")
		if current.Spec.Replicas == nil || *current.Spec.Replicas != replicas {
			original := current.DeepCopy()
			current.Spec.Replicas = &replicas
			g.Expect(f.Client.Patch(ctx, current, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{}))).To(gomega.Succeed())
		}
		g.Expect(current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
		pods, err := deploymentPods(ctx, f.Client, current)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(pods).To(gomega.HaveLen(int(replicas)))
		for i := range pods {
			g.Expect(frameworkPodReady(&pods[i])).To(gomega.BeTrue(), "Operator Pod %s/%s is not Ready", pods[i].Namespace, pods[i].Name)
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

type frameworkReconciliation struct {
	InstallationUID string                     `json:"installationUID"`
	Namespace       string                     `json:"namespace"`
	Applied         *frameworkAppliedState     `json:"applied"`
	Bindings        []frameworkBindingStatus   `json:"bindings"`
	Inventory       map[string]json.RawMessage `json:"inventory"`
	Pending         json.RawMessage            `json:"pending"`
	Cleanup         json.RawMessage            `json:"cleanup"`
	ActiveSlot      string                     `json:"activeSlot"`
	MoveRef         *frameworkMoveReference    `json:"moveRef"`
}

type frameworkAppliedState struct {
	Revision         int64                    `json:"revision"`
	TopologyRevision int64                    `json:"topologyRevision"`
	Config           map[string]any           `json:"config"`
	ConfigHash       string                   `json:"configHash"`
	Bundle           operatorv1.ReleaseBundle `json:"bundle"`
	Bindings         []frameworkBindingStatus `json:"bindings"`
}

type frameworkBindingStatus struct {
	Node        string   `json:"node"`
	NodeUID     string   `json:"nodeUID"`
	Address     string   `json:"address"`
	StoragePath string   `json:"storagePath"`
	NBCID       string   `json:"nbCID"`
	NBSID       string   `json:"nbSID"`
	SBCID       string   `json:"sbCID"`
	SBSID       string   `json:"sbSID"`
	StartupIPs  []string `json:"startupIPs"`
	Mode        string   `json:"mode"`
	Standalone  bool     `json:"standalone"`
}

type frameworkMoveReference struct {
	Name   string `json:"name"`
	UID    string `json:"uid"`
	Digest string `json:"digest"`
}

type frameworkReplacementCheckpoint struct {
	Current  *frameworkCheckpointEntry `json:"current"`
	Previous *frameworkCheckpointEntry `json:"previous"`
}

type frameworkCheckpointEntry struct {
	Digest string         `json:"digest"`
	Move   map[string]any `json:"move"`
}

func frameworkFetchReconciliation(ctx context.Context) (*unstructured.Unstructured, *frameworkReconciliation, error) {
	raw := &unstructured.Unstructured{}
	raw.SetAPIVersion(operatorv1.GroupVersion.String())
	raw.SetKind("KubeOVNInstallation")
	if err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, raw); err != nil {
		return nil, nil, fmt.Errorf("read KubeOVNInstallation/%s: %w", operatorv1.InstallationName, err)
	}
	status, found, err := unstructured.NestedMap(raw.Object, "status")
	if err != nil {
		return raw, nil, fmt.Errorf("decode KubeOVNInstallation status: %w", err)
	}
	if !found || status == nil {
		return raw, nil, errors.New("KubeOVNInstallation status is missing")
	}
	value, found := status["reconciliation"]
	if !found || value == nil {
		return raw, nil, errors.New("KubeOVNInstallation status.reconciliation is missing")
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return raw, nil, fmt.Errorf("encode KubeOVNInstallation status.reconciliation: %w", err)
	}
	var reconciliation frameworkReconciliation
	if err := json.Unmarshal(encoded, &reconciliation); err != nil {
		return raw, nil, fmt.Errorf("decode KubeOVNInstallation status.reconciliation: %w", err)
	}
	return raw, &reconciliation, nil
}

func frameworkAssertReconciliationReady(ctx context.Context, in *operatorv1.KubeOVNInstallation) (*frameworkReconciliation, *unstructured.Unstructured) {
	ginkgo.GinkgoHelper()
	raw, reconciliation, err := frameworkFetchReconciliation(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, raw.GetUID()).To(gomega.Equal(in.UID))
	gomega.ExpectWithOffset(1, frameworkReconciliationReadyIssue(in, reconciliation)).To(gomega.BeEmpty())
	return reconciliation, raw
}

func frameworkReconciliationReadyIssue(in *operatorv1.KubeOVNInstallation, reconciliation *frameworkReconciliation) string {
	if in == nil {
		return "installation is nil"
	}
	if reconciliation == nil {
		return "status.reconciliation is missing"
	}
	if reconciliation.InstallationUID != string(in.UID) {
		return fmt.Sprintf("status.reconciliation.installationUID is %q, want %q", reconciliation.InstallationUID, in.UID)
	}
	if strings.TrimSpace(reconciliation.Namespace) == "" {
		return "status.reconciliation.namespace is empty"
	}
	if in.Spec.Config != nil && in.Spec.Config.Namespace != nil {
		if want := strings.TrimSpace(*in.Spec.Config.Namespace); want != "" && reconciliation.Namespace != want {
			return fmt.Sprintf("status.reconciliation.namespace is %q, want %q", reconciliation.Namespace, want)
		}
	}
	if reconciliation.Applied == nil {
		return "status.reconciliation.applied is missing"
	}
	applied := reconciliation.Applied
	if applied.Revision <= 0 {
		return fmt.Sprintf("status.reconciliation.applied.revision is %d", applied.Revision)
	}
	if applied.TopologyRevision <= 0 {
		return fmt.Sprintf("status.reconciliation.applied.topologyRevision is %d", applied.TopologyRevision)
	}
	if strings.TrimSpace(applied.ConfigHash) == "" {
		return "status.reconciliation.applied.configHash is empty"
	}
	if len(applied.Config) == 0 {
		return "status.reconciliation.applied.config is empty"
	}
	if strings.TrimSpace(applied.Bundle.Version) == "" {
		return "status.reconciliation.applied.bundle.version is empty"
	}
	if strings.TrimSpace(applied.Bundle.OperatorVersion) == "" {
		return "status.reconciliation.applied.bundle.operatorVersion is empty"
	}
	if len(applied.Bindings) == 0 {
		return "status.reconciliation.applied.bindings is empty"
	}
	if len(reconciliation.Bindings) != len(applied.Bindings) {
		return fmt.Sprintf("status.reconciliation.bindings has %d entries, want %d", len(reconciliation.Bindings), len(applied.Bindings))
	}
	for i := range applied.Bindings {
		if !frameworkBindingsEqual(applied.Bindings[i], reconciliation.Bindings[i]) {
			return fmt.Sprintf("status.reconciliation.bindings[%d] differs from applied.bindings[%d]", i, i)
		}
	}
	if len(reconciliation.Inventory) == 0 {
		return "status.reconciliation.inventory is empty"
	}
	if !frameworkJSONFieldAbsent(reconciliation.Pending) {
		return "status.reconciliation.pending is present on a settled installation"
	}
	if !frameworkJSONFieldAbsent(reconciliation.Cleanup) {
		return "status.reconciliation.cleanup is present on a ready installation"
	}
	if reconciliation.ActiveSlot != "" {
		return fmt.Sprintf("status.reconciliation.activeSlot is %q on a settled installation", reconciliation.ActiveSlot)
	}
	if reconciliation.MoveRef != nil {
		return "status.reconciliation.moveRef is present on a settled installation"
	}
	if in.Status.AppliedRevision != nil && *in.Status.AppliedRevision != applied.Revision {
		return fmt.Sprintf("status.appliedRevision is %d, but status.reconciliation.applied.revision is %d", *in.Status.AppliedRevision, applied.Revision)
	}
	if in.Status.AppliedConfigHash != nil && *in.Status.AppliedConfigHash != applied.ConfigHash {
		return "status.appliedConfigHash differs from status.reconciliation.applied.configHash"
	}
	if in.Status.Central != nil && in.Status.Central.TopologyRevision != nil && *in.Status.Central.TopologyRevision != applied.TopologyRevision {
		return fmt.Sprintf("status.central.topologyRevision is %d, but status.reconciliation.applied.topologyRevision is %d", *in.Status.Central.TopologyRevision, applied.TopologyRevision)
	}
	if in.Status.CurrentVersion != nil && *in.Status.CurrentVersion != applied.Bundle.Version {
		return fmt.Sprintf("status.currentVersion is %q, but status.reconciliation.applied.bundle.version is %q", *in.Status.CurrentVersion, applied.Bundle.Version)
	}
	return ""
}

func frameworkBindingsEqual(a, b frameworkBindingStatus) bool {
	return a.Node == b.Node && a.NodeUID == b.NodeUID && a.Address == b.Address &&
		a.StoragePath == b.StoragePath && a.Standalone == b.Standalone &&
		a.NBCID == b.NBCID && a.NBSID == b.NBSID && a.SBCID == b.SBCID && a.SBSID == b.SBSID
}

func frameworkJSONFieldAbsent(raw json.RawMessage) bool {
	value := strings.TrimSpace(string(raw))
	return value == "" || value == "null"
}

func frameworkAssertNoOperatorStateConfigMap(ctx context.Context, namespace string) {
	ginkgo.GinkgoHelper()
	old := &corev1.ConfigMap{}
	err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: e2eOperatorStateCMName}, old)
	gomega.ExpectWithOffset(1, apierrors.IsNotFound(err)).To(gomega.BeTrue(), "Operator state ConfigMap %s/%s must be absent, got %v", namespace, e2eOperatorStateCMName, err)
	frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
}

func frameworkAssertNoOperatorStateConfigMapsCluster(ctx context.Context) {
	ginkgo.GinkgoHelper()
	list := &corev1.ConfigMapList{}
	gomega.ExpectWithOffset(1, f.Client.List(ctx, list)).To(gomega.Succeed())
	for i := range list.Items {
		frameworkRejectOperatorStateConfigMap(list.Items[i])
	}
}

func frameworkRejectOperatorStateConfigMap(configMap corev1.ConfigMap) {
	gomega.ExpectWithOffset(2, configMap.Name).NotTo(gomega.Equal(e2eOperatorStateCMName))
	gomega.ExpectWithOffset(2, strings.HasPrefix(configMap.Name, e2eOperatorStateCMPrefix)).To(gomega.BeFalse(),
		"unexpected archived Operator state ConfigMap %s/%s", configMap.Namespace, configMap.Name)
	gomega.ExpectWithOffset(2, strings.HasPrefix(configMap.Name, e2eOperatorPlanCMPrefix)).To(gomega.BeFalse(),
		"unexpected Operator preview ConfigMap %s/%s", configMap.Namespace, configMap.Name)
	gomega.ExpectWithOffset(2, configMap.Labels[e2eAdoptionPlanLabel]).NotTo(gomega.Equal("true"),
		"unexpected Operator preview ConfigMap %s/%s", configMap.Namespace, configMap.Name)
}

type frameworkAdoptionStatus struct {
	PlanHash string
	Plan     map[string]any
	LastPlan map[string]any
}

func frameworkFetchAdoptionStatus(ctx context.Context) (*frameworkAdoptionStatus, error) {
	raw := &unstructured.Unstructured{}
	raw.SetAPIVersion(operatorv1.GroupVersion.String())
	raw.SetKind("KubeOVNInstallation")
	if err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, raw); err != nil {
		return nil, fmt.Errorf("read KubeOVNInstallation/%s: %w", operatorv1.InstallationName, err)
	}
	result := &frameworkAdoptionStatus{}
	planHash, found, err := unstructured.NestedString(raw.Object, "status", "adoption", "planHash")
	if err != nil {
		return nil, fmt.Errorf("decode status.adoption.planHash: %w", err)
	}
	if found {
		result.PlanHash = planHash
	}
	plan, found, err := unstructured.NestedMap(raw.Object, "status", "reconciliation", "adoption", "plan")
	if err != nil {
		return nil, fmt.Errorf("decode status.reconciliation.adoption.plan: %w", err)
	}
	if found {
		result.Plan = plan
	}
	lastPlan, found, err := unstructured.NestedMap(raw.Object, "status", "reconciliation", "lastAdoption", "plan")
	if err != nil {
		return nil, fmt.Errorf("decode status.reconciliation.lastAdoption.plan: %w", err)
	}
	if found {
		result.LastPlan = lastPlan
	}
	return result, nil
}

func frameworkFetchMemberCheckpoint(ctx context.Context, name string) (*unstructured.Unstructured, *frameworkReplacementCheckpoint, error) {
	raw := &unstructured.Unstructured{}
	raw.SetAPIVersion(operatorv1.GroupVersion.String())
	raw.SetKind("OVNCentralMember")
	if err := f.Client.Get(ctx, client.ObjectKey{Name: name}, raw); err != nil {
		return nil, nil, fmt.Errorf("read OVNCentralMember/%s: %w", name, err)
	}
	status, found, err := unstructured.NestedMap(raw.Object, "status")
	if err != nil {
		return raw, nil, fmt.Errorf("decode OVNCentralMember/%s status: %w", name, err)
	}
	if !found || status == nil {
		return raw, nil, nil
	}
	value, found := status["replacementCheckpoint"]
	if !found || value == nil {
		return raw, nil, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return raw, nil, fmt.Errorf("encode OVNCentralMember/%s replacementCheckpoint: %w", name, err)
	}
	var checkpoint frameworkReplacementCheckpoint
	if err := json.Unmarshal(encoded, &checkpoint); err != nil {
		return raw, nil, fmt.Errorf("decode OVNCentralMember/%s replacementCheckpoint: %w", name, err)
	}
	return raw, &checkpoint, nil
}

type frameworkWarningRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *frameworkWarningRecorder) HandleWarningHeader(_ int, _, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, text)
}

func (r *frameworkWarningRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = nil
}

func (r *frameworkWarningRecorder) contains(substrings ...string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, message := range r.messages {
		matched := true
		for _, substring := range substrings {
			if !strings.Contains(message, substring) {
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

func frameworkWarningClient() (client.Client, *frameworkWarningRecorder) {
	ginkgo.GinkgoHelper()
	config := rest.CopyConfig(f.Config)
	recorder := &frameworkWarningRecorder{}
	config.WarningHandler = recorder
	warningClient, err := client.New(config, client.Options{Scheme: f.Client.Scheme()})
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return warningClient, recorder
}

func e2eExpectVAPDenied(err error, policyName string, substrings ...string) {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, err).To(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden from ValidatingAdmissionPolicy %s, got %v", policyName, err)
	text := err.Error()
	gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring("ValidatingAdmissionPolicy '" + policyName + "'"))
	gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring("denied request"))
	gomega.ExpectWithOffset(1, text).NotTo(gomega.ContainSubstring("admission webhook"))
	for _, substring := range substrings {
		gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring(substring))
	}
}

func e2eExpectVAPDeniedPrefix(err error, policyPrefix string, substrings ...string) {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, err).To(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden from ValidatingAdmissionPolicy %s*, got %v", policyPrefix, err)
	text := err.Error()
	gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring("ValidatingAdmissionPolicy '" + policyPrefix))
	gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring("denied request"))
	gomega.ExpectWithOffset(1, text).NotTo(gomega.ContainSubstring("admission webhook"))
	for _, substring := range substrings {
		gomega.ExpectWithOffset(1, text).To(gomega.ContainSubstring(substring))
	}
}

// frameworkAssertNativePolicies checks the rendered native admission policies
// without assuming any self-hosted webhook or certificate resources.
func frameworkAssertNativePolicies(ctx context.Context, namespace string) {
	ginkgo.GinkgoHelper()
	names := []string{
		e2ePolicyInstallation,
		e2ePolicyMember,
		e2ePolicyMemberDelete,
		e2ePolicyStatus,
		e2ePolicyNetworkWarning,
	}
	serviceAccount := fmt.Sprintf("system:serviceaccount:%s:kube-ovn-operator", namespace)
	for _, name := range names {
		policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, policy)).To(gomega.Succeed(), "read ValidatingAdmissionPolicy %s", name)
		gomega.ExpectWithOffset(1, policy.Annotations).To(gomega.HaveKeyWithValue("helm.sh/resource-policy", "keep"), "ValidatingAdmissionPolicy %s must survive Helm uninstall", name)
		binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, binding)).To(gomega.Succeed(), "read ValidatingAdmissionPolicyBinding %s", name)
		gomega.ExpectWithOffset(1, binding.Annotations).To(gomega.HaveKeyWithValue("helm.sh/resource-policy", "keep"), "ValidatingAdmissionPolicyBinding %s must survive Helm uninstall", name)
		gomega.ExpectWithOffset(1, binding.Spec.PolicyName).To(gomega.Equal(name))
		frameworkAssertPolicyMatchConstraints(policy.Spec.MatchConstraints, name)
		if binding.Spec.MatchResources != nil {
			frameworkAssertPolicyMatchConstraints(binding.Spec.MatchResources, name+" binding")
		}
		encoded, err := json.Marshal(policy)
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		if name != e2ePolicyNetworkWarning {
			gomega.ExpectWithOffset(1, string(encoded)).To(gomega.ContainSubstring(serviceAccount),
				"ValidatingAdmissionPolicy %s must use the actual service account %s", name, serviceAccount)
		}
	}
	webhookConfigs := &admissionregistrationv1.ValidatingWebhookConfigurationList{}
	gomega.ExpectWithOffset(1, f.Client.List(ctx, webhookConfigs)).To(gomega.Succeed())
	for i := range webhookConfigs.Items {
		gomega.ExpectWithOffset(1, webhookConfigs.Items[i].Name).NotTo(gomega.HavePrefix("kube-ovn-operator"),
			"the management plane must not render a self-hosted ValidatingWebhookConfiguration")
	}
}

func frameworkAssertPolicyMatchConstraints(match *admissionregistrationv1.MatchResources, owner string) {
	ginkgo.GinkgoHelper()
	if match == nil {
		gomega.ExpectWithOffset(2, false).To(gomega.BeTrue(), "%s has no matchConstraints", owner)
		return
	}
	rules := append(append([]admissionregistrationv1.NamedRuleWithOperations{}, match.ResourceRules...), match.ExcludeResourceRules...)
	gomega.ExpectWithOffset(2, rules).NotTo(gomega.BeEmpty(), "%s has no resource rules", owner)
	for _, rule := range rules {
		gomega.ExpectWithOffset(2, rule.Resources).NotTo(gomega.BeEmpty(), "%s has a rule without resources", owner)
		for _, resource := range rule.Resources {
			gomega.ExpectWithOffset(2, resource).NotTo(gomega.Equal("*"), "%s must not match a wildcard resource", owner)
			gomega.ExpectWithOffset(2, resource).NotTo(gomega.Equal("configmaps"), "%s must not match configmaps", owner)
			gomega.ExpectWithOffset(2, strings.HasPrefix(resource, "configmaps/")).To(gomega.BeFalse(), "%s must not match configmap subresources", owner)
		}
	}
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
