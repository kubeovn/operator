//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	cnpCRDName          = "clusternetworkpolicies.policy.networking.k8s.io"
	cnpAPIGroup         = "policy.networking.k8s.io"
	cnpVersionAlpha2    = "v1alpha2"
	cnpVersionBeta1     = "v1beta1"
	cnpKind             = "ClusterNetworkPolicy"
	cnpListKind         = "ClusterNetworkPolicyList"
	cnpTestPort         = 18080
	cnpServerLabel      = "operator.kubeovn.io/e2e-cnp-server"
	cnpClientLabel      = "operator.kubeovn.io/e2e-cnp-client"
	cnpUpdateAnnotation = "operator.kubeovn.io/e2e-cnp-metadata-update"
	cnpTestContainer    = "cnp-peer"

	cnpTrafficTimeout       = 2 * time.Minute
	cnpPollInterval         = time.Second
	cnpBaselineStableCount  = 2
	cnpEnforcedStableCount  = 3
	cnpCleanupTimeout       = 2 * time.Minute
	cnpNamespaceWaitTimeout = 2 * time.Minute
	cnpRolloutTimeout       = 2 * time.Minute
)

type cnpAdoptionFixture struct {
	framework *Framework
	harness   *networkHarness
	mode      string
	runID     string
	timeout   time.Duration

	crdUID           types.UID
	image            string
	imagePullSecrets []corev1.LocalObjectReference
	namespaces       []*corev1.Namespace
	policyName       string
	policyUID        types.UID
	policyGeneration int64
	policySpecJSON   string
	serverNamespace  string
	allowedNamespace string
	blockedNamespace string
	freshNamespace   string
	serverPodName    string
	allowedPodName   string
	blockedPodName   string
	freshPodName     string
	serverIP         string
	initialPodIPs    map[string]struct{}
}

type cnpTrafficObservation struct {
	allowedReachable bool
	blockedReachable bool
	allowedDetail    string
	blockedDetail    string
}

// checkAdoptionCNP prepares the optional ClusterNetworkPolicy adoption regression
// and returns the verifier to run after the same Adopt request commits. An empty
// mode leaves the ordinary adoption flow unchanged. Supported E2E_CNP_MODE values
// are "empty" and "policy". Call it from BeforeAll, or in the same It that runs
// the returned verifier, so DeferCleanup remains active through verification.
func checkAdoptionCNP(ctx context.Context, mode string) func(context.Context) {
	ginkgo.GinkgoHelper()

	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		return func(context.Context) {}
	}
	if mode != "empty" && mode != "policy" {
		ginkgo.Fail(fmt.Sprintf("E2E_CNP_MODE must be empty or policy, got %q", mode))
	}

	framework := f
	fixture := &cnpAdoptionFixture{
		framework:     framework,
		harness:       networkNewHarness(framework),
		mode:          mode,
		runID:         strconv.FormatInt(time.Now().UnixNano(), 36),
		timeout:       timeout,
		initialPodIPs: map[string]struct{}{},
	}
	ginkgo.DeferCleanup(func(cleanupCtx context.Context) error {
		return fixture.cleanup(cleanupCtx)
	})

	ginkgo.By("Verifying the source ClusterNetworkPolicy CRD serves only v1alpha2")
	fixture.captureInitialCRD(ctx)

	ginkgo.By("Verifying ANP and Pinger are enabled on the source Helm installation")
	controller := fixture.requireANPEnabled(ctx)
	fixture.image = cnpControllerImage(controller)
	fixture.imagePullSecrets = append([]corev1.LocalObjectReference(nil), controller.Spec.Template.Spec.ImagePullSecrets...)
	fixture.requirePingerEnabled(ctx)
	fixture.assertNoExistingPolicies(ctx)

	if mode == "empty" {
		return fixture.verifyEmptyMode
	}
	fixture.preparePolicyMode(ctx)
	return fixture.verifyPolicyMode
}

func (c *cnpAdoptionFixture) captureInitialCRD(ctx context.Context) {
	ginkgo.GinkgoHelper()

	crd := &apiextensionsv1.CustomResourceDefinition{}
	gomega.ExpectWithOffset(1, c.framework.Client.Get(ctx, client.ObjectKey{Name: cnpCRDName}, crd)).To(gomega.Succeed(),
		"the source cluster must install ClusterNetworkPolicy CRD %s", cnpCRDName)
	gomega.ExpectWithOffset(1, crd.UID).NotTo(gomega.BeEmpty(), "the source ClusterNetworkPolicy CRD must have a UID")

	served, storage := cnpVersions(crd)
	gomega.ExpectWithOffset(1, served).To(gomega.ConsistOf(cnpVersionAlpha2))
	gomega.ExpectWithOffset(1, storage).To(gomega.Equal(cnpVersionAlpha2))
	c.crdUID = crd.UID
}

func (c *cnpAdoptionFixture) requireANPEnabled(ctx context.Context) *appsv1.Deployment {
	ginkgo.GinkgoHelper()

	deployments := &appsv1.DeploymentList{}
	gomega.ExpectWithOffset(1, c.framework.Client.List(ctx, deployments)).To(gomega.Succeed())

	matches := make([]appsv1.Deployment, 0, 1)
	for i := range deployments.Items {
		deployment := deployments.Items[i]
		if deployment.Name == "kube-ovn-controller" || deployment.Labels["app"] == "kube-ovn-controller" {
			matches = append(matches, deployment)
		}
	}
	gomega.ExpectWithOffset(1, matches).To(gomega.HaveLen(1),
		"the source Helm installation must contain exactly one kube-ovn-controller Deployment, found %d", len(matches))

	controller := matches[0].DeepCopy()
	container := cnpControllerContainer(controller)
	gomega.ExpectWithOffset(1, container).NotTo(gomega.BeNil(), "kube-ovn-controller Deployment has no container")
	gomega.ExpectWithOffset(1, container.Image).NotTo(gomega.BeEmpty(), "kube-ovn-controller container has no image")
	gomega.ExpectWithOffset(1, cnpContainerFlagEnabled(container.Args, "--enable-anp")).To(gomega.BeTrue(),
		"the source kube-ovn-controller must be started with --enable-anp=true")
	return controller
}

func cnpControllerContainer(deployment *appsv1.Deployment) *corev1.Container {
	ginkgo.GinkgoHelper()
	if deployment == nil || len(deployment.Spec.Template.Spec.Containers) == 0 {
		return nil
	}
	for i := range deployment.Spec.Template.Spec.Containers {
		if deployment.Spec.Template.Spec.Containers[i].Name == "kube-ovn-controller" {
			return &deployment.Spec.Template.Spec.Containers[i]
		}
	}
	return &deployment.Spec.Template.Spec.Containers[0]
}

func cnpControllerImage(deployment *appsv1.Deployment) string {
	ginkgo.GinkgoHelper()
	container := cnpControllerContainer(deployment)
	gomega.ExpectWithOffset(1, container).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, container.Image).NotTo(gomega.BeEmpty())
	return container.Image
}

func cnpContainerFlagEnabled(args []string, flag string) bool {
	ginkgo.GinkgoHelper()
	enabled := false
	prefix := flag + "="
	for _, arg := range args {
		switch {
		case arg == flag:
			enabled = true
		case strings.HasPrefix(arg, prefix):
			value, err := strconv.ParseBool(strings.TrimPrefix(arg, prefix))
			gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "invalid boolean value in controller argument %q", arg)
			enabled = value
		}
	}
	return enabled
}

func (c *cnpAdoptionFixture) requirePingerEnabled(ctx context.Context) {
	ginkgo.GinkgoHelper()

	daemonSets := &appsv1.DaemonSetList{}
	gomega.ExpectWithOffset(1, c.framework.Client.List(ctx, daemonSets)).To(gomega.Succeed())

	matches := make([]appsv1.DaemonSet, 0, 1)
	for i := range daemonSets.Items {
		daemonSet := daemonSets.Items[i]
		if daemonSet.Name == "kube-ovn-pinger" ||
			daemonSet.Labels["app"] == "kube-ovn-pinger" ||
			daemonSet.Labels["app.kubernetes.io/name"] == "kube-ovn-pinger" {
			matches = append(matches, daemonSet)
		}
	}
	gomega.ExpectWithOffset(1, matches).To(gomega.HaveLen(1),
		"the source Helm installation must contain exactly one kube-ovn-pinger DaemonSet, found %d", len(matches))
	gomega.ExpectWithOffset(1, matches[0].Status.DesiredNumberScheduled).To(gomega.BeNumerically(">", 0),
		"the source kube-ovn-pinger DaemonSet must target at least one Node")
	gomega.ExpectWithOffset(1, matches[0].Spec.UpdateStrategy.Type).To(gomega.Equal(appsv1.RollingUpdateDaemonSetStrategyType),
		"E2E_CNP_MODE requires the source kube-ovn-pinger DaemonSet to use RollingUpdate")
}

func (c *cnpAdoptionFixture) assertNoExistingPolicies(ctx context.Context) {
	ginkgo.GinkgoHelper()

	policies, err := listClusterNetworkPolicies(ctx, c.framework.Client, cnpVersionAlpha2)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
	names := make([]string, 0, len(policies.Items))
	for i := range policies.Items {
		names = append(names, policies.Items[i].GetName())
	}
	sort.Strings(names)
	gomega.ExpectWithOffset(1, policies.Items).To(gomega.BeEmpty(),
		"E2E_CNP_MODE=%s requires a fixture with no existing ClusterNetworkPolicy instances, found %v", c.mode, names)
}

func (c *cnpAdoptionFixture) preparePolicyMode(ctx context.Context) {
	c.serverNamespace = c.namespaceName("server")
	c.allowedNamespace = c.namespaceName("allowed")
	c.blockedNamespace = c.namespaceName("blocked")
	c.serverPodName = "server"
	c.allowedPodName = "allowed"
	c.blockedPodName = "blocked"
	c.policyName = "cnp-e2e-" + c.runID

	c.createNamespace(ctx, c.serverNamespace, map[string]string{cnpServerLabel: c.runID})
	c.createNamespace(ctx, c.allowedNamespace, map[string]string{cnpClientLabel: c.runID})
	c.createNamespace(ctx, c.blockedNamespace, nil)

	ginkgo.By("Creating a source-compatible v1alpha2 CNP traffic fixture before adoption")
	c.createTestPod(ctx, c.serverNamespace, c.serverPodName, true)
	c.createTestPod(ctx, c.allowedNamespace, c.allowedPodName, false)
	c.createTestPod(ctx, c.blockedNamespace, c.blockedPodName, false)

	server, err := c.waitPodReady(ctx, c.serverNamespace, c.serverPodName)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	c.serverIP = cnpServerTargetIP(server)
	gomega.ExpectWithOffset(1, c.serverIP).NotTo(gomega.BeEmpty(), "server Pod has no usable Pod IP")

	allowed, err := c.waitPodReady(ctx, c.allowedNamespace, c.allowedPodName)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	blocked, err := c.waitPodReady(ctx, c.blockedNamespace, c.blockedPodName)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())

	for _, pod := range []*corev1.Pod{server, allowed, blocked} {
		for _, ip := range frameworkPodIPs(pod) {
			c.initialPodIPs[ip] = struct{}{}
		}
	}

	ginkgo.By("Confirming both clients can reach the server before creating the policy")
	gomega.ExpectWithOffset(1, c.waitTraffic(ctx, true, true, cnpBaselineStableCount)).To(gomega.Succeed(),
		"baseline Pod connectivity failed before any ClusterNetworkPolicy existed")

	c.createPolicy(ctx)

	ginkgo.By("Confirming the v1alpha2 policy allows the selected client and denies the unselected client")
	gomega.ExpectWithOffset(1, c.waitTraffic(ctx, true, false, cnpEnforcedStableCount)).To(gomega.Succeed(),
		"the compatible v1alpha2 ClusterNetworkPolicy did not enforce the expected traffic decision")
}

func (c *cnpAdoptionFixture) namespaceName(role string) string {
	return fmt.Sprintf("cnp-e2e-%s-%s", role, c.runID)
}

func (c *cnpAdoptionFixture) createNamespace(ctx context.Context, name string, labels map[string]string) {
	ginkgo.GinkgoHelper()

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	gomega.ExpectWithOffset(1, c.framework.Client.Create(ctx, namespace)).To(gomega.Succeed())
	c.namespaces = append(c.namespaces, namespace)

	err := wait.PollUntilContextTimeout(ctx, cnpPollInterval, c.timeout, true, func(ctx context.Context) (bool, error) {
		current := &corev1.Namespace{}
		err := c.framework.Client.Get(ctx, client.ObjectKey{Name: name}, current)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return current.Status.Phase == corev1.NamespaceActive && current.DeletionTimestamp.IsZero(), nil
	})
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "namespace %s did not become Active", name)
	gomega.ExpectWithOffset(1, waitForDefaultServiceAccount(ctx, c.framework.Client, name, cnpPollInterval, c.timeout)).
		To(gomega.Succeed(), "waiting for default ServiceAccount in namespace %s", name)
}

func (c *cnpAdoptionFixture) createTestPod(ctx context.Context, namespace, name string, server bool) *corev1.Pod {
	ginkgo.GinkgoHelper()

	runAsNonRoot := true
	runAsUser := int64(65534)
	allowPrivilegeEscalation := false
	automountToken := false
	terminationGracePeriod := int64(1)
	seccompProfile := &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}

	command := []string{"/bin/sh", "-c", "sleep infinity"}
	if server {
		command = []string{"/bin/sh", "-c", cnpHTTPServerScript}
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			Labels:    map[string]string{"operator.kubeovn.io/e2e-cnp": "true"},
		},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken:  &automountToken,
			ImagePullSecrets:              append([]corev1.LocalObjectReference(nil), c.imagePullSecrets...),
			RestartPolicy:                 corev1.RestartPolicyNever,
			TerminationGracePeriodSeconds: &terminationGracePeriod,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   &runAsNonRoot,
				RunAsUser:      &runAsUser,
				SeccompProfile: seccompProfile,
			},
			Containers: []corev1.Container{{
				Name:            cnpTestContainer,
				Image:           c.image,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         command,
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &allowPrivilegeEscalation,
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
			}},
		},
	}
	if server {
		pod.Spec.Containers[0].Ports = []corev1.ContainerPort{{
			Name:          "http",
			ContainerPort: cnpTestPort,
			Protocol:      corev1.ProtocolTCP,
		}}
	}

	gomega.ExpectWithOffset(1, c.framework.Client.Create(ctx, pod)).To(gomega.Succeed())
	return pod
}

const cnpHTTPServerScript = `if ! command -v python3 >/dev/null 2>&1; then echo "python3 is required for the CNP traffic fixture" >&2; exit 2; fi
if ip -4 addr show dev eth0 scope global | grep -q "inet "; then
  exec python3 -c 'import http.server; http.server.ThreadingHTTPServer(("0.0.0.0", 18080), http.server.SimpleHTTPRequestHandler).serve_forever()'
else
  exec python3 -c 'import http.server, socket; server = type("IPv6Server", (http.server.ThreadingHTTPServer,), {"address_family": socket.AF_INET6}); server(("::", 18080), http.server.SimpleHTTPRequestHandler).serve_forever()'
fi`

func (c *cnpAdoptionFixture) waitPodReady(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	var last corev1.Pod
	err := wait.PollUntilContextTimeout(ctx, cnpPollInterval, c.timeout, true, func(ctx context.Context) (bool, error) {
		current := &corev1.Pod{}
		err := c.framework.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, current)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		last = *current.DeepCopy()
		if current.Status.Phase == corev1.PodFailed {
			return false, fmt.Errorf("Pod %s/%s failed: %s", namespace, name, cnpPodDiagnostic(current))
		}
		return frameworkPodReady(current) && len(frameworkPodIPs(current)) > 0, nil
	})
	if err != nil {
		return nil, fmt.Errorf("wait for Pod %s/%s to become Ready with an IP: %w (last state: %s)", namespace, name, err, cnpPodDiagnostic(&last))
	}
	return &last, nil
}

func cnpServerTargetIP(pod *corev1.Pod) string {
	ips := frameworkPodIPs(pod)
	for _, ip := range ips {
		if parsed := net.ParseIP(ip); parsed != nil && parsed.To4() != nil {
			return ip
		}
	}
	if len(ips) > 0 {
		return ips[0]
	}
	return ""
}

func cnpPodDiagnostic(pod *corev1.Pod) string {
	if pod == nil || pod.Name == "" {
		return "Pod not observed"
	}
	parts := []string{fmt.Sprintf("phase=%s", pod.Status.Phase)}
	for _, condition := range pod.Status.Conditions {
		if condition.Status != corev1.ConditionTrue && condition.Type != corev1.PodReady {
			continue
		}
		if condition.Type == corev1.PodReady {
			parts = append(parts, fmt.Sprintf("Ready=%s reason=%s message=%s", condition.Status, condition.Reason, condition.Message))
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Waiting != nil {
			parts = append(parts, fmt.Sprintf("container=%s waiting=%s:%s", status.Name, status.State.Waiting.Reason, status.State.Waiting.Message))
		}
		if status.State.Terminated != nil {
			parts = append(parts, fmt.Sprintf("container=%s terminated=%s:%s exit=%d", status.Name, status.State.Terminated.Reason, status.State.Terminated.Message, status.State.Terminated.ExitCode))
		}
	}
	return strings.Join(parts, ", ")
}

func (c *cnpAdoptionFixture) createPolicy(ctx context.Context) {
	ginkgo.GinkgoHelper()

	policy := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": cnpAPIGroup + "/" + cnpVersionAlpha2,
		"kind":       cnpKind,
		"metadata": map[string]interface{}{
			"name": c.policyName,
		},
		"spec": cnpPolicySpec(c.runID),
	}}
	gomega.ExpectWithOffset(1, c.framework.Client.Create(ctx, policy)).To(gomega.Succeed())

	c.policyUID = policy.GetUID()
	created, err := c.getPolicy(ctx, cnpVersionAlpha2)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, created.GetUID()).To(gomega.Equal(c.policyUID))
	c.policyGeneration = created.GetGeneration()
	gomega.ExpectWithOffset(1, c.policyUID).NotTo(gomega.BeEmpty())
	c.policySpecJSON, err = cnpSpecJSON(created)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
}

func cnpPolicySpec(runID string) map[string]interface{} {
	protocol := []interface{}{
		map[string]interface{}{
			"tcp": map[string]interface{}{
				"destinationPort": map[string]interface{}{
					"number": int64(cnpTestPort),
				},
			},
		},
	}
	return map[string]interface{}{
		"tier":     "Admin",
		"priority": int64(10),
		"subject": map[string]interface{}{
			"namespaces": map[string]interface{}{
				"matchLabels": map[string]interface{}{
					cnpServerLabel: runID,
				},
			},
		},
		"ingress": []interface{}{
			map[string]interface{}{
				"name":   "allow-client",
				"action": "Accept",
				"from": []interface{}{
					map[string]interface{}{
						"namespaces": map[string]interface{}{
							"matchLabels": map[string]interface{}{
								cnpClientLabel: runID,
							},
						},
					},
				},
				"protocols": protocol,
			},
			map[string]interface{}{
				"name":   "deny-others",
				"action": "Deny",
				"from": []interface{}{
					map[string]interface{}{
						"namespaces": map[string]interface{}{
							"matchLabels": map[string]interface{}{},
						},
					},
				},
				"protocols": protocol,
			},
		},
	}
}

func (c *cnpAdoptionFixture) getPolicy(ctx context.Context, version string) (*unstructured.Unstructured, error) {
	policy := &unstructured.Unstructured{}
	policy.SetGroupVersionKind(schema.GroupVersionKind{Group: cnpAPIGroup, Version: version, Kind: cnpKind})
	err := c.framework.Client.Get(ctx, client.ObjectKey{Name: c.policyName}, policy)
	return policy, err
}

func listClusterNetworkPolicies(ctx context.Context, reader client.Reader, version string) (*unstructured.UnstructuredList, error) {
	policies := &unstructured.UnstructuredList{}
	policies.SetGroupVersionKind(schema.GroupVersionKind{Group: cnpAPIGroup, Version: version, Kind: cnpListKind})
	err := reader.List(ctx, policies)
	return policies, err
}

func cnpSpecJSON(policy *unstructured.Unstructured) (string, error) {
	spec, found, err := unstructured.NestedFieldNoCopy(policy.Object, "spec")
	if err != nil {
		return "", err
	}
	if !found {
		return "", errors.New("ClusterNetworkPolicy has no spec")
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func (c *cnpAdoptionFixture) probeReachable(ctx context.Context, namespace, podName, serverIP string) (bool, string, error) {
	targetURL := "http://" + net.JoinHostPort(serverIP, strconv.Itoa(cnpTestPort)) + "/"
	script := `if ! command -v curl >/dev/null 2>&1; then echo "curl is required for the CNP traffic fixture" >&2; exit 2; fi
if curl -q -sS --noproxy "*" --connect-timeout 2 --max-time 4 -o /dev/null "$1"; then echo REACHABLE; else echo UNREACHABLE; fi`

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: podName},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: cnpTestContainer}},
		},
	}
	probe, err := c.harness.exec(ctx, pod, "/bin/sh", "-c", script, "cnp-probe", targetURL)
	if err != nil {
		return false, "", err
	}
	if probe.exitCode != 0 {
		detail := strings.TrimSpace(probe.stderr)
		if detail == "" {
			detail = strings.TrimSpace(probe.stdout)
		}
		return false, detail, fmt.Errorf("exec probe in %s/%s exited with %d: %s", namespace, podName, probe.exitCode, detail)
	}

	switch result := strings.TrimSpace(probe.stdout); result {
	case "REACHABLE":
		return true, result, nil
	case "UNREACHABLE":
		return false, result, nil
	default:
		return false, result, fmt.Errorf("exec probe in %s/%s returned unexpected output %q (stderr: %s)", namespace, podName, result, strings.TrimSpace(probe.stderr))
	}
}

func (c *cnpAdoptionFixture) observeTraffic(ctx context.Context) (cnpTrafficObservation, error) {
	allowedReachable, allowedDetail, err := c.probeReachable(ctx, c.allowedNamespace, c.allowedPodName, c.serverIP)
	if err != nil {
		return cnpTrafficObservation{}, err
	}
	blockedReachable, blockedDetail, err := c.probeReachable(ctx, c.blockedNamespace, c.blockedPodName, c.serverIP)
	if err != nil {
		return cnpTrafficObservation{}, err
	}
	return cnpTrafficObservation{
		allowedReachable: allowedReachable,
		blockedReachable: blockedReachable,
		allowedDetail:    allowedDetail,
		blockedDetail:    blockedDetail,
	}, nil
}

func (c *cnpAdoptionFixture) waitTraffic(ctx context.Context, wantAllowed, wantBlocked bool, stableCount int) error {
	timeout := c.timeout
	if timeout > cnpTrafficTimeout {
		timeout = cnpTrafficTimeout
	}

	consecutive := 0
	var last cnpTrafficObservation
	var lastProbeErr error
	err := wait.PollUntilContextTimeout(ctx, cnpPollInterval, timeout, true, func(ctx context.Context) (bool, error) {
		observation, err := c.observeTraffic(ctx)
		if err != nil {
			lastProbeErr = err
			consecutive = 0
			return false, nil
		}
		lastProbeErr = nil
		last = observation
		if observation.allowedReachable == wantAllowed && observation.blockedReachable == wantBlocked {
			consecutive++
			return consecutive >= stableCount, nil
		}
		consecutive = 0
		return false, nil
	})
	if err != nil {
		if lastProbeErr != nil {
			return fmt.Errorf(
				"wait for CNP traffic allowed=%t blocked=%t (stable %d): %w; last probe error: %w",
				wantAllowed, wantBlocked, stableCount, err, lastProbeErr,
			)
		}
		return fmt.Errorf(
			"wait for CNP traffic allowed=%t blocked=%t (stable %d): %w; last allowed=%t (%s), blocked=%t (%s)",
			wantAllowed, wantBlocked, stableCount, err,
			last.allowedReachable, last.allowedDetail, last.blockedReachable, last.blockedDetail,
		)
	}
	return nil
}

func (c *cnpAdoptionFixture) verifyEmptyMode(ctx context.Context) {
	ginkgo.GinkgoHelper()

	c.verifyCRDConverted(ctx)
	c.verifyPingerRolledOut(ctx)
	ginkgo.By("Listing ClusterNetworkPolicy through v1beta1 with no stored instances")
	policies, err := listClusterNetworkPolicies(ctx, c.framework.Client, cnpVersionBeta1)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed(), "v1beta1 ClusterNetworkPolicy must be served after adoption")
	gomega.ExpectWithOffset(1, policies.Items).To(gomega.BeEmpty(), "the empty CNP fixture must not acquire policy instances")

	c.verifyFreshPodAllocation(ctx)
}

func (c *cnpAdoptionFixture) verifyPolicyMode(ctx context.Context) {
	ginkgo.GinkgoHelper()

	c.verifyCRDConverted(ctx)
	c.verifyPingerRolledOut(ctx)

	ginkgo.By("Reading the existing policy through v1beta1 without changing its UID, generation, or rules")
	policy, err := c.getPolicy(ctx, cnpVersionBeta1)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed(), "the existing ClusterNetworkPolicy must be readable through v1beta1")
	gomega.ExpectWithOffset(1, policy.GetUID()).To(gomega.Equal(c.policyUID))
	gomega.ExpectWithOffset(1, policy.GetGeneration()).To(gomega.Equal(c.policyGeneration))
	specJSON, err := cnpSpecJSON(policy)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, specJSON).To(gomega.Equal(c.policySpecJSON))

	c.verifyFreshPodAllocation(ctx)

	ginkgo.By("Confirming the converted policy preserves allowed and denied traffic")
	gomega.ExpectWithOffset(1, c.waitTraffic(ctx, true, false, cnpEnforcedStableCount)).To(gomega.Succeed())

	c.updatePolicyMetadataViaBeta(ctx)

	ginkgo.By("Confirming traffic decisions remain stable after the v1beta1 metadata update")
	gomega.ExpectWithOffset(1, c.waitTraffic(ctx, true, false, cnpEnforcedStableCount)).To(gomega.Succeed())
}

func (c *cnpAdoptionFixture) verifyCRDConverted(ctx context.Context) {
	ginkgo.GinkgoHelper()

	ginkgo.By("Verifying the same ClusterNetworkPolicy CRD now serves v1beta1")
	crd := &apiextensionsv1.CustomResourceDefinition{}
	gomega.ExpectWithOffset(1, c.framework.Client.Get(ctx, client.ObjectKey{Name: cnpCRDName}, crd)).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, crd.UID).To(gomega.Equal(c.crdUID), "the ClusterNetworkPolicy CRD must be updated in place instead of replaced")
	cnpExpectTargetVersions(crd)
}

func (c *cnpAdoptionFixture) verifyPingerRolledOut(ctx context.Context) {
	ginkgo.GinkgoHelper()

	ginkgo.By("Confirming the source kube-ovn-pinger DaemonSet finishes its rollout")
	rolloutTimeout := c.timeout
	if rolloutTimeout > cnpRolloutTimeout {
		rolloutTimeout = cnpRolloutTimeout
	}

	var last appsv1.DaemonSet
	matched := 0
	err := wait.PollUntilContextTimeout(ctx, cnpPollInterval, rolloutTimeout, true, func(ctx context.Context) (bool, error) {
		daemonSets := &appsv1.DaemonSetList{}
		if err := c.framework.Client.List(ctx, daemonSets); err != nil {
			return false, err
		}
		matched = 0
		for i := range daemonSets.Items {
			daemonSet := daemonSets.Items[i]
			if daemonSet.Name != "kube-ovn-pinger" &&
				daemonSet.Labels["app"] != "kube-ovn-pinger" &&
				daemonSet.Labels["app.kubernetes.io/name"] != "kube-ovn-pinger" {
				continue
			}
			matched++
			last = *daemonSet.DeepCopy()
			desired := daemonSet.Status.DesiredNumberScheduled
			if matched != 1 {
				return false, nil
			}
			return desired > 0 &&
				daemonSet.Status.ObservedGeneration >= daemonSet.Generation &&
				daemonSet.Status.UpdatedNumberScheduled == desired &&
				daemonSet.Status.NumberReady == desired &&
				daemonSet.Status.NumberUnavailable == 0, nil
		}
		return false, nil
	})
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(),
		"kube-ovn-pinger did not finish rolling out after adoption: matched=%d desired=%d updated=%d ready=%d unavailable=%d observedGeneration=%d generation=%d",
		matched, last.Status.DesiredNumberScheduled, last.Status.UpdatedNumberScheduled, last.Status.NumberReady,
		last.Status.NumberUnavailable, last.Status.ObservedGeneration, last.Generation)
}

func (c *cnpAdoptionFixture) verifyFreshPodAllocation(ctx context.Context) {
	ginkgo.GinkgoHelper()

	if c.freshNamespace == "" {
		c.freshNamespace = c.namespaceName("fresh")
		c.freshPodName = "fresh"
		c.createNamespace(ctx, c.freshNamespace, nil)
		c.createTestPod(ctx, c.freshNamespace, c.freshPodName, false)
	}

	ginkgo.By("Creating a fresh Pod after conversion and verifying Kube-OVN allocates a new IP")
	pod, err := c.waitPodReady(ctx, c.freshNamespace, c.freshPodName)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "a fresh Pod must receive a Pod IP after CNP conversion")
	ips := frameworkPodIPs(pod)
	gomega.ExpectWithOffset(1, ips).NotTo(gomega.BeEmpty())
	for _, ip := range ips {
		gomega.ExpectWithOffset(1, net.ParseIP(ip)).NotTo(gomega.BeNil(), "Pod IP %q must be valid", ip)
		gomega.ExpectWithOffset(1, c.initialPodIPs).NotTo(gomega.HaveKey(ip), "fresh Pod reused an existing Pod IP %q", ip)
	}
}

func (c *cnpAdoptionFixture) updatePolicyMetadataViaBeta(ctx context.Context) {
	ginkgo.GinkgoHelper()

	ginkgo.By("Updating only ClusterNetworkPolicy metadata through v1beta1")
	before, err := c.getPolicy(ctx, cnpVersionBeta1)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
	oldResourceVersion := before.GetResourceVersion()
	annotations := before.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[cnpUpdateAnnotation] = c.runID
	before.SetAnnotations(annotations)
	gomega.ExpectWithOffset(1, c.framework.Client.Update(ctx, before)).To(gomega.Succeed())

	after, err := c.getPolicy(ctx, cnpVersionBeta1)
	gomega.ExpectWithOffset(1, err).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, after.GetUID()).To(gomega.Equal(c.policyUID))
	gomega.ExpectWithOffset(1, after.GetGeneration()).To(gomega.Equal(c.policyGeneration), "a metadata-only update must not change spec generation")
	gomega.ExpectWithOffset(1, after.GetResourceVersion()).NotTo(gomega.Equal(oldResourceVersion))
	gomega.ExpectWithOffset(1, after.GetAnnotations()).To(gomega.HaveKeyWithValue(cnpUpdateAnnotation, c.runID))
	specJSON, err := cnpSpecJSON(after)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, specJSON).To(gomega.Equal(c.policySpecJSON), "metadata-only update changed ClusterNetworkPolicy rules")
}

func (c *cnpAdoptionFixture) cleanup(ctx context.Context) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cnpCleanupTimeout)
	defer cancel()

	var cleanupErrors []error
	if c.policyUID != "" {
		if err := c.deletePolicyForCleanup(cleanupCtx); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("delete ClusterNetworkPolicy %s: %w", c.policyName, err))
		}
	}
	for _, namespace := range c.namespaces {
		if err := c.deleteNamespaceForCleanup(cleanupCtx, namespace); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("delete Namespace %s: %w", namespace, err))
		}
	}
	return errors.Join(cleanupErrors...)
}

func (c *cnpAdoptionFixture) deletePolicyForCleanup(ctx context.Context) error {
	crd := &apiextensionsv1.CustomResourceDefinition{}
	err := c.framework.Client.Get(ctx, client.ObjectKey{Name: cnpCRDName}, crd)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}

	served, _ := cnpVersions(crd)
	versions := make([]string, 0, 2)
	if slices.Contains(served, cnpVersionBeta1) {
		versions = append(versions, cnpVersionBeta1)
	}
	if slices.Contains(served, cnpVersionAlpha2) {
		versions = append(versions, cnpVersionAlpha2)
	}
	if len(versions) == 0 {
		return fmt.Errorf("CRD serves neither %s nor %s", cnpVersionAlpha2, cnpVersionBeta1)
	}

	var cleanupErrors []error
	for _, version := range versions {
		policy := &unstructured.Unstructured{}
		policy.SetGroupVersionKind(schema.GroupVersionKind{Group: cnpAPIGroup, Version: version, Kind: cnpKind})
		policy.SetName(c.policyName)
		err = c.framework.Client.Delete(ctx, policy, client.Preconditions{UID: &c.policyUID})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("delete through %s: %w", version, err))
			continue
		}

		err = wait.PollUntilContextTimeout(ctx, cnpPollInterval, cnpNamespaceWaitTimeout, true, func(ctx context.Context) (bool, error) {
			_, err := c.getPolicy(ctx, version)
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			return false, nil
		})
		if err == nil {
			return nil
		}
		cleanupErrors = append(cleanupErrors, fmt.Errorf("wait for deletion through %s: %w", version, err))
	}
	return errors.Join(cleanupErrors...)
}

func (c *cnpAdoptionFixture) deleteNamespaceForCleanup(ctx context.Context, namespace *corev1.Namespace) error {
	name := namespace.Name
	err := c.framework.Client.Delete(ctx, namespace, client.Preconditions{UID: &namespace.UID}, client.PropagationPolicy(metav1.DeletePropagationBackground))
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return wait.PollUntilContextTimeout(ctx, cnpPollInterval, cnpNamespaceWaitTimeout, true, func(ctx context.Context) (bool, error) {
		current := &corev1.Namespace{}
		err := c.framework.Client.Get(ctx, client.ObjectKey{Name: name}, current)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return false, nil
	})
}

func cnpVersions(crd *apiextensionsv1.CustomResourceDefinition) (served []string, storage string) {
	for _, version := range crd.Spec.Versions {
		if version.Served {
			served = append(served, version.Name)
		}
		if version.Storage {
			storage = version.Name
		}
	}
	return served, storage
}

func cnpExpectTargetVersions(crd *apiextensionsv1.CustomResourceDefinition) {
	ginkgo.GinkgoHelper()
	served, storage := cnpVersions(crd)
	gomega.Expect(served).To(gomega.ContainElements(cnpVersionAlpha2, cnpVersionBeta1), "ClusterNetworkPolicy served versions")
	gomega.Expect(storage).To(gomega.Equal(cnpVersionBeta1), "ClusterNetworkPolicy storage version")
}
