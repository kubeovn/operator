//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	ginkgo "github.com/onsi/ginkgo/v2"
	gomega "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/utils/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	networkImageEnv            = "E2E_NETWORK_IMAGE"
	networkDefaultImage        = "docker.io/rancher/mirrored-library-busybox:1.36.1"
	networkProbePort     int32 = 8080
	networkProbeBody           = "kube-ovn-network-ok"
	networkServerName          = "network-server"
	networkServiceName         = "network-echo"
	networkExecTimeout         = 8 * time.Second
	networkLogicalSwitch       = "ovn.kubernetes.io/logical_switch"
)

type networkAddressFamily string

const (
	networkFamilyIPv4 networkAddressFamily = "IPv4"
	networkFamilyIPv6 networkAddressFamily = "IPv6"
)

type networkPodAddress struct {
	family networkAddressFamily
	ip     netip.Addr
}

type networkServiceAddresses map[networkAddressFamily]netip.Addr

type networkExecResult struct {
	stdout   string
	stderr   string
	exitCode int
}

type networkHarness struct {
	framework *Framework
	clientset kubernetes.Interface
}

type networkNodeCandidate struct {
	name         string
	controlPlane bool
}

var _ = ginkgo.Describe("Kube-OVN network data plane", ginkgo.Label("network"), ginkgo.Serial, func() {
	ginkgo.It("should allocate Pod addresses from the default Subnet and provide same-node Pod, ClusterIP, and DNS connectivity for each active address family", func(ctx ginkgo.SpecContext) {
		ginkgo.By("waiting for the Installation and selecting a ready Node")
		ready := waitReady(ctx)
		nodes := networkReadyNodes(ctx, f)
		subnetName, subnetPrefixes := networkDefaultSubnet(ctx, f, ready)
		harness := networkNewHarness(f)
		namespace := networkCreateNamespace(ctx, f)

		ginkgo.By("creating server and client Pods on the same Node")
		server := networkCreateServerPod(ctx, f, namespace, networkServerName, nodes[0])
		client := networkCreateClientPod(ctx, f, namespace, "network-client", nodes[0], nil)
		server = networkWaitPodReady(ctx, f, server)
		client = networkWaitPodReady(ctx, f, client)
		gomega.Expect(server.Spec.NodeName).To(gomega.Equal(client.Spec.NodeName))
		families := networkAssertPodAllocation(ready, subnetName, subnetPrefixes, server, client)

		ginkgo.By("creating a ClusterIP Service backed by the server Pod")
		service := networkCreateService(ctx, f, namespace, networkServiceName, map[string]string{"app": networkServerName}, families)
		serviceAddresses := networkAssertServiceAddresses(ready, service, families)
		serverAddresses := networkPodAddressMap(server)

		for _, family := range families {
			ginkgo.By("verifying same-node Pod TCP and ICMP traffic for " + string(family))
			harness.waitHTTP(ctx, client, serverAddresses[family], networkProbePort)
			harness.waitICMP(ctx, client, serverAddresses[family])

			ginkgo.By("verifying same-node ClusterIP traffic for " + string(family))
			harness.waitHTTP(ctx, client, serviceAddresses[family], networkProbePort)

			ginkgo.By("verifying Service DNS resolution for " + string(family))
			harness.waitServiceDNS(ctx, client, namespace, networkServiceName, serviceAddresses[family])
		}
	})

	ginkgo.It("should carry Pod, ClusterIP, and DNS traffic between Nodes for each active address family", func(ctx ginkgo.SpecContext) {
		ready := waitReady(ctx)
		nodes := networkReadyNodes(ctx, f)
		if len(nodes) < 2 {
			ginkgo.Skip(fmt.Sprintf("cross-node traffic requires at least two Ready schedulable Nodes, found %d", len(nodes)))
		}
		subnetName, subnetPrefixes := networkDefaultSubnet(ctx, f, ready)
		harness := networkNewHarness(f)
		namespace := networkCreateNamespace(ctx, f)

		ginkgo.By("creating server and client Pods on different Nodes")
		server := networkCreateServerPod(ctx, f, namespace, networkServerName, nodes[0])
		client := networkCreateClientPod(ctx, f, namespace, "network-client", nodes[1], nil)
		server = networkWaitPodReady(ctx, f, server)
		client = networkWaitPodReady(ctx, f, client)
		gomega.Expect(server.Spec.NodeName).NotTo(gomega.Equal(client.Spec.NodeName))
		families := networkAssertPodAllocation(ready, subnetName, subnetPrefixes, server, client)

		service := networkCreateService(ctx, f, namespace, networkServiceName, map[string]string{"app": networkServerName}, families)
		serviceAddresses := networkAssertServiceAddresses(ready, service, families)
		serverAddresses := networkPodAddressMap(server)

		for _, family := range families {
			ginkgo.By("verifying cross-node Pod TCP and ICMP traffic for " + string(family))
			harness.waitHTTP(ctx, client, serverAddresses[family], networkProbePort)
			harness.waitICMP(ctx, client, serverAddresses[family])

			ginkgo.By("verifying remote ClusterIP traffic for " + string(family))
			harness.waitHTTP(ctx, client, serviceAddresses[family], networkProbePort)

			ginkgo.By("verifying remote Service DNS resolution for " + string(family))
			harness.waitServiceDNS(ctx, client, namespace, networkServiceName, serviceAddresses[family])
		}
	})

	ginkgo.It("should enforce NetworkPolicy ingress for each active address family", func(ctx ginkgo.SpecContext) {
		ready := waitReady(ctx)
		if networkPoliciesExplicitlyDisabled(ready) {
			ginkgo.Skip("spec.config.networkPolicies.enabled is false in this Installation")
		}

		nodes := networkReadyNodes(ctx, f)
		subnetName, subnetPrefixes := networkDefaultSubnet(ctx, f, ready)
		harness := networkNewHarness(f)
		namespace := networkCreateNamespace(ctx, f)

		serverNode := nodes[0]
		clientNode := serverNode
		if len(nodes) > 1 {
			clientNode = nodes[1]
		}
		ginkgo.By("creating both clients on the same Node so they share the path to the server")
		server := networkCreateServerPod(ctx, f, namespace, networkServerName, serverNode)
		allowed := networkCreateClientPod(ctx, f, namespace, "network-allowed", clientNode, map[string]string{"access": "allowed"})
		denied := networkCreateClientPod(ctx, f, namespace, "network-denied", clientNode, map[string]string{"access": "denied"})
		server = networkWaitPodReady(ctx, f, server)
		allowed = networkWaitPodReady(ctx, f, allowed)
		denied = networkWaitPodReady(ctx, f, denied)
		families := networkAssertPodAllocation(ready, subnetName, subnetPrefixes, server, allowed, denied)
		serverAddresses := networkPodAddressMap(server)

		for _, family := range families {
			ginkgo.By("confirming unrestricted baseline traffic for " + string(family))
			harness.waitHTTP(ctx, allowed, serverAddresses[family], networkProbePort)
			harness.waitHTTP(ctx, denied, serverAddresses[family], networkProbePort)
		}

		ginkgo.By("creating an ingress policy that allows only the labeled client")
		tcp := corev1.ProtocolTCP
		port := intstr.FromInt32(networkProbePort)
		policy := &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "allow-network-client", Namespace: namespace},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": networkServerName}},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				Ingress: []networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"access": "allowed"}},
					}},
					Ports: []networkingv1.NetworkPolicyPort{{
						Protocol: &tcp,
						Port:     &port,
					}},
				}},
			},
		}
		gomega.Expect(f.Client.Create(ctx, policy)).To(gomega.Succeed())

		for _, family := range families {
			ginkgo.By("repeatedly verifying that the policy allows only the selected client for " + string(family))
			harness.waitHTTPPolicy(ctx, allowed, denied, serverAddresses[family], networkProbePort)
		}

		ginkgo.By("removing the policy and verifying both clients regain unrestricted access")
		gomega.Expect(f.Client.Delete(ctx, policy, client.Preconditions{UID: &policy.UID})).To(gomega.Succeed())
		for _, family := range families {
			harness.waitHTTP(ctx, allowed, serverAddresses[family], networkProbePort)
			harness.waitHTTP(ctx, denied, serverAddresses[family], networkProbePort)
		}
	})

	ginkgo.It("should preserve Pod addresses and network traffic across a reconciler-only restart", func(ctx ginkgo.SpecContext) {
		verifyNetwork := networkStartRetentionCheck(ctx, waitReady(ctx))
		ginkgo.By("restarting only the Operator and waiting for the Installation to remain Ready")
		restartOperator(ctx)
		verifyNetwork(ctx, waitReady(ctx))
	})
})

// The probes live for the calling spec or ordered suite. Use each spec's
// current context for traffic after the restart or upgrade.
func networkStartRetentionCheck(ctx context.Context, ready *operatorv1.KubeOVNInstallation) func(context.Context, *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	nodes := networkReadyNodes(ctx, f)
	clientNode := nodes[0]
	if len(nodes) > 1 {
		clientNode = nodes[1]
	}
	return networkProbe(ctx, ready, nodes[0], clientNode)
}

// Create new Pods after a fault so existing flows cannot hide a broken CNI.
func networkCheckFresh(ctx context.Context, ready *operatorv1.KubeOVNInstallation, serverNode string) {
	ginkgo.GinkgoHelper()
	nodes := networkReadyNodes(ctx, f)
	gomega.Expect(len(nodes)).To(gomega.BeNumerically(">=", 2))
	if serverNode == "" {
		serverNode = nodes[0]
	}
	gomega.Expect(nodes).To(gomega.ContainElement(serverNode))
	clientNode := nodes[0]
	if serverNode == clientNode {
		clientNode = nodes[1]
	}
	networkProbe(ctx, ready, serverNode, clientNode)
}

func networkProbe(ctx context.Context, ready *operatorv1.KubeOVNInstallation, serverNode, clientNode string) func(context.Context, *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	subnetName, subnetPrefixes := networkDefaultSubnet(ctx, f, ready)
	harness := networkNewHarness(f)
	namespace := networkCreateNamespace(ctx, f)
	ginkgo.By(fmt.Sprintf("creating new Pods on %s and %s and a Service", serverNode, clientNode))
	server := networkCreateServerPod(ctx, f, namespace, networkServerName, serverNode)
	client := networkCreateClientPod(ctx, f, namespace, "network-client", clientNode, nil)
	server = networkWaitPodReady(ctx, f, server)
	client = networkWaitPodReady(ctx, f, client)
	families := networkAssertPodAllocation(ready, subnetName, subnetPrefixes, server, client)
	service := networkCreateService(ctx, f, namespace, networkServiceName, map[string]string{"app": networkServerName}, families)
	serviceAddresses := networkAssertServiceAddresses(ready, service, families)
	serverAddresses := networkPodAddressMap(server)

	verifyTraffic := func(ctx context.Context) {
		for _, family := range families {
			harness.waitHTTP(ctx, client, serverAddresses[family], networkProbePort)
			harness.waitICMP(ctx, client, serverAddresses[family])
			harness.waitHTTP(ctx, client, serviceAddresses[family], networkProbePort)
			harness.waitServiceDNS(ctx, client, namespace, networkServiceName, serviceAddresses[family])
		}
	}
	ginkgo.By("verifying initial Pod, ClusterIP, DNS, TCP, and ICMP traffic")
	verifyTraffic(ctx)

	return func(ctx context.Context, ready *operatorv1.KubeOVNInstallation) {
		ginkgo.GinkgoHelper()
		ginkgo.By("verifying Pod identities, addresses, Service address, and network traffic remain unchanged")
		server = networkAssertPodRetained(ctx, f, server)
		client = networkAssertPodRetained(ctx, f, client)
		networkAssertServiceRetained(ctx, f, ready, service, families)
		families = networkAssertPodAllocation(ready, subnetName, subnetPrefixes, server, client)
		serverAddresses = networkPodAddressMap(server)
		verifyTraffic(ctx)
	}
}

func networkNewHarness(framework *Framework) *networkHarness {
	ginkgo.GinkgoHelper()
	clientset, err := kubernetes.NewForConfig(framework.Config)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return &networkHarness{framework: framework, clientset: clientset}
}

// E2E_NETWORK_IMAGE may override the test image. It must provide the BusyBox
// httpd, wget, nslookup, sleep, ping, and ping6 applets used by this suite.
func networkImage() string {
	if image := strings.TrimSpace(os.Getenv(networkImageEnv)); image != "" {
		return image
	}
	return networkDefaultImage
}

func networkReadyNodes(ctx context.Context, framework *Framework) []string {
	ginkgo.GinkgoHelper()
	var candidates []networkNodeCandidate
	gomega.Eventually(func(g gomega.Gomega) {
		var nodes corev1.NodeList
		g.Expect(framework.Client.List(ctx, &nodes)).To(gomega.Succeed())
		candidates = candidates[:0]
		for i := range nodes.Items {
			node := &nodes.Items[i]
			if node.Spec.Unschedulable || !networkNodeReady(node) {
				continue
			}
			_, controlPlane := node.Labels["node-role.kubernetes.io/control-plane"]
			_, master := node.Labels["node-role.kubernetes.io/master"]
			candidates = append(candidates, networkNodeCandidate{name: node.Name, controlPlane: controlPlane || master})
		}
		g.Expect(candidates).NotTo(gomega.BeEmpty(), "no Ready schedulable Nodes are available for the network data-plane test")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].controlPlane != candidates[j].controlPlane {
			return !candidates[i].controlPlane
		}
		return candidates[i].name < candidates[j].name
	})
	names := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		names = append(names, candidate.name)
	}
	return names
}

func networkNodeReady(node *corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func networkDefaultSubnet(ctx context.Context, framework *Framework, ready *operatorv1.KubeOVNInstallation) (string, []netip.Prefix) {
	ginkgo.GinkgoHelper()
	subnetName := "ovn-default"
	if ready != nil && ready.Spec.Config != nil && ready.Spec.Config.Networking != nil &&
		ready.Spec.Config.Networking.Pods != nil && ready.Spec.Config.Networking.Pods.SubnetName != nil {
		if configured := strings.TrimSpace(*ready.Spec.Config.Networking.Pods.SubnetName); configured != "" {
			subnetName = configured
		}
	}

	dynamicClient, err := dynamic.NewForConfig(framework.Config)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	subnets := dynamicClient.Resource(schema.GroupVersionResource{Group: "kubeovn.io", Version: "v1", Resource: "subnets"})

	var prefixes []netip.Prefix
	gomega.Eventually(func(g gomega.Gomega) {
		subnet, err := subnets.Get(ctx, subnetName, metav1.GetOptions{})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		raw, found, err := unstructured.NestedString(subnet.Object, "spec", "cidrBlock")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(found).To(gomega.BeTrue(), "Subnet %q has no spec.cidrBlock", subnetName)
		prefixes, err = networkParseCIDRs(raw)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return subnetName, prefixes
}

func networkParseCIDRs(raw string) ([]netip.Prefix, error) {
	parts := strings.Split(raw, ",")
	prefixes := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty CIDR in %q", raw)
		}
		prefix, err := netip.ParsePrefix(part)
		if err != nil {
			return nil, fmt.Errorf("parse CIDR %q: %w", part, err)
		}
		if prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("CIDR %q uses an IPv4-mapped IPv6 address", part)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	if len(prefixes) == 0 {
		return nil, errors.New("CIDR list is empty")
	}
	return prefixes, nil
}

func networkCreateNamespace(ctx context.Context, framework *Framework) string {
	ginkgo.GinkgoHelper()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   fmt.Sprintf("e2e-network-%d", time.Now().UnixNano()),
		Labels: map[string]string{"e2e.kubeovn.io/suite": "network"},
	}}
	gomega.Expect(framework.Client.Create(ctx, namespace)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
		err := framework.Client.Delete(cleanupCtx, namespace)
		if err != nil && !apierrors.IsNotFound(err) {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	})
	gomega.Expect(waitForDefaultServiceAccount(ctx, framework.Client, namespace.Name, poll, timeout)).
		To(gomega.Succeed(), "waiting for default ServiceAccount in namespace %s", namespace.Name)
	return namespace.Name
}

// Assigning spec.nodeName makes same-node and cross-node placement
// deterministic for the data-plane probes without depending on scheduler scoring.
func networkCreateServerPod(ctx context.Context, framework *Framework, namespace, name, nodeName string) *corev1.Pod {
	ginkgo.GinkgoHelper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{"app": networkServerName},
		},
		Spec: corev1.PodSpec{
			NodeName:      nodeName,
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:            "server",
				Image:           networkImage(),
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command: []string{
					"sh",
					"-c",
					"mkdir -p /tmp/www && printf '" + networkProbeBody + "\\n' > /tmp/www/index.html && exec httpd -f -p " + strconv.Itoa(int(networkProbePort)) + " -h /tmp/www",
				},
				Ports: []corev1.ContainerPort{{
					Name:          "http",
					ContainerPort: networkProbePort,
					Protocol:      corev1.ProtocolTCP,
				}},
			}},
		},
	}
	gomega.Expect(framework.Client.Create(ctx, pod)).To(gomega.Succeed())
	return pod
}

func networkCreateClientPod(ctx context.Context, framework *Framework, namespace, name, nodeName string, labels map[string]string) *corev1.Pod {
	ginkgo.GinkgoHelper()
	if labels == nil {
		labels = map[string]string{}
	}
	labels = networkCopyStringMap(labels)
	labels["app"] = "network-client"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			NodeName:      nodeName,
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:            "client",
				Image:           networkImage(),
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         []string{"sleep", "86400"},
			}},
		},
	}
	gomega.Expect(framework.Client.Create(ctx, pod)).To(gomega.Succeed())
	return pod
}

func networkCopyStringMap(input map[string]string) map[string]string {
	result := make(map[string]string, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}

func networkWaitPodReady(ctx context.Context, framework *Framework, pod *corev1.Pod) *corev1.Pod {
	ginkgo.GinkgoHelper()
	key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	var current corev1.Pod
	gomega.Eventually(func(g gomega.Gomega) {
		current = corev1.Pod{}
		g.Expect(framework.Client.Get(ctx, key, &current)).To(gomega.Succeed())
		state := networkPodState(&current)
		g.Expect(current.Status.Phase).NotTo(gomega.Equal(corev1.PodFailed), state)
		g.Expect(current.Status.Phase).NotTo(gomega.Equal(corev1.PodSucceeded), state)
		g.Expect(current.Status.PodIPs).NotTo(gomega.BeEmpty(), state)
		g.Expect(networkPodIsReady(&current)).To(gomega.BeTrue(), state)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return current.DeepCopy()
}

func networkPodIsReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func networkPodState(pod *corev1.Pod) string {
	parts := []string{
		fmt.Sprintf("Pod %s/%s is not ready", pod.Namespace, pod.Name),
		"phase=" + string(pod.Status.Phase),
		fmt.Sprintf("podIPs=%d", len(pod.Status.PodIPs)),
	}
	for _, status := range pod.Status.ContainerStatuses {
		switch {
		case status.State.Waiting != nil:
			parts = append(parts, fmt.Sprintf("container %s waiting reason=%s message=%s", status.Name, status.State.Waiting.Reason, status.State.Waiting.Message))
		case status.State.Terminated != nil:
			parts = append(parts, fmt.Sprintf("container %s terminated reason=%s message=%s", status.Name, status.State.Terminated.Reason, status.State.Terminated.Message))
		}
	}
	return strings.Join(parts, ", ")
}

func networkPodAddresses(pod *corev1.Pod) ([]networkPodAddress, error) {
	if len(pod.Status.PodIPs) == 0 {
		return nil, fmt.Errorf("Pod %s/%s has no assigned IP addresses", pod.Namespace, pod.Name)
	}
	addresses := make([]networkPodAddress, 0, len(pod.Status.PodIPs))
	seen := make(map[networkAddressFamily]struct{}, len(pod.Status.PodIPs))
	for _, podIP := range pod.Status.PodIPs {
		address, err := netip.ParseAddr(strings.TrimSpace(podIP.IP))
		if err != nil || address.Zone() != "" || address.Is4In6() {
			return nil, fmt.Errorf("Pod %s/%s has invalid IP address %q", pod.Namespace, pod.Name, podIP.IP)
		}
		family := networkFamilyIPv6
		if address.Is4() {
			family = networkFamilyIPv4
		}
		if _, exists := seen[family]; exists {
			return nil, fmt.Errorf("Pod %s/%s has multiple %s addresses", pod.Namespace, pod.Name, family)
		}
		seen[family] = struct{}{}
		addresses = append(addresses, networkPodAddress{family: family, ip: address})
	}
	if pod.Status.PodIP != "" {
		primary, err := netip.ParseAddr(strings.TrimSpace(pod.Status.PodIP))
		if err != nil || primary != addresses[0].ip {
			return nil, fmt.Errorf("Pod %s/%s status.podIP %q does not match the first status.podIPs entry %q", pod.Namespace, pod.Name, pod.Status.PodIP, addresses[0].ip)
		}
	}
	return addresses, nil
}

func networkAssertPodAllocation(ready *operatorv1.KubeOVNInstallation, subnetName string, subnetPrefixes []netip.Prefix, pods ...*corev1.Pod) []networkAddressFamily {
	ginkgo.GinkgoHelper()
	gomega.Expect(pods).NotTo(gomega.BeEmpty())
	families := make([]networkAddressFamily, 0)
	allocated := make(map[netip.Addr]string)
	for podIndex, pod := range pods {
		addresses, err := networkPodAddresses(pod)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		observedFamilies := make([]networkAddressFamily, 0, len(addresses))
		for _, observed := range addresses {
			observedFamilies = append(observedFamilies, observed.family)
			matched := false
			for _, prefix := range subnetPrefixes {
				if prefix.Contains(observed.ip) {
					matched = true
					break
				}
			}
			gomega.Expect(matched).To(gomega.BeTrue(), "Pod %s/%s address %s is outside default Subnet %q CIDRs %v", pod.Namespace, pod.Name, observed.ip, subnetName, subnetPrefixes)
			owner := pod.Namespace + "/" + pod.Name
			gomega.Expect(allocated).NotTo(gomega.HaveKey(observed.ip), "Pods %s and %s share address %s", allocated[observed.ip], owner, observed.ip)
			allocated[observed.ip] = owner
		}
		if podIndex == 0 {
			families = observedFamilies
		} else {
			gomega.Expect(observedFamilies).To(gomega.Equal(families), "Pod %s/%s exposes address families %v, expected %v", pod.Namespace, pod.Name, observedFamilies, families)
		}

		logicalSwitch := strings.TrimSpace(pod.Annotations[networkLogicalSwitch])
		gomega.Expect(logicalSwitch).To(gomega.Equal(subnetName), "Pod %s/%s logical switch annotation should identify default Subnet %q", pod.Namespace, pod.Name, subnetName)
	}
	networkAssertConfiguredStack(ready, families)
	return families
}

func networkAssertConfiguredStack(ready *operatorv1.KubeOVNInstallation, observed []networkAddressFamily) {
	ginkgo.GinkgoHelper()
	if ready == nil || ready.Spec.Config == nil || ready.Spec.Config.Networking == nil || ready.Spec.Config.Networking.Stack == nil {
		return
	}
	expected := make([]networkAddressFamily, 0, 2)
	switch *ready.Spec.Config.Networking.Stack {
	case operatorv1.NetworkStackIPv4:
		expected = append(expected, networkFamilyIPv4)
	case operatorv1.NetworkStackIPv6:
		expected = append(expected, networkFamilyIPv6)
	case operatorv1.NetworkStackDual:
		expected = append(expected, networkFamilyIPv4, networkFamilyIPv6)
	default:
		ginkgo.Fail(fmt.Sprintf("unsupported configured networking stack %q", *ready.Spec.Config.Networking.Stack))
	}
	networkSortFamilies(expected)
	sortedObserved := append([]networkAddressFamily(nil), observed...)
	networkSortFamilies(sortedObserved)
	gomega.Expect(sortedObserved).To(gomega.Equal(expected), "Pod address families must match explicit spec.config.networking.stack %q", *ready.Spec.Config.Networking.Stack)
}

func networkSortFamilies(families []networkAddressFamily) {
	sort.Slice(families, func(i, j int) bool { return families[i] < families[j] })
}

func networkCreateService(ctx context.Context, framework *Framework, namespace, name string, selector map[string]string, families []networkAddressFamily) *corev1.Service {
	ginkgo.GinkgoHelper()
	ipFamilies := make([]corev1.IPFamily, 0, len(families))
	for _, family := range families {
		if family == networkFamilyIPv4 {
			ipFamilies = append(ipFamilies, corev1.IPv4Protocol)
		} else {
			ipFamilies = append(ipFamilies, corev1.IPv6Protocol)
		}
	}
	policy := corev1.IPFamilyPolicySingleStack
	if len(families) > 1 {
		policy = corev1.IPFamilyPolicyRequireDualStack
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: corev1.ServiceSpec{
			Type:           corev1.ServiceTypeClusterIP,
			Selector:       networkCopyStringMap(selector),
			IPFamilyPolicy: &policy,
			IPFamilies:     ipFamilies,
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Protocol:   corev1.ProtocolTCP,
				Port:       networkProbePort,
				TargetPort: intstr.FromInt32(networkProbePort),
			}},
		},
	}
	gomega.Expect(framework.Client.Create(ctx, service)).To(gomega.Succeed())
	return service
}

func networkAssertServiceAddresses(ready *operatorv1.KubeOVNInstallation, service *corev1.Service, families []networkAddressFamily) networkServiceAddresses {
	ginkgo.GinkgoHelper()
	allowedFamilies := map[networkAddressFamily]struct{}{}
	for _, family := range families {
		allowedFamilies[family] = struct{}{}
	}
	remainingFamilies := map[networkAddressFamily]struct{}{}
	for family := range allowedFamilies {
		remainingFamilies[family] = struct{}{}
	}
	gomega.Expect(service.Spec.IPFamilies).To(gomega.HaveLen(len(families)))
	for _, ipFamily := range service.Spec.IPFamilies {
		family := networkFamilyIPv6
		if ipFamily == corev1.IPv4Protocol {
			family = networkFamilyIPv4
		}
		_, ok := allowedFamilies[family]
		gomega.Expect(ok).To(gomega.BeTrue(), "Service %s/%s unexpectedly exposes IP family %s", service.Namespace, service.Name, ipFamily)
		_, remaining := remainingFamilies[family]
		gomega.Expect(remaining).To(gomega.BeTrue(), "Service %s/%s exposes IP family %s more than once", service.Namespace, service.Name, ipFamily)
		delete(remainingFamilies, family)
	}
	gomega.Expect(remainingFamilies).To(gomega.BeEmpty(), "Service %s/%s does not expose every active Pod address family", service.Namespace, service.Name)

	gomega.Expect(service.Spec.ClusterIPs).To(gomega.HaveLen(len(families)))
	gomega.Expect(service.Spec.ClusterIP).NotTo(gomega.BeEmpty())
	configuredCIDRs := networkExplicitServiceCIDRs(ready)
	result := make(networkServiceAddresses, len(families))
	for _, raw := range service.Spec.ClusterIPs {
		gomega.Expect(raw).NotTo(gomega.Equal(corev1.ClusterIPNone))
		address, err := netip.ParseAddr(raw)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "Service %s/%s has invalid ClusterIP %q", service.Namespace, service.Name, raw)
		family := networkFamilyIPv6
		if address.Is4() {
			family = networkFamilyIPv4
		}
		_, ok := allowedFamilies[family]
		gomega.Expect(ok).To(gomega.BeTrue(), "Service %s/%s ClusterIP %s has an unexpected address family", service.Namespace, service.Name, raw)
		gomega.Expect(result).NotTo(gomega.HaveKey(family), "Service %s/%s has multiple ClusterIPs in family %s", service.Namespace, service.Name, family)
		if prefix, configured := configuredCIDRs[family]; configured {
			gomega.Expect(prefix.Contains(address)).To(gomega.BeTrue(), "Service %s/%s ClusterIP %s is outside configured %s Service CIDR %s", service.Namespace, service.Name, raw, family, prefix)
		}
		result[family] = address
	}
	gomega.Expect(result).To(gomega.HaveLen(len(families)))
	return result
}

func networkExplicitServiceCIDRs(ready *operatorv1.KubeOVNInstallation) map[networkAddressFamily]netip.Prefix {
	result := map[networkAddressFamily]netip.Prefix{}
	if ready == nil || ready.Spec.Config == nil || ready.Spec.Config.Networking == nil ||
		ready.Spec.Config.Networking.Services == nil || ready.Spec.Config.Networking.Services.CIDR == nil {
		return result
	}
	add := func(family networkAddressFamily, raw *string) {
		source := ""
		if raw != nil {
			source = strings.TrimSpace(*raw)
		}
		if source == "" {
			return
		}
		prefix, err := netip.ParsePrefix(source)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "invalid explicit %s Service CIDR %q", family, source)
		result[family] = prefix.Masked()
	}
	add(networkFamilyIPv4, ready.Spec.Config.Networking.Services.CIDR.V4)
	add(networkFamilyIPv6, ready.Spec.Config.Networking.Services.CIDR.V6)
	return result
}

func networkAssertPodRetained(ctx context.Context, framework *Framework, original *corev1.Pod) *corev1.Pod {
	ginkgo.GinkgoHelper()
	var current corev1.Pod
	gomega.Expect(framework.Client.Get(ctx, types.NamespacedName{Namespace: original.Namespace, Name: original.Name}, &current)).To(gomega.Succeed())
	gomega.Expect(current.UID).To(gomega.Equal(original.UID), "Pod %s/%s was recreated during an Operator-only restart", original.Namespace, original.Name)
	gomega.Expect(current.Spec.NodeName).To(gomega.Equal(original.Spec.NodeName), "Pod %s/%s moved during an Operator-only restart", original.Namespace, original.Name)
	gomega.Expect(networkPodAddressMap(&current)).To(gomega.Equal(networkPodAddressMap(original)), "Pod %s/%s addresses changed during an Operator-only restart", original.Namespace, original.Name)
	return current.DeepCopy()
}

func networkAssertServiceRetained(ctx context.Context, framework *Framework, ready *operatorv1.KubeOVNInstallation, original *corev1.Service, families []networkAddressFamily) {
	ginkgo.GinkgoHelper()
	var current corev1.Service
	gomega.Expect(framework.Client.Get(ctx, types.NamespacedName{Namespace: original.Namespace, Name: original.Name}, &current)).To(gomega.Succeed())
	gomega.Expect(current.UID).To(gomega.Equal(original.UID), "Service %s/%s was recreated during an Operator-only restart", original.Namespace, original.Name)
	originalAddresses := networkAssertServiceAddresses(ready, original, families)
	currentAddresses := networkAssertServiceAddresses(ready, &current, families)
	gomega.Expect(currentAddresses).To(gomega.Equal(originalAddresses), "Service %s/%s ClusterIPs changed during an Operator-only restart", original.Namespace, original.Name)
}

func networkPodAddressMap(pod *corev1.Pod) map[networkAddressFamily]netip.Addr {
	ginkgo.GinkgoHelper()
	addresses, err := networkPodAddresses(pod)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	result := make(map[networkAddressFamily]netip.Addr, len(addresses))
	for _, address := range addresses {
		result[address.family] = address.ip
	}
	return result
}

func networkPoliciesExplicitlyDisabled(ready *operatorv1.KubeOVNInstallation) bool {
	return ready != nil && ready.Spec.Config != nil && ready.Spec.Config.NetworkPolicies != nil &&
		ready.Spec.Config.NetworkPolicies.Enabled != nil && !*ready.Spec.Config.NetworkPolicies.Enabled
}

func (h *networkHarness) waitICMP(ctx context.Context, client *corev1.Pod, target netip.Addr) {
	ginkgo.GinkgoHelper()
	command := "ping"
	if target.Is6() {
		command = "ping6"
	}
	gomega.Eventually(func(g gomega.Gomega) {
		execCtx, cancel := context.WithTimeout(ctx, networkExecTimeout)
		defer cancel()
		result, err := h.exec(execCtx, client, command, "-c", "1", "-W", "2", target.String())
		g.Expect(err).NotTo(gomega.HaveOccurred(), "exec %s from %s/%s to %s", command, client.Namespace, client.Name, target)
		g.Expect(result.exitCode).To(gomega.Equal(0), "%s to %s exited with %d: %s", command, target, result.exitCode, strings.TrimSpace(result.stderr))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func (h *networkHarness) waitHTTP(ctx context.Context, client *corev1.Pod, address netip.Addr, port int32) {
	ginkgo.GinkgoHelper()
	target := networkHTTPURL(address, port)
	gomega.Eventually(func(g gomega.Gomega) {
		h.assertHTTP(ctx, g, client, target, true)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func (h *networkHarness) waitHTTPPolicy(ctx context.Context, allowed, denied *corev1.Pod, address netip.Addr, port int32) {
	ginkgo.GinkgoHelper()
	target := networkHTTPURL(address, port)
	gomega.Eventually(func(g gomega.Gomega) {
		h.assertHTTP(ctx, g, allowed, target, true)
		h.assertHTTP(ctx, g, denied, target, false)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).MustPassRepeatedly(3).Should(gomega.Succeed())
}

func (h *networkHarness) assertHTTP(ctx context.Context, g gomega.Gomega, client *corev1.Pod, target string, allowed bool) {
	ginkgo.GinkgoHelper()
	execCtx, cancel := context.WithTimeout(ctx, networkExecTimeout)
	defer cancel()
	result, err := h.exec(execCtx, client, "wget", "-q", "-T", "2", "-O", "-", target)
	g.Expect(err).NotTo(gomega.HaveOccurred(), "exec wget from %s/%s to %s", client.Namespace, client.Name, target)
	if !allowed {
		g.Expect(result.exitCode).NotTo(gomega.Equal(0), "NetworkPolicy unexpectedly allowed wget from %s/%s to %s: %s", client.Namespace, client.Name, target, result.stdout)
		return
	}
	g.Expect(result.exitCode).To(gomega.Equal(0), "wget from %s/%s to %s exited with %d: %s", client.Namespace, client.Name, target, result.exitCode, strings.TrimSpace(result.stderr))
	g.Expect(strings.TrimSpace(result.stdout)).To(gomega.Equal(networkProbeBody), "unexpected HTTP response from %s", target)
}

func (h *networkHarness) waitServiceDNS(ctx context.Context, client *corev1.Pod, namespace, service string, expected netip.Addr) {
	ginkgo.GinkgoHelper()
	recordType := "A"
	if expected.Is6() {
		recordType = "AAAA"
	}
	fqdn := fmt.Sprintf("%s.%s.svc.cluster.local", service, namespace)
	gomega.Eventually(func(g gomega.Gomega) {
		execCtx, cancel := context.WithTimeout(ctx, networkExecTimeout)
		defer cancel()
		result, err := h.exec(execCtx, client, "nslookup", "-type="+recordType, fqdn)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "exec nslookup from %s/%s for %s", client.Namespace, client.Name, fqdn)
		output := result.stdout + "\n" + result.stderr
		g.Expect(result.exitCode).To(gomega.Equal(0), "nslookup %s %s exited with %d: %s", recordType, fqdn, result.exitCode, strings.TrimSpace(output))
		g.Expect(networkOutputContainsIP(output, expected)).To(gomega.BeTrue(), "nslookup %s %s did not return %s: %s", recordType, fqdn, expected, strings.TrimSpace(output))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func networkHTTPURL(address netip.Addr, port int32) string {
	return (&url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(address.String(), strconv.Itoa(int(port))),
		Path:   "/",
	}).String()
}

func networkOutputContainsIP(output string, expected netip.Addr) bool {
	expected = expected.Unmap()
	for _, token := range strings.Fields(output) {
		token = strings.Trim(token, "(),;")
		candidates := []string{token}
		if hash := strings.LastIndex(token, "#"); hash > 0 {
			candidates = append(candidates, token[:hash])
		}
		if host, _, err := net.SplitHostPort(token); err == nil {
			candidates = append(candidates, host)
		}
		if strings.HasPrefix(token, "[") {
			if end := strings.Index(token, "]"); end > 1 {
				candidates = append(candidates, token[1:end])
			}
		}
		for _, candidate := range candidates {
			address, err := netip.ParseAddr(strings.Trim(candidate, "[]"))
			if err == nil && address.Unmap() == expected {
				return true
			}
		}
	}
	return false
}

func (h *networkHarness) exec(ctx context.Context, pod *corev1.Pod, command ...string) (networkExecResult, error) {
	container := ""
	if len(pod.Spec.Containers) > 0 {
		container = pod.Spec.Containers[0].Name
	}
	request := h.clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(pod.Namespace).
		Name(pod.Name).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   command,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(h.framework.Config, http.MethodPost, request.URL())
	if err != nil {
		return networkExecResult{}, fmt.Errorf("create exec stream for Pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
	})
	result := networkExecResult{
		stdout: stdout.String(),
		stderr: stderr.String(),
	}
	if err == nil {
		return result, nil
	}
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		result.exitCode = exitErr.ExitStatus()
		return result, nil
	}
	return result, fmt.Errorf("exec in Pod %s/%s: %w", pod.Namespace, pod.Name, err)
}
