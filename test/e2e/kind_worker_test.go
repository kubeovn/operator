//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

var _ = ginkgo.Describe("Kind worker lifecycle", ginkgo.Serial, ginkgo.Ordered, ginkgo.Label("worker"), func() {
	ginkgo.It("installs OVS and CNI when a worker joins after installation", func(ctx ginkgo.SpecContext) {
		name := requiredEnv("E2E_JOIN_NODE")
		before := waitReady(ctx)
		gomega.Expect(apierrors.IsNotFound(f.Client.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))).To(gomega.BeTrue())
		ginkgo.By("registering the worker that was held back before CNI installation")
		kindDocker(ctx, "exec", kindWorkerID(ctx, name), "systemctl", "start", "kubelet")
		joined := kindWaitNode(ctx, name, true)
		gomega.Expect(string(joined.UID)).NotTo(gomega.Equal(requiredEnv("E2E_JOIN_OLD_UID")))
		kindCheckWorker(ctx, before, name)
	})

	ginkgo.It("recovers OVS, CNI and cross-node traffic after a non-Central worker restarts", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		name := requiredEnv("KIND_CLUSTER_NAME") + "-worker"
		for _, binding := range before.Status.Reconciliation.Applied.Bindings {
			gomega.Expect(binding.Node).NotTo(gomega.Equal(name))
		}
		node := kindWaitNode(ctx, name, true)
		resume := kindInterrupt(ctx, name, false)
		gomega.Expect(kindWaitNode(ctx, name, false).UID).To(gomega.Equal(node.UID))
		resume(ctx)
		gomega.Expect(kindWaitNode(ctx, name, true).UID).To(gomega.Equal(node.UID))
		kindCheckWorker(ctx, before, name)
	})
})

func kindCheckWorker(ctx context.Context, before *operatorv1.KubeOVNInstallation, name string) {
	ginkgo.GinkgoHelper()
	namespace := operandNamespace(ctx)
	gomega.Eventually(func(g gomega.Gomega) {
		for _, agent := range []string{"ovs-ovn", "kube-ovn-cni"} {
			ds := &appsv1.DaemonSet{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: agent}, ds)).To(gomega.Succeed())
			pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			byNode, _, err := rolloutPodsByNode(pods)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			pod := byNode[name]
			g.Expect(frameworkPodReady(&pod)).To(gomega.BeTrue(), "%s on %s", agent, name)
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	ready := waitReady(ctx)
	gomega.Expect(ready.Status.Reconciliation.Applied.Bindings).To(gomega.Equal(before.Status.Reconciliation.Applied.Bindings))
	networkCheckFresh(ctx, ready, name)
}

// Only the Kind runner knows which Docker IDs belonged to this new cluster.
// Verify the original container name and labels before disrupting a worker.
func kindWorkerID(ctx context.Context, name string) string {
	ginkgo.GinkgoHelper()
	cluster := requiredEnv("KIND_CLUSTER_NAME")
	gomega.Expect(f.KubeContext).To(gomega.Equal("kind-" + cluster))
	var workers map[string]string
	gomega.Expect(json.Unmarshal([]byte(requiredEnv("E2E_KIND_WORKERS")), &workers)).To(gomega.Succeed())
	id := workers[name]
	gomega.Expect(id).To(gomega.MatchRegexp("^[0-9a-f]{64}$"), "no recorded Kind worker ID for %s", name)
	format := `{{.Name}} {{index .Config.Labels "io.x-k8s.kind.cluster"}} {{index .Config.Labels "io.x-k8s.kind.role"}}`
	gomega.Expect(kindDocker(ctx, "inspect", "--type", "container", "--format", format, id)).To(gomega.Equal("/" + name + " " + cluster + " worker"))
	return id
}

func kindDocker(ctx context.Context, args ...string) string {
	ginkgo.GinkgoHelper()
	cmdCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, "docker", args...).CombinedOutput()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "docker %s: %s", args[0], out)
	return strings.TrimSpace(string(out))
}

// Pause preserves addresses across a simultaneous outage. A single worker
// restart exercises systemd, kubelet and the original Kind storage again.
func kindInterrupt(ctx context.Context, name string, pause bool) func(context.Context) {
	ginkgo.GinkgoHelper()
	id := kindWorkerID(ctx, name)
	down, up := "stop", "start"
	if pause {
		down, up = "pause", "unpause"
	}
	ginkgo.By(fmt.Sprintf("%s Kind worker %s", down, name))
	kindDocker(ctx, down, id)
	offline := true
	resume := func(ctx context.Context) {
		if offline {
			ginkgo.By(fmt.Sprintf("%s Kind worker %s", up, name))
			kindDocker(ctx, up, id)
			offline = false
		}
	}
	ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) { resume(ctx) })
	return resume
}

func kindWaitNode(ctx context.Context, name string, ready bool) *corev1.Node {
	ginkgo.GinkgoHelper()
	node := &corev1.Node{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(gomega.Succeed())
		g.Expect(networkNodeReady(node)).To(gomega.Equal(ready), "Node %s Ready", name)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return node
}
