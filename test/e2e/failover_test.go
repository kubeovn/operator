//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/manager"
)

type operatorPair struct {
	leader, standby corev1.Pod
	holder          string
}

var _ = ginkgo.Describe("Operator leader election", ginkgo.Label("failover"), ginkgo.Serial, ginkgo.Ordered, func() {
	var deployment *appsv1.Deployment
	ginkgo.BeforeAll(func(ctx ginkgo.SpecContext) {
		waitReady(ctx)
		deployment = enableOperatorPair(ctx)
	})

	ginkgo.It("replaces a deleted standby without changing the Lease holder", func(ctx ginkgo.SpecContext) {
		pair := currentOperatorPair(ctx, deployment)
		gomega.Expect(f.Client.Delete(ctx, &pair.standby, client.Preconditions{UID: &pair.standby.UID})).To(gomega.Succeed())
		after := currentOperatorPair(ctx, deployment)
		gomega.Expect(after.holder).To(gomega.Equal(pair.holder))
		gomega.Expect(after.leader.UID).To(gomega.Equal(pair.leader.UID))
		gomega.Expect(after.standby.UID).NotTo(gomega.Equal(pair.standby.UID))
	})

	ginkgo.It("hands writes to the original standby after deleting only the leader", func(ctx ginkgo.SpecContext) {
		pair := currentOperatorPair(ctx, deployment)
		pair.deleteLeader(ctx)
		pair.checkWrite(ctx)
	})

	ginkgo.It("commits the newest target after a leader change during an unfinished rollout", func(ctx ginkgo.SpecContext) {
		pair := currentOperatorPair(ctx, deployment)
		namespace := operandNamespace(ctx)
		ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		byNode, nodes, err := rolloutPodsByNode(pods)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		seconds, err := rolloutPingerIntervalSeconds(ds)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		ginkgo.By("holding the first target at ManualUpdateRequired with healthy old Pods")
		patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"pinger":{"interval":"%ds","updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}}}`, seconds+10))
		rolloutWaitManualUpdate(ctx, namespace, seconds+10, nodes, byNode)
		pair.deleteLeader(ctx)
		pair.checkWrite(ctx)
	})

	ginkgo.It("elects the standby during a leader node outage and converges when the node returns", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		pair := currentOperatorPair(ctx, deployment)
		node := pair.leader.Spec.NodeName
		resume := kindInterrupt(ctx, node, true)
		pair.waitForStandby(ctx)
		kindWaitNode(ctx, node, false)
		ginkgo.By("requiring the new leader to repair a managed resource while the old leader is unreachable")
		deleteAndAwaitRepair(ctx, before, &corev1.ConfigMap{}, "ovn-vpc-nat-gw-config")
		pair.waitForStandby(ctx)
		resume(ctx)
		kindWaitNode(ctx, node, true)
		after := currentOperatorPair(ctx, deployment)
		gomega.Expect(after.leader.UID).To(gomega.Equal(pair.standby.UID))
		networkCheckFresh(ctx, waitReady(ctx), node)
	})
})

func enableOperatorPair(ctx context.Context) *appsv1.Deployment {
	ginkgo.GinkgoHelper()
	requiredEnv("E2E_KIND_WORKERS")
	d := &appsv1.Deployment{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}, d)).To(gomega.Succeed())
	gomega.Expect(d.Spec.Replicas).To(gomega.HaveValue(gomega.BeElementOf(int32(1), int32(2))))
	if *d.Spec.Replicas == 1 {
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) { scaleOperator(ctx, d, 1) })
		scaleOperator(ctx, d, 2)
	}
	return d
}

func operatorLeaseHolder(ctx context.Context, g gomega.Gomega) string {
	lease := &coordinationv1.Lease{}
	g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: f.OperatorNamespace, Name: manager.LeaderElectionID}, lease)).To(gomega.Succeed())
	g.Expect(lease.Spec.HolderIdentity).NotTo(gomega.BeNil())
	return *lease.Spec.HolderIdentity
}

// controller-runtime uses hostname_UUID. With host networking Kubernetes
// exposes the Node hostname, so require the two Pods to be on distinct Nodes.
func holdsLease(pod *corev1.Pod, holder string) bool {
	return strings.HasPrefix(holder, pod.Spec.NodeName+"_") || strings.HasPrefix(holder, pod.Name+"_")
}

func currentOperatorPair(ctx context.Context, deployment *appsv1.Deployment) operatorPair {
	ginkgo.GinkgoHelper()
	var pair operatorPair
	gomega.Eventually(func(g gomega.Gomega) {
		pods, err := activeDeploymentPods(ctx, deployment)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(pods).To(gomega.HaveLen(2))
		g.Expect(pods[0].Spec.NodeName).NotTo(gomega.Equal(pods[1].Spec.NodeName))
		for i := range pods {
			g.Expect(frameworkPodReady(&pods[i])).To(gomega.BeTrue())
		}
		holder := operatorLeaseHolder(ctx, g)
		if holdsLease(&pods[1], holder) {
			pods[0], pods[1] = pods[1], pods[0]
		}
		g.Expect(holdsLease(&pods[0], holder)).To(gomega.BeTrue(), "Lease holder %s", holder)
		pair = operatorPair{leader: pods[0], standby: pods[1], holder: holder}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return pair
}

func (pair operatorPair) deleteLeader(ctx context.Context) {
	ginkgo.GinkgoHelper()
	// Keep a freshly scheduled replacement from competing with the original standby.
	node := kindWaitNode(ctx, pair.leader.Spec.NodeName, true)
	gomega.Expect(node.Spec.Unschedulable).To(gomega.BeFalse())
	original := node.DeepCopy()
	node.Spec.Unschedulable = true
	gomega.Expect(f.Client.Patch(ctx, node, client.MergeFrom(original))).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
		schedulable := node.DeepCopy()
		schedulable.Spec.Unschedulable = false
		gomega.Expect(f.Client.Patch(ctx, schedulable, client.MergeFrom(node))).To(gomega.Succeed())
	})
	ginkgo.By("deleting elected Operator Pod " + pair.leader.Name)
	gomega.Expect(operatorLeaseHolder(ctx, gomega.Default)).To(gomega.Equal(pair.holder))
	gomega.Expect(f.Client.Delete(ctx, &pair.leader, client.Preconditions{UID: &pair.leader.UID})).To(gomega.Succeed())
	pair.waitForStandby(ctx)
}

func (pair operatorPair) waitForStandby(ctx context.Context) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		holder := operatorLeaseHolder(ctx, g)
		g.Expect(holder).NotTo(gomega.Equal(pair.holder))
		g.Expect(holdsLease(&pair.standby, holder)).To(gomega.BeTrue(), "Lease holder %s", holder)
		live := &corev1.Pod{}
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(&pair.standby), live)).To(gomega.Succeed())
		g.Expect(live.UID).To(gomega.Equal(pair.standby.UID))
		g.Expect(frameworkPodReady(live)).To(gomega.BeTrue())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func (pair operatorPair) checkWrite(ctx context.Context) {
	ginkgo.GinkgoHelper()
	ginkgo.By("requiring a new pinger configuration to reach every Pod under the new leader")
	namespace := operandNamespace(ctx)
	ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	seconds, err := rolloutPingerIntervalSeconds(ds)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	target := seconds + 20
	changed := patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"pinger":{"interval":"%ds","updateStrategy":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":1,"maxSurge":0}}}}}}`, target))
	ready := waitReady(ctx)
	gomega.Expect(ready.Generation).To(gomega.Equal(changed.Generation))
	updated, err := rolloutFetchPingerDaemonSet(ctx, namespace)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(updated.UID).To(gomega.Equal(ds.UID))
	gomega.Expect(updated.Status.DesiredNumberScheduled).To(gomega.BeNumerically(">", 0))
	pods, err := rolloutDaemonSetPods(ctx, namespace, updated)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(pods).To(gomega.HaveLen(int(ds.Status.DesiredNumberScheduled)))
	for i := range pods {
		container := rolloutPingerContainer(&pods[i].Spec)
		gomega.Expect(container).NotTo(gomega.BeNil())
		gomega.Expect(container.Args).To(gomega.ContainElement(fmt.Sprintf("--interval=%d", target)))
	}
	pair.waitForStandby(ctx)
}
