//go:build e2e

package e2e

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

var _ = ginkgo.DescribeTable("Central worker outages", ginkgo.Serial, ginkgo.Label("central-failure"),
	func(ctx ginkgo.SpecContext, failures int) {
		before := waitReady(ctx)
		namespace := operandNamespace(ctx)
		db, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		revision := centralE2ETopologyRevision(before)
		slots := centralRepairE2ELoadAndVerify(ctx, before, namespace, 3, db, revision)
		leader := -1
		for i := range slots {
			if slots[i].Member.Status.Northbound.Role == operatorv1.DatabaseRoleLeader {
				leader = i
			}
		}
		gomega.Expect(leader).To(gomega.BeNumerically(">=", 0))
		ginkgo.By("taking the observed Northbound leader offline")
		var resume []func(context.Context)
		for i := range failures {
			slot := slots[(leader+i)%len(slots)]
			resume = append(resume, kindInterrupt(ctx, slot.Pod.Spec.NodeName, failures > 1))
		}
		for i := range failures {
			slot := slots[(leader+i)%len(slots)]
			node := kindWaitNode(ctx, slot.Pod.Spec.NodeName, false)
			gomega.Expect(node.UID).To(gomega.Equal(*slot.Member.Status.CurrentNodeUID))
		}

		if failures == 1 {
			expectCentralReelection(ctx, slots[leader])
			var survivors []centralE2ESlot
			for i := range slots {
				if i != leader {
					survivors = append(survivors, slots[i])
				}
			}
			observations := centralE2EObserveReadyDatabases(ctx, db, survivors)
			nb, sb := centralE2EExpectedMembers(slots)
			centralE2EExpectConvergedGroup("northbound", observations, nb)
			centralE2EExpectConvergedGroup("southbound", observations, sb)
		} else {
			ginkgo.By("waiting for the Operator to report the loss of both majorities")
			gomega.Eventually(func(g gomega.Gomega) {
				current := &operatorv1.KubeOVNInstallation{}
				g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(before), current)).To(gomega.Succeed())
				g.Expect(current.Generation).To(gomega.Equal(before.Generation))
				g.Expect(conditionStatus(current, "Available")).To(gomega.Equal(metav1.ConditionFalse))
				g.Expect(rolloutCondition(current, "Available").Reason).To(gomega.Equal("CentralQuorumLost"))
				g.Expect(conditionStatus(current, "Degraded")).To(gomega.Equal(metav1.ConditionTrue))
				g.Expect(current.Status.Central.NorthboundHealthyMembers).To(gomega.HaveValue(gomega.BeNumerically("<", 2)))
				g.Expect(current.Status.Central.SouthboundHealthyMembers).To(gomega.HaveValue(gomega.BeNumerically("<", 2)))
			}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		}
		expectNoCentralMove(ctx, before, slots)
		ginkgo.By("bringing back the original workers and waiting for upstream database recovery")
		for _, recoverWorker := range resume {
			recoverWorker(ctx)
		}
		for i := range failures {
			slot := slots[(leader+i)%len(slots)]
			node := kindWaitNode(ctx, slot.Pod.Spec.NodeName, true)
			gomega.Expect(node.UID).To(gomega.Equal(*slot.Member.Status.CurrentNodeUID))
		}
		recovered := centralRepairE2EVerify(ctx, namespace, 3, db, revision)
		for i := range slots {
			centralRepairE2EExpectStableIdentity(slots[i], recovered[i])
		}
		ready := waitReady(ctx)
		gomega.Expect(ready.Generation).To(gomega.Equal(before.Generation))
		gomega.Expect(ready.Status.Reconciliation.Applied.Bindings).To(gomega.Equal(before.Status.Reconciliation.Applied.Bindings))
		networkCheckFresh(ctx, ready, slots[leader].Pod.Spec.NodeName)
	},
	ginkgo.Entry("re-elects a leader and preserves the database path and voter identities after a worker restart", 1),
	ginkgo.Entry("reports quorum loss without replacing voters and observes recovery on the same workers", 2),
)

var _ = ginkgo.Describe("Departed Central worker", ginkgo.Serial, ginkgo.Label("replace-offline"), func() {
	ginkgo.It("moves only the authorized voter and resumes the recorded move under a new Operator leader", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		namespace := operandNamespace(ctx)
		db, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		revision := centralE2ETopologyRevision(before)
		slots := centralRepairE2ELoadAndVerify(ctx, before, namespace, 3, db, revision)
		services := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(3))
		pair := currentOperatorPair(ctx, enableOperatorPair(ctx))
		// The first two slots host the Operator pair. Fence the other worker
		// permanently, leaving the Kubernetes API and two voters running.
		source := slots[2]
		nodeName := source.Member.Spec.NodeName
		gomega.Expect(nodeName).NotTo(gomega.BeElementOf(pair.leader.Spec.NodeName, pair.standby.Spec.NodeName))
		target := kindWaitNode(ctx, requiredEnv(replaceE2ENodeEnv), true)
		replaceE2EExpectNodeSelector(before, target)
		for i := range slots {
			gomega.Expect(target.Name).NotTo(gomega.Equal(slots[i].Member.Spec.NodeName))
		}

		ginkgo.By("stopping the source worker and verifying that a spare alone does not authorize a move")
		kindDocker(ctx, "stop", kindWorkerID(ctx, nodeName))
		node := kindWaitNode(ctx, nodeName, false)
		gomega.Expect(node.UID).To(gomega.Equal(*source.Member.Status.CurrentNodeUID))
		expectCentralReelection(ctx, source)
		expectNoCentralMove(ctx, before, slots)

		ginkgo.By("removing the permanently stopped Node and requesting its replacement explicitly")
		gomega.Expect(f.Client.Delete(ctx, node, client.Preconditions{UID: &node.UID})).To(gomega.Succeed())
		gomega.Eventually(func() bool {
			return apierrors.IsNotFound(f.Client.Get(ctx, client.ObjectKeyFromObject(node), &corev1.Node{}))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.BeTrue())
		expectNoCentralMove(ctx, before, slots)
		request := source.Member.DeepCopy()
		request.Spec.NodeName = target.Name
		gomega.Expect(f.Client.Patch(ctx, request, client.MergeFrom(&source.Member))).To(gomega.Succeed())

		ginkgo.By("interrupting the elected Operator after the move is recorded and before placement commits")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(before), current)).To(gomega.Succeed())
			state := current.Status.Reconciliation
			g.Expect(state.ActiveSlot).To(gomega.Equal(source.Member.Name))
			g.Expect(state.MoveRef).NotTo(gomega.BeNil())
			g.Expect(state.MoveRef.UID).To(gomega.Equal(source.Member.UID))
			g.Expect(state.Applied.TopologyRevision).To(gomega.Equal(revision))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(replaceE2EPoll()).Should(gomega.Succeed())
		pair.deleteLeader(ctx)

		gomega.Eventually(func(g gomega.Gomega) {
			replaceE2EExpectCommittedMember(ctx, g, source.Member.Name, target.Name, revision+1)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		after := waitReady(ctx)
		pair.waitForStandby(ctx)
		final := centralRepairE2ELoadAndVerify(ctx, after, namespace, 3, db, revision+1)
		centralE2EExpectServiceSnapshotsPreserved(services, centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(3)))
		for i := range final {
			gomega.Expect(final[i].Member.UID).To(gomega.Equal(slots[i].Member.UID))
			oldBinding := before.Status.Reconciliation.Applied.Bindings[i]
			newBinding := after.Status.Reconciliation.Applied.Bindings[i]
			if i != source.Slot {
				gomega.Expect(newBinding).To(gomega.Equal(oldBinding))
				continue
			}
			gomega.Expect(newBinding.Node).To(gomega.Equal(target.Name))
			gomega.Expect(newBinding.NodeUID).To(gomega.Equal(target.UID))
			gomega.Expect(newBinding.NBCID).To(gomega.Equal(oldBinding.NBCID))
			gomega.Expect(newBinding.SBCID).To(gomega.Equal(oldBinding.SBCID))
			gomega.Expect(newBinding.NBSID).NotTo(gomega.Equal(oldBinding.NBSID))
			gomega.Expect(newBinding.SBSID).NotTo(gomega.Equal(oldBinding.SBSID))
		}
		networkCheckFresh(ctx, after, target.Name)
	})
})

func expectCentralReelection(ctx context.Context, offline centralE2ESlot) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
		central := current.Status.Central
		g.Expect(central).NotTo(gomega.BeNil())
		g.Expect(central.NorthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(2))))
		g.Expect(central.SouthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(2))))
		for _, leader := range []*string{central.NorthboundLeader, central.SouthboundLeader} {
			g.Expect(leader).To(gomega.HaveValue(gomega.And(gomega.Not(gomega.BeEmpty()), gomega.Not(gomega.Equal(offline.Pod.Name)))))
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func expectNoCentralMove(ctx context.Context, before *operatorv1.KubeOVNInstallation, slots []centralE2ESlot) {
	ginkgo.GinkgoHelper()
	current := installation(ctx)
	gomega.Expect(current.UID).To(gomega.Equal(before.UID))
	gomega.Expect(centralE2ETopologyRevision(current)).To(gomega.Equal(centralE2ETopologyRevision(before)))
	state := current.Status.Reconciliation
	gomega.Expect(state.MoveRef).To(gomega.BeNil())
	gomega.Expect(state.ActiveSlot).To(gomega.BeEmpty())
	gomega.Expect(state.Bindings).To(gomega.Equal(before.Status.Reconciliation.Bindings))
	gomega.Expect(state.Applied.Bindings).To(gomega.Equal(before.Status.Reconciliation.Applied.Bindings))
	for i := range slots {
		member := &operatorv1.OVNCentralMember{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(&slots[i].Member), member)).To(gomega.Succeed())
		gomega.Expect(member.UID).To(gomega.Equal(slots[i].Member.UID))
		gomega.Expect(member.Spec).To(gomega.Equal(slots[i].Member.Spec))
		gomega.Expect(member.Status.Replacement).To(gomega.BeNil())
	}
}
