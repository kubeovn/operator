//go:build e2e

package e2e

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

var _ = ginkgo.Describe("Single-replica OVN Central safety", ginkgo.Label("single"), ginkgo.Serial, func() {
	ginkgo.It("should reject a Node move without changing workloads or databases", func(ctx ginkgo.SpecContext) {
		targetNodeName := requiredEnv(replaceE2ENodeEnv)
		before := waitReady(ctx)
		gomega.Expect(centralE2EReplicaCount(before)).To(gomega.Equal(1), "the single suite requires a single-replica Central installation")
		namespace := operandNamespace(ctx)
		beforeSlots := centralE2ELoadSlots(ctx, namespace, 1)
		dbClient, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		beforeObservations := centralE2EObserveReadyDatabases(ctx, dbClient, beforeSlots)
		centralE2EValidateState(ctx, before, beforeSlots, beforeObservations, centralE2ETopologyRevision(before))
		source := beforeSlots[0]
		originalNodeName := source.Member.Spec.NodeName
		gomega.Expect(targetNodeName).NotTo(gomega.Equal(originalNodeName), "%s must differ from the current Central Node %s", replaceE2ENodeEnv, originalNodeName)
		targetNode := &corev1.Node{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: targetNodeName}, targetNode)).To(gomega.Succeed())
		gomega.Expect(replaceE2ENodeReady(targetNode)).To(gomega.BeTrue(), "replacement Node %s is not Ready", targetNodeName)
		replaceE2EExpectNodeSelector(before, targetNode)
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			current := &operatorv1.OVNCentralMember{}
			gomega.Expect(f.Client.Get(cleanupCtx, client.ObjectKey{Name: source.Member.Name}, current)).To(gomega.Succeed())
			if current.Spec.NodeName != originalNodeName {
				previous := current.DeepCopy()
				current.Spec.NodeName = originalNodeName
				gomega.Expect(f.Client.Patch(cleanupCtx, current, client.MergeFrom(previous))).To(gomega.Succeed())
			}
			waitReady(cleanupCtx)
		})
		ginkgo.By("changing the sole member's desired Node")
		desired := source.Member.DeepCopy()
		previous := desired.DeepCopy()
		desired.Spec.NodeName = targetNodeName
		gomega.Expect(f.Client.Patch(ctx, desired, client.MergeFrom(previous))).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			currentMember := &operatorv1.OVNCentralMember{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(conditionStatus(current, "Available")).To(gomega.Equal(metav1.ConditionTrue))
			degraded := apimeta.FindStatusCondition(current.Status.Conditions, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Reason).To(gomega.Equal("UnsupportedMemberReplacement"))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("single-replica Central member replacement is not supported"))
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: source.Member.Name}, currentMember)).To(gomega.Succeed())
			g.Expect(currentMember.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*currentMember.Status.ObservedGeneration).To(gomega.Equal(currentMember.Generation))
			g.Expect(currentMember.Status.Replacement).To(gomega.BeNil())
			ready := apimeta.FindStatusCondition(currentMember.Status.Conditions, "Ready")
			g.Expect(ready).NotTo(gomega.BeNil())
			g.Expect(ready.Status).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(ready.Reason).To(gomega.Equal("PlacementPending"))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		afterSlots := centralE2ELoadSlots(ctx, namespace, 1)
		afterObservations := centralE2EObserveReadyDatabases(ctx, dbClient, afterSlots)
		afterSource := afterSlots[0]
		gomega.Expect([]any{afterSource.Member.UID, afterSource.Member.Status.CurrentNode, afterSource.Member.Status.CurrentNodeUID, afterSource.Member.Status.Address, afterSource.Member.Status.Storage, afterSource.Member.Status.TopologyRevision, afterSource.Member.Status.WorkloadRef, afterSource.Member.Status.Northbound, afterSource.Member.Status.Southbound}).To(
			gomega.Equal([]any{source.Member.UID, source.Member.Status.CurrentNode, source.Member.Status.CurrentNodeUID, source.Member.Status.Address, source.Member.Status.Storage, source.Member.Status.TopologyRevision, source.Member.Status.WorkloadRef, source.Member.Status.Northbound, source.Member.Status.Southbound}),
		)
		gomega.Expect([]any{afterSource.Deployment.UID, afterSource.Deployment.Generation, afterSource.Pod.UID, afterSource.Pod.Spec.NodeName}).To(gomega.Equal([]any{source.Deployment.UID, source.Deployment.Generation, source.Pod.UID, source.Pod.Spec.NodeName}))
		old, current := beforeObservations[0], afterObservations[0]
		gomega.Expect(current.PodUID).To(gomega.Equal(old.PodUID))
		gomega.Expect(current.StoragePath).To(gomega.Equal(old.StoragePath))
		gomega.Expect(current.Standalone).To(gomega.Equal(old.Standalone))
		gomega.Expect(current.NB.CID).To(gomega.Equal(old.NB.CID))
		gomega.Expect(current.NB.SID).To(gomega.Equal(old.NB.SID))
		gomega.Expect(current.NB.Members).To(gomega.Equal(old.NB.Members))
		gomega.Expect(current.SB.CID).To(gomega.Equal(old.SB.CID))
		gomega.Expect(current.SB.SID).To(gomega.Equal(old.SB.SID))
		gomega.Expect(current.SB.Members).To(gomega.Equal(old.SB.Members))
	})
})
