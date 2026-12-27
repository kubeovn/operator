//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

const (
	replaceE2ENodeEnv        = "E2E_REPLACEMENT_NODE"
	replaceE2EFinePoll       = 500 * time.Millisecond
	replaceE2EControllerName = "kube-ovn-controller"
	replaceE2EEnvOVNDBIPs    = "OVN_DB_IPS"
	replaceE2EEnvNodeIPs     = "NODE_IPS"
	replaceE2EEnvStorageID   = "OVN_STORAGE_ID"
)

type replaceE2EClientSnapshot struct {
	Kind       string
	Namespace  string
	Name       string
	UID        types.UID
	Generation int64
	OVNDBIPs   string
}

var _ = ginkgo.Describe("OVN Central planned member replacement", ginkgo.Label("replace"), ginkgo.Serial, func() {
	ginkgo.It("should move one voter while preserving Services and resume after an Operator restart", func(ctx ginkgo.SpecContext) {
		targetNodeName := requiredEnv(replaceE2ENodeEnv)

		ginkgo.By("verifying the ready three-voter baseline and spare Node prerequisites")
		before := waitReady(ctx)
		replicaCount := centralE2EReplicaCount(before)
		gomega.Expect(replicaCount).To(gomega.Equal(3), "the replace suite requires a three-voter Central installation")
		namespace := operandNamespace(ctx)
		beforeAppliedRevision := centralE2EAppliedRevision(before)
		beforeTopologyRevision := centralE2ETopologyRevision(before)
		beforeSlots := centralE2ELoadSlots(ctx, namespace, replicaCount)
		beforeServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))

		dbClient, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		beforeObservations := centralE2EObserveReadyDatabases(ctx, dbClient, beforeSlots)
		centralE2EValidateState(ctx, before, beforeSlots, beforeObservations, beforeTopologyRevision)
		centralE2EExpectMemberEndpoints(ctx, namespace, beforeSlots)

		beforeClients, err := replaceE2EClientSnapshots(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		replaceE2EExpectClientBaseline(beforeClients, beforeSlots)
		beforeNodeIPs := make([]string, len(beforeSlots))
		for i := range beforeSlots {
			value, found := replaceE2EPodEnv(&beforeSlots[i].Pod.Spec, replaceE2EEnvNodeIPs)
			gomega.Expect(found).To(gomega.BeTrue(), "Central Pod %s has no %s environment variable", beforeSlots[i].Pod.Name, replaceE2EEnvNodeIPs)
			beforeNodeIPs[i] = value
		}

		targetNode := &corev1.Node{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: targetNodeName}, targetNode)).To(gomega.Succeed(),
			"%s=%s must identify an existing Kubernetes Node", replaceE2ENodeEnv, targetNodeName)
		gomega.Expect(replaceE2ENodeReady(targetNode)).To(gomega.BeTrue(), "replacement Node %s is not Ready", targetNodeName)
		gomega.Expect(targetNode.Spec.Unschedulable).To(gomega.BeFalse(), "replacement Node %s is unschedulable", targetNodeName)
		gomega.Expect(targetNode.UID).NotTo(gomega.BeEmpty(), "replacement Node %s has no UID", targetNodeName)
		targetAddress := centralE2ENodePrimaryInternalIP(targetNode)
		gomega.Expect(targetAddress).NotTo(gomega.BeEmpty(), "replacement Node %s has no valid primary InternalIP", targetNodeName)
		replaceE2EExpectNodeSelector(before, targetNode)
		for i := range beforeSlots {
			gomega.Expect(targetNodeName).NotTo(gomega.Equal(beforeSlots[i].Member.Spec.NodeName), "replacement Node %s is already used by %s", targetNodeName, beforeSlots[i].Member.Name)
			gomega.Expect(targetNode.UID).NotTo(gomega.Equal(*beforeSlots[i].Member.Status.CurrentNodeUID), "replacement Node UID is already used by %s", beforeSlots[i].Member.Name)
			gomega.Expect(targetAddress).NotTo(gomega.Equal(*beforeSlots[i].Member.Status.Address), "replacement Node address is already used by %s", beforeSlots[i].Member.Name)
		}

		slot := replaceE2ESelectSlot(beforeObservations)
		if slot != 0 {
			ginkgo.By(fmt.Sprintf("moving Central slot %s, which currently leads a database", centralE2ESlotName(slot)))
		}
		source := beforeSlots[slot]
		gomega.Expect(source.Member.Status.Northbound).NotTo(gomega.BeNil())
		gomega.Expect(source.Member.Status.Southbound).NotTo(gomega.BeNil())
		gomega.Expect(source.Member.Status.Storage).NotTo(gomega.BeNil())
		sourceNode := source.Member.Spec.NodeName
		sourceNBID := source.Member.Status.Northbound.ServerID
		sourceSBID := source.Member.Status.Southbound.ServerID
		storagePath := source.Member.Status.Storage.Path

		host, err := dbClient.Inspect(ctx, namespace, model.Binding{
			Node: targetNodeName, NodeUID: targetNode.UID, Address: targetAddress, StoragePath: storagePath, Mode: "join",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "inspect replacement Node %s; it must run a Kube-OVN hostPID workload that can verify %s", targetNodeName, storagePath)
		gomega.Expect(host.StorageID).NotTo(gomega.BeEmpty(), "replacement Node %s storage has no stable identity", targetNodeName)
		gomega.Expect(host.Clean).To(gomega.BeTrue(), "replacement Node %s storage at %s is not clean", targetNodeName, storagePath)
		gomega.Expect(host.Idle).To(gomega.BeTrue(), "replacement Node %s storage at %s is still in use", targetNodeName, storagePath)

		operator := &appsv1.Deployment{}
		operatorKey := client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}
		gomega.Expect(f.Client.Get(ctx, operatorKey, operator)).To(gomega.Succeed())
		operatorReplicas := ptr.Deref(operator.Spec.Replicas, 1)
		gomega.Expect(operatorReplicas).To(gomega.BeNumerically(">", 0))

		payload, err := json.Marshal(map[string]any{"spec": map[string]any{"nodeName": targetNodeName}})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		desiredMember := source.Member.DeepCopy()
		ginkgo.By(fmt.Sprintf("changing OVNCentralMember/%s nodeName from %s to %s", source.Member.Name, sourceNode, targetNodeName))
		gomega.Expect(f.Client.Patch(ctx, desiredMember, client.RawPatch(types.MergePatchType, payload))).To(gomega.Succeed())

		var midway operatorv1.OVNCentralMember
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.OVNCentralMember{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: source.Member.Name}, current)).To(gomega.Succeed())
			replacement := current.Status.Replacement
			processed := current.Status.ObservedGeneration != nil && *current.Status.ObservedGeneration == current.Generation
			if processed && replacement == nil && current.Status.CurrentNode != nil && *current.Status.CurrentNode == targetNodeName &&
				current.Status.TopologyRevision != nil && *current.Status.TopologyRevision == beforeTopologyRevision+1 {
				gomega.StopTrying("replacement committed before the Operator could be stopped").Now()
			}
			g.Expect(replacement).NotTo(gomega.BeNil(), "waiting for the Operator to journal the replacement")
			rank := replaceE2EStageRank(replacement.Stage)
			g.Expect(rank).To(gomega.BeNumerically(">=", replaceE2EStageRank(operatorv1.ReplacementStageJoiningNewMember)),
				"waiting for the replacement to reach JoiningNewMember, current stage is %s", replacement.Stage)
			g.Expect(rank).To(gomega.BeNumerically("<=", replaceE2EStageRank(operatorv1.ReplacementStageCommitting)),
				"replacement has already reached %s before interruption", replacement.Stage)
			midway = *current.DeepCopy()
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(replaceE2EPoll()).Should(gomega.Succeed())

		gomega.Expect(midway.Status.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*midway.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReplacing))
		gomega.Expect(midway.Spec.NodeName).To(gomega.Equal(targetNodeName))
		gomega.Expect(midway.Status.CurrentNode).NotTo(gomega.BeNil())
		gomega.Expect(*midway.Status.CurrentNode).To(gomega.Equal(sourceNode), "placement must not publish before replacement commits")
		gomega.Expect(midway.Status.TopologyRevision).NotTo(gomega.BeNil())
		gomega.Expect(*midway.Status.TopologyRevision).To(gomega.Equal(beforeTopologyRevision), "topology revision must advance only on commit")
		midReplacement := midway.Status.Replacement
		gomega.Expect(midReplacement).NotTo(gomega.BeNil())
		gomega.Expect(midReplacement.SourceNode).To(gomega.Equal(sourceNode))
		gomega.Expect(midReplacement.TargetNode).To(gomega.Equal(targetNodeName))
		gomega.Expect(midReplacement.TargetNodeUID).NotTo(gomega.BeNil())
		gomega.Expect(*midReplacement.TargetNodeUID).To(gomega.Equal(targetNode.UID))
		gomega.Expect(midReplacement.TargetGeneration).To(gomega.Equal(midway.Generation))
		gomega.Expect(midReplacement.Northbound.OldServerID).NotTo(gomega.BeNil())
		gomega.Expect(centralE2EIDMatches(*midReplacement.Northbound.OldServerID, sourceNBID)).To(gomega.BeTrue())
		gomega.Expect(midReplacement.Southbound.OldServerID).NotTo(gomega.BeNil())
		gomega.Expect(centralE2EIDMatches(*midReplacement.Southbound.OldServerID, sourceSBID)).To(gomega.BeTrue())
		gomega.Expect(midReplacement.Northbound.NewServerID).NotTo(gomega.BeNil())
		gomega.Expect(midReplacement.Southbound.NewServerID).NotTo(gomega.BeNil())
		interruptedNBID := *midReplacement.Northbound.NewServerID
		interruptedSBID := *midReplacement.Southbound.NewServerID
		gomega.Expect(centralE2EIDMatches(interruptedNBID, sourceNBID)).To(gomega.BeFalse())
		gomega.Expect(centralE2EIDMatches(interruptedSBID, sourceSBID)).To(gomega.BeFalse())

		ginkgo.By("stopping the Operator and verifying the replacement journal still records an uncommitted move")
		restoreNeeded := true
		restoreOperator := func(restoreCtx context.Context) {
			if restoreNeeded {
				replaceE2EScaleOperator(restoreCtx, operator, operatorReplicas)
				restoreNeeded = false
			}
		}
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			restoreOperator(cleanupCtx)
		})
		replaceE2EScaleOperator(ctx, operator, 0)

		// The journal is written before status. Read it after all old Operator
		// Pods exit, with no new Operator able to advance the move yet.
		record, err := journal.Open(ctx, f.Client, namespace, before.UID)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(record.Exists).To(gomega.BeTrue())
		gomega.Expect(record.State.Applied).NotTo(gomega.BeNil())
		gomega.Expect(record.State.Applied.Revision).To(gomega.Equal(beforeAppliedRevision))
		gomega.Expect(record.State.Applied.TopologyRevision).To(gomega.Equal(beforeTopologyRevision))
		gomega.Expect(record.State.Move["slot"]).To(gomega.Equal(source.Member.Name), "replacement checkpoint disappeared before the old Operator exited")
		gomega.Expect(record.State.Bindings).To(gomega.HaveLen(replicaCount))
		targetBinding := record.State.Bindings[slot]
		gomega.Expect(targetBinding.Node).To(gomega.Equal(targetNodeName))
		gomega.Expect(targetBinding.NBSID).To(gomega.Equal(interruptedNBID))
		gomega.Expect(targetBinding.SBSID).To(gomega.Equal(interruptedSBID))

		ginkgo.By("restoring the Operator replicas to resume the recorded move")
		restoreOperator(ctx)

		newTopologyRevision := beforeTopologyRevision + 1
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.OVNCentralMember{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: source.Member.Name}, current)).To(gomega.Succeed())
			g.Expect(current.Status.Replacement).To(gomega.BeNil())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(current.Status.Phase).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReady))
			g.Expect(current.Status.CurrentNode).NotTo(gomega.BeNil())
			g.Expect(*current.Status.CurrentNode).To(gomega.Equal(targetNodeName))
			g.Expect(current.Status.TopologyRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.TopologyRevision).To(gomega.Equal(newTopologyRevision))

			inst := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, inst)).To(gomega.Succeed())
			g.Expect(inst.Status.Central).NotTo(gomega.BeNil())
			g.Expect(inst.Status.Central.TopologyRevision).NotTo(gomega.BeNil())
			g.Expect(*inst.Status.Central.TopologyRevision).To(gomega.Equal(newTopologyRevision))
			g.Expect(inst.Status.AppliedRevision).NotTo(gomega.BeNil())
			g.Expect(*inst.Status.AppliedRevision).To(gomega.BeNumerically(">", beforeAppliedRevision))
			g.Expect(conditionStatus(inst, "Available")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(conditionStatus(inst, "Progressing")).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(conditionStatus(inst, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(conditionStatus(inst, "CentralTopologyConsistent")).To(gomega.Equal(metav1.ConditionTrue))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(replaceE2EPoll()).Should(gomega.Succeed())

		after := waitReady(ctx)
		afterSlots := centralE2ELoadSlots(ctx, namespace, replicaCount)
		afterServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))
		centralE2EExpectServiceSnapshotsPreserved(beforeServices, afterServices)
		afterObservations := centralE2EObserveReadyDatabases(ctx, dbClient, afterSlots)
		centralE2EValidateState(ctx, after, afterSlots, afterObservations, newTopologyRevision)
		centralE2EExpectMemberEndpoints(ctx, namespace, afterSlots)

		afterClients, err := replaceE2EClientSnapshots(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		replaceE2EExpectClientsPreserved(beforeClients, afterClients, afterSlots)

		ginkgo.By("verifying placement, database membership, storage and Service access after resumption")
		beforeNBClusterID := beforeObservations[0].NB.CID
		beforeSBClusterID := beforeObservations[0].SB.CID
		finalNodeIPs := make([]string, len(afterSlots))
		for i := range afterSlots {
			gomega.Expect(afterSlots[i].Member.Status.Address).NotTo(gomega.BeNil())
			finalNodeIPs[i] = *afterSlots[i].Member.Status.Address
			gomega.Expect(centralE2EIDMatches(afterObservations[i].NB.CID, beforeNBClusterID)).To(gomega.BeTrue(), "Northbound cluster ID changed on slot %s", centralE2ESlotName(i))
			gomega.Expect(centralE2EIDMatches(afterObservations[i].SB.CID, beforeSBClusterID)).To(gomega.BeTrue(), "Southbound cluster ID changed on slot %s", centralE2ESlotName(i))
			gomega.Expect(replaceE2EMembershipContains(afterObservations[i].NB.Members, sourceNBID)).To(gomega.BeFalse(), "retired Northbound voter %s remains on slot %s", sourceNBID, centralE2ESlotName(i))
			gomega.Expect(replaceE2EMembershipContains(afterObservations[i].SB.Members, sourceSBID)).To(gomega.BeFalse(), "retired Southbound voter %s remains on slot %s", sourceSBID, centralE2ESlotName(i))
		}

		movedBefore := beforeSlots[slot]
		movedAfter := afterSlots[slot]
		movedObservation := afterObservations[slot]
		gomega.Expect(movedAfter.Member.UID).To(gomega.Equal(movedBefore.Member.UID))
		gomega.Expect(movedAfter.Member.Spec.NodeName).To(gomega.Equal(targetNodeName))
		gomega.Expect(movedAfter.Member.Status.CurrentNode).NotTo(gomega.BeNil())
		gomega.Expect(*movedAfter.Member.Status.CurrentNode).To(gomega.Equal(targetNodeName))
		gomega.Expect(movedAfter.Member.Status.CurrentNodeUID).NotTo(gomega.BeNil())
		gomega.Expect(*movedAfter.Member.Status.CurrentNodeUID).To(gomega.Equal(targetNode.UID))
		gomega.Expect(movedAfter.Member.Status.Address).NotTo(gomega.BeNil())
		gomega.Expect(*movedAfter.Member.Status.Address).To(gomega.Equal(targetAddress))
		gomega.Expect(movedAfter.Member.Status.Northbound).NotTo(gomega.BeNil())
		gomega.Expect(movedAfter.Member.Status.Southbound).NotTo(gomega.BeNil())
		gomega.Expect(centralE2EIDMatches(movedAfter.Member.Status.Northbound.ServerID, interruptedNBID)).To(gomega.BeTrue(), "resumed Northbound voter did not reuse its recorded new SID")
		gomega.Expect(centralE2EIDMatches(movedAfter.Member.Status.Southbound.ServerID, interruptedSBID)).To(gomega.BeTrue(), "resumed Southbound voter did not reuse its recorded new SID")
		gomega.Expect(movedAfter.Deployment.UID).To(gomega.Equal(movedBefore.Deployment.UID))
		gomega.Expect(movedAfter.Deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(targetNodeName))
		gomega.Expect(movedAfter.Pod.UID).NotTo(gomega.Equal(movedBefore.Pod.UID))
		gomega.Expect(movedAfter.Pod.Spec.NodeName).To(gomega.Equal(targetNodeName))
		gomega.Expect(centralE2EPodHasAddress(&movedAfter.Pod, targetAddress)).To(gomega.BeTrue())

		storageID, found := replaceE2EPodEnv(&movedAfter.Pod.Spec, replaceE2EEnvStorageID)
		gomega.Expect(found).To(gomega.BeTrue(), "replacement Central Pod has no %s environment variable", replaceE2EEnvStorageID)
		gomega.Expect(movedObservation.StorageID).NotTo(gomega.BeEmpty())
		gomega.Expect(movedObservation.StorageID).To(gomega.Equal(storageID))
		dbIPs, found := replaceE2EPodEnv(&movedAfter.Pod.Spec, replaceE2EEnvOVNDBIPs)
		gomega.Expect(found).To(gomega.BeTrue())
		gomega.Expect(dbIPs).To(gomega.Equal(replaceE2EMemberServiceIPList(afterSlots)))
		nodeIPs, found := replaceE2EPodEnv(&movedAfter.Pod.Spec, replaceE2EEnvNodeIPs)
		gomega.Expect(found).To(gomega.BeTrue())
		gomega.Expect(nodeIPs).To(gomega.Equal(strings.Join(finalNodeIPs, ",")))

		for i := range afterSlots {
			if i == slot {
				continue
			}
			retainedBefore := beforeSlots[i]
			retainedAfter := afterSlots[i]
			gomega.Expect(retainedAfter.Member.UID).To(gomega.Equal(retainedBefore.Member.UID))
			gomega.Expect(retainedAfter.Member.Spec.NodeName).To(gomega.Equal(retainedBefore.Member.Spec.NodeName))
			gomega.Expect(retainedAfter.Member.Status.CurrentNode).NotTo(gomega.BeNil())
			gomega.Expect(*retainedAfter.Member.Status.CurrentNode).To(gomega.Equal(*retainedBefore.Member.Status.CurrentNode))
			gomega.Expect(retainedAfter.Member.Status.CurrentNodeUID).To(gomega.Equal(retainedBefore.Member.Status.CurrentNodeUID))
			gomega.Expect(retainedAfter.Member.Status.Address).To(gomega.Equal(retainedBefore.Member.Status.Address))
			gomega.Expect(retainedAfter.Member.Status.Northbound).NotTo(gomega.BeNil())
			gomega.Expect(retainedAfter.Member.Status.Southbound).NotTo(gomega.BeNil())
			gomega.Expect(centralE2EIDMatches(retainedAfter.Member.Status.Northbound.ClusterID, retainedBefore.Member.Status.Northbound.ClusterID)).To(gomega.BeTrue())
			gomega.Expect(centralE2EIDMatches(retainedAfter.Member.Status.Northbound.ServerID, retainedBefore.Member.Status.Northbound.ServerID)).To(gomega.BeTrue())
			gomega.Expect(centralE2EIDMatches(retainedAfter.Member.Status.Southbound.ClusterID, retainedBefore.Member.Status.Southbound.ClusterID)).To(gomega.BeTrue())
			gomega.Expect(centralE2EIDMatches(retainedAfter.Member.Status.Southbound.ServerID, retainedBefore.Member.Status.Southbound.ServerID)).To(gomega.BeTrue())
			gomega.Expect(retainedAfter.Deployment.UID).To(gomega.Equal(retainedBefore.Deployment.UID))
			gomega.Expect(retainedAfter.Pod.UID).To(gomega.Equal(retainedBefore.Pod.UID), "retained Central slot %s must not restart", centralE2ESlotName(i))
			gomega.Expect(retainedAfter.Pod.Spec.NodeName).To(gomega.Equal(retainedBefore.Pod.Spec.NodeName))
			retainedNodeIPs, ok := replaceE2EPodEnv(&retainedAfter.Pod.Spec, replaceE2EEnvNodeIPs)
			gomega.Expect(ok).To(gomega.BeTrue())
			gomega.Expect(retainedNodeIPs).To(gomega.Equal(beforeNodeIPs[i]))
		}
	})
})

type replaceE2EClientSnapshotSet []replaceE2EClientSnapshot

func replaceE2EScaleOperator(ctx context.Context, operator *appsv1.Deployment, replicas int32) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(operator), current)).To(gomega.Succeed())
		g.Expect(current.UID).To(gomega.Equal(operator.UID), "Operator Deployment changed during the replacement test")
		if ptr.Deref(current.Spec.Replicas, 1) != replicas {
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
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(replaceE2EPoll()).Should(gomega.Succeed())
}

func replaceE2EStageRank(stage operatorv1.ReplacementStage) int {
	switch stage {
	case operatorv1.ReplacementStagePreparing:
		return 1
	case operatorv1.ReplacementStageStoppingSource:
		return 2
	case operatorv1.ReplacementStageRemovingOldMember:
		return 3
	case operatorv1.ReplacementStageJoiningNewMember:
		return 4
	case operatorv1.ReplacementStageVerifying:
		return 5
	case operatorv1.ReplacementStageUpdatingEndpoints:
		return 6
	case operatorv1.ReplacementStageCommitting:
		return 7
	default:
		return 0
	}
}

func replaceE2EPoll() time.Duration {
	if poll > 0 && poll < replaceE2EFinePoll {
		return poll
	}
	return replaceE2EFinePoll
}

func replaceE2ENodeReady(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return node.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

func replaceE2EExpectNodeSelector(in *operatorv1.KubeOVNInstallation, node *corev1.Node) {
	ginkgo.GinkgoHelper()
	if in.Spec.Config == nil || in.Spec.Config.Central == nil {
		return
	}
	for key, want := range in.Spec.Config.Central.NodeSelector {
		got, found := node.Labels[key]
		gomega.Expect(found).To(gomega.BeTrue(), "replacement Node %s does not have selector label %s", node.Name, key)
		gomega.Expect(got).To(gomega.Equal(want), "replacement Node %s label %s does not match spec.config.central.nodeSelector", node.Name, key)
	}
}

func replaceE2ESelectSlot(observations []model.Observation) int {
	firstLeader := -1
	for i := range observations {
		nbLeader := strings.EqualFold(observations[i].NB.Role, "Leader")
		sbLeader := strings.EqualFold(observations[i].SB.Role, "Leader")
		if nbLeader && sbLeader {
			return i
		}
		if firstLeader < 0 && (nbLeader || sbLeader) {
			firstLeader = i
		}
	}
	if firstLeader >= 0 {
		return firstLeader
	}
	return 0
}

func replaceE2EPodEnv(spec *corev1.PodSpec, name string) (string, bool) {
	if spec == nil {
		return "", false
	}
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			for j := range containers[i].Env {
				if containers[i].Env[j].Name == name {
					return containers[i].Env[j].Value, true
				}
			}
		}
	}
	return "", false
}

func replaceE2EClientSnapshots(ctx context.Context, namespace string) (replaceE2EClientSnapshotSet, error) {
	result := make(replaceE2EClientSnapshotSet, 0)
	deployments := &appsv1.DeploymentList{}
	if err := f.Client.List(ctx, deployments, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list Deployments in %s: %w", namespace, err)
	}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if deployment.Labels["app.kubernetes.io/name"] == "ovn-central" || deployment.Labels["app"] == "ovn-central" {
			continue
		}
		value, found := replaceE2EPodEnv(&deployment.Spec.Template.Spec, replaceE2EEnvOVNDBIPs)
		if !found {
			continue
		}
		result = append(result, replaceE2EClientSnapshot{
			Kind: "Deployment", Namespace: deployment.Namespace, Name: deployment.Name,
			UID: deployment.UID, Generation: deployment.Generation, OVNDBIPs: value,
		})
	}
	daemonSets := &appsv1.DaemonSetList{}
	if err := f.Client.List(ctx, daemonSets, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list DaemonSets in %s: %w", namespace, err)
	}
	for i := range daemonSets.Items {
		daemonSet := &daemonSets.Items[i]
		value, found := replaceE2EPodEnv(&daemonSet.Spec.Template.Spec, replaceE2EEnvOVNDBIPs)
		if !found {
			continue
		}
		result = append(result, replaceE2EClientSnapshot{
			Kind: "DaemonSet", Namespace: daemonSet.Namespace, Name: daemonSet.Name,
			UID: daemonSet.UID, Generation: daemonSet.Generation, OVNDBIPs: value,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Kind != result[j].Kind {
			return result[i].Kind < result[j].Kind
		}
		return result[i].Name < result[j].Name
	})
	return result, nil
}

func replaceE2EExpectClientBaseline(snapshots replaceE2EClientSnapshotSet, slots []centralE2ESlot) {
	ginkgo.GinkgoHelper()
	wantDBIPs := replaceE2EMemberServiceIPList(slots)
	names := make(map[string]bool, len(snapshots))
	for i := range snapshots {
		names[snapshots[i].Kind+"/"+snapshots[i].Name] = true
		gomega.Expect(snapshots[i].OVNDBIPs).To(gomega.Equal(wantDBIPs),
			"%s/%s must address NB and SB through the ordered member Services", snapshots[i].Namespace, snapshots[i].Name)
	}
	gomega.Expect(names).To(gomega.HaveKey("Deployment/"+replaceE2EControllerName), "the controller Deployment with OVN_DB_IPS is required")
	_, hasKernelOVS := names["DaemonSet/ovs-ovn"]
	_, hasDPDKOVS := names["DaemonSet/ovs-ovn-dpdk"]
	gomega.Expect(hasKernelOVS || hasDPDKOVS).To(gomega.BeTrue(), "an OVS DaemonSet with OVN_DB_IPS is required")
}

func replaceE2EExpectClientsPreserved(before, after replaceE2EClientSnapshotSet, slots []centralE2ESlot) {
	ginkgo.GinkgoHelper()
	gomega.Expect(after).To(gomega.HaveLen(len(before)))
	wantDBIPs := replaceE2EMemberServiceIPList(slots)
	for i := range before {
		gomega.Expect(after[i]).To(gomega.Equal(before[i]), "client workload %s/%s changed during Central replacement", before[i].Kind, before[i].Name)
		gomega.Expect(after[i].OVNDBIPs).To(gomega.Equal(wantDBIPs))
	}
}

func replaceE2EMemberServiceIPList(slots []centralE2ESlot) string {
	addresses := make([]string, len(slots))
	for i := range slots {
		addresses[i] = slots[i].Service.Spec.ClusterIP
	}
	return strings.Join(addresses, ",")
}

func replaceE2EMembershipContains(members map[string]string, serverID string) bool {
	for reported := range members {
		if centralE2EIDMatches(reported, serverID) {
			return true
		}
	}
	return false
}
