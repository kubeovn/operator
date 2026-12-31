//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"path"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

const (
	centralE2EConfigAnnotation = "e2e.kubeovn.io/central-rollout"
	centralE2ENBPort           = int32(6641)
	centralE2ESBPort           = int32(6642)
)

var centralE2ESharedServices = []string{"ovn-nb", "ovn-sb", "ovn-northd"}

type centralE2EServiceSnapshot struct {
	UID        types.UID
	ClusterIP  string
	ClusterIPs []string
	Type       corev1.ServiceType
	Selector   map[string]string
	Ports      []corev1.ServicePort
}

type centralE2ESlot struct {
	Slot       int
	Member     operatorv1.OVNCentralMember
	Deployment appsv1.Deployment
	Pod        corev1.Pod
	Service    corev1.Service
}

type centralE2ERolloutTracker struct {
	oldPodUIDs      map[string]types.UID
	updatedTemplate map[string]bool
	readyUpdatedPod map[string]bool
	serialViolation string
	activeMax       int
}

var _ = ginkgo.Describe("OVN Central member lifecycle", ginkgo.Label("central"), ginkgo.Serial, func() {
	ginkgo.It("should restart Central members serially in place while preserving placement, Services and database identities", func(ctx ginkgo.SpecContext) {
		baseline := installation(ctx).DeepCopy()

		before := waitReady(ctx)
		replicaCount := centralE2EReplicaCount(before)
		gomega.Expect(replicaCount).To(gomega.BeElementOf(1, 3), "Central supports one or three instances")
		namespace := operandNamespace(ctx)
		beforeRevision := centralE2EAppliedRevision(before)
		topologyRevision := centralE2ETopologyRevision(before)

		ginkgo.By("verifying the committed Central placement, Services, database identities and client connectivity")
		beforeSlots := centralE2ELoadSlots(ctx, namespace, replicaCount)
		beforeServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))
		dbClient, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		beforeObservations := centralE2EObserveReadyDatabases(ctx, dbClient, beforeSlots)
		centralE2EValidateState(ctx, before, beforeSlots, beforeObservations, topologyRevision)
		centralE2EExpectMemberEndpoints(ctx, namespace, beforeSlots)

		oldPodUIDs := make(map[string]types.UID, len(beforeSlots))
		for i := range beforeSlots {
			oldPodUIDs[centralE2ESlotName(i)] = beforeSlots[i].Pod.UID
		}

		annotationValue := fmt.Sprintf("rollout-%d", time.Now().UnixNano())
		patch := fmt.Sprintf(
			`{"spec":{"config":{"central":{"podAnnotations":{%q:%q}}}}}`,
			centralE2EConfigAnnotation, annotationValue,
		)
		ginkgo.By("updating the Central Pod template to trigger a serial in-place restart")
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			centralE2ERestoreInstallationConfig(cleanupCtx, baseline)
		})
		patchInstallation(ctx, patch)

		tracker := &centralE2ERolloutTracker{
			oldPodUIDs:      oldPodUIDs,
			updatedTemplate: map[string]bool{},
			readyUpdatedPod: map[string]bool{},
		}
		gomega.Eventually(func(g gomega.Gomega) {
			for i := 0; i < replicaCount; i++ {
				slotName := centralE2ESlotName(i)
				deployment, err := centralE2EFetchDeployment(ctx, namespace, centralE2EDeploymentName(i))
				g.Expect(err).NotTo(gomega.HaveOccurred())

				pods, err := activeDeploymentPods(ctx, deployment)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				if len(pods) > 1 {
					tracker.setViolation(fmt.Sprintf("Central Deployment %s was observed with %d active Pods", deployment.Name, len(pods)))
					continue
				}

				templateUpdated := deployment.Spec.Template.Annotations[centralE2EConfigAnnotation] == annotationValue
				tracker.observe(slotName, templateUpdated, pods)
				if len(pods) == 1 && pods[0].UID != oldPodUIDs[slotName] && frameworkPodReady(&pods[0]) {
					if pods[0].Annotations[centralE2EConfigAnnotation] != annotationValue {
						tracker.setViolation(fmt.Sprintf("Central Pod %s is Ready without the new template annotation", pods[0].Name))
					}
					if pods[0].Spec.NodeName != beforeSlots[i].Member.Spec.NodeName {
						tracker.setViolation(fmt.Sprintf("Central Pod %s moved from its committed Node during an in-place update", pods[0].Name))
					}
				}
			}

			for i := 0; i < replicaCount; i++ {
				slotName := centralE2ESlotName(i)
				g.Expect(tracker.updatedTemplate[slotName]).To(gomega.BeTrue(), "Central Deployment %s has not received the desired template", centralE2EDeploymentName(i))
				g.Expect(tracker.readyUpdatedPod[slotName]).To(gomega.BeTrue(), "Central member %s has not restarted to a Ready Pod", slotName)
			}
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(centralE2ERolloutPoll()).Should(gomega.Succeed())

		gomega.Expect(tracker.serialViolation).To(gomega.BeEmpty())
		gomega.Expect(tracker.activeMax).To(gomega.BeNumerically("<=", 1))

		gomega.Eventually(func(g gomega.Gomega) {
			current := installation(ctx)
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(conditionStatus(current, "Available")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(conditionStatus(current, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(conditionStatus(current, "Progressing")).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(current.Status.AppliedRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedRevision).To(gomega.BeNumerically(">", beforeRevision))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		after := waitReady(ctx)

		ginkgo.By("verifying same-node Pod replacement, stable topology and database identities")
		afterSlots := centralE2ELoadSlots(ctx, namespace, replicaCount)
		afterServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))
		centralE2EExpectServiceSnapshotsPreserved(beforeServices, afterServices)
		afterObservations := centralE2EObserveReadyDatabases(ctx, dbClient, afterSlots)
		centralE2EValidateState(ctx, after, afterSlots, afterObservations, topologyRevision)
		centralE2EExpectMemberEndpoints(ctx, namespace, afterSlots)

		gomega.Expect(centralE2ETopologyRevision(after)).To(gomega.Equal(topologyRevision))
		for i := range beforeSlots {
			oldSlot := beforeSlots[i]
			newSlot := afterSlots[i]
			slotName := centralE2ESlotName(i)

			centralRepairE2EExpectStableIdentity(oldSlot, newSlot)
			gomega.Expect(newSlot.Member.Status.WorkloadRef).To(gomega.Equal(oldSlot.Member.Status.WorkloadRef))

			gomega.Expect(newSlot.Deployment.UID).To(gomega.Equal(oldSlot.Deployment.UID))
			gomega.Expect(newSlot.Pod.UID).NotTo(gomega.Equal(oldPodUIDs[slotName]), "member %s must have restarted on its Pod", slotName)
			gomega.Expect(newSlot.Pod.Spec.NodeName).To(gomega.Equal(oldSlot.Pod.Spec.NodeName))
			gomega.Expect(newSlot.Pod.Annotations[centralE2EConfigAnnotation]).To(gomega.Equal(annotationValue))
		}
	})
})

func (t *centralE2ERolloutTracker) observe(slotName string, templateUpdated bool, pods []corev1.Pod) {
	if !templateUpdated {
		return
	}
	if !t.updatedTemplate[slotName] {
		for previous := range t.updatedTemplate {
			if !t.readyUpdatedPod[previous] {
				t.setViolation(fmt.Sprintf("%s received a new Pod template before %s became Ready", slotName, previous))
			}
		}
		t.updatedTemplate[slotName] = true
	}
	if len(pods) == 1 {
		pod := &pods[0]
		if pod.UID != t.oldPodUIDs[slotName] {
			if frameworkPodReady(pod) {
				t.readyUpdatedPod[slotName] = true
			}
		}
	}
	active := 0
	for name := range t.updatedTemplate {
		if !t.readyUpdatedPod[name] {
			active++
		}
	}
	if active > t.activeMax {
		t.activeMax = active
	}
	if active > 1 {
		t.setViolation(fmt.Sprintf("observed %d Central members with an unfinished Pod replacement", active))
	}
}

func (t *centralE2ERolloutTracker) setViolation(message string) {
	if t.serialViolation == "" {
		t.serialViolation = message
	}
}

func centralE2ERestoreInstallationConfig(ctx context.Context, baseline *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: baseline.Name}, current)).To(gomega.Succeed())
		previous := current.DeepCopy()
		if baseline.Spec.Config == nil {
			current.Spec.Config = nil
		} else {
			current.Spec.Config = baseline.Spec.Config.DeepCopy()
		}
		g.Expect(f.Client.Patch(ctx, current, client.MergeFrom(previous))).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	waitReady(ctx)
}

func centralE2ERolloutPoll() time.Duration {
	const finePoll = time.Second
	if poll > 0 && poll < finePoll {
		return poll
	}
	return finePoll
}

func centralE2ESlotName(slot int) string {
	return fmt.Sprintf("central-%d", slot)
}

func centralE2EDeploymentName(slot int) string {
	return fmt.Sprintf("ovn-central%d", slot+1)
}

func centralE2EAllServiceNames(replicaCount int) []string {
	names := make([]string, 0, replicaCount+len(centralE2ESharedServices))
	for i := 0; i < replicaCount; i++ {
		names = append(names, centralE2EDeploymentName(i))
	}
	names = append(names, centralE2ESharedServices...)
	return names
}

func centralE2EReplicaCount(in *operatorv1.KubeOVNInstallation) int {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, in.Status.Central).NotTo(gomega.BeNil(), "Installation status.central is missing")
	gomega.ExpectWithOffset(1, in.Status.Central.Replicas).NotTo(gomega.BeNil(), "Installation status.central.replicas is missing")
	return int(*in.Status.Central.Replicas)
}

func centralE2ETopologyRevision(in *operatorv1.KubeOVNInstallation) int64 {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, in.Status.Central).NotTo(gomega.BeNil(), "Installation status.central is missing")
	gomega.ExpectWithOffset(1, in.Status.Central.TopologyRevision).NotTo(gomega.BeNil(), "Installation status.central.topologyRevision is missing")
	return *in.Status.Central.TopologyRevision
}

func centralE2EAppliedRevision(in *operatorv1.KubeOVNInstallation) int64 {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, in.Status.AppliedRevision).NotTo(gomega.BeNil(), "Installation status.appliedRevision is missing")
	return *in.Status.AppliedRevision
}

func centralE2ELoadSlots(ctx context.Context, namespace string, replicaCount int) []centralE2ESlot {
	ginkgo.GinkgoHelper()
	slots := make([]centralE2ESlot, 0, replicaCount)
	for i := 0; i < replicaCount; i++ {
		slot, err := centralE2EFetchSlot(ctx, namespace, i)
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		slots = append(slots, slot)
	}
	return slots
}

func centralE2EFetchSlot(ctx context.Context, namespace string, slot int) (centralE2ESlot, error) {
	member := &operatorv1.OVNCentralMember{}
	if err := f.Client.Get(ctx, client.ObjectKey{Name: centralE2ESlotName(slot)}, member); err != nil {
		return centralE2ESlot{}, fmt.Errorf("get OVNCentralMember %s: %w", centralE2ESlotName(slot), err)
	}
	deployment, err := centralE2EFetchDeployment(ctx, namespace, centralE2EDeploymentName(slot))
	if err != nil {
		return centralE2ESlot{}, err
	}
	pods, err := activeDeploymentPods(ctx, deployment)
	if err != nil {
		return centralE2ESlot{}, err
	}
	if len(pods) != 1 {
		return centralE2ESlot{}, fmt.Errorf("Central Deployment %s/%s has %d non-terminating Pods, want 1", namespace, deployment.Name, len(pods))
	}
	service := &corev1.Service{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: centralE2EDeploymentName(slot)}, service); err != nil {
		return centralE2ESlot{}, fmt.Errorf("get Central Service %s/%s: %w", namespace, centralE2EDeploymentName(slot), err)
	}
	return centralE2ESlot{
		Slot:       slot,
		Member:     *member,
		Deployment: *deployment,
		Pod:        pods[0],
		Service:    *service,
	}, nil
}

func centralE2EFetchDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment); err != nil {
		return nil, fmt.Errorf("get Deployment %s/%s: %w", namespace, name, err)
	}
	return deployment, nil
}

func centralE2ELoadServices(ctx context.Context, namespace string, names []string) map[string]centralE2EServiceSnapshot {
	ginkgo.GinkgoHelper()
	result := make(map[string]centralE2EServiceSnapshot, len(names))
	for _, name := range names {
		service := &corev1.Service{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, service)).To(gomega.Succeed())
		result[name] = centralE2EServiceSnapshot{
			UID:        service.UID,
			ClusterIP:  service.Spec.ClusterIP,
			ClusterIPs: append([]string(nil), service.Spec.ClusterIPs...),
			Type:       service.Spec.Type,
			Selector:   cloneStringMap(service.Spec.Selector),
			Ports:      append([]corev1.ServicePort(nil), service.Spec.Ports...),
		}
	}
	return result
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func centralE2EExpectServiceSnapshotsPreserved(before, after map[string]centralE2EServiceSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.Expect(after).To(gomega.HaveLen(len(before)))
	for name, previous := range before {
		current, ok := after[name]
		gomega.Expect(ok).To(gomega.BeTrue(), "Service %s is missing after reconciliation", name)
		gomega.Expect(current.UID).To(gomega.Equal(previous.UID), "Service %s UID changed", name)
		gomega.Expect(current.ClusterIP).To(gomega.Equal(previous.ClusterIP), "Service %s ClusterIP changed", name)
		gomega.Expect(current.ClusterIPs).To(gomega.Equal(previous.ClusterIPs), "Service %s ClusterIPs changed", name)
		gomega.Expect(current.Type).To(gomega.Equal(previous.Type), "Service %s type changed", name)
		gomega.Expect(current.Selector).To(gomega.Equal(previous.Selector), "Service %s selector changed", name)
		gomega.Expect(current.Ports).To(gomega.Equal(previous.Ports), "Service %s ports changed", name)
	}
}

func centralE2EObserveReadyDatabases(ctx context.Context, dbClient model.DatabaseClient, slots []centralE2ESlot) []model.Observation {
	ginkgo.GinkgoHelper()
	result := make([]model.Observation, len(slots))
	gomega.Eventually(func(g gomega.Gomega) {
		for i := range slots {
			slot := &slots[i]
			observation, err := dbClient.Observe(ctx, &slot.Pod, slot.Service.Spec.ClusterIP)
			g.Expect(err).NotTo(gomega.HaveOccurred(), "observe databases through %s on slot %s", slot.Service.Spec.ClusterIP, centralE2ESlotName(i))
			g.Expect(observation.Ready).To(gomega.BeTrue(), "Central slot %s is not database-ready", centralE2ESlotName(i))
			g.Expect(observation.Clients).To(gomega.BeTrue(), "Central slot %s cannot reach NB/SB through its original Service", centralE2ESlotName(i))
			g.Expect(observation.Synced).To(gomega.BeTrue(), "Central slot %s databases are not caught up and client-accessible", centralE2ESlotName(i))
			g.Expect(observation.NB.Connected).To(gomega.BeTrue(), "Central slot %s NB is not connected", centralE2ESlotName(i))
			g.Expect(observation.SB.Connected).To(gomega.BeTrue(), "Central slot %s SB is not connected", centralE2ESlotName(i))
			if !observation.Standalone {
				g.Expect(observation.NB.CaughtUp).To(gomega.BeTrue(), "Central slot %s NB is not caught up", centralE2ESlotName(i))
				g.Expect(observation.SB.CaughtUp).To(gomega.BeTrue(), "Central slot %s SB is not caught up", centralE2ESlotName(i))
			}
			result[i] = observation
		}
		// A Raft election can finish while the probes above are running.
		g.Expect(centralE2ERefreshRoles(ctx, f.Client, slots, result)).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return result
}

func centralE2EValidateState(
	ctx context.Context,
	in *operatorv1.KubeOVNInstallation,
	slots []centralE2ESlot,
	observations []model.Observation,
	topologyRevision int64,
) {
	ginkgo.GinkgoHelper()
	gomega.Expect(observations).To(gomega.HaveLen(len(slots)))
	gomega.Expect(in.Status.ObservedGeneration).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.ObservedGeneration).To(gomega.Equal(in.Generation))
	gomega.Expect(in.Status.AppliedRevision).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.CurrentVersion).NotTo(gomega.BeNil())
	gomega.Expect(conditionStatus(in, "Available")).To(gomega.Equal(metav1.ConditionTrue))
	gomega.Expect(conditionStatus(in, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
	gomega.Expect(conditionStatus(in, "Progressing")).To(gomega.Equal(metav1.ConditionFalse))
	gomega.Expect(conditionStatus(in, "CentralTopologyConsistent")).To(gomega.Equal(metav1.ConditionTrue))

	central := in.Status.Central
	gomega.Expect(central).NotTo(gomega.BeNil())
	gomega.Expect(central.Replicas).NotTo(gomega.BeNil())
	gomega.Expect(int(*central.Replicas)).To(gomega.Equal(len(slots)))
	gomega.Expect(central.Mode).NotTo(gomega.BeNil())
	standalone := len(slots) == 1 && observations[0].Standalone
	if standalone {
		gomega.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeStandalone))
	} else {
		gomega.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeCluster))
	}
	gomega.Expect(central.Layout).NotTo(gomega.BeNil())
	gomega.Expect(*central.Layout).To(gomega.Equal(operatorv1.CentralLayoutPerMember))
	gomega.Expect(central.TopologyRevision).NotTo(gomega.BeNil())
	gomega.Expect(*central.TopologyRevision).To(gomega.Equal(topologyRevision))
	gomega.Expect(central.NorthboundHealthyMembers).NotTo(gomega.BeNil())
	gomega.Expect(int(*central.NorthboundHealthyMembers)).To(gomega.Equal(len(slots)))
	gomega.Expect(central.SouthboundHealthyMembers).NotTo(gomega.BeNil())
	gomega.Expect(int(*central.SouthboundHealthyMembers)).To(gomega.Equal(len(slots)))

	nodeIPs := make([]string, 0, len(slots))
	for i := range slots {
		slot := &slots[i]
		slotName := centralE2ESlotName(i)
		gomega.Expect(slot.Member.Spec.InstallationRef.Name).To(gomega.Equal(in.Name))
		gomega.Expect(slot.Member.Spec.InstallationRef.UID).To(gomega.Equal(in.UID))
		gomega.Expect(metav1.IsControlledBy(&slot.Member, in)).To(gomega.BeTrue(), "OVNCentralMember %s is not owned by the Installation", slotName)
		gomega.Expect(slot.Member.Status.ObservedGeneration).NotTo(gomega.BeNil())
		gomega.Expect(*slot.Member.Status.ObservedGeneration).To(gomega.Equal(slot.Member.Generation))
		gomega.Expect(slot.Member.Status.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*slot.Member.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReady))
		gomega.Expect(slot.Member.Status.CurrentNode).NotTo(gomega.BeNil())
		gomega.Expect(*slot.Member.Status.CurrentNode).To(gomega.Equal(slot.Member.Spec.NodeName))
		gomega.Expect(slot.Member.Status.CurrentNodeUID).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.Address).NotTo(gomega.BeNil())
		nodeIPs = append(nodeIPs, *slot.Member.Status.Address)

		node := &corev1.Node{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: slot.Member.Spec.NodeName}, node)).To(gomega.Succeed())
		gomega.Expect(*slot.Member.Status.CurrentNodeUID).To(gomega.Equal(node.UID))
		gomega.Expect(*slot.Member.Status.Address).To(gomega.Equal(centralE2ENodePrimaryInternalIP(node)))

		gomega.Expect(slot.Member.Status.Storage).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.Storage.Type).To(gomega.Equal(operatorv1.MemberStorageTypeHostPath))
		gomega.Expect(slot.Member.Status.Storage.Path).NotTo(gomega.BeEmpty())
		gomega.Expect(observations[i].PodUID).To(gomega.Equal(slot.Pod.UID))
		gomega.Expect(observations[i].StoragePath).To(gomega.Equal(path.Clean(slot.Member.Status.Storage.Path)), "Central slot %s database hostPath", slotName)
		gomega.Expect(slot.Member.Status.TopologyRevision).NotTo(gomega.BeNil())
		gomega.Expect(*slot.Member.Status.TopologyRevision).To(gomega.Equal(topologyRevision))
		gomega.Expect(slot.Member.Status.Replacement).To(gomega.BeNil())
		gomega.Expect(slot.Member.Status.WorkloadRef).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.WorkloadRef.Name).To(gomega.Equal(slot.Deployment.Name))
		gomega.Expect(slot.Member.Status.WorkloadRef.UID).To(gomega.Equal(slot.Deployment.UID))

		centralE2EExpectMemberCondition(&slot.Member, "Ready")
		centralE2EExpectMemberCondition(&slot.Member, "StorageReady")
		centralE2EExpectMemberCondition(&slot.Member, "NorthboundReady")
		centralE2EExpectMemberCondition(&slot.Member, "SouthboundReady")

		gomega.Expect(slot.Deployment.Spec.Replicas).NotTo(gomega.BeNil())
		gomega.Expect(*slot.Deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
		gomega.Expect(slot.Deployment.Spec.Strategy.Type).To(gomega.Equal(appsv1.RecreateDeploymentStrategyType))
		gomega.Expect(slot.Deployment.Status.ObservedGeneration).To(gomega.Equal(slot.Deployment.Generation))
		gomega.Expect(slot.Deployment.Status.Replicas).To(gomega.Equal(int32(1)))
		gomega.Expect(slot.Deployment.Status.UpdatedReplicas).To(gomega.Equal(int32(1)))
		gomega.Expect(slot.Deployment.Status.ReadyReplicas).To(gomega.Equal(int32(1)))
		gomega.Expect(slot.Deployment.Status.AvailableReplicas).To(gomega.Equal(int32(1)))
		gomega.Expect(slot.Deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(slot.Member.Spec.NodeName))

		gomega.Expect(frameworkPodReady(&slot.Pod)).To(gomega.BeTrue(), "Central Pod %s/%s is not Ready", slot.Pod.Namespace, slot.Pod.Name)
		gomega.Expect(slot.Pod.Spec.NodeName).To(gomega.Equal(slot.Member.Spec.NodeName))
		gomega.Expect(centralE2EPodHasAddress(&slot.Pod, *slot.Member.Status.Address)).To(gomega.BeTrue())
		gomega.Expect(slot.Service.Spec.Type).To(gomega.Equal(corev1.ServiceTypeClusterIP))
		gomega.Expect(slot.Service.Spec.ClusterIP).NotTo(gomega.BeEmpty())
		gomega.Expect(centralE2EServiceHasPorts(&slot.Service, centralE2ENBPort, centralE2ESBPort)).To(gomega.BeTrue())
		gomega.Expect(centralE2ESelectorMatchesPod(slot.Service.Spec.Selector, slot.Pod.Labels)).To(gomega.BeTrue())

		if standalone {
			gomega.Expect(slot.Member.Status.Northbound).To(gomega.BeNil())
			gomega.Expect(slot.Member.Status.Southbound).To(gomega.BeNil())
			continue
		}
		gomega.Expect(slot.Member.Status.Northbound).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.Southbound).NotTo(gomega.BeNil())
		gomega.Expect(observations[i].NB.CID).To(gomega.Equal(slot.Member.Status.Northbound.ClusterID))
		gomega.Expect(observations[i].NB.SID).To(gomega.Equal(slot.Member.Status.Northbound.ServerID))
		gomega.Expect(observations[i].NB.Connected).To(gomega.Equal(slot.Member.Status.Northbound.Connected))
		gomega.Expect(observations[i].SB.CID).To(gomega.Equal(slot.Member.Status.Southbound.ClusterID))
		gomega.Expect(observations[i].SB.SID).To(gomega.Equal(slot.Member.Status.Southbound.ServerID))
		gomega.Expect(observations[i].SB.Connected).To(gomega.Equal(slot.Member.Status.Southbound.Connected))
	}

	gomega.Expect(central.NodeIPs).To(gomega.Equal(nodeIPs))
	if standalone {
		gomega.Expect(central.NorthboundLeader).To(gomega.BeNil())
		gomega.Expect(central.SouthboundLeader).To(gomega.BeNil())
		return
	}
	expectedNB, expectedSB := centralE2EExpectedMembers(slots)
	centralE2EExpectConvergedGroup("northbound", observations, expectedNB)
	centralE2EExpectConvergedGroup("southbound", observations, expectedSB)
}

func centralE2EExpectedMembers(slots []centralE2ESlot) (map[string]string, map[string]string) {
	ginkgo.GinkgoHelper()
	nb := make(map[string]string, len(slots))
	sb := make(map[string]string, len(slots))
	for i := range slots {
		slot := &slots[i]
		gomega.Expect(slot.Member.Status.Northbound).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.Southbound).NotTo(gomega.BeNil())
		gomega.Expect(slot.Member.Status.Address).NotTo(gomega.BeNil())
		nb[slot.Member.Status.Northbound.ServerID] = *slot.Member.Status.Address
		sb[slot.Member.Status.Southbound.ServerID] = *slot.Member.Status.Address
	}
	return nb, sb
}

func centralE2EExpectConvergedGroup(name string, observations []model.Observation, expected map[string]string) {
	ginkgo.GinkgoHelper()
	leaders := 0
	var cid string
	for i := range observations {
		db := observations[i].NB
		if name == "southbound" {
			db = observations[i].SB
		}
		gomega.Expect(db.CID).NotTo(gomega.BeEmpty())
		if i == 0 {
			cid = db.CID
		}
		gomega.Expect(db.CID).To(gomega.Equal(cid), "all %s voters must belong to the same database cluster", name)
		gomega.Expect(centralE2EMembershipError(db, expected)).NotTo(gomega.HaveOccurred(), "%s membership on slot %s", name, centralE2ESlotName(i))
		if db.Role == "Leader" {
			leaders++
		}
	}
	gomega.Expect(leaders).To(gomega.Equal(1), "expected exactly one %s leader", name)
}

func centralE2EMembershipError(db model.Database, expected map[string]string) error {
	if len(db.Members) != len(expected) {
		return fmt.Errorf("membership size = %d, want %d (%#v)", len(db.Members), len(expected), db.Members)
	}
	used := make(map[string]bool, len(db.Members))
	for sid, address := range expected {
		var matches []string
		for candidate, actualAddress := range db.Members {
			if !centralE2EIDMatches(candidate, sid) {
				continue
			}
			matches = append(matches, candidate)
			if centralE2ECanonicalIP(actualAddress) != centralE2ECanonicalIP(address) {
				return fmt.Errorf("server %s address = %s, want %s", candidate, actualAddress, address)
			}
		}
		if len(matches) != 1 {
			return fmt.Errorf("server %s matches %d membership entries in %#v", sid, len(matches), db.Members)
		}
		if used[matches[0]] {
			return fmt.Errorf("membership entry %s matched multiple server IDs", matches[0])
		}
		used[matches[0]] = true
	}
	return nil
}

func centralE2EIDMatches(reported, full string) bool {
	reported = strings.ToLower(strings.TrimSpace(reported))
	full = strings.ToLower(strings.TrimSpace(full))
	if reported == "" || full == "" {
		return false
	}
	if reported == full {
		return true
	}
	compactReported := strings.ReplaceAll(reported, "-", "")
	compactFull := strings.ReplaceAll(full, "-", "")
	if len(compactReported) < 4 || len(compactFull) < 4 {
		return false
	}
	return strings.HasPrefix(compactFull, compactReported)
}

func centralE2ERefreshRoles(ctx context.Context, reader client.Reader, slots []centralE2ESlot, observations []model.Observation) error {
	// An adopted single Raft voter still elects a leader.
	if len(slots) == 1 && observations[0].Standalone {
		return nil
	}
	in := &operatorv1.KubeOVNInstallation{}
	if err := reader.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, in); err != nil {
		return err
	}
	central := in.Status.Central
	if central == nil || central.NorthboundLeader == nil || central.SouthboundLeader == nil {
		return errors.New("waiting for published Northbound and Southbound leaders")
	}
	members := make([]operatorv1.OVNCentralMember, len(slots))
	var nb, sb []string
	for i := range slots {
		slot := &slots[i]
		member := &members[i]
		if err := reader.Get(ctx, client.ObjectKeyFromObject(&slot.Member), member); err != nil {
			return err
		}
		if member.UID != slot.Member.UID || member.Generation != slot.Member.Generation || member.Spec.InstallationRef.UID != in.UID {
			return fmt.Errorf("Central member %s changed during database observation", member.Name)
		}
		if member.Status.Northbound == nil || member.Status.Southbound == nil {
			return fmt.Errorf("waiting for database roles on %s", member.Name)
		}
		north, south := observations[i].NB.Role, observations[i].SB.Role
		if string(member.Status.Northbound.Role) != north || string(member.Status.Southbound.Role) != south {
			return fmt.Errorf("%s NB/SB roles: status %s/%s, live %s/%s", member.Name, member.Status.Northbound.Role, member.Status.Southbound.Role, north, south)
		}
		if north == "Leader" {
			nb = append(nb, slot.Pod.Name)
		}
		if south == "Leader" {
			sb = append(sb, slot.Pod.Name)
		}
	}
	if len(nb) != 1 || nb[0] != *central.NorthboundLeader || len(sb) != 1 || sb[0] != *central.SouthboundLeader {
		return fmt.Errorf("NB/SB leaders: status %s/%s, live %v/%v", *central.NorthboundLeader, *central.SouthboundLeader, nb, sb)
	}
	for i := range slots {
		slots[i].Member = members[i]
	}
	return nil
}

func centralE2EExpectMemberCondition(member *operatorv1.OVNCentralMember, conditionType string) {
	ginkgo.GinkgoHelper()
	found := false
	for i := range member.Status.Conditions {
		condition := &member.Status.Conditions[i]
		if condition.Type != conditionType {
			continue
		}
		found = true
		gomega.Expect(condition.Status).To(gomega.Equal(metav1.ConditionTrue), "OVNCentralMember %s condition %s is %s: %s", member.Name, conditionType, condition.Status, condition.Message)
		break
	}
	gomega.Expect(found).To(gomega.BeTrue(), "OVNCentralMember %s has no %s condition", member.Name, conditionType)
}

func centralE2EExpectMemberEndpoints(ctx context.Context, namespace string, slots []centralE2ESlot) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		for i := range slots {
			slot := &slots[i]
			g.Expect(centralE2EVerifyMemberEndpoints(ctx, namespace, centralE2EDeploymentName(i), slot.Pod.UID)).To(gomega.Succeed())
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func centralE2EVerifyMemberEndpoints(ctx context.Context, namespace, serviceName string, podUID types.UID) error {
	service := &corev1.Service{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: serviceName}, service); err != nil {
		return fmt.Errorf("get Service %s/%s: %w", namespace, serviceName, err)
	}
	if service.Spec.ClusterIP == "" {
		return fmt.Errorf("Service %s/%s has no ClusterIP", namespace, serviceName)
	}
	family, _, err := centralE2EAddressFamily(service.Spec.ClusterIP)
	if err != nil {
		return err
	}
	if !centralE2EServiceHasPorts(service, centralE2ENBPort, centralE2ESBPort) {
		return fmt.Errorf("Service %s/%s does not expose NB and SB ports", namespace, serviceName)
	}

	pod := &corev1.Pod{}
	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("list Pods in %s: %w", namespace, err)
	}
	for i := range pods.Items {
		if pods.Items[i].UID == podUID {
			pod = &pods.Items[i]
			break
		}
	}
	if pod.UID == "" {
		return fmt.Errorf("Pod %s is not present for Service %s", podUID, serviceName)
	}
	if !frameworkPodReady(pod) {
		return fmt.Errorf("Pod %s/%s is not Ready", pod.Namespace, pod.Name)
	}
	if !centralE2ESelectorMatchesPod(service.Spec.Selector, pod.Labels) {
		return fmt.Errorf("Service %s/%s selector does not select Pod %s", namespace, serviceName, pod.Name)
	}

	slices := &discoveryv1.EndpointSliceList{}
	if err := f.Client.List(ctx, slices, client.InNamespace(namespace), client.MatchingLabels{discoveryv1.LabelServiceName: serviceName}); err != nil {
		return fmt.Errorf("list EndpointSlices for Service %s/%s: %w", namespace, serviceName, err)
	}
	ready := 0
	for i := range slices.Items {
		slice := &slices.Items[i]
		if !slice.DeletionTimestamp.IsZero() || slice.AddressType != family {
			continue
		}
		if owner := metav1.GetControllerOf(slice); owner != nil && (owner.Kind != "Service" || owner.UID != service.UID) {
			continue
		}
		portsOK := centralE2ESliceHasPorts(slice, centralE2ENBPort, centralE2ESBPort)
		for j := range slice.Endpoints {
			endpoint := &slice.Endpoints[j]
			if !centralE2EEndpointReady(endpoint) {
				continue
			}
			ready++
			if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" || endpoint.TargetRef.UID != podUID {
				return fmt.Errorf("Service %s/%s has a ready endpoint with unexpected targetRef %#v", namespace, serviceName, endpoint.TargetRef)
			}
			if endpoint.TargetRef.Name != "" && endpoint.TargetRef.Name != pod.Name {
				return fmt.Errorf("Service %s/%s endpoint target = %s, want %s", namespace, serviceName, endpoint.TargetRef.Name, pod.Name)
			}
			podAddresses := centralE2EPodAddresses(pod, family)
			if len(endpoint.Addresses) == 0 {
				return fmt.Errorf("Service %s/%s has a ready endpoint without an address", namespace, serviceName)
			}
			for _, address := range endpoint.Addresses {
				if !podAddresses[centralE2ECanonicalIP(address)] {
					return fmt.Errorf("Service %s/%s endpoint address %s does not belong to Pod %s", namespace, serviceName, address, pod.Name)
				}
			}
			if !portsOK {
				return fmt.Errorf("Service %s/%s EndpointSlice is missing NB/SB ports", namespace, serviceName)
			}
		}
	}
	if ready != 1 {
		return fmt.Errorf("Service %s/%s has %d ready endpoints, want 1", namespace, serviceName, ready)
	}
	return nil
}

func centralE2EPodAddresses(pod *corev1.Pod, family discoveryv1.AddressType) map[string]bool {
	result := make(map[string]bool)
	if pod == nil {
		return result
	}
	add := func(raw string) {
		actualFamily, canonical, err := centralE2EAddressFamily(raw)
		if err == nil && actualFamily == family {
			result[canonical] = true
		}
	}
	add(pod.Status.PodIP)
	for i := range pod.Status.PodIPs {
		add(pod.Status.PodIPs[i].IP)
	}
	return result
}

func centralE2ESliceHasPorts(slice *discoveryv1.EndpointSlice, wanted ...int32) bool {
	found := make(map[int32]bool, len(wanted))
	for i := range slice.Ports {
		port := slice.Ports[i]
		if port.Port == nil || (port.Protocol != nil && *port.Protocol != corev1.ProtocolTCP) {
			continue
		}
		for _, target := range wanted {
			if *port.Port == target {
				found[target] = true
			}
		}
	}
	for _, target := range wanted {
		if !found[target] {
			return false
		}
	}
	return true
}

func centralE2EEndpointReady(endpoint *discoveryv1.Endpoint) bool {
	if endpoint == nil || endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready {
		return false
	}
	return endpoint.Conditions.Terminating == nil || !*endpoint.Conditions.Terminating
}

func centralE2EAddressFamily(raw string) (discoveryv1.AddressType, string, error) {
	address, err := netip.ParseAddr(strings.Trim(strings.TrimSpace(raw), "[]"))
	if err != nil {
		return "", "", fmt.Errorf("parse address %q: %w", raw, err)
	}
	address = address.Unmap()
	if address.Is4() {
		return discoveryv1.AddressTypeIPv4, address.String(), nil
	}
	return discoveryv1.AddressTypeIPv6, address.String(), nil
}

func centralE2ECanonicalIP(raw string) string {
	address, err := netip.ParseAddr(strings.Trim(strings.TrimSpace(raw), "[]"))
	if err != nil {
		return ""
	}
	return address.Unmap().String()
}

func centralE2EPodHasAddress(pod *corev1.Pod, raw string) bool {
	target := centralE2ECanonicalIP(raw)
	if target == "" {
		return false
	}
	if centralE2ECanonicalIP(pod.Status.PodIP) == target {
		return true
	}
	for i := range pod.Status.PodIPs {
		if centralE2ECanonicalIP(pod.Status.PodIPs[i].IP) == target {
			return true
		}
	}
	return false
}

func centralE2ESelectorMatchesPod(selector, podLabels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for key, value := range selector {
		if podLabels[key] != value {
			return false
		}
	}
	return true
}

func centralE2EServiceHasPorts(service *corev1.Service, wanted ...int32) bool {
	found := make(map[int32]bool, len(wanted))
	for i := range service.Spec.Ports {
		port := service.Spec.Ports[i]
		if port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
			continue
		}
		for _, target := range wanted {
			if port.Port == target {
				found[target] = true
			}
		}
	}
	for _, target := range wanted {
		if !found[target] {
			return false
		}
	}
	return true
}

func centralE2ENodePrimaryInternalIP(node *corev1.Node) string {
	for i := range node.Status.Addresses {
		address := node.Status.Addresses[i]
		if address.Type != corev1.NodeInternalIP {
			continue
		}
		if canonical := centralE2ECanonicalIP(address.Address); canonical != "" {
			return canonical
		}
	}
	return ""
}
