//go:build e2e

package e2e

import (
	"context"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

var _ = ginkgo.Describe("OVN Central resource repair", ginkgo.Label("central"), ginkgo.Serial, func() {
	ginkgo.It("should replace a missing Central Pod and recreate a missing Member Service", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		replicaCount := centralE2EReplicaCount(before)
		gomega.Expect(replicaCount).To(gomega.BeElementOf(1, 3))
		namespace := operandNamespace(ctx)
		revision := centralE2ETopologyRevision(before)
		beforeServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))
		dbClient, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		beforeSlots := centralRepairE2ELoadAndVerify(ctx, before, namespace, replicaCount, dbClient, revision)

		target := 0
		original := beforeSlots[target]
		oldPodUID := original.Pod.UID
		pod := original.Pod.DeepCopy()
		ginkgo.By("deleting one Central Pod with a UID precondition")
		gomega.Expect(f.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			current, fetchErr := centralE2EFetchSlot(ctx, namespace, target)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Pod.UID).NotTo(gomega.Equal(oldPodUID))
			g.Expect(current.Pod.Spec.NodeName).To(gomega.Equal(original.Pod.Spec.NodeName))
			g.Expect(frameworkPodReady(&current.Pod)).To(gomega.BeTrue())
			g.Expect(current.Deployment.UID).To(gomega.Equal(original.Deployment.UID))
			g.Expect(current.Service.UID).To(gomega.Equal(original.Service.UID))
			centralRepairE2EExpectLeaderRefresh(ctx, g, original.Pod.Name)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(centralE2ERolloutPoll()).Should(gomega.Succeed())

		afterPodSlots := centralRepairE2EVerify(ctx, namespace, replicaCount, dbClient, revision)
		centralRepairE2EExpectStableIdentity(original, afterPodSlots[target])

		oldService := afterPodSlots[target].Service.DeepCopy()
		ginkgo.By("deleting the Member Service with a UID precondition")
		gomega.Expect(f.Client.Delete(ctx, oldService, client.Preconditions{UID: &oldService.UID})).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			service := &corev1.Service{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: oldService.Name}, service)).To(gomega.Succeed())
			g.Expect(service.UID).NotTo(gomega.Equal(oldService.UID))
			// Kubernetes may reuse the released ClusterIP, so validate the live address and its consumers.
			g.Expect(service.Spec.ClusterIP).To(gomega.And(
				gomega.Not(gomega.BeEmpty()), gomega.Not(gomega.Equal(corev1.ClusterIPNone)),
			))
			owner := metav1.GetControllerOf(service)
			g.Expect(owner).NotTo(gomega.BeNil())
			g.Expect(owner.Kind).To(gomega.Equal("KubeOVNInstallation"))
			g.Expect(owner.UID).To(gomega.Equal(before.UID))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(centralE2ERolloutPoll()).Should(gomega.Succeed())

		ginkgo.By("waiting for slot-ordered addresses to reach Central and client workloads")
		centralRepairE2EExpectWorkloadsUseMemberServices(ctx, namespace, replicaCount)
		finalSlots := centralRepairE2EVerify(ctx, namespace, replicaCount, dbClient, revision)
		centralRepairE2EExpectStableIdentity(original, finalSlots[target])
		gomega.Expect(finalSlots[target].Deployment.UID).To(gomega.Equal(original.Deployment.UID))

		finalServices := centralE2ELoadServices(ctx, namespace, centralE2EAllServiceNames(replicaCount))
		for name, previous := range beforeServices {
			current, ok := finalServices[name]
			gomega.Expect(ok).To(gomega.BeTrue(), "Service %s is missing after repair", name)
			if name == oldService.Name {
				gomega.Expect(current.UID).NotTo(gomega.Equal(previous.UID))
				continue
			}
			gomega.Expect(current.UID).To(gomega.Equal(previous.UID), "Service %s UID changed", name)
			gomega.Expect(current.ClusterIP).To(gomega.Equal(previous.ClusterIP), "Service %s ClusterIP changed", name)
		}
	})

	ginkgo.It("should recreate a deleted member Deployment on its recorded Node with original database identities", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		replicaCount := centralE2EReplicaCount(before)
		gomega.Expect(replicaCount).To(gomega.BeElementOf(1, 3))
		namespace := operandNamespace(ctx)
		revision := centralE2ETopologyRevision(before)
		dbClient, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		beforeSlots := centralRepairE2ELoadAndVerify(ctx, before, namespace, replicaCount, dbClient, revision)

		target := replicaCount - 1
		original := beforeSlots[target]
		oldDeployment := original.Deployment.DeepCopy()
		ginkgo.By("deleting one dedicated Central Deployment with a UID precondition")
		gomega.Expect(f.Client.Delete(ctx, oldDeployment, client.Preconditions{UID: &oldDeployment.UID})).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			current, fetchErr := centralE2EFetchSlot(ctx, namespace, target)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Deployment.UID).NotTo(gomega.Equal(original.Deployment.UID))
			g.Expect(current.Pod.UID).NotTo(gomega.Equal(original.Pod.UID))
			g.Expect(current.Deployment.Spec.Replicas).NotTo(gomega.BeNil())
			g.Expect(*current.Deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
			g.Expect(current.Deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(original.Member.Spec.NodeName))
			g.Expect(current.Pod.Spec.NodeName).To(gomega.Equal(original.Member.Spec.NodeName))
			g.Expect(frameworkPodReady(&current.Pod)).To(gomega.BeTrue())
			g.Expect(current.Service.UID).To(gomega.Equal(original.Service.UID))
			g.Expect(current.Service.Spec.ClusterIP).To(gomega.Equal(original.Service.Spec.ClusterIP))
			g.Expect(current.Member.Status.WorkloadRef).NotTo(gomega.BeNil())
			g.Expect(current.Member.Status.WorkloadRef.UID).To(gomega.Equal(current.Deployment.UID))
			centralRepairE2EExpectLeaderRefresh(ctx, g, original.Pod.Name)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(centralE2ERolloutPoll()).Should(gomega.Succeed())

		restoredSlots := centralRepairE2EVerify(ctx, namespace, replicaCount, dbClient, revision)
		centralRepairE2EExpectStableIdentity(original, restoredSlots[target])
		gomega.Expect(restoredSlots[target].Deployment.UID).NotTo(gomega.Equal(original.Deployment.UID))
		gomega.Expect(restoredSlots[target].Pod.UID).NotTo(gomega.Equal(original.Pod.UID))
		gomega.Expect(restoredSlots[target].Deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(original.Member.Spec.NodeName))
		gomega.Expect(restoredSlots[target].Service.UID).To(gomega.Equal(original.Service.UID))
		gomega.Expect(restoredSlots[target].Service.Spec.ClusterIP).To(gomega.Equal(original.Service.Spec.ClusterIP))

		for i := range beforeSlots {
			if i == target {
				continue
			}
			gomega.Expect(restoredSlots[i].Deployment.UID).To(gomega.Equal(beforeSlots[i].Deployment.UID))
			gomega.Expect(restoredSlots[i].Pod.UID).To(gomega.Equal(beforeSlots[i].Pod.UID))
			gomega.Expect(restoredSlots[i].Service.UID).To(gomega.Equal(beforeSlots[i].Service.UID))
			centralRepairE2EExpectStableIdentity(beforeSlots[i], restoredSlots[i])
		}
	})
})

// A replacement Pod can become Ready while the last published observation
// still names its predecessor as leader. Wait for both elections to be
// published before comparing Member roles with the live Raft groups.
func centralRepairE2EExpectLeaderRefresh(ctx context.Context, g gomega.Gomega, retiredPod string) {
	current := &operatorv1.KubeOVNInstallation{}
	g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
	g.Expect(current.Status.Central).NotTo(gomega.BeNil())
	if mode := current.Status.Central.Mode; mode != nil && *mode == operatorv1.CentralStatusModeStandalone {
		g.Expect(current.Status.Central.NorthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(1))))
		g.Expect(current.Status.Central.SouthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(1))))
		g.Expect(current.Status.Central.NorthboundLeader).To(gomega.BeNil())
		g.Expect(current.Status.Central.SouthboundLeader).To(gomega.BeNil())
		return
	}
	for _, leader := range []*string{current.Status.Central.NorthboundLeader, current.Status.Central.SouthboundLeader} {
		g.Expect(leader).To(gomega.HaveValue(gomega.And(gomega.Not(gomega.BeEmpty()), gomega.Not(gomega.Equal(retiredPod)))))
	}
}

func centralRepairE2EVerify(ctx context.Context, namespace string, replicaCount int, dbClient model.DatabaseClient, revision int64) []centralE2ESlot {
	ginkgo.GinkgoHelper()
	return centralRepairE2ELoadAndVerify(ctx, waitReady(ctx), namespace, replicaCount, dbClient, revision)
}

func centralRepairE2ELoadAndVerify(ctx context.Context, in *operatorv1.KubeOVNInstallation, namespace string, replicaCount int, dbClient model.DatabaseClient, revision int64) []centralE2ESlot {
	ginkgo.GinkgoHelper()
	slots := centralE2ELoadSlots(ctx, namespace, replicaCount)
	observations := centralE2EObserveReadyDatabases(ctx, dbClient, slots)
	centralE2EValidateState(ctx, in, slots, observations, revision)
	centralE2EExpectMemberEndpoints(ctx, namespace, slots)
	return slots
}

func centralRepairE2EExpectStableIdentity(before, after centralE2ESlot) {
	ginkgo.GinkgoHelper()
	oldMember, newMember := before.Member, after.Member
	gomega.Expect(newMember.UID).To(gomega.Equal(oldMember.UID))
	gomega.Expect(newMember.Generation).To(gomega.Equal(oldMember.Generation))
	gomega.Expect(newMember.Spec).To(gomega.Equal(oldMember.Spec))
	gomega.Expect(newMember.Status.CurrentNode).To(gomega.Equal(oldMember.Status.CurrentNode))
	gomega.Expect(newMember.Status.CurrentNodeUID).To(gomega.Equal(oldMember.Status.CurrentNodeUID))
	gomega.Expect(newMember.Status.Address).To(gomega.Equal(oldMember.Status.Address))
	gomega.Expect(newMember.Status.Storage).To(gomega.Equal(oldMember.Status.Storage))
	gomega.Expect(newMember.Status.TopologyRevision).To(gomega.Equal(oldMember.Status.TopologyRevision))
	if oldMember.Status.Northbound == nil && oldMember.Status.Southbound == nil {
		gomega.Expect(newMember.Status.Northbound).To(gomega.BeNil())
		gomega.Expect(newMember.Status.Southbound).To(gomega.BeNil())
		return
	}
	gomega.Expect(newMember.Status.Northbound.ClusterID).To(gomega.Equal(oldMember.Status.Northbound.ClusterID))
	gomega.Expect(newMember.Status.Northbound.ServerID).To(gomega.Equal(oldMember.Status.Northbound.ServerID))
	gomega.Expect(newMember.Status.Southbound.ClusterID).To(gomega.Equal(oldMember.Status.Southbound.ClusterID))
	gomega.Expect(newMember.Status.Southbound.ServerID).To(gomega.Equal(oldMember.Status.Southbound.ServerID))
}

func centralRepairE2EExpectWorkloadsUseMemberServices(ctx context.Context, namespace string, replicaCount int) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		memberIPs := make([]string, replicaCount)
		for i := range replicaCount {
			service := &corev1.Service{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: centralE2EDeploymentName(i)}, service)).To(gomega.Succeed())
			memberIPs[i] = service.Spec.ClusterIP
		}
		want := strings.Join(memberIPs, ",")
		assertTemplate := func(kind, name string, containers []corev1.Container) {
			if got, found := centralRepairE2EEnv(containers, "OVN_DB_IPS"); found {
				g.Expect(got).To(gomega.Equal(want), "%s %s/%s has stale OVN_DB_IPS", kind, namespace, name)
			}
		}
		deployments := &appsv1.DeploymentList{}
		g.Expect(f.Client.List(ctx, deployments, client.InNamespace(namespace))).To(gomega.Succeed())
		for i := range deployments.Items {
			d := &deployments.Items[i]
			assertTemplate("Deployment", d.Name, d.Spec.Template.Spec.Containers)
		}
		daemonSets := &appsv1.DaemonSetList{}
		g.Expect(f.Client.List(ctx, daemonSets, client.InNamespace(namespace))).To(gomega.Succeed())
		for i := range daemonSets.Items {
			ds := &daemonSets.Items[i]
			assertTemplate("DaemonSet", ds.Name, ds.Spec.Template.Spec.Containers)
		}
		for i := range replicaCount {
			deployment := &appsv1.Deployment{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: centralE2EDeploymentName(i)}, deployment)).To(gomega.Succeed())
			pods, err := activeDeploymentPods(ctx, deployment)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(pods).To(gomega.HaveLen(1))
			expectNativeCentral(g, &deployment.Spec.Template.Spec, memberIPs, i, pods[0].Status.PodIP, nil, false)
			expectNativeCentral(g, &pods[0].Spec, memberIPs, i, pods[0].Status.PodIP, nil, false)
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func centralRepairE2EEnv(containers []corev1.Container, name string) (string, bool) {
	for i := range containers {
		for j := range containers[i].Env {
			if containers[i].Env[j].Name == name {
				return containers[i].Env[j].Value, true
			}
		}
	}
	return "", false
}
