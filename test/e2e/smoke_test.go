//go:build e2e

package e2e

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	smokeCentralMemberLabel = "operator.kubeovn.io/central-member"
	smokeCentralNBPort      = int32(6641)
	smokeCentralSBPort      = int32(6642)
	smokeNorthdPort         = int32(6643)
	smokeTLSCertificateKey  = "cert"
)

var smokeManagementCRDs = []string{
	"kubeovninstallations.operator.kubeovn.io",
	"ovncentralmembers.operator.kubeovn.io",
}

var smokeKubeOVNCRDs = []string{
	"bgp-confs.kubeovn.io",
	"dnsnameresolvers.kubeovn.io",
	"evpn-confs.kubeovn.io",
	"ippools.kubeovn.io",
	"ips.kubeovn.io",
	"iptables-dnat-rules.kubeovn.io",
	"iptables-eips.kubeovn.io",
	"iptables-fip-rules.kubeovn.io",
	"iptables-snat-rules.kubeovn.io",
	"ovn-dnat-rules.kubeovn.io",
	"ovn-eips.kubeovn.io",
	"ovn-fips.kubeovn.io",
	"ovn-snat-rules.kubeovn.io",
	"provider-networks.kubeovn.io",
	"qos-policies.kubeovn.io",
	"router-lb-rules.kubeovn.io",
	"security-groups.kubeovn.io",
	"subnets.kubeovn.io",
	"switch-lb-rules.kubeovn.io",
	"vips.kubeovn.io",
	"vlans.kubeovn.io",
	"vpc-dnses.kubeovn.io",
	"vpc-egress-gateways.kubeovn.io",
	"vpc-nat-gateways.kubeovn.io",
	"vpcs.kubeovn.io",
}

var _ = ginkgo.Describe("Kube-OVN managed cluster smoke checks", ginkgo.Label("smoke"), ginkgo.Serial, func() {
	ginkgo.It("reports coherent Operator, Installation, Central, Service, CRD and network health without writing", func(ctx ginkgo.SpecContext) {
		ginkgo.By("verifying the host-networked Operator Deployment and Pod are Ready")
		managementE2EAssertOperatorReady(ctx)

		ginkgo.By("verifying Installation conditions and committed versions and revisions")
		current := waitReady(ctx)
		smokeAssertInstallationStatus(ctx, current)
		namespace := operandNamespace(ctx)
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)

		ginkgo.By("verifying component status agrees with live Deployments and DaemonSets")
		smokeAssertWorkloads(ctx, current, namespace)

		ginkgo.By("verifying Central status, member records, live Pods and Service backends agree")
		// The Operator and EndpointSlice controller publish leader changes independently.
		gomega.Eventually(func(g gomega.Gomega) {
			live := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, live)).To(gomega.Succeed())
			g.Expect(live.UID).To(gomega.Equal(current.UID))
			slots := smokeAssertCentralCoherence(ctx, g, live, namespace)
			smokeAssertCentralServices(ctx, g, live.Status.Central, namespace, slots)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("verifying management and packaged Kube-OVN CRDs are Established")
		smokeAssertCRDs(ctx)

		ginkgo.By("verifying the default VPC, Pod Subnet and join Subnet")
		smokeAssertDefaultNetwork(ctx, current)

		ginkgo.By("verifying TLS status and Secret material agree when TLS is effective")
		smokeAssertTLS(ctx, current, namespace)
	})
})

func smokeAssertInstallationStatus(ctx context.Context, in *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Expect(in).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.ObservedGeneration).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.ObservedGeneration).To(gomega.Equal(in.Generation))

	smokeExpectCondition(gomega.Default, "Installation", in.Status.Conditions, "Available", metav1.ConditionTrue)
	smokeExpectCondition(gomega.Default, "Installation", in.Status.Conditions, "Progressing", metav1.ConditionFalse)
	smokeExpectCondition(gomega.Default, "Installation", in.Status.Conditions, "Degraded", metav1.ConditionFalse)
	smokeExpectCondition(gomega.Default, "Installation", in.Status.Conditions, "CentralTopologyConsistent", metav1.ConditionTrue)

	for _, field := range []struct {
		name  string
		value *string
	}{
		{name: "status.operatorVersion", value: in.Status.OperatorVersion},
		{name: "status.desiredVersion", value: in.Status.DesiredVersion},
		{name: "status.desiredTemplateRevision", value: in.Status.DesiredTemplateRevision},
		{name: "status.currentVersion", value: in.Status.CurrentVersion},
		{name: "status.templateRevision", value: in.Status.TemplateRevision},
		{name: "status.imageDigest", value: in.Status.ImageDigest},
		{name: "status.appliedConfigHash", value: in.Status.AppliedConfigHash},
	} {
		smokeExpectNonEmptyString(field.name, field.value)
	}
	gomega.Expect(in.Status.AppliedRevision).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.AppliedRevision).To(gomega.BeNumerically(">", 0))
	reconciliation, _ := frameworkAssertReconciliationReady(ctx, in)
	gomega.Expect(reconciliation.Applied.ConfigHash).To(gomega.Equal(*in.Status.AppliedConfigHash))
	gomega.Expect(reconciliation.Applied.Revision).To(gomega.Equal(*in.Status.AppliedRevision))
	gomega.Expect(reconciliation.Applied.Bundle.Version).To(gomega.Equal(*in.Status.CurrentVersion))
	gomega.Expect(in.Status.Central).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.Central.Replicas).NotTo(gomega.BeNil())
	replicas := int(*in.Status.Central.Replicas)
	gomega.Expect(reconciliation.Applied.Bindings).To(gomega.HaveLen(replicas))
	gomega.Expect(reconciliation.Bindings).To(gomega.HaveLen(replicas))
}

func smokeAssertCentralCoherence(ctx context.Context, g gomega.Gomega, current *operatorv1.KubeOVNInstallation, namespace string) []corev1.Pod {
	ginkgo.GinkgoHelper()
	central := current.Status.Central
	g.Expect(central).NotTo(gomega.BeNil(), "Installation status.central must be present")
	g.Expect(central.Mode).NotTo(gomega.BeNil())
	g.Expect(central.Layout).NotTo(gomega.BeNil())
	g.Expect(*central.Layout).To(gomega.Equal(operatorv1.CentralLayoutPerMember))
	g.Expect(central.Replicas).NotTo(gomega.BeNil())
	replicas := int(*central.Replicas)
	g.Expect(replicas).To(gomega.BeElementOf(1, 3))
	g.Expect(central.TopologyRevision).NotTo(gomega.BeNil())
	g.Expect(*central.TopologyRevision).To(gomega.BeNumerically(">=", 1))
	g.Expect(central.NodeIPs).To(gomega.HaveLen(replicas))
	_, reconciliation, err := frameworkFetchReconciliation(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(reconciliation.Applied).NotTo(gomega.BeNil())
	g.Expect(reconciliation.Applied.TopologyRevision).To(gomega.Equal(*central.TopologyRevision))
	g.Expect(reconciliation.Applied.Bindings).To(gomega.HaveLen(replicas))
	standalone := reconciliation.Applied.Bindings[0].Standalone
	if standalone {
		g.Expect(replicas).To(gomega.Equal(1))
		g.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeStandalone))
	} else {
		g.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeCluster))
	}

	seenIPs := make(map[string]bool, replicas)
	canonicalNodeIPs := make([]string, replicas)
	for slot, raw := range central.NodeIPs {
		ip, err := smokeCanonicalIP(raw)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "status.central.nodeIps[%d]", slot)
		g.Expect(seenIPs[ip]).To(gomega.BeFalse(), "duplicate Central node IP %s", ip)
		seenIPs[ip] = true
		canonicalNodeIPs[slot] = ip
	}

	memberList := &operatorv1.OVNCentralMemberList{}
	g.Expect(f.Client.List(ctx, memberList)).To(gomega.Succeed())
	g.Expect(memberList.Items).To(gomega.HaveLen(replicas), "expected exactly %d OVNCentralMember objects", replicas)
	membersByName := make(map[string]*operatorv1.OVNCentralMember, len(memberList.Items))
	for i := range memberList.Items {
		member := &memberList.Items[i]
		membersByName[member.Name] = member
	}

	slots := make([]corev1.Pod, replicas)
	seenNodes := make(map[string]bool, replicas)
	nbClusterIDs := make(map[string]int, replicas)
	sbClusterIDs := make(map[string]int, replicas)
	nbServerIDs := make(map[string]bool, replicas)
	sbServerIDs := make(map[string]bool, replicas)
	nbLeaders := make([]int, 0, 1)
	sbLeaders := make([]int, 0, 1)

	for slot := 0; slot < replicas; slot++ {
		name := fmt.Sprintf("central-%d", slot)
		workloadName := fmt.Sprintf("ovn-central%d", slot+1)
		binding := reconciliation.Applied.Bindings[slot]
		member, found := membersByName[name]
		g.Expect(found).To(gomega.BeTrue(), "OVNCentralMember/%s must exist", name)
		g.Expect(member.Spec.InstallationRef.Name).To(gomega.Equal(operatorv1.InstallationName))
		g.Expect(member.Spec.InstallationRef.UID).To(gomega.Equal(current.UID))
		g.Expect(strings.TrimSpace(member.Spec.NodeName)).NotTo(gomega.BeEmpty(), "OVNCentralMember/%s spec.nodeName", name)
		g.Expect(seenNodes[member.Spec.NodeName]).To(gomega.BeFalse(), "Central members must occupy distinct Nodes; duplicate %s", member.Spec.NodeName)
		seenNodes[member.Spec.NodeName] = true

		g.Expect(member.Status.ObservedGeneration).NotTo(gomega.BeNil(), "OVNCentralMember/%s observedGeneration", name)
		g.Expect(*member.Status.ObservedGeneration).To(gomega.Equal(member.Generation))
		g.Expect(member.Status.Phase).NotTo(gomega.BeNil())
		g.Expect(*member.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReady), "OVNCentralMember/%s phase", name)
		smokeExpectCondition(g, "OVNCentralMember/"+name, member.Status.Conditions, "Ready", metav1.ConditionTrue)

		g.Expect(member.Status.CurrentNode).NotTo(gomega.BeNil())
		g.Expect(*member.Status.CurrentNode).To(gomega.Equal(member.Spec.NodeName))
		g.Expect(member.Status.CurrentNodeUID).NotTo(gomega.BeNil())
		g.Expect(member.Status.Address).NotTo(gomega.BeNil())
		address, err := smokeCanonicalIP(*member.Status.Address)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "OVNCentralMember/%s status.address", name)
		g.Expect(address).To(gomega.Equal(canonicalNodeIPs[slot]), "OVNCentralMember/%s address must align with status.central.nodeIps", name)
		g.Expect(member.Status.TopologyRevision).NotTo(gomega.BeNil())
		g.Expect(*member.Status.TopologyRevision).To(gomega.Equal(*central.TopologyRevision))
		g.Expect(binding.Node).To(gomega.Equal(member.Spec.NodeName), "status.reconciliation binding %d node", slot)
		g.Expect(binding.NodeUID).To(gomega.Equal(string(*member.Status.CurrentNodeUID)), "status.reconciliation binding %d nodeUID", slot)
		g.Expect(binding.Address).NotTo(gomega.BeEmpty(), "status.reconciliation binding %d address", slot)
		bindingAddress, err := smokeCanonicalIP(binding.Address)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "status.reconciliation binding %d address", slot)
		g.Expect(bindingAddress).To(gomega.Equal(address), "status.reconciliation binding %d address", slot)
		g.Expect(binding.StorageID).NotTo(gomega.BeEmpty(), "status.reconciliation binding %d storageID", slot)
		g.Expect(member.Status.Storage).NotTo(gomega.BeNil(), "OVNCentralMember/%s status.storage", name)
		g.Expect(binding.StoragePath).To(gomega.Equal(member.Status.Storage.Path), "status.reconciliation binding %d storagePath", slot)
		g.Expect(binding.Standalone).To(gomega.Equal(standalone))
		for _, id := range []string{binding.NBCID, binding.NBSID, binding.SBCID, binding.SBSID} {
			g.Expect(id == "").To(gomega.Equal(standalone), "unexpected Raft identity for slot %d", slot)
		}

		node := &corev1.Node{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: member.Spec.NodeName}, node)).To(gomega.Succeed())
		g.Expect(*member.Status.CurrentNodeUID).To(gomega.Equal(node.UID))
		g.Expect(smokeNodeHasInternalIP(node, address)).To(gomega.BeTrue(), "Node/%s does not own Central address %s", node.Name, address)

		g.Expect(member.Status.Storage).NotTo(gomega.BeNil(), "OVNCentralMember/%s status.storage", name)
		g.Expect(member.Status.Storage.Type).To(gomega.Equal(operatorv1.MemberStorageTypeHostPath))
		g.Expect(strings.HasPrefix(member.Status.Storage.Path, "/")).To(gomega.BeTrue(), "Central storage path %q must be absolute", member.Status.Storage.Path)
		g.Expect(member.Status.Storage.Path).NotTo(gomega.Equal("/"))
		g.Expect(strings.Split(member.Status.Storage.Path, "/")).NotTo(gomega.ContainElement(".."), "Central storage path %q must not contain traversal", member.Status.Storage.Path)

		g.Expect(member.Status.WorkloadRef).NotTo(gomega.BeNil(), "OVNCentralMember/%s status.workloadRef", name)
		g.Expect(member.Status.WorkloadRef.Name).To(gomega.Equal(workloadName))

		deployment := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workloadName}, deployment)).To(gomega.Succeed())
		g.Expect(member.Status.WorkloadRef.UID).To(gomega.Equal(deployment.UID))
		g.Expect(deployment.Spec.Replicas).NotTo(gomega.BeNil())
		g.Expect(*deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
		g.Expect(deployment.Spec.Template.Spec.HostNetwork).To(gomega.BeTrue(), "Deployment/%s must run with hostNetwork", workloadName)
		g.Expect(deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(member.Spec.NodeName), "Deployment/%s placement", workloadName)
		g.Expect(deployment.Spec.Selector).NotTo(gomega.BeNil())
		g.Expect(deployment.Spec.Selector.MatchLabels[smokeCentralMemberLabel]).To(gomega.Equal(name), "Deployment/%s selector", workloadName)
		hostPath, found := smokeDeploymentHostPath(deployment, "host-config-ovn")
		g.Expect(found).To(gomega.BeTrue(), "Deployment/%s has no host-config-ovn HostPath volume", workloadName)
		g.Expect(hostPath).To(gomega.Equal(member.Status.Storage.Path), "Deployment/%s database HostPath disagrees with member storage", workloadName)

		pods, err := activeDeploymentPods(ctx, deployment)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(pods).To(gomega.HaveLen(1), "Deployment/%s must have one active Pod", workloadName)
		pod := pods[0]
		g.Expect(frameworkPodReady(&pod)).To(gomega.BeTrue(), "Pod/%s must be Ready", pod.Name)
		g.Expect(pod.Spec.HostNetwork).To(gomega.BeTrue(), "Pod/%s must run with hostNetwork", pod.Name)
		g.Expect(pod.Spec.NodeName).To(gomega.Equal(member.Spec.NodeName), "Pod/%s placement", pod.Name)
		g.Expect(smokePodHasAddress(&pod, address)).To(gomega.BeTrue(), "Pod/%s must expose Central address %s", pod.Name, address)

		slots[slot] = pod
		for _, condition := range []string{"StorageReady", "NorthboundReady", "SouthboundReady"} {
			smokeExpectCondition(g, "OVNCentralMember/"+name, member.Status.Conditions, condition, metav1.ConditionTrue)
		}
		if standalone {
			g.Expect(member.Status.Northbound).To(gomega.BeNil())
			g.Expect(member.Status.Southbound).To(gomega.BeNil())
			continue
		}
		g.Expect(member.Status.Northbound).NotTo(gomega.BeNil(), "OVNCentralMember/%s status.northbound", name)
		g.Expect(member.Status.Southbound).NotTo(gomega.BeNil(), "OVNCentralMember/%s status.southbound", name)
		nb := member.Status.Northbound
		sb := member.Status.Southbound
		g.Expect(nb.Connected).To(gomega.BeTrue(), "%s Northbound must be connected", name)
		g.Expect(sb.Connected).To(gomega.BeTrue(), "%s Southbound must be connected", name)
		g.Expect(strings.TrimSpace(nb.ClusterID)).NotTo(gomega.BeEmpty(), "%s Northbound cluster ID", name)
		g.Expect(strings.TrimSpace(sb.ClusterID)).NotTo(gomega.BeEmpty(), "%s Southbound cluster ID", name)
		g.Expect(strings.TrimSpace(nb.ServerID)).NotTo(gomega.BeEmpty(), "%s Northbound server ID", name)
		g.Expect(strings.TrimSpace(sb.ServerID)).NotTo(gomega.BeEmpty(), "%s Southbound server ID", name)
		g.Expect(centralE2EIDMatches(binding.NBCID, nb.ClusterID)).To(gomega.BeTrue(), "status.reconciliation binding %d nbCID", slot)
		g.Expect(centralE2EIDMatches(binding.NBSID, nb.ServerID)).To(gomega.BeTrue(), "status.reconciliation binding %d nbSID", slot)
		g.Expect(centralE2EIDMatches(binding.SBCID, sb.ClusterID)).To(gomega.BeTrue(), "status.reconciliation binding %d sbCID", slot)
		g.Expect(centralE2EIDMatches(binding.SBSID, sb.ServerID)).To(gomega.BeTrue(), "status.reconciliation binding %d sbSID", slot)
		g.Expect(nbServerIDs[nb.ServerID]).To(gomega.BeFalse(), "duplicate Northbound server ID %s", nb.ServerID)
		g.Expect(sbServerIDs[sb.ServerID]).To(gomega.BeFalse(), "duplicate Southbound server ID %s", sb.ServerID)
		nbServerIDs[nb.ServerID] = true
		sbServerIDs[sb.ServerID] = true
		nbClusterIDs[nb.ClusterID]++
		sbClusterIDs[sb.ClusterID]++

		g.Expect(nb.Role).To(gomega.BeElementOf(operatorv1.DatabaseRoleLeader, operatorv1.DatabaseRoleFollower), "%s Northbound role", name)
		if nb.Role == operatorv1.DatabaseRoleLeader {
			nbLeaders = append(nbLeaders, slot)
		}
		g.Expect(sb.Role).To(gomega.BeElementOf(operatorv1.DatabaseRoleLeader, operatorv1.DatabaseRoleFollower), "%s Southbound role", name)
		if sb.Role == operatorv1.DatabaseRoleLeader {
			sbLeaders = append(sbLeaders, slot)
		}
	}

	g.Expect(central.NorthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(replicas))))
	g.Expect(central.SouthboundHealthyMembers).To(gomega.HaveValue(gomega.Equal(int32(replicas))))
	if standalone {
		g.Expect(central.NorthboundLeader).To(gomega.BeNil())
		g.Expect(central.SouthboundLeader).To(gomega.BeNil())
		return slots
	}
	g.Expect(nbClusterIDs).To(gomega.HaveLen(1), "all Central members must share one Northbound cluster identity")
	g.Expect(sbClusterIDs).To(gomega.HaveLen(1), "all Central members must share one Southbound cluster identity")
	g.Expect(nbLeaders).To(gomega.HaveLen(1), "Northbound must have exactly one leader")
	g.Expect(sbLeaders).To(gomega.HaveLen(1), "Southbound must have exactly one leader")

	g.Expect(central.NorthboundLeader).NotTo(gomega.BeNil())
	g.Expect(*central.NorthboundLeader).To(gomega.Equal(slots[nbLeaders[0]].Name))
	g.Expect(central.SouthboundLeader).NotTo(gomega.BeNil())
	g.Expect(*central.SouthboundLeader).To(gomega.Equal(slots[sbLeaders[0]].Name))

	return slots
}

func smokeAssertWorkloads(ctx context.Context, current *operatorv1.KubeOVNInstallation, namespace string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(current.Status.Components).NotTo(gomega.BeEmpty(), "Installation status.components must not be empty")
	observed := make(map[string]operatorv1.ComponentStatus, len(current.Status.Components))
	for _, component := range current.Status.Components {
		_, duplicate := observed[component.Name]
		gomega.Expect(duplicate).To(gomega.BeFalse(), "duplicate component %s in Installation status", component.Name)
		observed[component.Name] = component

		gomega.Expect(component.Desired).To(gomega.BeNumerically(">=", 0), "component %s desired", component.Name)
		gomega.Expect(component.Ready).To(gomega.Equal(component.Desired), "component %s ready replicas", component.Name)
		gomega.Expect(component.Updated).To(gomega.Equal(component.Desired), "component %s updated replicas", component.Name)
		if current.Status.CurrentVersion != nil && component.Version != nil {
			gomega.Expect(*component.Version).To(gomega.Equal(*current.Status.CurrentVersion), "component %s version", component.Name)
		}

		switch component.Kind {
		case operatorv1.WorkloadKindDeployment:
			deployment := &appsv1.Deployment{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: component.Name}, deployment)).To(gomega.Succeed())
			desired := int32(1)
			if deployment.Spec.Replicas != nil {
				desired = *deployment.Spec.Replicas
			}
			gomega.Expect(component.Desired).To(gomega.Equal(desired), "Deployment/%s desired replicas", component.Name)
			gomega.Expect(deployment.Status.ObservedGeneration).To(gomega.BeNumerically(">=", deployment.Generation), "Deployment/%s observed generation", component.Name)
			gomega.Expect(component.Updated).To(gomega.Equal(deployment.Status.UpdatedReplicas), "Deployment/%s updated replicas disagree with status", component.Name)
			gomega.Expect(component.Ready).To(gomega.Equal(deployment.Status.ReadyReplicas), "Deployment/%s ready replicas disagree with status", component.Name)
		case operatorv1.WorkloadKindDaemonSet:
			daemonSet := &appsv1.DaemonSet{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: component.Name}, daemonSet)).To(gomega.Succeed())
			gomega.Expect(daemonSet.Status.ObservedGeneration).To(gomega.BeNumerically(">=", daemonSet.Generation), "DaemonSet/%s observed generation", component.Name)
			gomega.Expect(component.Desired).To(gomega.Equal(daemonSet.Status.DesiredNumberScheduled), "DaemonSet/%s desired replicas disagree with status", component.Name)
			gomega.Expect(component.Updated).To(gomega.Equal(daemonSet.Status.UpdatedNumberScheduled), "DaemonSet/%s updated replicas disagree with status", component.Name)
			gomega.Expect(component.Ready).To(gomega.Equal(daemonSet.Status.NumberReady), "DaemonSet/%s ready replicas disagree with status", component.Name)
		default:
			ginkgo.Fail(fmt.Sprintf("component %s has unsupported workload kind %q", component.Name, component.Kind))
		}
	}

	required := map[string]operatorv1.WorkloadKind{
		"kube-ovn-controller": operatorv1.WorkloadKindDeployment,
		"ovs-ovn":             operatorv1.WorkloadKindDaemonSet,
		"kube-ovn-cni":        operatorv1.WorkloadKindDaemonSet,
	}
	gomega.Expect(current.Status.Central).NotTo(gomega.BeNil())
	gomega.Expect(current.Status.Central.Replicas).NotTo(gomega.BeNil())
	for slot := int32(0); slot < *current.Status.Central.Replicas; slot++ {
		required[fmt.Sprintf("ovn-central%d", slot+1)] = operatorv1.WorkloadKindDeployment
	}
	for name, kind := range required {
		component, found := observed[name]
		gomega.Expect(found).To(gomega.BeTrue(), "required component %s is absent from Installation status", name)
		gomega.Expect(component.Kind).To(gomega.Equal(kind), "component %s workload kind", name)
	}
}

func smokeAssertCentralServices(ctx context.Context, g gomega.Gomega, central *operatorv1.CentralStatus, namespace string, slots []corev1.Pod) {
	ginkgo.GinkgoHelper()
	for slot := range slots {
		pod := &slots[slot]
		serviceName := fmt.Sprintf("ovn-central%d", slot+1)
		service := &corev1.Service{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: serviceName}, service)).To(gomega.Succeed())
		g.Expect(service.Spec.Type).To(gomega.Equal(corev1.ServiceTypeClusterIP), "Service/%s type", serviceName)
		smokeExpectServiceClusterIPs(g, service, true)
		g.Expect(service.Spec.Selector).To(gomega.HaveKeyWithValue(smokeCentralMemberLabel, fmt.Sprintf("central-%d", slot)), "Service/%s selector", serviceName)
		g.Expect(smokeSelectorMatchesPod(service.Spec.Selector, pod.Labels)).To(gomega.BeTrue(), "Service/%s selector must match its slot Pod", serviceName)
		smokeExpectServiceTCPPorts(g, service, smokeCentralNBPort, smokeCentralSBPort)

		allowed := map[types.UID]*corev1.Pod{pod.UID: pod}
		g.Expect(smokeVerifyServiceBackends(ctx, namespace, service, []int32{smokeCentralNBPort, smokeCentralSBPort}, allowed)).To(gomega.Succeed(),
			"Service/%s must have one Ready backend for Pod/%s on both NB/SB ports", serviceName, pod.Name)
	}

	shared := []struct {
		name   string
		port   int32
		label  string
		leader *string
	}{
		{name: "ovn-nb", port: smokeCentralNBPort, label: "ovn-nb-leader", leader: central.NorthboundLeader},
		{name: "ovn-sb", port: smokeCentralSBPort, label: "ovn-sb-leader", leader: central.SouthboundLeader},
		{name: "ovn-northd", port: smokeNorthdPort, label: "ovn-northd-leader"},
	}
	for _, item := range shared {
		service := &corev1.Service{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: item.name}, service)).To(gomega.Succeed())
		smokeExpectServiceClusterIPs(g, service, false)
		g.Expect(service.Spec.Selector).To(gomega.HaveKeyWithValue(item.label, "true"), "Service/%s selector", item.name)
		smokeExpectServiceTCPPorts(g, service, item.port)

		allowedPods := make(map[types.UID]*corev1.Pod, len(slots))
		for i := range slots {
			pod := &slots[i]
			if item.leader == nil || pod.Name == *item.leader {
				allowedPods[pod.UID] = pod
			}
		}
		g.Expect(smokeVerifyServiceBackends(ctx, namespace, service, []int32{item.port}, allowedPods)).To(gomega.Succeed(),
			"Service/%s must have exactly one Ready backend per address family", item.name)
	}
}

func smokeAssertCRDs(ctx context.Context) {
	ginkgo.GinkgoHelper()
	for _, name := range smokeManagementCRDs {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed(), "read management CRD %s", name)
		gomega.Expect(crd.DeletionTimestamp.IsZero()).To(gomega.BeTrue(), "management CRD %s is terminating", name)
		gomega.Expect(smokeCRDEstablished(crd)).To(gomega.BeTrue(), "management CRD %s is not Established", name)
		gomega.Expect(smokeCRDServesStoredVersion(crd, "v1alpha1")).To(gomega.BeTrue(), "management CRD %s does not serve and store v1alpha1", name)
	}
	for _, name := range smokeKubeOVNCRDs {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed(), "read Kube-OVN CRD %s", name)
		gomega.Expect(crd.DeletionTimestamp.IsZero()).To(gomega.BeTrue(), "Kube-OVN CRD %s is terminating", name)
		gomega.Expect(smokeCRDEstablished(crd)).To(gomega.BeTrue(), "Kube-OVN CRD %s is not Established", name)
		gomega.Expect(smokeCRDServesStoredVersion(crd, "v1")).To(gomega.BeTrue(), "Kube-OVN CRD %s does not serve and store v1", name)
	}
}

func smokeAssertDefaultNetwork(ctx context.Context, current *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	stack := operatorv1.NetworkStackIPv4
	vpcName := "ovn-cluster"
	defaultSubnetName := "ovn-default"
	joinSubnetName := "join"
	if current.Spec.Config != nil && current.Spec.Config.Networking != nil {
		networking := current.Spec.Config.Networking
		if networking.Stack != nil {
			stack = *networking.Stack
		}
		if networking.DefaultVPCName != nil {
			vpcName = strings.TrimSpace(*networking.DefaultVPCName)
		}
		if networking.Pods != nil && networking.Pods.SubnetName != nil {
			defaultSubnetName = strings.TrimSpace(*networking.Pods.SubnetName)
		}
		if networking.Join != nil && networking.Join.SubnetName != nil {
			joinSubnetName = strings.TrimSpace(*networking.Join.SubnetName)
		}
	}
	gomega.Expect(vpcName).NotTo(gomega.BeEmpty())
	gomega.Expect(defaultSubnetName).NotTo(gomega.BeEmpty())
	gomega.Expect(joinSubnetName).NotTo(gomega.BeEmpty())
	expectedFamilies := smokeActiveFamilies(stack)
	gomega.Expect(expectedFamilies).NotTo(gomega.BeEmpty(), "unsupported networking.stack %q", stack)

	vpc := &unstructured.Unstructured{}
	vpc.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "Vpc"})
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: vpcName}, vpc)).To(gomega.Succeed(), "read default Vpc %s", vpcName)
	gomega.Expect(vpc.GetDeletionTimestamp().IsZero()).To(gomega.BeTrue(), "default Vpc %s is terminating", vpcName)

	for _, subnetName := range []string{defaultSubnetName, joinSubnetName} {
		subnet := &unstructured.Unstructured{}
		subnet.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "Subnet"})
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: subnetName}, subnet)).To(gomega.Succeed(), "read Subnet %s", subnetName)
		gomega.Expect(subnet.GetDeletionTimestamp().IsZero()).To(gomega.BeTrue(), "Subnet %s is terminating", subnetName)

		protocol, found, err := unstructured.NestedString(subnet.Object, "spec", "protocol")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if found && strings.TrimSpace(protocol) != "" {
			gomega.Expect(protocol).To(gomega.Equal(string(stack)), "Subnet/%s spec.protocol", subnetName)
		}
		cidrBlock, found, err := unstructured.NestedString(subnet.Object, "spec", "cidrBlock")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(found).To(gomega.BeTrue(), "Subnet/%s spec.cidrBlock", subnetName)
		families, err := smokeCIDRFamilies(cidrBlock)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "Subnet/%s spec.cidrBlock", subnetName)
		gomega.Expect(families).To(gomega.Equal(expectedFamilies), "Subnet/%s CIDR families", subnetName)
		if subnetVPC, found, err := unstructured.NestedString(subnet.Object, "spec", "vpc"); err != nil {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		} else if found && strings.TrimSpace(subnetVPC) != "" {
			gomega.Expect(subnetVPC).To(gomega.Equal(vpcName), "Subnet/%s spec.vpc", subnetName)
		}
	}
}

func smokeAssertTLS(ctx context.Context, current *operatorv1.KubeOVNInstallation, namespace string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(current.Status.TLS).NotTo(gomega.BeNil(), "Installation status.tls must be present")
	gomega.Expect(current.Status.TLS.EffectiveEnabled).NotTo(gomega.BeNil(), "Installation status.tls.effectiveEnabled")
	if !*current.Status.TLS.EffectiveEnabled {
		return
	}
	gomega.Expect(current.Status.TLS.NotAfterTime).NotTo(gomega.BeNil(), "enabled TLS must publish status.tls.notAfterTime")

	secret := &corev1.Secret{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "kube-ovn-tls"}, secret)).To(gomega.Succeed())
	gomega.Expect(secret.DeletionTimestamp.IsZero()).To(gomega.BeTrue(), "kube-ovn-tls Secret is terminating")
	for _, key := range []string{"cacert", "cert", "key"} {
		data, found := secret.Data[key]
		gomega.Expect(found).To(gomega.BeTrue(), "kube-ovn-tls Secret is missing key %s", key)
		gomega.Expect(len(data)).To(gomega.BeNumerically(">", 0), "kube-ovn-tls Secret key %s is empty", key)
	}

	block, _ := pem.Decode(secret.Data[smokeTLSCertificateKey])
	gomega.Expect(block).NotTo(gomega.BeNil(), "kube-ovn-tls cert is not valid PEM")
	certificate, err := x509.ParseCertificate(block.Bytes)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "parse kube-ovn-tls certificate")
	gomega.Expect(certificate.NotAfter.After(time.Now())).To(gomega.BeTrue(), "kube-ovn-tls certificate is expired")
	gomega.Expect(current.Status.TLS.NotAfterTime.Time).To(gomega.BeTemporally("~", certificate.NotAfter, 2*time.Second), "status.tls.notAfterTime must match the Secret certificate")
}

func smokeExpectCondition(g gomega.Gomega, owner string, conditions []metav1.Condition, name string, want metav1.ConditionStatus) {
	ginkgo.GinkgoHelper()
	condition := apimeta.FindStatusCondition(conditions, name)
	g.Expect(condition).NotTo(gomega.BeNil(), "%s condition %s must be present", owner, name)
	g.Expect(condition.Status).To(gomega.Equal(want), "%s condition %s", owner, name)
}

func smokeExpectNonEmptyString(label string, value *string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(value).NotTo(gomega.BeNil(), "%s must be set", label)
	gomega.Expect(strings.TrimSpace(*value)).NotTo(gomega.BeEmpty(), "%s must not be empty", label)
}

func smokeDeploymentHostPath(deployment *appsv1.Deployment, volumeName string) (string, bool) {
	if deployment == nil {
		return "", false
	}
	for i := range deployment.Spec.Template.Spec.Volumes {
		volume := &deployment.Spec.Template.Spec.Volumes[i]
		if volume.Name == volumeName && volume.HostPath != nil {
			return volume.HostPath.Path, true
		}
	}
	return "", false
}

func smokeCanonicalIP(raw string) (string, error) {
	value := strings.Trim(strings.TrimSpace(raw), "[]")
	address, err := netip.ParseAddr(value)
	if err != nil {
		return "", fmt.Errorf("parse IP %q: %w", raw, err)
	}
	address = address.Unmap()
	if address.Zone() != "" || address.IsUnspecified() {
		return "", fmt.Errorf("invalid IP %q", raw)
	}
	return address.String(), nil
}

func smokeNodeHasInternalIP(node *corev1.Node, raw string) bool {
	target, err := smokeCanonicalIP(raw)
	if err != nil || node == nil {
		return false
	}
	for i := range node.Status.Addresses {
		address := node.Status.Addresses[i]
		if address.Type != corev1.NodeInternalIP {
			continue
		}
		canonical, err := smokeCanonicalIP(address.Address)
		if err == nil && canonical == target {
			return true
		}
	}
	return false
}

func smokePodHasAddress(pod *corev1.Pod, raw string) bool {
	target, err := smokeCanonicalIP(raw)
	if err != nil || pod == nil {
		return false
	}
	add := func(value string) bool {
		canonical, err := smokeCanonicalIP(value)
		return err == nil && canonical == target
	}
	if add(pod.Status.PodIP) {
		return true
	}
	for i := range pod.Status.PodIPs {
		if add(pod.Status.PodIPs[i].IP) {
			return true
		}
	}
	return false
}

func smokeSelectorMatchesPod(selector, podLabels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for key, want := range selector {
		got, found := podLabels[key]
		if !found || got != want {
			return false
		}
	}
	return true
}

func smokeExpectServiceClusterIPs(g gomega.Gomega, service *corev1.Service, singleStack bool) {
	ginkgo.GinkgoHelper()
	g.Expect(service).NotTo(gomega.BeNil())
	g.Expect(service.Spec.Type).NotTo(gomega.Equal(corev1.ServiceTypeExternalName))
	g.Expect(service.Spec.ClusterIP).NotTo(gomega.BeEmpty(), "Service/%s has no ClusterIP", service.Name)
	g.Expect(service.Spec.ClusterIP).NotTo(gomega.Equal(corev1.ClusterIPNone), "Service/%s must not be headless", service.Name)

	ips := service.Spec.ClusterIPs
	if len(ips) == 0 {
		ips = []string{service.Spec.ClusterIP}
	}
	primary, err := smokeCanonicalIP(service.Spec.ClusterIP)
	g.Expect(err).NotTo(gomega.HaveOccurred(), "Service/%s spec.clusterIP", service.Name)
	primaryIsV4 := netip.MustParseAddr(primary).Is4()
	for _, raw := range ips {
		g.Expect(raw).NotTo(gomega.Equal(corev1.ClusterIPNone))
		ip, err := smokeCanonicalIP(raw)
		g.Expect(err).NotTo(gomega.HaveOccurred(), "Service/%s spec.clusterIPs", service.Name)
		if singleStack {
			g.Expect(netip.MustParseAddr(ip).Is4()).To(gomega.Equal(primaryIsV4), "Service/%s member service must use one address family", service.Name)
		}
	}
}

func smokeExpectServiceTCPPorts(g gomega.Gomega, service *corev1.Service, wanted ...int32) {
	ginkgo.GinkgoHelper()
	g.Expect(smokeServiceHasTCPPorts(service, wanted...)).To(gomega.BeTrue(), "Service/%s must expose TCP ports %v", service.Name, wanted)
}

func smokeServiceHasTCPPorts(service *corev1.Service, wanted ...int32) bool {
	if service == nil {
		return false
	}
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

func smokeVerifyServiceBackends(ctx context.Context, namespace string, service *corev1.Service, ports []int32, allowedPods map[types.UID]*corev1.Pod) error {
	families, err := smokeServiceAddressFamilies(service)
	if err != nil {
		return err
	}
	slices := &discoveryv1.EndpointSliceList{}
	if err := f.Client.List(ctx, slices, client.InNamespace(namespace), client.MatchingLabels{discoveryv1.LabelServiceName: service.Name}); err != nil {
		return fmt.Errorf("list EndpointSlices for Service %s/%s: %w", namespace, service.Name, err)
	}

	for _, family := range families {
		ready := 0
		for i := range slices.Items {
			slice := &slices.Items[i]
			if !slice.DeletionTimestamp.IsZero() || slice.AddressType != family {
				continue
			}
			if owner := metav1.GetControllerOf(slice); owner != nil && (owner.Kind != "Service" || owner.UID != service.UID) {
				continue
			}
			portsOK := smokeSliceHasTCPPorts(slice, ports...)
			for j := range slice.Endpoints {
				endpoint := &slice.Endpoints[j]
				if !smokeEndpointReady(endpoint) {
					continue
				}
				ready++
				if !portsOK {
					return fmt.Errorf("Service %s/%s EndpointSlice does not expose TCP ports %v", namespace, service.Name, ports)
				}
				if endpoint.TargetRef == nil || endpoint.TargetRef.Kind != "Pod" {
					return fmt.Errorf("Service %s/%s has a Ready endpoint without a Pod targetRef", namespace, service.Name)
				}
				pod, found := allowedPods[endpoint.TargetRef.UID]
				if !found {
					return fmt.Errorf("Service %s/%s points to unexpected Pod UID %s", namespace, service.Name, endpoint.TargetRef.UID)
				}
				if endpoint.TargetRef.Name != "" && endpoint.TargetRef.Name != pod.Name {
					return fmt.Errorf("Service %s/%s endpoint target name %s does not match Pod %s", namespace, service.Name, endpoint.TargetRef.Name, pod.Name)
				}
				if !smokeSelectorMatchesPod(service.Spec.Selector, pod.Labels) {
					return fmt.Errorf("Service %s/%s selector does not match backend Pod %s", namespace, service.Name, pod.Name)
				}
				if len(endpoint.Addresses) == 0 {
					return fmt.Errorf("Service %s/%s has a Ready endpoint without an address", namespace, service.Name)
				}
				for _, address := range endpoint.Addresses {
					if !smokePodHasFamilyAddress(pod, family, address) {
						return fmt.Errorf("Service %s/%s endpoint address %s does not belong to Pod %s", namespace, service.Name, address, pod.Name)
					}
				}
			}
		}
		if ready != 1 {
			return fmt.Errorf("Service %s/%s has %d Ready %s endpoints, want 1", namespace, service.Name, ready, family)
		}
	}
	return nil
}

func smokeServiceAddressFamilies(service *corev1.Service) ([]discoveryv1.AddressType, error) {
	if service == nil {
		return nil, errors.New("Service is nil")
	}
	if len(service.Spec.IPFamilies) > 0 {
		result := make([]discoveryv1.AddressType, 0, len(service.Spec.IPFamilies))
		seen := make(map[discoveryv1.AddressType]bool, len(service.Spec.IPFamilies))
		for _, item := range service.Spec.IPFamilies {
			var family discoveryv1.AddressType
			switch item {
			case corev1.IPv4Protocol:
				family = discoveryv1.AddressTypeIPv4
			case corev1.IPv6Protocol:
				family = discoveryv1.AddressTypeIPv6
			default:
				return nil, fmt.Errorf("Service/%s has unsupported IP family %q", service.Name, item)
			}
			if !seen[family] {
				seen[family] = true
				result = append(result, family)
			}
		}
		return result, nil
	}
	primary, err := smokeCanonicalIP(service.Spec.ClusterIP)
	if err != nil {
		return nil, fmt.Errorf("Service/%s address family: %w", service.Name, err)
	}
	if netip.MustParseAddr(primary).Is4() {
		return []discoveryv1.AddressType{discoveryv1.AddressTypeIPv4}, nil
	}
	return []discoveryv1.AddressType{discoveryv1.AddressTypeIPv6}, nil
}

func smokeSliceHasTCPPorts(slice *discoveryv1.EndpointSlice, wanted ...int32) bool {
	if slice == nil {
		return false
	}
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

func smokeEndpointReady(endpoint *discoveryv1.Endpoint) bool {
	if endpoint == nil || endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready {
		return false
	}
	return endpoint.Conditions.Terminating == nil || !*endpoint.Conditions.Terminating
}

func smokePodHasFamilyAddress(pod *corev1.Pod, family discoveryv1.AddressType, raw string) bool {
	target, err := smokeCanonicalIP(raw)
	if err != nil || pod == nil {
		return false
	}
	matches := func(value string) bool {
		ip, err := smokeCanonicalIP(value)
		if err != nil || ip != target {
			return false
		}
		isV4 := netip.MustParseAddr(ip).Is4()
		return (family == discoveryv1.AddressTypeIPv4) == isV4
	}
	if matches(pod.Status.PodIP) {
		return true
	}
	for i := range pod.Status.PodIPs {
		if matches(pod.Status.PodIPs[i].IP) {
			return true
		}
	}
	return false
}

func smokeCRDEstablished(crd *apiextensionsv1.CustomResourceDefinition) bool {
	if crd == nil {
		return false
	}
	for _, condition := range crd.Status.Conditions {
		if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
			return true
		}
	}
	return false
}

func smokeCRDServesStoredVersion(crd *apiextensionsv1.CustomResourceDefinition, version string) bool {
	if crd == nil {
		return false
	}
	for _, item := range crd.Spec.Versions {
		if item.Name == version && item.Served && item.Storage {
			return true
		}
	}
	return false
}

func smokeActiveFamilies(stack operatorv1.NetworkStack) []string {
	switch stack {
	case operatorv1.NetworkStackIPv6:
		return []string{"v6"}
	case operatorv1.NetworkStackDual:
		return []string{"v4", "v6"}
	case operatorv1.NetworkStackIPv4:
		return []string{"v4"}
	default:
		return nil
	}
}

func smokeCIDRFamilies(cidrBlock string) ([]string, error) {
	families := map[string]bool{}
	rawItems := strings.Split(cidrBlock, ",")
	if len(rawItems) == 0 {
		return nil, errors.New("empty CIDR block")
	}
	for _, raw := range rawItems {
		value := strings.TrimSpace(raw)
		if value == "" {
			return nil, fmt.Errorf("empty CIDR entry in %q", cidrBlock)
		}
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return nil, fmt.Errorf("parse CIDR %q: %w", value, err)
		}
		if prefix.Addr().Is4() {
			families["v4"] = true
		} else {
			families["v6"] = true
		}
	}
	result := make([]string, 0, 2)
	if families["v4"] {
		result = append(result, "v4")
	}
	if families["v6"] {
		result = append(result, "v6")
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("CIDR block %q has no address families", cidrBlock)
	}
	return result, nil
}
