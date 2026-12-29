//go:build e2e

package e2e

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/netip"
	"os"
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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

// requestedInstallation loads the KubeOVNInstallation manifest named by
// E2E_INSTALLATION. Lifecycle suites share this reader so each fixture has one
// explicit API object as its source of truth.
func requestedInstallation() *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	path := requiredEnv("E2E_INSTALLATION")
	raw, err := os.ReadFile(path)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "read E2E_INSTALLATION manifest %q", path)
	requested := &operatorv1.KubeOVNInstallation{}
	gomega.ExpectWithOffset(1, yaml.Unmarshal(raw, requested)).To(gomega.Succeed())
	return requested
}

var _ = ginkgo.Describe("Kube-OVN fresh installation", ginkgo.Label("install"), ginkgo.Serial, ginkgo.Ordered, func() {
	ginkgo.It("creates the requested Installation and converges to Available", func(ctx ginkgo.SpecContext) {
		requested := requestedInstallation()
		gomega.Expect(requested.Name).To(gomega.Equal(operatorv1.InstallationName))
		gomega.Expect(requested.Spec.Config).NotTo(gomega.BeNil(), "a fresh Installation requires spec.config")
		gomega.Expect(requested.Spec.Config.Namespace).NotTo(gomega.BeNil(), "spec.config.namespace is required for fresh installation")
		namespace := strings.TrimSpace(*requested.Spec.Config.Namespace)
		gomega.Expect(namespace).NotTo(gomega.BeEmpty())
		if requested.Spec.Adoption != nil && requested.Spec.Adoption.Mode != nil {
			gomega.Expect(*requested.Spec.Adoption.Mode).To(gomega.Equal(operatorv1.AdoptionModeDisabled))
		}

		ns := &corev1.Namespace{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: namespace}, ns)).To(gomega.Succeed(), "fresh installation requires pre-created operand namespace %q", namespace)

		existing := &operatorv1.KubeOVNInstallation{}
		err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, existing)
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "fresh installation requires no existing KubeOVNInstallation/cluster")

		fresh := requested.DeepCopy()
		fresh.ResourceVersion = ""
		fresh.UID = ""
		fresh.Status = operatorv1.KubeOVNInstallationStatus{}
		gomega.Expect(f.Client.Create(ctx, fresh)).To(gomega.Succeed())

		ready := waitReady(ctx)
		installE2EAssertConverged(ctx, ready)
	})

	ginkgo.It("publishes deterministic Central placement and verified database health", func(ctx ginkgo.SpecContext) {
		current := waitReady(ctx)
		requested := requestedInstallation()
		namespace := operandNamespace(ctx)

		nodes := &corev1.NodeList{}
		gomega.Expect(f.Client.List(ctx, nodes)).To(gomega.Succeed())
		expectedNodes, err := installE2ESelectCentralNodes(requested, nodes.Items)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		replicas := len(expectedNodes)
		gomega.Expect([]int{1, 3}).To(gomega.ContainElement(replicas))

		central := current.Status.Central
		gomega.Expect(central).NotTo(gomega.BeNil())
		gomega.Expect(central.Mode).NotTo(gomega.BeNil())
		if replicas == 1 {
			gomega.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeStandalone))
		} else {
			gomega.Expect(*central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeCluster))
		}
		gomega.Expect(central.Layout).NotTo(gomega.BeNil())
		gomega.Expect(*central.Layout).To(gomega.Equal(operatorv1.CentralLayoutPerMember))
		gomega.Expect(central.Replicas).NotTo(gomega.BeNil())
		gomega.Expect(*central.Replicas).To(gomega.Equal(int32(replicas)))
		gomega.Expect(central.TopologyRevision).NotTo(gomega.BeNil())
		gomega.Expect(*central.TopologyRevision).To(gomega.Equal(int64(1)))
		gomega.Expect(central.NodeIPs).To(gomega.HaveLen(replicas))
		gomega.Expect(central.NorthboundHealthyMembers).NotTo(gomega.BeNil())
		gomega.Expect(*central.NorthboundHealthyMembers).To(gomega.Equal(int32(replicas)))
		gomega.Expect(central.SouthboundHealthyMembers).NotTo(gomega.BeNil())
		gomega.Expect(*central.SouthboundHealthyMembers).To(gomega.Equal(int32(replicas)))
		if replicas == 1 {
			gomega.Expect(central.NorthboundLeader).To(gomega.BeNil())
			gomega.Expect(central.SouthboundLeader).To(gomega.BeNil())
		} else {
			gomega.Expect(central.NorthboundLeader).NotTo(gomega.BeNil())
			gomega.Expect(strings.TrimSpace(*central.NorthboundLeader)).NotTo(gomega.BeEmpty())
			gomega.Expect(central.SouthboundLeader).NotTo(gomega.BeNil())
			gomega.Expect(strings.TrimSpace(*central.SouthboundLeader)).NotTo(gomega.BeEmpty())
		}

		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		gomega.Expect(members.Items).To(gomega.HaveLen(replicas))
		sort.Slice(members.Items, func(i, j int) bool { return members.Items[i].Name < members.Items[j].Name })

		expectedAddresses := make([]string, replicas)
		memberServiceIPs := make([]string, replicas)
		nbClusterIDs := make([]string, replicas)
		sbClusterIDs := make([]string, replicas)
		nbLeaders, sbLeaders := 0, 0
		for slot, node := range expectedNodes {
			expectedAddresses[slot] = node.address
			expectedName := fmt.Sprintf("central-%d", slot)
			workloadName := fmt.Sprintf("ovn-central%d", slot+1)
			member := &members.Items[slot]
			gomega.Expect(member.Name).To(gomega.Equal(expectedName))
			gomega.Expect(member.Spec.NodeName).To(gomega.Equal(node.name))
			gomega.Expect(member.Spec.InstallationRef.Name).To(gomega.Equal(operatorv1.InstallationName))
			gomega.Expect(member.Spec.InstallationRef.UID).To(gomega.Equal(current.UID))
			gomega.Expect(installE2EControlledBy(member, current.UID)).To(gomega.BeTrue())
			gomega.Expect(member.Status.ObservedGeneration).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.ObservedGeneration).To(gomega.Equal(member.Generation))
			gomega.Expect(member.Status.Phase).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReady))
			gomega.Expect(member.Status.CurrentNode).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.CurrentNode).To(gomega.Equal(node.name))
			gomega.Expect(member.Status.CurrentNodeUID).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.CurrentNodeUID).To(gomega.Equal(node.uid))
			gomega.Expect(member.Status.Address).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.Address).To(gomega.Equal(node.address))
			gomega.Expect(member.Status.TopologyRevision).NotTo(gomega.BeNil())
			gomega.Expect(*member.Status.TopologyRevision).To(gomega.Equal(int64(1)))
			gomega.Expect(member.Status.Storage).NotTo(gomega.BeNil())
			gomega.Expect(member.Status.Storage.Type).To(gomega.Equal(operatorv1.MemberStorageTypeHostPath))
			gomega.Expect(member.Status.Storage.Path).To(gomega.Equal(installE2EStoragePath(requested)))
			gomega.Expect(member.Status.WorkloadRef).NotTo(gomega.BeNil())
			gomega.Expect(member.Status.WorkloadRef.Name).To(gomega.Equal(workloadName))
			if replicas == 1 {
				gomega.Expect(member.Status.Northbound).To(gomega.BeNil())
				gomega.Expect(member.Status.Southbound).To(gomega.BeNil())
				centralE2EExpectMemberCondition(member, "NorthboundReady")
				centralE2EExpectMemberCondition(member, "SouthboundReady")
			} else {
				gomega.Expect(member.Status.Northbound).NotTo(gomega.BeNil())
				gomega.Expect(member.Status.Southbound).NotTo(gomega.BeNil())
				gomega.Expect(member.Status.Northbound.Connected).To(gomega.BeTrue())
				gomega.Expect(member.Status.Southbound.Connected).To(gomega.BeTrue())
				gomega.Expect(member.Status.Northbound.ClusterID).NotTo(gomega.BeEmpty())
				gomega.Expect(member.Status.Southbound.ClusterID).NotTo(gomega.BeEmpty())
				nbClusterIDs[slot] = member.Status.Northbound.ClusterID
				sbClusterIDs[slot] = member.Status.Southbound.ClusterID
				switch member.Status.Northbound.Role {
				case operatorv1.DatabaseRoleLeader:
					nbLeaders++
				case operatorv1.DatabaseRoleFollower:
				default:
					ginkgo.Fail(fmt.Sprintf("%s has unexpected Northbound role %q", expectedName, member.Status.Northbound.Role))
				}
				switch member.Status.Southbound.Role {
				case operatorv1.DatabaseRoleLeader:
					sbLeaders++
				case operatorv1.DatabaseRoleFollower:
				default:
					ginkgo.Fail(fmt.Sprintf("%s has unexpected Southbound role %q", expectedName, member.Status.Southbound.Role))
				}
			}
			readyCondition, found := installE2ECondition(member.Status.Conditions, "Ready")
			gomega.Expect(found).To(gomega.BeTrue())
			gomega.Expect(readyCondition.Status).To(gomega.Equal(metav1.ConditionTrue))

			memberService := &corev1.Service{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workloadName}, memberService)).To(gomega.Succeed())
			gomega.Expect(memberService.Spec.ClusterIP).NotTo(gomega.BeEmpty())
			gomega.Expect(memberService.Spec.ClusterIP).NotTo(gomega.Equal(corev1.ClusterIPNone))
			_, parseErr := netip.ParseAddr(memberService.Spec.ClusterIP)
			gomega.Expect(parseErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(installE2EControlledBy(memberService, current.UID)).To(gomega.BeTrue())
			memberServiceIPs[slot] = memberService.Spec.ClusterIP

			deployment := &appsv1.Deployment{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workloadName}, deployment)).To(gomega.Succeed())
			gomega.Expect(member.Status.WorkloadRef.UID).To(gomega.Equal(deployment.UID))
		}
		if replicas == 3 {
			gomega.Expect(nbLeaders).To(gomega.Equal(1))
			gomega.Expect(sbLeaders).To(gomega.Equal(1))
		}
		for i := 1; i < replicas; i++ {
			gomega.Expect(nbClusterIDs[i]).To(gomega.Equal(nbClusterIDs[0]))
			gomega.Expect(sbClusterIDs[i]).To(gomega.Equal(sbClusterIDs[0]))
		}

		gomega.Expect(central.NodeIPs).To(gomega.Equal(expectedAddresses))
		tlsEnabled := installE2ETLSEnabled(requested)
		for slot, node := range expectedNodes {
			workloadName := fmt.Sprintf("ovn-central%d", slot+1)
			deployment := &appsv1.Deployment{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workloadName}, deployment)).To(gomega.Succeed())
			gomega.Expect(installE2EControlledBy(deployment, current.UID)).To(gomega.BeTrue())
			gomega.Expect(deployment.Spec.Replicas).NotTo(gomega.BeNil())
			gomega.Expect(*deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
			gomega.Expect(deployment.Spec.Strategy.Type).To(gomega.Equal(appsv1.RecreateDeploymentStrategyType))
			gomega.Expect(deployment.Spec.Template.Spec.HostNetwork).To(gomega.BeTrue())

			container := installE2EContainer(&deployment.Spec.Template.Spec, "ovn-central")
			gomega.Expect(container).NotTo(gomega.BeNil())
			env := installE2EEnv(container.Env)
			gomega.Expect(env).To(gomega.HaveKeyWithValue("ENABLE_SSL", strconv.FormatBool(tlsEnabled)))
			expectNativeCentral(gomega.Default, &deployment.Spec.Template.Spec, memberServiceIPs, slot, expectedAddresses[slot], expectedAddresses, slot != 0)
			gomega.Expect(env).NotTo(gomega.HaveKey("POLICY"))
			gomega.Expect(installE2EHasTLSMount(container, tlsEnabled)).To(gomega.BeTrue())

			podList := &corev1.PodList{}
			gomega.Expect(f.Client.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels{
				"app.kubernetes.io/name":                          "ovn-central",
				"app.kubernetes.io/part-of":                       "kube-ovn",
				operatorv1.GroupVersion.Group + "/central-member": fmt.Sprintf("central-%d", slot),
			})).To(gomega.Succeed())
			gomega.Expect(podList.Items).To(gomega.HaveLen(1))
			gomega.Expect(podList.Items[0].Spec.NodeName).To(gomega.Equal(node.name))
		}
	})

	ginkgo.It("installs packaged CRDs, the active network stack, TLS material, and owned workloads", func(ctx ginkgo.SpecContext) {
		current := waitReady(ctx)
		requested := requestedInstallation()
		namespace := operandNamespace(ctx)

		installE2EAssertCRDs(ctx)
		installE2EAssertDefaultNetworks(ctx, requested)
		installE2EAssertWorkloads(ctx, current, requested, namespace)
		installE2EAssertTLS(ctx, current, requested, namespace)

		for _, name := range []string{"ovn-vpc-nat-config", "ovn-vpc-nat-gw-config"} {
			configMap := &corev1.ConfigMap{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, configMap)).To(gomega.Succeed())
			gomega.Expect(installE2EControlledBy(configMap, current.UID)).To(gomega.BeTrue())
		}
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)
		reconciliation, _ := frameworkAssertReconciliationReady(ctx, current)
		gomega.Expect(current.Status.Central).NotTo(gomega.BeNil())
		gomega.Expect(current.Status.Central.Replicas).NotTo(gomega.BeNil())
		installE2EAssertReconciliation(current, reconciliation, int(*current.Status.Central.Replicas))
	})

	ginkgo.It("keeps placement, member identities, and Central Pods stable across an Operator restart", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		namespace := operandNamespace(ctx)
		replicas := int(*before.Status.Central.Replicas)

		membersBefore := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, membersBefore)).To(gomega.Succeed())
		sort.Slice(membersBefore.Items, func(i, j int) bool { return membersBefore.Items[i].Name < membersBefore.Items[j].Name })
		gomega.Expect(membersBefore.Items).To(gomega.HaveLen(replicas))
		workloadUIDs := make(map[int]types.UID, replicas)
		podUIDs := make(map[int]types.UID, replicas)
		for slot := range replicas {
			name := fmt.Sprintf("ovn-central%d", slot+1)
			deployment := &appsv1.Deployment{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)).To(gomega.Succeed())
			workloadUIDs[slot] = deployment.UID

			pods := installE2ECentralPods(ctx, namespace, before.UID, slot)
			gomega.Expect(pods).To(gomega.HaveLen(1))
			podUIDs[slot] = pods[0].UID
		}

		restartOperator(ctx)
		after := waitReady(ctx)
		gomega.Expect(after.UID).To(gomega.Equal(before.UID))
		gomega.Expect(after.Status.AppliedRevision).NotTo(gomega.BeNil())
		gomega.Expect(*after.Status.AppliedRevision).To(gomega.Equal(*before.Status.AppliedRevision))
		gomega.Expect(after.Status.CurrentVersion).NotTo(gomega.BeNil())
		gomega.Expect(*after.Status.CurrentVersion).To(gomega.Equal(*before.Status.CurrentVersion))
		beforeReconciliation, _ := frameworkAssertReconciliationReady(ctx, before)
		afterReconciliation, _ := frameworkAssertReconciliationReady(ctx, after)
		gomega.Expect(afterReconciliation.Applied.Revision).To(gomega.Equal(beforeReconciliation.Applied.Revision))
		gomega.Expect(afterReconciliation.Applied.TopologyRevision).To(gomega.Equal(beforeReconciliation.Applied.TopologyRevision))
		gomega.Expect(afterReconciliation.Applied.ConfigHash).To(gomega.Equal(beforeReconciliation.Applied.ConfigHash))
		gomega.Expect(afterReconciliation.Applied.Bindings).To(gomega.Equal(beforeReconciliation.Applied.Bindings))
		gomega.Expect(afterReconciliation.Bindings).To(gomega.Equal(beforeReconciliation.Bindings))
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)

		membersAfter := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, membersAfter)).To(gomega.Succeed())
		sort.Slice(membersAfter.Items, func(i, j int) bool { return membersAfter.Items[i].Name < membersAfter.Items[j].Name })
		gomega.Expect(membersAfter.Items).To(gomega.HaveLen(replicas))
		for slot := range replicas {
			gomega.Expect(membersAfter.Items[slot].Name).To(gomega.Equal(membersBefore.Items[slot].Name))
			gomega.Expect(membersAfter.Items[slot].UID).To(gomega.Equal(membersBefore.Items[slot].UID))
			gomega.Expect(membersAfter.Items[slot].Spec.NodeName).To(gomega.Equal(membersBefore.Items[slot].Spec.NodeName))
			gomega.Expect(membersAfter.Items[slot].Status.WorkloadRef).NotTo(gomega.BeNil())
			gomega.Expect(membersAfter.Items[slot].Status.WorkloadRef.UID).To(gomega.Equal(workloadUIDs[slot]))
			deployment := &appsv1.Deployment{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: fmt.Sprintf("ovn-central%d", slot+1)}, deployment)).To(gomega.Succeed())
			gomega.Expect(deployment.UID).To(gomega.Equal(workloadUIDs[slot]))
			pods := installE2ECentralPods(ctx, namespace, after.UID, slot)
			gomega.Expect(pods).To(gomega.HaveLen(1))
			gomega.Expect(pods[0].UID).To(gomega.Equal(podUIDs[slot]))
		}
	})
})

type installE2ECentralNode struct {
	name    string
	uid     types.UID
	address string
}

func expectedCentralSelector(in *operatorv1.KubeOVNInstallation) map[string]string {
	if cfg := in.Spec.Config; cfg != nil {
		if cfg.Central != nil && cfg.Central.NodeSelector != nil {
			return cfg.Central.NodeSelector
		}
		if cfg.Global != nil && cfg.Global.NodeSelector != nil {
			return cfg.Global.NodeSelector
		}
	}
	return map[string]string{"kube-ovn/role": "master"}
}

func installE2ESelectCentralNodes(in *operatorv1.KubeOVNInstallation, nodes []corev1.Node) ([]installE2ECentralNode, error) {
	replicas := int32(3)
	selector := expectedCentralSelector(in)
	if cfg := in.Spec.Config; cfg != nil && cfg.Central != nil && cfg.Central.Replicas != nil {
		replicas = *cfg.Central.Replicas
	}
	if replicas != 1 && replicas != 3 {
		return nil, fmt.Errorf("fresh Central replicas must be 1 or 3, got %d", replicas)
	}
	candidates := make([]installE2ECentralNode, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	for i := range nodes {
		node := &nodes[i]
		if node.Name == "" || node.UID == "" || seen[node.Name] || !installE2ENodeMatches(node, selector) {
			continue
		}
		address, ok := installE2ENodeInternalIP(node)
		if !ok {
			continue
		}
		seen[node.Name] = true
		candidates = append(candidates, installE2ECentralNode{name: node.Name, uid: node.UID, address: address})
	}
	if len(candidates) < int(replicas) {
		return nil, fmt.Errorf("fresh installation needs %d eligible Central nodes, found %d", replicas, len(candidates))
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].name < candidates[j].name })
	selected := append([]installE2ECentralNode(nil), candidates[:replicas]...)
	addresses := make(map[string]string, len(selected))
	for _, node := range selected {
		if owner, duplicate := addresses[node.address]; duplicate {
			return nil, fmt.Errorf("selected Central nodes %s and %s share InternalIP %s", owner, node.name, node.address)
		}
		addresses[node.address] = node.name
	}
	return selected, nil
}

func installE2ENodeMatches(node *corev1.Node, selector map[string]string) bool {
	for key, expected := range selector {
		if actual, found := node.Labels[key]; !found || actual != expected {
			return false
		}
	}
	return true
}

func installE2ENodeInternalIP(node *corev1.Node) (string, bool) {
	for _, address := range node.Status.Addresses {
		if address.Type != corev1.NodeInternalIP {
			continue
		}
		parsed, err := netip.ParseAddr(strings.TrimSpace(address.Address))
		if err == nil {
			return parsed.Unmap().String(), true
		}
	}
	return "", false
}

func installE2EStoragePath(in *operatorv1.KubeOVNInstallation) string {
	if in.Spec.Config != nil && in.Spec.Config.OVSOvn != nil && in.Spec.Config.OVSOvn.HostPaths != nil && in.Spec.Config.OVSOvn.HostPaths.OVN != nil {
		return *in.Spec.Config.OVSOvn.HostPaths.OVN
	}
	return "/etc/origin/ovn"
}

func installE2ETLSEnabled(in *operatorv1.KubeOVNInstallation) bool {
	return in.Spec.Config != nil &&
		in.Spec.Config.Networking != nil &&
		in.Spec.Config.Networking.TLS != nil &&
		in.Spec.Config.Networking.TLS.Enabled != nil &&
		*in.Spec.Config.Networking.TLS.Enabled
}

func installE2EAssertConverged(ctx context.Context, in *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Expect(in.Status.ObservedGeneration).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.ObservedGeneration).To(gomega.Equal(in.Generation))
	gomega.Expect(in.Status.AppliedRevision).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.AppliedRevision).To(gomega.BeNumerically(">=", 1))
	gomega.Expect(in.Status.AppliedConfigHash).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.AppliedConfigHash).NotTo(gomega.BeEmpty())
	gomega.Expect(in.Status.DesiredVersion).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.CurrentVersion).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.CurrentVersion).To(gomega.Equal(*in.Status.DesiredVersion))
	gomega.Expect(in.Status.Bootstrap).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.Bootstrap.Phase).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.Bootstrap.Phase).To(gomega.Equal(operatorv1.BootstrapPhaseCompleted))
	gomega.Expect(conditionStatus(in, "Available")).To(gomega.Equal(metav1.ConditionTrue))
	gomega.Expect(conditionStatus(in, "CentralTopologyConsistent")).To(gomega.Equal(metav1.ConditionTrue))
	installE2EExpectCondition(in, "Degraded", metav1.ConditionFalse)
	installE2EExpectCondition(in, "Progressing", metav1.ConditionFalse)
	gomega.Expect(in.Status.Central).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.Central.Replicas).NotTo(gomega.BeNil())
	reconciliation, _ := frameworkAssertReconciliationReady(ctx, in)
	installE2EAssertReconciliation(in, reconciliation, int(*in.Status.Central.Replicas))
	frameworkAssertNoOperatorStateConfigMap(ctx, operandNamespace(ctx))
}

func installE2EAssertReconciliation(in *operatorv1.KubeOVNInstallation, reconciliation *frameworkReconciliation, replicas int) {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, in.Status.Central).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, in.Status.Central.TopologyRevision).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, reconciliation.InstallationUID).To(gomega.Equal(string(in.UID)))
	gomega.ExpectWithOffset(1, reconciliation.Applied.ConfigHash).To(gomega.Equal(*in.Status.AppliedConfigHash))
	gomega.ExpectWithOffset(1, reconciliation.Applied.Revision).To(gomega.Equal(*in.Status.AppliedRevision))
	gomega.ExpectWithOffset(1, reconciliation.Applied.TopologyRevision).To(gomega.Equal(*in.Status.Central.TopologyRevision))
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bundle.Version).To(gomega.Equal(*in.Status.CurrentVersion))
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bundle.OperatorVersion).NotTo(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bundle.TemplateRevision).NotTo(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bundle.ProfileID).NotTo(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bundle.Digests).NotTo(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, reconciliation.Applied.Bindings).To(gomega.HaveLen(replicas))
	gomega.ExpectWithOffset(1, reconciliation.Bindings).To(gomega.HaveLen(replicas))
	for slot := range replicas {
		binding := reconciliation.Applied.Bindings[slot]
		gomega.ExpectWithOffset(1, binding.Node).NotTo(gomega.BeEmpty(), "binding %d node", slot)
		gomega.ExpectWithOffset(1, binding.NodeUID).NotTo(gomega.BeEmpty(), "binding %d nodeUID", slot)
		gomega.ExpectWithOffset(1, binding.Address).NotTo(gomega.BeEmpty(), "binding %d address", slot)
		gomega.ExpectWithOffset(1, binding.StorageID).NotTo(gomega.BeEmpty(), "binding %d storageID", slot)
		gomega.ExpectWithOffset(1, binding.StoragePath).NotTo(gomega.BeEmpty(), "binding %d storagePath", slot)
		gomega.ExpectWithOffset(1, binding.Standalone).To(gomega.Equal(replicas == 1))
		if binding.Standalone {
			gomega.ExpectWithOffset(1, []string{binding.NBCID, binding.NBSID, binding.SBCID, binding.SBSID}).To(gomega.HaveEach(gomega.BeEmpty()))
			continue
		}
		gomega.ExpectWithOffset(1, binding.NBCID).NotTo(gomega.BeEmpty(), "binding %d nbCID", slot)
		gomega.ExpectWithOffset(1, binding.NBSID).NotTo(gomega.BeEmpty(), "binding %d nbSID", slot)
		gomega.ExpectWithOffset(1, binding.SBCID).NotTo(gomega.BeEmpty(), "binding %d sbCID", slot)
		gomega.ExpectWithOffset(1, binding.SBSID).NotTo(gomega.BeEmpty(), "binding %d sbSID", slot)
	}
	gomega.ExpectWithOffset(1, reconciliation.Inventory).NotTo(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, frameworkJSONFieldAbsent(reconciliation.Pending)).To(gomega.BeTrue())
	gomega.ExpectWithOffset(1, frameworkJSONFieldAbsent(reconciliation.Cleanup)).To(gomega.BeTrue())
	gomega.ExpectWithOffset(1, reconciliation.ActiveSlot).To(gomega.BeEmpty())
	gomega.ExpectWithOffset(1, reconciliation.MoveRef).To(gomega.BeNil())
}

func installE2EExpectCondition(in *operatorv1.KubeOVNInstallation, name string, status metav1.ConditionStatus) {
	ginkgo.GinkgoHelper()
	got, found := installE2ECondition(in.Status.Conditions, name)
	gomega.Expect(found).To(gomega.BeTrue(), "condition %s is absent", name)
	gomega.Expect(got.Status).To(gomega.Equal(status), "condition %s: %s", name, got.Message)
}

func installE2ECondition(conditions []metav1.Condition, name string) (metav1.Condition, bool) {
	for _, item := range conditions {
		if item.Type == name {
			return item, true
		}
	}
	return metav1.Condition{}, false
}

func installE2EControlledBy(obj metav1.Object, uid types.UID) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller && ref.Kind == "KubeOVNInstallation" && ref.Name == operatorv1.InstallationName && ref.UID == uid {
			return true
		}
	}
	return false
}

func installE2EContainer(spec *corev1.PodSpec, name string) *corev1.Container {
	for i := range spec.Containers {
		if spec.Containers[i].Name == name {
			return &spec.Containers[i]
		}
	}
	return nil
}

func installE2EEnv(env []corev1.EnvVar) map[string]string {
	values := make(map[string]string, len(env))
	for _, item := range env {
		if item.ValueFrom == nil {
			values[item.Name] = item.Value
		}
	}
	return values
}

func installE2EHasTLSMount(container *corev1.Container, enabled bool) bool {
	found := false
	for _, mount := range container.VolumeMounts {
		if mount.Name == "kube-ovn-tls" {
			found = true
			break
		}
	}
	return found == enabled
}

func installE2ECentralPods(ctx context.Context, namespace string, uid types.UID, slot int) []corev1.Pod {
	ginkgo.GinkgoHelper()
	pods := &corev1.PodList{}
	gomega.ExpectWithOffset(1, f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{
		"app.kubernetes.io/name":                            "ovn-central",
		"app.kubernetes.io/part-of":                         "kube-ovn",
		operatorv1.GroupVersion.Group + "/installation-uid": string(uid),
		operatorv1.GroupVersion.Group + "/central-member":   fmt.Sprintf("central-%d", slot),
	})).To(gomega.Succeed())
	return pods.Items
}

func installE2EAssertCRDs(ctx context.Context) {
	ginkgo.GinkgoHelper()
	for _, name := range installE2EManagementCRDs {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed())
		gomega.ExpectWithOffset(1, crd.Status.Conditions).To(gomega.ContainElement(gomega.And(
			gomega.HaveField("Type", apiextensionsv1.Established),
			gomega.HaveField("Status", apiextensionsv1.ConditionTrue),
		)), "management CRD %s is not Established", name)
		installE2EAssertCRDVersion(crd, "v1alpha1")
	}
	for _, name := range installE2EKubeOVNCRDs {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed())
		gomega.ExpectWithOffset(1, crd.Status.Conditions).To(gomega.ContainElement(gomega.And(
			gomega.HaveField("Type", apiextensionsv1.Established),
			gomega.HaveField("Status", apiextensionsv1.ConditionTrue),
		)), "Kube-OVN CRD %s is not Established", name)
		installE2EAssertCRDVersion(crd, "v1")
	}
}

func installE2EAssertCRDVersion(crd *apiextensionsv1.CustomResourceDefinition, version string) {
	ginkgo.GinkgoHelper()
	found := false
	for _, item := range crd.Spec.Versions {
		if item.Name == version && item.Served && item.Storage {
			found = true
			break
		}
	}
	gomega.ExpectWithOffset(2, found).To(gomega.BeTrue(), "CRD %s does not serve and store %s", crd.Name, version)
}

func installE2EAssertDefaultNetworks(ctx context.Context, requested *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	vpcName := "ovn-cluster"
	defaultSubnetName := "ovn-default"
	joinSubnetName := "join"
	if requested.Spec.Config != nil && requested.Spec.Config.Networking != nil {
		networking := requested.Spec.Config.Networking
		if networking.DefaultVPCName != nil {
			vpcName = *networking.DefaultVPCName
		}
		if networking.Pods != nil && networking.Pods.SubnetName != nil {
			defaultSubnetName = *networking.Pods.SubnetName
		}
		if networking.Join != nil && networking.Join.SubnetName != nil {
			joinSubnetName = *networking.Join.SubnetName
		}
	}
	stack := operatorv1.NetworkStackIPv4
	if requested.Spec.Config != nil && requested.Spec.Config.Networking != nil && requested.Spec.Config.Networking.Stack != nil {
		stack = *requested.Spec.Config.Networking.Stack
	}
	activeFamilies := installE2EActiveFamilies(stack)

	vpc := &unstructured.Unstructured{}
	vpc.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "Vpc"})
	gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: vpcName}, vpc)).To(gomega.Succeed())
	for _, subnetName := range []string{defaultSubnetName, joinSubnetName} {
		subnet := &unstructured.Unstructured{}
		subnet.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "Subnet"})
		gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Name: subnetName}, subnet)).To(gomega.Succeed())
		protocol, found, err := unstructured.NestedString(subnet.Object, "spec", "protocol")
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		gomega.ExpectWithOffset(1, found).To(gomega.BeTrue())
		gomega.ExpectWithOffset(1, protocol).To(gomega.Equal(string(stack)), "Subnet/%s protocol", subnetName)
		cidrBlock, found, err := unstructured.NestedString(subnet.Object, "spec", "cidrBlock")
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		gomega.ExpectWithOffset(1, found).To(gomega.BeTrue())
		gomega.ExpectWithOffset(1, installE2ECIDRFamilies(cidrBlock)).To(gomega.Equal(activeFamilies), "Subnet/%s CIDR families", subnetName)
		for _, ref := range subnet.GetOwnerReferences() {
			gomega.ExpectWithOffset(1, ref.Kind == "KubeOVNInstallation" && ref.Name == operatorv1.InstallationName).To(gomega.BeFalse(), "Subnet/%s must remain controller-managed", subnetName)
		}
	}
}

func installE2EActiveFamilies(stack operatorv1.NetworkStack) []string {
	switch stack {
	case operatorv1.NetworkStackIPv6:
		return []string{"v6"}
	case operatorv1.NetworkStackDual:
		return []string{"v4", "v6"}
	default:
		return []string{"v4"}
	}
}

func installE2ECIDRFamilies(cidrBlock string) []string {
	families := map[string]bool{}
	for _, raw := range strings.Split(cidrBlock, ",") {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil {
			return nil
		}
		if prefix.Addr().Is4() {
			families["v4"] = true
		} else {
			families["v6"] = true
		}
	}
	result := make([]string, 0, len(families))
	if families["v4"] {
		result = append(result, "v4")
	}
	if families["v6"] {
		result = append(result, "v6")
	}
	return result
}

func installE2EAssertWorkloads(ctx context.Context, current, requested *operatorv1.KubeOVNInstallation, namespace string) {
	ginkgo.GinkgoHelper()
	expected := installE2EExpectedComponents(requested)
	observed := make(map[string]operatorv1.ComponentStatus, len(current.Status.Components))
	for _, component := range current.Status.Components {
		observed[component.Name] = component
		gomega.ExpectWithOffset(1, component.Desired).To(gomega.Equal(component.Ready), "%s ready replicas", component.Name)
		gomega.ExpectWithOffset(1, component.Updated).To(gomega.Equal(component.Desired), "%s updated replicas", component.Name)
		if current.Status.CurrentVersion != nil {
			gomega.ExpectWithOffset(1, component.Version).NotTo(gomega.BeNil(), "%s version", component.Name)
			gomega.ExpectWithOffset(1, *component.Version).To(gomega.Equal(*current.Status.CurrentVersion))
		}
		switch component.Kind {
		case operatorv1.WorkloadKindDeployment:
			deployment := &appsv1.Deployment{}
			gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: component.Name}, deployment)).To(gomega.Succeed())
			gomega.ExpectWithOffset(1, installE2EControlledBy(deployment, current.UID)).To(gomega.BeTrue())
			gomega.ExpectWithOffset(1, deployment.Spec.Replicas).NotTo(gomega.BeNil())
			gomega.ExpectWithOffset(1, *deployment.Spec.Replicas).To(gomega.Equal(component.Desired))
			gomega.ExpectWithOffset(1, deployment.Status.ObservedGeneration).To(gomega.Equal(deployment.Generation))
			gomega.ExpectWithOffset(1, deployment.Status.ReadyReplicas).To(gomega.Equal(component.Desired))
			gomega.ExpectWithOffset(1, deployment.Status.AvailableReplicas).To(gomega.Equal(component.Desired))
		case operatorv1.WorkloadKindDaemonSet:
			daemonSet := &appsv1.DaemonSet{}
			gomega.ExpectWithOffset(1, f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: component.Name}, daemonSet)).To(gomega.Succeed())
			gomega.ExpectWithOffset(1, installE2EControlledBy(daemonSet, current.UID)).To(gomega.BeTrue())
			gomega.ExpectWithOffset(1, daemonSet.Status.ObservedGeneration).To(gomega.Equal(daemonSet.Generation))
			gomega.ExpectWithOffset(1, daemonSet.Status.NumberReady).To(gomega.Equal(component.Desired))
			gomega.ExpectWithOffset(1, daemonSet.Status.UpdatedNumberScheduled).To(gomega.Equal(component.Desired))
		default:
			ginkgo.Fail(fmt.Sprintf("component %s has unsupported workload kind %q", component.Name, component.Kind))
		}
	}
	gomega.ExpectWithOffset(1, observed).To(gomega.HaveLen(len(expected)))
	for name, kind := range expected {
		component, found := observed[name]
		gomega.ExpectWithOffset(1, found).To(gomega.BeTrue(), "component %s is absent from Installation status", name)
		gomega.ExpectWithOffset(1, component.Kind).To(gomega.Equal(kind), "component %s kind", name)
	}
}

func installE2EExpectedComponents(in *operatorv1.KubeOVNInstallation) map[string]operatorv1.WorkloadKind {
	expected := map[string]operatorv1.WorkloadKind{
		"ovs-ovn":         operatorv1.WorkloadKindDaemonSet,
		"kube-ovn-cni":    operatorv1.WorkloadKindDaemonSet,
		"kube-ovn-pinger": operatorv1.WorkloadKindDaemonSet,
	}
	controllerReplicas := int32(1)
	monitorReplicas := int32(1)
	if in.Spec.Config != nil {
		if in.Spec.Config.Controller != nil && in.Spec.Config.Controller.Replicas != nil {
			controllerReplicas = *in.Spec.Config.Controller.Replicas
		}
		if in.Spec.Config.Monitor != nil && in.Spec.Config.Monitor.Replicas != nil {
			monitorReplicas = *in.Spec.Config.Monitor.Replicas
		}
		if in.Spec.Config.OVSOvn != nil && in.Spec.Config.OVSOvn.DPDKHybrid != nil && in.Spec.Config.OVSOvn.DPDKHybrid.Enabled != nil && *in.Spec.Config.OVSOvn.DPDKHybrid.Enabled {
			expected["ovs-ovn-dpdk"] = operatorv1.WorkloadKindDaemonSet
		}
		if in.Spec.Config.Features != nil && in.Spec.Config.Features.EnableOVNInterconnections != nil && *in.Spec.Config.Features.EnableOVNInterconnections {
			expected["ovn-ic-controller"] = operatorv1.WorkloadKindDeployment
		}
	}
	if controllerReplicas > 0 {
		expected["kube-ovn-controller"] = operatorv1.WorkloadKindDeployment
	}
	if monitorReplicas > 0 {
		expected["kube-ovn-monitor"] = operatorv1.WorkloadKindDeployment
	}
	replicas := int32(3)
	if in.Spec.Config != nil && in.Spec.Config.Central != nil && in.Spec.Config.Central.Replicas != nil {
		replicas = *in.Spec.Config.Central.Replicas
	}
	for slot := int32(0); slot < replicas; slot++ {
		expected[fmt.Sprintf("ovn-central%d", slot+1)] = operatorv1.WorkloadKindDeployment
	}
	return expected
}

func installE2EAssertTLS(ctx context.Context, current, requested *operatorv1.KubeOVNInstallation, namespace string) {
	ginkgo.GinkgoHelper()
	enabled := installE2ETLSEnabled(requested)
	gomega.ExpectWithOffset(1, current.Status.TLS).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, current.Status.TLS.EffectiveEnabled).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, *current.Status.TLS.EffectiveEnabled).To(gomega.Equal(enabled))

	secret := &corev1.Secret{}
	err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "kube-ovn-tls"}, secret)
	if !enabled {
		gomega.ExpectWithOffset(1, apierrors.IsNotFound(err)).To(gomega.BeTrue(), "TLS-disabled fresh installation must not create kube-ovn-tls: %v", err)
		gomega.ExpectWithOffset(1, current.Status.TLS.NotAfterTime).To(gomega.BeNil())
		return
	}
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, installE2EControlledBy(secret, current.UID)).To(gomega.BeTrue())
	for _, key := range []string{"cacert", "cert", "key"} {
		gomega.ExpectWithOffset(1, secret.Data[key]).NotTo(gomega.BeEmpty(), "TLS Secret field %s", key)
	}
	block, _ := pem.Decode(secret.Data["cert"])
	gomega.ExpectWithOffset(1, block).NotTo(gomega.BeNil())
	certificate, err := x509.ParseCertificate(block.Bytes)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, certificate.NotAfter.After(time.Now())).To(gomega.BeTrue())
	gomega.ExpectWithOffset(1, current.Status.TLS.NotAfterTime).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, current.Status.TLS.NotAfterTime.Time).To(gomega.BeTemporally("~", certificate.NotAfter, 2*time.Second))
	gomega.ExpectWithOffset(1, current.Status.TLS.LastRotationTime).NotTo(gomega.BeNil())
	gomega.ExpectWithOffset(1, current.Status.TLS.LastRotationTime.Time).To(gomega.BeTemporally("~", certificate.NotBefore, 2*time.Second))
}

var installE2EManagementCRDs = []string{
	"kubeovninstallations.operator.kubeovn.io",
	"ovncentralmembers.operator.kubeovn.io",
}

var installE2EKubeOVNCRDs = []string{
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

func expectNativeCentral(g gomega.Gomega, spec *corev1.PodSpec, services []string, slot int, local string, peers []string, joining bool) {
	ginkgo.GinkgoHelper()
	for _, name := range []string{"ovn-central", "ovn-northd", "ovn-nb", "ovn-sb"} {
		c := installE2EContainer(spec, name)
		g.Expect(c).NotTo(gomega.BeNil())
		env := installE2EEnv(c.Env)
		for _, key := range []string{"KUBE_OVN_OPERATOR", "OVN_MEMBER", "OVN_DB_IPS", "OVN_START_MODE", "OVN_NB_CID", "OVN_SB_CID", "OVN_NB_SID", "OVN_SB_SID", "OVN_STORAGE_ID", "LOCAL_SERVICE_IP"} {
			g.Expect(env).NotTo(gomega.HaveKey(key))
		}
		ips := strings.Split(env["NODE_IPS"], ",")
		if len(services) == 1 {
			g.Expect(ips).To(gomega.Equal([]string{local}))
			continue
		}
		switch name {
		case "ovn-central":
			want := append([]string(nil), services...)
			want[slot] = local
			g.Expect(ips).To(gomega.Equal(want))
		case "ovn-northd":
			g.Expect(ips).To(gomega.Equal(services))
		default:
			g.Expect(ips).To(gomega.HaveLen(3))
			g.Expect(ips).To(gomega.ContainElement(local))
			if peers != nil {
				g.Expect(ips).To(gomega.ConsistOf(peers))
				g.Expect(ips[0] != local).To(gomega.Equal(joining))
			}
		}
	}
}
