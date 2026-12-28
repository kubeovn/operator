//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

type placementE2ENode struct {
	name    string
	uid     types.UID
	address string
	labels  map[string]string
}

type placementE2EMemberBinding struct {
	name        string
	uid         types.UID
	specNode    string
	currentNode string
	nodeUID     string
	address     string
	workload    string
	workloadUID types.UID
}

type placementE2EDeploymentBinding struct {
	name     string
	uid      types.UID
	replicas int32
	nodeName string
}

type placementE2EBindingState struct {
	installationUID types.UID
	appliedRevision int64
	topologyRev     int64
	nodeIPs         []string
	members         []placementE2EMemberBinding
	deployments     []placementE2EDeploymentBinding
	available       metav1.ConditionStatus
	degraded        metav1.ConditionStatus
}

type placementE2ELabelRestore struct {
	node    string
	present bool
	value   string
}

var _ = ginkgo.Describe("Kube-OVN Central placement", ginkgo.Label("placement"), ginkgo.Serial, func() {
	ginkgo.It("blocks on insufficient candidates, selects stable name order after release, and preserves committed bindings", func(ctx ginkgo.SpecContext) {
		ginkgo.By("validating the empty fresh-install fixture and finding at least five distinct eligible Nodes")
		request := requestedInstallation()
		gomega.Expect(request.Name).To(gomega.Equal(operatorv1.InstallationName))
		gomega.Expect(request.Spec.Adoption == nil || request.Spec.Adoption.Mode == nil || *request.Spec.Adoption.Mode == operatorv1.AdoptionModeDisabled).To(gomega.BeTrue(), "placement requires a fresh Managed request, not adoption")
		gomega.Expect(request.Spec.Config).NotTo(gomega.BeNil(), "placement requires spec.config")
		gomega.Expect(request.Spec.Config.Namespace).NotTo(gomega.BeNil(), "placement requires spec.config.namespace")
		namespace := strings.TrimSpace(*request.Spec.Config.Namespace)
		gomega.Expect(namespace).NotTo(gomega.BeEmpty())

		operandNS := &corev1.Namespace{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: namespace}, operandNS)).To(gomega.Succeed(), "placement requires pre-created operand namespace %q", namespace)

		existing := &operatorv1.KubeOVNInstallation{}
		err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, existing)
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "placement requires no existing KubeOVNInstallation/%s", operatorv1.InstallationName)

		nodes := &corev1.NodeList{}
		gomega.Expect(f.Client.List(ctx, nodes)).To(gomega.Succeed())
		candidates := placementE2EEligibleNodes(nodes.Items)
		gomega.Expect(len(candidates)).To(gomega.BeNumerically(">=", 5), "placement requires at least five Nodes with a UID and distinct primary InternalIP; found %d", len(candidates))

		chosen := candidates[:5]
		var lateCandidate *placementE2ENode
		if len(candidates) >= 6 {
			late := candidates[0]
			lateCandidate = &late
			chosen = candidates[1:6]
		}
		selected := chosen[:3]
		initiallyReleased := []placementE2ENode{chosen[3], chosen[4]}
		withheld := chosen[:3]

		labelKey := fmt.Sprintf("operator.kubeovn.io/e2e-placement-%x", time.Now().UnixNano())
		labelValue := "central"
		for _, node := range nodes.Items {
			gomega.Expect(node.Labels).NotTo(gomega.HaveKey(labelKey), "generated placement label key unexpectedly exists on Node %s", node.Name)
		}

		var restores []placementE2ELabelRestore
		touched := map[string]bool{}
		recordRestore := func(node placementE2ENode) {
			if touched[node.name] {
				return
			}
			value, present := node.labels[labelKey]
			restores = append(restores, placementE2ELabelRestore{node: node.name, present: present, value: value})
			touched[node.name] = true
		}
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			for _, restore := range restores {
				var value *string
				if restore.present {
					v := restore.value
					value = &v
				}
				err := placementE2ESetNodeLabel(cleanupCtx, restore.node, labelKey, value)
				if apierrors.IsNotFound(err) {
					continue
				}
				gomega.Expect(err).NotTo(gomega.HaveOccurred(), "restore test label on Node %s", restore.node)
			}
		})

		recordRestore(initiallyReleased[0])
		recordRestore(initiallyReleased[1])
		gomega.Expect(placementE2ESetNodeLabel(ctx, initiallyReleased[0].name, labelKey, &labelValue)).To(gomega.Succeed())
		gomega.Expect(placementE2ESetNodeLabel(ctx, initiallyReleased[1].name, labelKey, &labelValue)).To(gomega.Succeed())

		if request.Spec.Config.Central == nil {
			request.Spec.Config.Central = &operatorv1.CentralConfig{}
		}
		// Leave replicas unset to exercise the three-voter default.
		request.Spec.Config.Central.Replicas = nil
		request.Spec.Config.Central.NodeSelector = map[string]string{labelKey: labelValue}
		request.ResourceVersion = ""
		request.UID = ""
		request.Generation = 0
		request.Status = operatorv1.KubeOVNInstallationStatus{}
		request.Finalizers = nil

		ginkgo.By("creating a request that sees only two of three required Central candidates")
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		installationUID := request.UID
		gomega.Expect(installationUID).NotTo(gomega.BeEmpty())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(current.Status.Bootstrap).NotTo(gomega.BeNil())
			g.Expect(current.Status.Bootstrap.Phase).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Bootstrap.Phase).To(gomega.Equal(operatorv1.BootstrapPhaseBlocked))
			g.Expect(current.Status.Bootstrap.Reason).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Bootstrap.Reason).To(gomega.Equal("InsufficientCentralNodes"))
			g.Expect(current.Status.Bootstrap.Message).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Bootstrap.Message).To(gomega.MatchRegexp(`\b3\b`))
			g.Expect(*current.Status.Bootstrap.Message).To(gomega.MatchRegexp(`\b2\b`))
			degraded := apimeta.FindStatusCondition(current.Status.Conditions, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Reason).To(gomega.Equal("InsufficientCentralNodes"))
			progressing := apimeta.FindStatusCondition(current.Status.Conditions, "Progressing")
			g.Expect(progressing).NotTo(gomega.BeNil())
			g.Expect(progressing.Status).To(gomega.Equal(metav1.ConditionFalse))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		blockedE2EAssertNoResources(ctx)

		ginkgo.By("staging all five candidate labels while reconciliation is paused")
		patchInstallation(ctx, `{"spec":{"managementState":"Unmanaged"}}`)
		gomega.Eventually(func(g gomega.Gomega) {
			current := installation(ctx)
			g.Expect(current.Generation).NotTo(gomega.BeZero())
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionTrue))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		for _, node := range withheld {
			recordRestore(node)
			gomega.Expect(placementE2ESetNodeLabel(ctx, node.name, labelKey, &labelValue)).To(gomega.Succeed())
		}
		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		gomega.Expect(members.Items).To(gomega.BeEmpty(), "Unmanaged reconciliation must not bind newly eligible Nodes")

		ginkgo.By("resuming reconciliation so the Operator binds the first three matching Nodes by name")
		patchInstallation(ctx, `{"spec":{"managementState":"Managed"}}`)
		ready := waitReady(ctx)
		gomega.Expect(ready.UID).To(gomega.Equal(installationUID))
		gomega.Expect(ready.Status.Bootstrap).NotTo(gomega.BeNil())
		gomega.Expect(ready.Status.Bootstrap.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*ready.Status.Bootstrap.Phase).To(gomega.Equal(operatorv1.BootstrapPhaseCompleted))

		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Status.Central).NotTo(gomega.BeNil())
			g.Expect(current.Status.Central.Replicas).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Central.Replicas).To(gomega.Equal(int32(3)))
			g.Expect(current.Status.Central.Mode).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Central.Mode).To(gomega.Equal(operatorv1.CentralStatusModeCluster))
			g.Expect(current.Status.Central.Layout).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Central.Layout).To(gomega.Equal(operatorv1.CentralLayoutPerMember))
			g.Expect(current.Status.Central.TopologyRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Central.TopologyRevision).To(gomega.Equal(int64(1)))
			g.Expect(current.Status.Central.NodeIPs).To(gomega.Equal([]string{selected[0].address, selected[1].address, selected[2].address}))

			memberList := &operatorv1.OVNCentralMemberList{}
			g.Expect(f.Client.List(ctx, memberList)).To(gomega.Succeed())
			g.Expect(memberList.Items).To(gomega.HaveLen(3))
			sort.Slice(memberList.Items, func(i, j int) bool { return memberList.Items[i].Name < memberList.Items[j].Name })
			for slot, node := range selected {
				member := &memberList.Items[slot]
				expectedMember := fmt.Sprintf("central-%d", slot)
				deploymentName := fmt.Sprintf("ovn-central%d", slot+1)
				g.Expect(member.Name).To(gomega.Equal(expectedMember))
				g.Expect(metav1.IsControlledBy(member, current)).To(gomega.BeTrue(), "OVNCentralMember %s must be owned by the Installation", member.Name)
				g.Expect(member.Spec.NodeName).To(gomega.Equal(node.name))
				g.Expect(member.Spec.InstallationRef.UID).To(gomega.Equal(installationUID))
				g.Expect(member.Status.ObservedGeneration).NotTo(gomega.BeNil())
				g.Expect(*member.Status.ObservedGeneration).To(gomega.Equal(member.Generation))
				g.Expect(member.Status.Phase).NotTo(gomega.BeNil())
				g.Expect(*member.Status.Phase).To(gomega.Equal(operatorv1.MemberPhaseReady))
				g.Expect(member.Status.CurrentNode).NotTo(gomega.BeNil())
				g.Expect(*member.Status.CurrentNode).To(gomega.Equal(node.name))
				g.Expect(member.Status.CurrentNodeUID).NotTo(gomega.BeNil())
				g.Expect(*member.Status.CurrentNodeUID).To(gomega.Equal(node.uid))
				g.Expect(member.Status.Address).NotTo(gomega.BeNil())
				g.Expect(*member.Status.Address).To(gomega.Equal(node.address))
				g.Expect(member.Status.TopologyRevision).NotTo(gomega.BeNil())
				g.Expect(*member.Status.TopologyRevision).To(gomega.Equal(int64(1)))

				deployment := &appsv1.Deployment{}
				g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: deploymentName}, deployment)).To(gomega.Succeed())
				g.Expect(metav1.IsControlledBy(deployment, current)).To(gomega.BeTrue(), "Deployment %s must be owned by the Installation", deploymentName)
				g.Expect(deployment.Spec.Replicas).NotTo(gomega.BeNil())
				g.Expect(*deployment.Spec.Replicas).To(gomega.Equal(int32(1)))
				g.Expect(deployment.Spec.Template.Spec.NodeName).To(gomega.Equal(node.name), "Deployment %s must remain pinned to its selected Node", deploymentName)
				g.Expect(member.Status.WorkloadRef).NotTo(gomega.BeNil())
				g.Expect(member.Status.WorkloadRef.Name).To(gomega.Equal(deploymentName))
				g.Expect(member.Status.WorkloadRef.UID).To(gomega.Equal(deployment.UID))
			}
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		extra := &operatorv1.OVNCentralMember{}
		err = f.Client.Get(ctx, client.ObjectKey{Name: "central-3"}, extra)
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "only the bound three slots may have OVNCentralMember resources")

		baseline, err := placementE2ECaptureBindings(ctx)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		if lateCandidate != nil {
			ginkgo.By("making a new candidate eligible that sorts before every committed member")
			recordRestore(*lateCandidate)
			gomega.Expect(placementE2ESetNodeLabel(ctx, lateCandidate.name, labelKey, &labelValue)).To(gomega.Succeed())
		} else {
			ginkgo.By("removing the test label from a committed Node so a fresh selection would choose a different Node")
			bound := selected[2]
			gomega.Expect(placementE2ESetNodeLabel(ctx, bound.name, labelKey, nil)).To(gomega.Succeed())
		}

		window := 3 * poll
		if window < 5*time.Second {
			window = 5 * time.Second
		}
		gomega.Consistently(func(g gomega.Gomega) {
			current, captureErr := placementE2ECaptureBindings(ctx)
			g.Expect(captureErr).NotTo(gomega.HaveOccurred())
			g.Expect(current).To(gomega.Equal(baseline), "committed placement, topology revision, workload identities and availability must not change in response to a Node event")
		}, window, poll).WithContext(ctx).Should(gomega.Succeed())
	})
})

func placementE2EEligibleNodes(nodes []corev1.Node) []placementE2ENode {
	sorted := append([]corev1.Node(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	seenNode := make(map[string]bool, len(sorted))
	seenAddress := make(map[string]bool, len(sorted))
	candidates := make([]placementE2ENode, 0, len(sorted))
	for i := range sorted {
		node := &sorted[i]
		if node.Name == "" || node.UID == "" || node.DeletionTimestamp != nil || seenNode[node.Name] {
			continue
		}
		address, ok := placementE2EPrimaryInternalIP(node)
		if !ok || seenAddress[address] {
			continue
		}
		seenNode[node.Name] = true
		seenAddress[address] = true
		labels := make(map[string]string, len(node.Labels))
		for key, value := range node.Labels {
			labels[key] = value
		}
		candidates = append(candidates, placementE2ENode{name: node.Name, uid: node.UID, address: address, labels: labels})
	}
	return candidates
}

func placementE2EPrimaryInternalIP(node *corev1.Node) (string, bool) {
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

func placementE2ESetNodeLabel(ctx context.Context, nodeName, key string, value *string) error {
	var rawValue any
	if value != nil {
		rawValue = *value
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"labels": map[string]any{key: rawValue},
		},
	})
	if err != nil {
		return err
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	return f.Client.Patch(ctx, node, client.RawPatch(types.MergePatchType, patch))
}

func placementE2ECaptureBindings(ctx context.Context) (placementE2EBindingState, error) {
	current := &operatorv1.KubeOVNInstallation{}
	if err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current); err != nil {
		return placementE2EBindingState{}, err
	}
	_, reconciliation, err := frameworkFetchReconciliation(ctx)
	if err != nil {
		return placementE2EBindingState{}, err
	}
	if issue := frameworkReconciliationReadyIssue(current, reconciliation); issue != "" {
		return placementE2EBindingState{}, errors.New(issue)
	}
	if current.Status.AppliedRevision == nil || current.Status.Central == nil || current.Status.Central.TopologyRevision == nil {
		return placementE2EBindingState{}, errors.New("Installation has not published a committed Central topology")
	}
	namespace, err := placementE2EInstallationNamespace(current)
	if err != nil {
		return placementE2EBindingState{}, err
	}
	memberList := &operatorv1.OVNCentralMemberList{}
	if err := f.Client.List(ctx, memberList); err != nil {
		return placementE2EBindingState{}, err
	}
	if len(memberList.Items) != 3 {
		return placementE2EBindingState{}, fmt.Errorf("expected three OVNCentralMember resources, found %d", len(memberList.Items))
	}
	sort.Slice(memberList.Items, func(i, j int) bool { return memberList.Items[i].Name < memberList.Items[j].Name })

	state := placementE2EBindingState{
		installationUID: current.UID,
		appliedRevision: reconciliation.Applied.Revision,
		topologyRev:     reconciliation.Applied.TopologyRevision,
		nodeIPs:         append([]string(nil), current.Status.Central.NodeIPs...),
		available:       conditionStatus(current, "Available"),
		degraded:        conditionStatus(current, "Degraded"),
		members:         make([]placementE2EMemberBinding, 0, 3),
		deployments:     make([]placementE2EDeploymentBinding, 0, 3),
	}
	for slot := range 3 {
		member := &memberList.Items[slot]
		binding := placementE2EMemberBinding{name: member.Name, uid: member.UID, specNode: member.Spec.NodeName}
		if member.Status.CurrentNode != nil {
			binding.currentNode = *member.Status.CurrentNode
		}
		if member.Status.CurrentNodeUID != nil {
			binding.nodeUID = string(*member.Status.CurrentNodeUID)
		}
		if member.Status.Address != nil {
			binding.address = *member.Status.Address
		}
		if member.Status.WorkloadRef != nil {
			binding.workload = member.Status.WorkloadRef.Name
			binding.workloadUID = member.Status.WorkloadRef.UID
		}
		state.members = append(state.members, binding)

		deployment := &appsv1.Deployment{}
		name := fmt.Sprintf("ovn-central%d", slot+1)
		if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment); err != nil {
			return placementE2EBindingState{}, err
		}
		if deployment.Spec.Replicas == nil {
			return placementE2EBindingState{}, fmt.Errorf("Deployment %s has no desired replicas", name)
		}
		state.deployments = append(state.deployments, placementE2EDeploymentBinding{
			name:     deployment.Name,
			uid:      deployment.UID,
			replicas: *deployment.Spec.Replicas,
			nodeName: deployment.Spec.Template.Spec.NodeName,
		})
	}
	return state, nil
}

func placementE2EInstallationNamespace(current *operatorv1.KubeOVNInstallation) (string, error) {
	if current.Spec.Config == nil || current.Spec.Config.Namespace == nil || strings.TrimSpace(*current.Spec.Config.Namespace) == "" {
		return "", errors.New("Installation spec.config.namespace is empty")
	}
	return strings.TrimSpace(*current.Spec.Config.Namespace), nil
}
