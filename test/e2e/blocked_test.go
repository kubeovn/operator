//go:build e2e

package e2e

import (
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

const blockedE2ESelectorKey = "e2e.kubeovn.io/blocked"

var blockedE2ENetworkWorkloads = []string{"ovn-central", "ovn-central1", "ovn-central2", "ovn-central3", "kube-ovn-controller", "kube-ovn-monitor", "ovn-ic-controller", "ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-cni", "kube-ovn-pinger"}

var _ = ginkgo.Describe("Kube-OVN blocked fresh bootstrap", ginkgo.Label("blocked"), ginkgo.Serial, func() {
	ginkgo.It("should report insufficient Central Nodes without writes and resume through pause", func(ctx ginkgo.SpecContext) {
		ginkgo.By("validating an empty singleton fixture and an absent matching Node selector")
		err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &operatorv1.KubeOVNInstallation{})
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "blocked suite requires no existing KubeOVNInstallation/%s", operatorv1.InstallationName)
		blockedE2EAssertNoResources(ctx)
		nodes := &corev1.NodeList{}
		gomega.Expect(f.Client.List(ctx, nodes)).To(gomega.Succeed())
		gomega.Expect(nodes.Items).To(gomega.And(gomega.Not(gomega.BeEmpty()), gomega.HaveEach(gomega.HaveField("Labels", gomega.Not(gomega.HaveKey(blockedE2ESelectorKey))))))

		selector := map[string]string{blockedE2ESelectorKey: "true"}
		namespace, replicas := "kube-system", int32(3)
		request := &operatorv1.KubeOVNInstallation{
			ObjectMeta: metav1.ObjectMeta{Name: operatorv1.InstallationName},
			Spec: operatorv1.KubeOVNInstallationSpec{Config: &operatorv1.Config{
				Namespace: &namespace,
				Central:   &operatorv1.CentralConfig{Replicas: &replicas, NodeSelector: selector},
			}},
		}
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		gomega.Expect(request.UID).NotTo(gomega.BeEmpty())
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) { blockedE2EDeleteOwned(cleanupCtx, request.UID) })

		ginkgo.By("waiting for the insufficient-node blocker without creating any operand")
		beforeRestart := blockedE2EWait(ctx, request.UID)
		blockedE2EAssertNoResources(ctx)

		ginkgo.By("restarting the Operator and preserving the same blocked request")
		restartOperator(ctx)
		afterRestart := blockedE2EWait(ctx, request.UID)
		gomega.Expect(afterRestart.UID).To(gomega.Equal(beforeRestart.UID))
		gomega.Expect(afterRestart.Generation).To(gomega.Equal(beforeRestart.Generation))
		gomega.Expect(afterRestart.Spec.Config.Central.NodeSelector).To(gomega.Equal(selector))

		ginkgo.By("pausing and resuming reconciliation so the request blocks again from latest state")
		patchInstallation(ctx, `{"spec":{"managementState":"Unmanaged"}}`)
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Spec.ManagementState).To(gomega.HaveValue(gomega.Equal(operatorv1.ManagementStateUnmanaged)))
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionTrue))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		patchInstallation(ctx, `{"spec":{"managementState":"Managed"}}`)
		resumed := blockedE2EWait(ctx, request.UID)
		gomega.Expect(resumed.Generation).To(gomega.BeNumerically(">", afterRestart.Generation))
		blockedE2EAssertNoResources(ctx)

		ginkgo.By("deleting only the empty test-owned request with authorized options and UID precondition")
		blockedE2EDeleteOwned(ctx, request.UID)
		blockedE2EAssertNoResources(ctx)
	})
	ginkgo.It("refuses to take over a foreign ovn-nb Service during fresh installation", func(ctx ginkgo.SpecContext) {
		key := client.ObjectKey{Name: operatorv1.InstallationName}
		err := f.Client.Get(ctx, key, &operatorv1.KubeOVNInstallation{})
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "expected an empty singleton, got %v", err)
		blockedE2EAssertNoResources(ctx)
		ns, replicas := "kube-system", int32(1)
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "ovn-nb"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "nb", Port: 6641}}},
		}
		gomega.Expect(f.Client.Create(ctx, svc)).To(gomega.Succeed())
		// Never remove the blocking Service while a fresh request is still live.
		ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) {
			err := f.Client.Get(cleanup, key, &operatorv1.KubeOVNInstallation{})
			gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "leaving the Service in place because Installation absence was not confirmed")
			gomega.Expect(f.Client.Delete(cleanup, svc, client.Preconditions{UID: &svc.UID})).To(gomega.Succeed())
		})
		request := &operatorv1.KubeOVNInstallation{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name},
			Spec: operatorv1.KubeOVNInstallationSpec{Config: &operatorv1.Config{
				Namespace: &ns,
				Central:   &operatorv1.CentralConfig{Replicas: &replicas, NodeSelector: map[string]string{corev1.LabelOSStable: "linux"}},
			}},
		}
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) { blockedE2EDeleteOwned(cleanup, request.UID) })
		gomega.Eventually(func(g gomega.Gomega) {
			current := installation(ctx)
			g.Expect(current.UID).To(gomega.Equal(request.UID))
			g.Expect(current.Status.Bootstrap).NotTo(gomega.BeNil())
			g.Expect(current.Status.Bootstrap.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.BootstrapPhaseBlocked)))
			g.Expect(current.Status.Bootstrap.Reason).To(gomega.HaveValue(gomega.Equal("ExistingInstallationDetected")))
			g.Expect(current.Status.Bootstrap.Message).To(gomega.HaveValue(gomega.ContainSubstring("ovn-nb")))
			g.Expect(conditionStatus(current, "Degraded")).To(gomega.Equal(metav1.ConditionTrue))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		verify := func() {
			live := &corev1.Service{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(svc), live)).To(gomega.Succeed())
			gomega.Expect(live.UID).To(gomega.Equal(svc.UID))
			gomega.Expect(live.OwnerReferences).To(gomega.BeEmpty())
			gomega.Expect(live.Spec).To(gomega.Equal(svc.Spec))
			blockedE2EAssertNoResources(ctx)
		}
		verify()
		blockedE2EDeleteOwned(ctx, request.UID)
		verify()
	})
})

func blockedE2EWait(ctx ginkgo.SpecContext, uid types.UID) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	var latest *operatorv1.KubeOVNInstallation
	gomega.Eventually(func(g gomega.Gomega) {
		latest = &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, latest)).To(gomega.Succeed())
		g.Expect(latest.UID).To(gomega.Equal(uid))
		g.Expect(latest.Status.ObservedGeneration).To(gomega.HaveValue(gomega.Equal(latest.Generation)))
		g.Expect(latest.Status.Bootstrap).NotTo(gomega.BeNil())
		g.Expect(latest.Status.Bootstrap.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.BootstrapPhaseBlocked)))
		g.Expect(latest.Status.Bootstrap.Reason).To(gomega.HaveValue(gomega.Equal("InsufficientCentralNodes")))
		g.Expect(apimeta.IsStatusConditionTrue(latest.Status.Conditions, "Degraded")).To(gomega.BeTrue())
		g.Expect(apimeta.IsStatusConditionFalse(latest.Status.Conditions, "Progressing")).To(gomega.BeTrue())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return latest
}

func blockedE2EAssertNoResources(ctx ginkgo.SpecContext) {
	ginkgo.GinkgoHelper()
	deployments := &appsv1.DeploymentList{}
	gomega.Expect(f.Client.List(ctx, deployments)).To(gomega.Succeed())
	gomega.Expect(deployments.Items).To(gomega.Or(gomega.BeEmpty(), gomega.HaveEach(gomega.Not(gomega.HaveField("Name", gomega.BeElementOf(blockedE2ENetworkWorkloads))))))
	daemonSets := &appsv1.DaemonSetList{}
	gomega.Expect(f.Client.List(ctx, daemonSets)).To(gomega.Succeed())
	gomega.Expect(daemonSets.Items).To(gomega.Or(gomega.BeEmpty(), gomega.HaveEach(gomega.Not(gomega.HaveField("Name", gomega.BeElementOf(blockedE2ENetworkWorkloads))))))
	members := &operatorv1.OVNCentralMemberList{}
	gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
	gomega.Expect(members.Items).To(gomega.BeEmpty(), "blocked bootstrap created OVNCentralMember resources")
}

func blockedE2EDeleteOwned(ctx ginkgo.SpecContext, uid types.UID) {
	current := &operatorv1.KubeOVNInstallation{}
	err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(current.UID).To(gomega.Equal(uid))
	if current.Spec.ManagementState == nil || *current.Spec.ManagementState != operatorv1.ManagementStateManaged {
		current = patchInstallation(ctx, `{"spec":{"managementState":"Managed"}}`)
	}
	gomega.Expect(f.Client.Delete(ctx, current.DeepCopy(), client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground), client.Preconditions{UID: &uid})).To(gomega.Succeed())
	gomega.Eventually(func() bool {
		return apierrors.IsNotFound(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &operatorv1.KubeOVNInstallation{}))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.BeTrue())
}
