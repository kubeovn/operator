//go:build e2e

package e2e

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

var _ = ginkgo.DescribeTable("Repair deleted managed resources", ginkgo.Label("repair"), ginkgo.Serial,
	func(ctx ginkgo.SpecContext, prototype client.Object, name string) {
		before := waitReady(ctx)
		deleteAndAwaitRepair(ctx, before, prototype, name)
		ready := waitReady(ctx)
		gomega.Expect(ready.Status.Reconciliation.Applied.Bindings).To(gomega.Equal(before.Status.Reconciliation.Applied.Bindings))
		switch prototype.(type) {
		case *appsv1.Deployment, *appsv1.DaemonSet:
			networkCheckFresh(ctx, ready, "")
		}
	},
	ginkgo.Entry("recreates the controller Deployment", &appsv1.Deployment{}, reconcileControllerDeployment),
	ginkgo.Entry("recreates the OVS DaemonSet", &appsv1.DaemonSet{}, "ovs-ovn"),
	ginkgo.Entry("recreates the CNI DaemonSet", &appsv1.DaemonSet{}, "kube-ovn-cni"),
	ginkgo.Entry("recreates the pinger DaemonSet", &appsv1.DaemonSet{}, rolloutPingerName),
	ginkgo.Entry("restores the NAT gateway ConfigMap", &corev1.ConfigMap{}, "ovn-vpc-nat-gw-config"),
	ginkgo.Entry("restores the NAT gateway ServiceAccount", &corev1.ServiceAccount{}, "vpc-nat-gw"),
	ginkgo.Entry("restores the controller Secret reader RoleBinding", &rbacv1.RoleBinding{}, "kube-ovn-controller-secrets"),
)

// The new inventory entry proves a running Operator observed the replacement.
// The caller decides when the whole Installation can converge after the fault.
func deleteAndAwaitRepair(ctx context.Context, before *operatorv1.KubeOVNInstallation, prototype client.Object, name string) {
	ginkgo.GinkgoHelper()
	key := client.ObjectKey{Namespace: operandNamespace(ctx), Name: name}
	gvk, err := apiutil.GVKForObject(prototype, f.Client.Scheme())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	inventoryKey := model.Key(gvk.Kind, key.Namespace, key.Name)
	original := prototype.DeepCopyObject().(client.Object)
	gomega.Expect(f.Client.Get(ctx, key, original)).To(gomega.Succeed())
	uid := original.GetUID()
	gomega.Expect(metav1.IsControlledBy(original, before)).To(gomega.BeTrue())
	gomega.Expect(before.Status.Reconciliation.Inventory[inventoryKey].UID).To(gomega.Equal(uid))

	ginkgo.By("deleting " + inventoryKey + " and waiting for the Operator to record a new UID")
	gomega.Expect(f.Client.Delete(ctx, original, client.Preconditions{UID: &uid})).To(gomega.Succeed())
	gomega.Eventually(func(g gomega.Gomega) {
		live := prototype.DeepCopyObject().(client.Object)
		g.Expect(f.Client.Get(ctx, key, live)).To(gomega.Succeed())
		g.Expect(live.GetUID()).NotTo(gomega.Equal(uid))
		g.Expect(live.GetDeletionTimestamp()).To(gomega.BeNil())
		g.Expect(metav1.IsControlledBy(live, before)).To(gomega.BeTrue())
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(before), current)).To(gomega.Succeed())
		g.Expect(current.UID).To(gomega.Equal(before.UID))
		g.Expect(current.Status.Reconciliation.Inventory[inventoryKey].UID).To(gomega.Equal(live.GetUID()))
		switch obj := live.(type) {
		case *appsv1.Deployment:
			g.Expect(obj.Spec.Selector).To(gomega.Equal(original.(*appsv1.Deployment).Spec.Selector))
			g.Expect(obj.Spec.Replicas).To(gomega.Equal(original.(*appsv1.Deployment).Spec.Replicas))
			g.Expect(obj.Spec.Replicas).To(gomega.HaveValue(gomega.BeNumerically(">", 0)))
			g.Expect(obj.Status.ObservedGeneration).To(gomega.Equal(obj.Generation))
			g.Expect(obj.Status.ReadyReplicas).To(gomega.Equal(*obj.Spec.Replicas))
			g.Expect(obj.Status.UpdatedReplicas).To(gomega.Equal(*obj.Spec.Replicas))
		case *appsv1.DaemonSet:
			g.Expect(obj.Spec.Selector).To(gomega.Equal(original.(*appsv1.DaemonSet).Spec.Selector))
			desired := original.(*appsv1.DaemonSet).Status.DesiredNumberScheduled
			g.Expect(desired).To(gomega.BeNumerically(">", 0))
			g.Expect(obj.Status.ObservedGeneration).To(gomega.Equal(obj.Generation))
			g.Expect(obj.Status.DesiredNumberScheduled).To(gomega.Equal(desired))
			g.Expect(obj.Status.NumberReady).To(gomega.Equal(desired))
			g.Expect(obj.Status.UpdatedNumberScheduled).To(gomega.Equal(desired))
		case *corev1.ConfigMap:
			g.Expect(obj.Data).To(gomega.Equal(original.(*corev1.ConfigMap).Data))
		case *corev1.ServiceAccount:
			g.Expect(obj.AutomountServiceAccountToken).To(gomega.Equal(original.(*corev1.ServiceAccount).AutomountServiceAccountToken))
		case *rbacv1.RoleBinding:
			g.Expect(obj.Subjects).To(gomega.Equal(original.(*rbacv1.RoleBinding).Subjects))
			g.Expect(obj.RoleRef).To(gomega.Equal(original.(*rbacv1.RoleBinding).RoleRef))
		}
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}
