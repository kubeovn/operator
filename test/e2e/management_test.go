//go:build e2e

package e2e

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

var _ = ginkgo.Describe("Kube-OVN Operator standalone management plane", ginkgo.Label("management"), ginkgo.Serial, func() {
	ginkgo.It("runs without a network request and serves the management APIs", func(ctx ginkgo.SpecContext) {
		ginkgo.By("verifying the host-networked Operator Deployment and Pod are Ready")
		managementE2EAssertOperatorReady(ctx)

		ginkgo.By("verifying both management CRDs are Established and serve v1alpha1")
		for _, name := range []string{
			"kubeovninstallations.operator.kubeovn.io",
			"ovncentralmembers.operator.kubeovn.io",
		} {
			managementE2EAssertCRD(ctx, name)
		}

		ginkgo.By("verifying no network Installation exists on the management-only fixture")
		installations := &operatorv1.KubeOVNInstallationList{}
		gomega.Expect(f.Client.List(ctx, installations)).To(gomega.Succeed())
		gomega.Expect(installations.Items).To(gomega.BeEmpty(), "the management-only fixture must not contain a KubeOVNInstallation")
		singleton := &operatorv1.KubeOVNInstallation{}
		err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, singleton)
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "KubeOVNInstallation/cluster must be absent, got error %v", err)

		ginkgo.By("checking that neither Members nor network workloads were created")
		blockedE2EAssertNoResources(ctx)

		ginkgo.By("verifying native admission policies are installed without a self-hosted webhook")
		frameworkAssertNativePolicies(ctx, f.OperatorNamespace)
		chartE2EExpectNoLegacyAdmission(ctx, f.OperatorNamespace, f.OperatorName)
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)

		ginkgo.By("rejecting an Adopt request with manually supplied configuration")
		mode, name, ns := operatorv1.AdoptionModeAdopt, "kube-ovn", "kube-system"
		request := &operatorv1.KubeOVNInstallation{
			ObjectMeta: metav1.ObjectMeta{Name: operatorv1.InstallationName},
			Spec: operatorv1.KubeOVNInstallationSpec{
				Adoption: &operatorv1.AdoptionSpec{Mode: &mode, ReleaseName: &name, ReleaseNamespace: &ns},
				Config:   &operatorv1.Config{},
			},
		}
		err = f.Client.Create(ctx, request, client.DryRunAll)
		e2eExpectVAPDenied(err, e2ePolicyInstallation, "ConfigImportRequired")
	})
})

func managementE2EAssertOperatorReady(ctx context.Context) {
	ginkgo.GinkgoHelper()
	key := client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}

	gomega.Eventually(func(g gomega.Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, key, deployment)).To(gomega.Succeed(), "read Operator Deployment %s/%s", key.Namespace, key.Name)

		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		g.Expect(desired).To(gomega.BeNumerically(">", 0), "Operator Deployment %s/%s has no desired replicas", key.Namespace, key.Name)
		g.Expect(deployment.Spec.Template.Spec.HostNetwork).To(gomega.BeTrue(), "Operator Deployment %s/%s must run with hostNetwork", key.Namespace, key.Name)
		g.Expect(deployment.Status.ObservedGeneration).To(gomega.BeNumerically(">=", deployment.Generation))
		g.Expect(deployment.Status.UpdatedReplicas).To(gomega.BeNumerically(">=", desired))
		g.Expect(deployment.Status.ReadyReplicas).To(gomega.BeNumerically(">=", desired))
		g.Expect(deployment.Status.AvailableReplicas).To(gomega.BeNumerically(">=", desired))

		pods, err := deploymentPods(ctx, f.Client, deployment)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		ready := int32(0)
		for i := range pods {
			pod := &pods[i]
			if !frameworkPodReady(pod) {
				continue
			}
			ready++
			g.Expect(pod.Spec.HostNetwork).To(gomega.BeTrue(), "ready Operator Pod %s/%s must run with hostNetwork", pod.Namespace, pod.Name)
			g.Expect(pod.Spec.NodeName).NotTo(gomega.BeEmpty(), "ready Operator Pod %s/%s has no Node", pod.Namespace, pod.Name)
		}
		g.Expect(ready).To(gomega.BeNumerically(">=", desired), "waiting for a ready Operator Pod selected by Deployment %s/%s", key.Namespace, key.Name)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func managementE2EAssertCRD(ctx context.Context, name string) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, crd)).To(gomega.Succeed(), "read CRD %s", name)

		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		g.Expect(established).To(gomega.BeTrue(), "CRD %s is not Established", name)

		servedAndStored := false
		for _, version := range crd.Spec.Versions {
			if version.Name == "v1alpha1" && version.Served && version.Storage {
				servedAndStored = true
				break
			}
		}
		g.Expect(servedAndStored).To(gomega.BeTrue(), "CRD %s does not serve and store v1alpha1", name)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}
