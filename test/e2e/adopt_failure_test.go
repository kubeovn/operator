//go:build e2e

package e2e

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

// Each case starts on the same healthy Helm source. No case unpauses the
// takeover or removes a pre-existing Installation.
var _ = ginkgo.Describe("Withdrawal before Helm takeover", ginkgo.Label("adopt-failure"), ginkgo.Serial, func() {
	ginkgo.It("leaves a running source intact when a release cannot be imported", func(ctx ginkgo.SpecContext) {
		request := requestedInstallation()
		source := readAdoptionSource(ctx, request)
		expectMissingRelease(ctx, request)
		source.verify(ctx, nil)
		blockedE2EDeleteOwned(ctx, request.UID)
		source.verify(ctx, nil)
	})

	ginkgo.It("withdraws an imported preview without deleting its Helm workloads or database members", func(ctx ginkgo.SpecContext) {
		request := requestedInstallation()
		source := readAdoptionSource(ctx, request)
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) { blockedE2EDeleteOwned(cleanup, request.UID) })
		current := waitForAdoptionPreview(ctx, request.UID, request.Generation)
		readAdoptionPlan(ctx, current, source)
		source.verify(ctx, nil)
		ref := current.Status.Adoption.PlanRef
		blockedE2EDeleteOwned(ctx, request.UID)
		gomega.Eventually(func() bool {
			err := f.Client.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, &corev1.ConfigMap{})
			return apierrors.IsNotFound(err)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.BeTrue(), "owned preview was not removed")
		source.verify(ctx, nil)
		after := readAdoptionSource(ctx, requestedInstallation())
		gomega.Expect(after.voters).To(gomega.Equal(source.voters), "withdrawal changed the live database or disk identities")
	})
})

var _ = ginkgo.Describe("Missing Helm source", ginkgo.Label("blocked"), ginkgo.Serial, func() {
	ginkgo.It("reports failed import without publishing an adoption plan or creating a network", func(ctx ginkgo.SpecContext) {
		blockedE2EAssertNoResources(ctx)
		mode, namespace, paused := operatorv1.AdoptionModeAdopt, "kube-system", true
		request := &operatorv1.KubeOVNInstallation{
			ObjectMeta: metav1.ObjectMeta{Name: operatorv1.InstallationName},
			Spec: operatorv1.KubeOVNInstallationSpec{
				Adoption: &operatorv1.AdoptionSpec{Mode: &mode, ReleaseNamespace: &namespace},
				Upgrade:  &operatorv1.UpgradeSpec{Paused: &paused},
			},
		}
		expectMissingRelease(ctx, request)
		blockedE2EAssertNoResources(ctx)
		blockedE2EDeleteOwned(ctx, request.UID)
		blockedE2EAssertNoResources(ctx)
	})
})

func expectMissingRelease(ctx ginkgo.SpecContext, request *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	missing := fmt.Sprintf("missing-e2e-%x", time.Now().UnixNano())
	request.Spec.Adoption.ReleaseName = &missing
	gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) { blockedE2EDeleteOwned(cleanup, request.UID) })
	gomega.Eventually(func(g gomega.Gomega) {
		current := installation(ctx)
		g.Expect(current.UID).To(gomega.Equal(request.UID))
		g.Expect(current.Status.ObservedGeneration).To(gomega.HaveValue(gomega.Equal(current.Generation)))
		a := current.Status.Adoption
		g.Expect(a).NotTo(gomega.BeNil())
		g.Expect(a.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhaseImportFailed)))
		g.Expect(a.Reason).To(gomega.HaveValue(gomega.Equal("ConfigImportFailed")))
		g.Expect(a.ConfigImport).NotTo(gomega.BeNil())
		g.Expect(a.ConfigImport.Phase).To(gomega.Equal(operatorv1.AdoptionConfigImportPhaseFailed))
		g.Expect(a.PlanRef).To(gomega.BeNil())
		g.Expect(current.Spec.Config).To(gomega.BeNil())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

	ginkgo.By("rejecting manual configuration before a successful Helm import")
	err := dryRunInstallationPatch(ctx, installation(ctx), `{"spec":{"config":{"namespace":"kube-system"}}}`)
	admissionE2EExpectWebhookDenied(err, "validate-installation.operator.kubeovn.io", "ConfigImportRequired")
}
