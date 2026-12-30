//go:build e2e

package e2e

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		blockedE2EDeleteOwned(ctx, request.UID)
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, nil)
	})

	ginkgo.It("withdraws an imported preview without deleting its Helm workloads or database members", func(ctx ginkgo.SpecContext) {
		request := requestedInstallation()
		source := readAdoptionSource(ctx, request)
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) { blockedE2EDeleteOwned(cleanup, request.UID) })
		current, unsupported := waitForAdoptionPreviewOutcome(ctx, request.UID, request.Generation)
		if unsupported {
			view, err := frameworkFetchAdoptionStatus(ctx)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(view.PlanHash).To(gomega.BeEmpty(), "an unsupported pre-transfer target must withhold public status.adoption.planHash")
			gomega.Expect(view.Plan).To(gomega.BeNil(), "an unsupported pre-transfer target must not publish a usable plan")
		} else {
			readAdoptionPlan(ctx, current, source)
		}
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, nil)
		blockedE2EDeleteOwned(ctx, request.UID)
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, nil)
		after := readAdoptionSource(ctx, requestedInstallation())
		gomega.Expect(after.voters).To(gomega.Equal(source.voters), "withdrawal changed the database paths or live voter identities")
	})
})

func waitForAdoptionPreviewOutcome(ctx ginkgo.SpecContext, uid types.UID, generation int64) (*operatorv1.KubeOVNInstallation, bool) {
	ginkgo.GinkgoHelper()
	var current *operatorv1.KubeOVNInstallation
	unsupported := false
	gomega.Eventually(func(g gomega.Gomega) {
		current = &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
		g.Expect(current.UID).To(gomega.Equal(uid))
		g.Expect(current.Generation).To(gomega.BeNumerically(">=", generation))
		g.Expect(current.Status.ObservedGeneration).To(gomega.HaveValue(gomega.Equal(current.Generation)))
		a := current.Status.Adoption
		g.Expect(a).NotTo(gomega.BeNil())
		if a.Reason != nil && *a.Reason == "UnsupportedReleaseProfile" {
			g.Expect(a.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhasePreparingTarget)))
			unsupported = true
			return
		}
		unsupported = false
		g.Expect(a.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhasePaused)), "adoption status: %+v", a)
		g.Expect(a.Reason).To(gomega.HaveValue(gomega.Equal("UpgradePaused")))
		g.Expect(a.ConfigImport).NotTo(gomega.BeNil())
		g.Expect(a.ConfigImport.Phase).To(gomega.Equal(operatorv1.AdoptionConfigImportPhaseSucceeded))
		g.Expect(current.Spec.Config).NotTo(gomega.BeNil())
		view, err := frameworkFetchAdoptionStatus(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(view.PlanHash).NotTo(gomega.BeEmpty(), "a supported preview must publish status.adoption.planHash")
		g.Expect(view.Plan).NotTo(gomega.BeNil(), "a supported preview must store its sanitized plan at status.reconciliation.adoption.plan")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return current, unsupported
}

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
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		blockedE2EDeleteOwned(ctx, request.UID)
		blockedE2EAssertNoResources(ctx)
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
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
		g.Expect(current.Spec.Config).To(gomega.BeNil())
		view, fetchErr := frameworkFetchAdoptionStatus(ctx)
		g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
		g.Expect(view.PlanHash).To(gomega.BeEmpty(), "a failed import must not publish status.adoption.planHash")
		g.Expect(view.Plan).To(gomega.BeNil(), "a failed import must not publish a structured adoption plan")
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

	ginkgo.By("rejecting manual configuration before a successful Helm import")
	err := dryRunInstallationPatch(ctx, installation(ctx), `{"spec":{"config":{"namespace":"kube-system"}}}`)
	e2eExpectVAPDenied(err, e2ePolicyInstallation, "ConfigImportRequired")
}
