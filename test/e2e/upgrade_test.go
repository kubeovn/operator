//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	upgradeE2EImageEnv          = "E2E_UPGRADE_IMAGE"
	upgradeE2ETargetVersionEnv  = "E2E_TARGET_VERSION"
	upgradeE2EAnnotationKey     = "operator.kubeovn.io/e2e-upgrade"
	upgradeE2ESubnetCRDName     = "subnets.kubeovn.io"
	upgradeE2ESubnetShortName   = "subnet"
	upgradeE2EDefaultSubnetName = "ovn-default"
	upgradeE2EDefaultJoinName   = "join"
)

type upgradeE2EExpectation struct {
	targetImage    string
	targetVersion  string
	versionChanged bool
	installation   *operatorv1.KubeOVNInstallation
	operator       upgradeE2EOperatorState
}

type upgradeE2EOperatorState struct {
	containerName   string
	image           string
	desiredReplicas int32
}

type upgradeE2EWorkloadSnapshot struct {
	deployments map[string]upgradeE2EWorkload
	daemonSets  map[string]upgradeE2EWorkload
	pingerPods  map[string]*corev1.Pod
}

type upgradeE2EWorkload struct {
	uid                types.UID
	generation         int64
	observedGeneration int64
	version            string
	strategyType       string
	images             map[string]string
	podUIDs            []string
	desired            int32
	updated            int32
	ready              int32
}

type upgradeE2ENetworkSnapshot struct {
	subnets map[string]upgradeE2EObjectState
	ips     map[string]upgradeE2EObjectState
}

type upgradeE2EObjectState struct {
	uid     types.UID
	specRaw string
}

type upgradeE2EPausedConfigOutcome int

const (
	upgradeE2EConfigPending upgradeE2EPausedConfigOutcome = iota
	upgradeE2EConfigApplied
	upgradeE2EConfigDeferred
)

var _ = ginkgo.Describe("Kube-OVN Operator level and configuration upgrades", ginkgo.Label("upgrade"), ginkgo.Ordered, ginkgo.Serial, func() {
	var expected upgradeE2EExpectation
	var verifyNetwork func(context.Context, *operatorv1.KubeOVNInstallation)

	ginkgo.BeforeAll(func(ctx ginkgo.SpecContext) {
		expected.targetImage = requiredEnv(upgradeE2EImageEnv)
		expected.targetVersion = requiredEnv(upgradeE2ETargetVersionEnv)

		baseline := waitReady(ctx).DeepCopy()
		upgradeE2ERequireManagedUnpaused(baseline)
		expected.installation = baseline
		expected.operator = upgradeE2EMustFetchOperator(ctx)
		gomega.Expect(expected.operator.image).NotTo(gomega.Equal(expected.targetImage),
			"%s must identify a different Operator image from the converged fixture", upgradeE2EImageEnv)

		versionChanged, err := upgradeE2EVersionChange(upgradeE2EDerefString(expected.installation.Status.CurrentVersion), expected.targetVersion)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expected.versionChanged = versionChanged
		// Keep the same non-operand Pods and Service through every transition.
		verifyNetwork = networkStartRetentionCheck(ctx, baseline)
	})

	ginkgo.It("applies a compatible non-Central configuration change while component upgrades are paused", func(ctx ginkgo.SpecContext) {
		baseline := expected.installation
		namespace := operandNamespace(ctx)
		beforeWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		upgradeE2ERequireBaselineWorkloads(beforeWorkloads)
		upgradeE2ERequireCentralCount(baseline, beforeWorkloads)
		beforeCentralPods := upgradeE2ECentralPodUIDs(beforeWorkloads)
		gomega.Expect(beforeCentralPods).NotTo(gomega.BeEmpty(), "the fixture must have at least one managed Central Pod")

		beforeConfigHash := upgradeE2EDerefString(baseline.Status.AppliedConfigHash)
		gomega.Expect(beforeConfigHash).NotTo(gomega.BeEmpty())
		beforeRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
		gomega.Expect(beforeRevision).To(gomega.BeNumerically(">", 0))
		beforeImageDigest := upgradeE2EDerefString(baseline.Status.ImageDigest)

		marker := upgradeE2EAnnotationMarker("paused-config", baseline.UID)
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			upgradeE2EEnsurePaused(cleanupCtx, false)
			upgradeE2ERestoreControllerAnnotation(cleanupCtx, baseline, marker)
			waitReady(cleanupCtx)
		})

		ginkgo.By("pausing component release transitions and changing a compatible Controller Pod annotation")
		upgradeE2ESetPaused(ctx, true)
		upgradeE2ESetControllerAnnotation(ctx, marker)

		updated := waitReady(ctx)
		gomega.Expect(upgradeE2EPausedValue(updated)).To(gomega.BeTrue())
		gomega.Expect(upgradeE2EDerefString(updated.Status.CurrentVersion)).To(gomega.Equal(upgradeE2EDerefString(baseline.Status.CurrentVersion)))
		gomega.Expect(upgradeE2EDerefString(updated.Status.ImageDigest)).To(gomega.Equal(beforeImageDigest))
		gomega.Expect(upgradeE2EDerefInt64(updated.Status.AppliedRevision)).To(gomega.BeNumerically(">", beforeRevision))
		gomega.Expect(upgradeE2EDerefString(updated.Status.AppliedConfigHash)).NotTo(gomega.Equal(beforeConfigHash))
		upgradeE2ERequireCondition(updated, "Available", metav1.ConditionTrue, "")
		upgradeE2ERequireCondition(updated, "Degraded", metav1.ConditionFalse, "")
		upgradeE2ERequireCompletedUpgrade(updated)

		updatedWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		upgradeE2ERequireControllerAnnotation(ctx, namespace, upgradeE2EAnnotationKey, marker)
		gomega.Expect(upgradeE2ECentralPodUIDs(updatedWorkloads)).To(gomega.Equal(beforeCentralPods),
			"a non-Central change must not restart a Central Pod")

		ginkgo.By("restoring the original configuration and clearing the release pause")
		upgradeE2ERestoreControllerAnnotation(ctx, baseline, marker)
		restored := waitReady(ctx)
		gomega.Expect(upgradeE2EDerefString(restored.Status.AppliedConfigHash)).To(gomega.Equal(beforeConfigHash))
		gomega.Expect(upgradeE2EDerefString(restored.Status.CurrentVersion)).To(gomega.Equal(upgradeE2EDerefString(baseline.Status.CurrentVersion)))
		restoredWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		gomega.Expect(upgradeE2ECentralPodUIDs(restoredWorkloads)).To(gomega.Equal(beforeCentralPods))

		upgradeE2ESetPaused(ctx, false)
		final := waitReady(ctx)
		gomega.Expect(upgradeE2EPausedValue(final)).To(gomega.BeFalse())
		upgradeE2ERequireCondition(final, "Degraded", metav1.ConditionFalse, "")
	})

	ginkgo.It("stages an Operator bundle, preserves Subnets and CRDs, and converges the target on resume", func(ctx ginkgo.SpecContext) {
		baseline := waitReady(ctx).DeepCopy()
		upgradeE2ERequireManagedUnpaused(baseline)
		namespace := operandNamespace(ctx)

		baselineWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		upgradeE2ERequireBaselineWorkloads(baselineWorkloads)
		upgradeE2ERequireCentralCount(baseline, baselineWorkloads)
		baselineNetwork := upgradeE2EMustFetchNetwork(ctx)
		defaultSubnet, joinSubnet := upgradeE2ESubnetNames(baseline)
		upgradeE2ERequireNetworkBaseline(baselineNetwork, defaultSubnet, joinSubnet)

		baselineVersion := upgradeE2EDerefString(baseline.Status.CurrentVersion)
		baselineOperatorVersion := upgradeE2EDerefString(baseline.Status.OperatorVersion)
		baselineTemplateRevision := upgradeE2EDerefString(baseline.Status.TemplateRevision)
		baselineRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
		baselineConfigHash := upgradeE2EDerefString(baseline.Status.AppliedConfigHash)
		baselineImageDigest := upgradeE2EDerefString(baseline.Status.ImageDigest)

		marker := upgradeE2EAnnotationMarker("release-target", baseline.UID)
		annotationPatched := false
		crdDrifted := false
		mainSucceeded := false

		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()

			if crdDrifted {
				upgradeE2ERestoreSubnetShortName(cleanupCtx)
			}

			// A failed rollout may already have changed operands even while
			// currentVersion still reports the previous release. Preserve the
			// target image and pause state for inspection.
			if annotationPatched {
				upgradeE2ERestoreControllerAnnotation(cleanupCtx, baseline, marker)
			}
			if mainSucceeded {
				waitReady(cleanupCtx)
			}
		})

		ginkgo.By("pausing updates and replacing the Operator image through the management Deployment")
		upgradeE2ESetPaused(ctx, true)
		upgradeE2ESetOperatorImage(ctx, expected.targetImage)

		var observed *operatorv1.KubeOVNInstallation
		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(current.Status.DesiredVersion).NotTo(gomega.BeNil())
			g.Expect(*current.Status.DesiredVersion).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EStatusObservedBundle(current, baseline, baselineOperatorVersion, expected.targetVersion, baselineVersion, baselineTemplateRevision)).To(gomega.BeTrue(),
				"new Operator has not published its desired release state")
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		observed = installation(ctx).DeepCopy()

		knownReleaseChange := upgradeE2EDerefString(observed.Status.DesiredTemplateRevision) != baselineTemplateRevision || baselineVersion != expected.targetVersion
		pausedRelease := upgradeE2EPausedRelease(observed)
		releaseTransition := knownReleaseChange || pausedRelease
		if knownReleaseChange {
			gomega.Expect(pausedRelease).To(gomega.BeTrue(),
				"a release-changing Operator upgrade must report Paused/UpgradePaused instead of starting component writes")
		}

		if releaseTransition {
			ginkgo.By("verifying the staged release keeps the applied version, configuration and running Pods")
			gomega.Expect(upgradeE2EDerefString(observed.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefString(observed.Status.DesiredVersion)).To(gomega.Equal(expected.targetVersion))
			gomega.Expect(upgradeE2EDerefInt64(observed.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
			gomega.Expect(upgradeE2EDerefString(observed.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
			gomega.Expect(upgradeE2EDerefString(observed.Status.ImageDigest)).To(gomega.Equal(baselineImageDigest))
			upgradeE2ERequireCondition(observed, "Available", metav1.ConditionTrue, "")
			upgradeE2ERequireCondition(observed, "Progressing", metav1.ConditionFalse, "")
			upgradeE2ERequireCondition(observed, "Upgradeable", metav1.ConditionFalse, "")
			gomega.Expect(upgradeE2EPausedRelease(observed)).To(gomega.BeTrue())

			stagedWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
			upgradeE2EExpectWorkloadIdentity(baselineWorkloads, stagedWorkloads)
			stagedNetwork := upgradeE2EMustFetchNetwork(ctx)
			gomega.Expect(upgradeE2ECompareNetwork(baselineNetwork, stagedNetwork)).To(gomega.Succeed())

			ginkgo.By("checking that a controlled CRD drift is not written back while the release is paused")
			upgradeE2ERemoveSubnetShortName(ctx)
			crdDrifted = true
			gomega.Eventually(func(g gomega.Gomega) {
				crd, getErr := upgradeE2EFetchSubnetCRD(ctx)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())
				g.Expect(crd.Spec.Names.ShortNames).NotTo(gomega.ContainElement(upgradeE2ESubnetShortName))
			}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

			gomega.Consistently(func(g gomega.Gomega) {
				crd, getErr := upgradeE2EFetchSubnetCRD(ctx)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())
				g.Expect(crd.Spec.Names.ShortNames).NotTo(gomega.ContainElement(upgradeE2ESubnetShortName))
				current, getErr := upgradeE2EFetchInstallation(ctx)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())
				g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
				g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
				g.Expect(upgradeE2EDerefString(current.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
				g.Expect(upgradeE2EPausedRelease(current)).To(gomega.BeTrue())
				currentWorkloads, fetchErr := upgradeE2EFetchWorkloads(ctx, namespace, baseline.UID)
				g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
				g.Expect(upgradeE2ECompareWorkloadIdentity(baselineWorkloads, currentWorkloads)).To(gomega.Succeed())
			}).WithContext(ctx).WithTimeout(upgradeE2EQuietWindow()).WithPolling(poll).Should(gomega.Succeed())
		} else {
			ginkgo.By("verifying an equivalent Operator-only bundle changes neither applied workloads nor Pods")
			gomega.Expect(upgradeE2EDerefString(observed.Status.OperatorVersion)).NotTo(gomega.Equal(baselineOperatorVersion),
				"an equivalent bundle must expose its new Operator version")
			gomega.Expect(upgradeE2EDerefString(observed.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefInt64(observed.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
			gomega.Expect(upgradeE2EDerefString(observed.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
			upgradeE2EExpectWorkloadIdentity(baselineWorkloads, upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID))
			gomega.Expect(upgradeE2ECompareNetwork(baselineNetwork, upgradeE2EMustFetchNetwork(ctx))).To(gomega.Succeed())
		}

		ginkgo.By("submitting the latest compatible configuration while the target release is staged")
		annotationPatched = true
		upgradeE2ESetControllerAnnotation(ctx, marker)

		if releaseTransition {
			var outcome upgradeE2EPausedConfigOutcome
			gomega.Eventually(func() (bool, error) {
				var err error
				outcome, err = upgradeE2EObservePausedConfig(ctx, baselineRevision, baselineConfigHash, upgradeE2EAnnotationKey, marker)
				if err != nil {
					return false, err
				}
				return outcome != upgradeE2EConfigPending, nil
			}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.BeTrue(),
				"configuration must either apply on the installed release or be explicitly deferred while the target release is paused")

			checkpoint := installation(ctx).DeepCopy()
			gomega.Expect(upgradeE2EDerefString(checkpoint.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			controller, err := upgradeE2EFetchDeployment(ctx, namespace, "kube-ovn-controller")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			switch outcome {
			case upgradeE2EConfigApplied:
				gomega.Expect(upgradeE2EDerefInt64(checkpoint.Status.AppliedRevision)).To(gomega.BeNumerically(">", baselineRevision))
				gomega.Expect(upgradeE2EDerefString(checkpoint.Status.AppliedConfigHash)).NotTo(gomega.Equal(baselineConfigHash))
				gomega.Expect(controller.Spec.Template.Annotations).To(gomega.HaveKeyWithValue(upgradeE2EAnnotationKey, marker))
			case upgradeE2EConfigDeferred:
				gomega.Expect(upgradeE2EDerefInt64(checkpoint.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
				gomega.Expect(upgradeE2EDerefString(checkpoint.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
				gomega.Expect(controller.Spec.Template.Annotations).NotTo(gomega.HaveKeyWithValue(upgradeE2EAnnotationKey, marker))
				gomega.Expect(checkpoint.Status.Upgrade).NotTo(gomega.BeNil())
				gomega.Expect(upgradeE2EDerefString(checkpoint.Status.Upgrade.Message)).To(gomega.ContainSubstring("Deferring spec.config"))
			default:
				ginkgo.Fail("configuration did not reach an applied or deferred state")
			}
		} else {
			updated := waitReady(ctx)
			gomega.Expect(upgradeE2EDerefString(updated.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefInt64(updated.Status.AppliedRevision)).To(gomega.BeNumerically(">", baselineRevision))
			gomega.Expect(upgradeE2EDerefString(updated.Status.AppliedConfigHash)).NotTo(gomega.Equal(baselineConfigHash))
			upgradeE2ERequireControllerAnnotation(ctx, namespace, upgradeE2EAnnotationKey, marker)
		}

		ginkgo.By("resuming reconciliation and waiting for the target release and configuration")
		upgradeE2ESetPaused(ctx, false)
		final := waitReady(ctx)
		upgradeE2ERequireCompleteTarget(final, expected.targetVersion)
		gomega.Expect(upgradeE2EDerefInt64(final.Status.AppliedRevision)).To(gomega.BeNumerically(">", baselineRevision))
		gomega.Expect(upgradeE2EDerefString(final.Status.AppliedConfigHash)).NotTo(gomega.Equal(baselineConfigHash))
		upgradeE2ERequireControllerAnnotation(ctx, namespace, upgradeE2EAnnotationKey, marker)

		finalWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		if releaseTransition {
			imageDigest := upgradeE2EDerefString(final.Status.ImageDigest)
			gomega.Expect(imageDigest).NotTo(gomega.BeEmpty())
			upgradeE2EAssertConvergedWorkloads(finalWorkloads, expected.targetVersion, imageDigest)
		} else {
			upgradeE2EAssertConvergedWorkloads(finalWorkloads, expected.targetVersion, "")
			upgradeE2EExpectWorkloadImages(baselineWorkloads, finalWorkloads)
		}
		upgradeE2EFinalizeSubnetShortName(ctx)

		finalNetwork := upgradeE2EMustFetchNetwork(ctx)
		gomega.Expect(upgradeE2ECompareRolloutNetwork(baselineNetwork, finalNetwork, baselineWorkloads, finalWorkloads)).
			To(gomega.Succeed(), "upgrade must preserve Subnets and allocations for surviving endpoints")
		verifyNetwork(ctx, final)

		completedAt := final.Status.Upgrade.CompletedTime.DeepCopy()
		finalRevision := upgradeE2EDerefInt64(final.Status.AppliedRevision)
		gomega.Consistently(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefString(current.Status.DesiredVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(finalRevision))
			upgradeE2ERequireCompletedUpgrade(current)
			g.Expect(current.Status.Upgrade.CompletedTime.Equal(completedAt)).To(gomega.BeTrue())
			currentWorkloads, fetchErr := upgradeE2EFetchWorkloads(ctx, namespace, baseline.UID)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareWorkloadIdentity(finalWorkloads, currentWorkloads)).To(gomega.Succeed())
		}).WithContext(ctx).WithTimeout(upgradeE2EQuietWindow()).WithPolling(poll).Should(gomega.Succeed())

		mainSucceeded = true
	})

	ginkgo.It("keeps the completed upgrade and running Pods stable across an Operator restart", func(ctx ginkgo.SpecContext) {
		baseline := waitReady(ctx).DeepCopy()
		namespace := operandNamespace(ctx)
		upgradeE2ERequireCompleteTarget(baseline, expected.targetVersion)
		upgradeE2ERequireCompletedUpgrade(baseline)
		completedAt := baseline.Status.Upgrade.CompletedTime.DeepCopy()
		revision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
		baselineWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		baselineNetwork := upgradeE2EMustFetchNetwork(ctx)
		oldOperatorPods := upgradeE2EMustOperatorReadyPodUIDs(ctx)
		gomega.Expect(oldOperatorPods).NotTo(gomega.BeEmpty())

		restartOperator(ctx)

		replacementOperatorPods := upgradeE2EMustOperatorReadyPodUIDs(ctx)
		gomega.Expect(replacementOperatorPods).NotTo(gomega.BeEmpty())
		for _, uid := range oldOperatorPods {
			gomega.Expect(replacementOperatorPods).NotTo(gomega.ContainElement(uid), "restart must replace the Operator Pod")
		}

		reconciled := waitReady(ctx)
		verifyNetwork(ctx, reconciled)
		upgradeE2ERequireCompleteTarget(reconciled, expected.targetVersion)
		upgradeE2ERequireCompletedUpgrade(reconciled)
		gomega.Expect(upgradeE2EDerefInt64(reconciled.Status.AppliedRevision)).To(gomega.Equal(revision))
		gomega.Expect(reconciled.Status.Upgrade.CompletedTime.Equal(completedAt)).To(gomega.BeTrue())

		gomega.Consistently(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(revision))
			upgradeE2ERequireCompletedUpgrade(current)
			g.Expect(current.Status.Upgrade.CompletedTime.Equal(completedAt)).To(gomega.BeTrue())
			currentWorkloads, fetchErr := upgradeE2EFetchWorkloads(ctx, namespace, baseline.UID)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareWorkloadIdentity(baselineWorkloads, currentWorkloads)).To(gomega.Succeed(),
				"a new Operator leader must not replay the completed update")
			currentNetwork, networkErr := upgradeE2EFetchNetwork(ctx)
			g.Expect(networkErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareNetwork(baselineNetwork, currentNetwork)).To(gomega.Succeed())
		}).WithContext(ctx).WithTimeout(upgradeE2EQuietWindow()).WithPolling(poll).Should(gomega.Succeed())
	})

	ginkgo.It("rejects a component downgrade from an earlier Operator bundle", func(ctx ginkgo.SpecContext) {
		if !expected.versionChanged {
			ginkgo.Skip("downgrade rejection is only reachable when E2E_TARGET_VERSION differs from the installed version")
		}

		baseline := waitReady(ctx).DeepCopy()
		namespace := operandNamespace(ctx)
		upgradeE2ERequireCompleteTarget(baseline, expected.targetVersion)
		baselineWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		baselineNetwork := upgradeE2EMustFetchNetwork(ctx)
		baselineRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)

		sourceVersion := upgradeE2EDerefString(expected.installation.Status.CurrentVersion)
		gomega.Expect(sourceVersion).NotTo(gomega.BeEmpty())

		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			upgradeE2ESetOperatorImage(cleanupCtx, expected.targetImage)
			upgradeE2EEnsurePaused(cleanupCtx, false)
			waitReady(cleanupCtx)
		})

		ginkgo.By("starting the earlier Operator image against the committed newer release")
		upgradeE2ESetOperatorImage(ctx, expected.operator.image)

		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.DesiredVersion).NotTo(gomega.BeNil())
			g.Expect(*current.Status.DesiredVersion).To(gomega.Equal(sourceVersion))
			g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))

			degraded := meta.FindStatusCondition(current.Status.Conditions, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Reason).To(gomega.Equal("DowngradeNotSupported"))
			upgradeable := meta.FindStatusCondition(current.Status.Conditions, "Upgradeable")
			g.Expect(upgradeable).NotTo(gomega.BeNil())
			g.Expect(upgradeable.Status).To(gomega.Equal(metav1.ConditionFalse))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		upgradeE2EExpectWorkloadIdentity(baselineWorkloads, upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID))
		gomega.Expect(upgradeE2ECompareNetwork(baselineNetwork, upgradeE2EMustFetchNetwork(ctx))).To(gomega.Succeed())
	})
})

func upgradeE2ERequireManagedUnpaused(in *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	if in.Spec.ManagementState != nil {
		gomega.Expect(*in.Spec.ManagementState).To(gomega.Equal(operatorv1.ManagementStateManaged))
	}
	gomega.Expect(upgradeE2EPausedValue(in)).To(gomega.BeFalse(), "upgrade suite requires spec.upgrade.paused=false")
	gomega.Expect(in.Status.CurrentVersion).NotTo(gomega.BeNil())
	gomega.Expect(upgradeE2EDerefString(in.Status.CurrentVersion)).NotTo(gomega.BeEmpty())
	gomega.Expect(in.Status.OperatorVersion).NotTo(gomega.BeNil())
	gomega.Expect(upgradeE2EDerefString(in.Status.OperatorVersion)).NotTo(gomega.BeEmpty())
	gomega.Expect(in.Status.AppliedRevision).NotTo(gomega.BeNil())
	gomega.Expect(upgradeE2EDerefInt64(in.Status.AppliedRevision)).To(gomega.BeNumerically(">", 0))
	gomega.Expect(in.Status.AppliedConfigHash).NotTo(gomega.BeNil())
	gomega.Expect(upgradeE2EDerefString(in.Status.AppliedConfigHash)).NotTo(gomega.BeEmpty())
}

func upgradeE2EVersionChange(source, target string) (bool, error) {
	if source == target {
		return false, nil
	}
	from, err := utilversion.ParseSemantic(source)
	if err != nil {
		return false, fmt.Errorf("parse installed component version %q: %w", source, err)
	}
	to, err := utilversion.ParseSemantic(target)
	if err != nil {
		return false, fmt.Errorf("parse %s %q: %w", upgradeE2ETargetVersionEnv, target, err)
	}
	if !from.LessThan(to) {
		return false, fmt.Errorf("target component version %q must be greater than installed version %q", target, source)
	}
	return true, nil
}

func upgradeE2EPausedValue(in *operatorv1.KubeOVNInstallation) bool {
	return in != nil && in.Spec.Upgrade != nil && in.Spec.Upgrade.Paused != nil && *in.Spec.Upgrade.Paused
}

func upgradeE2EAnnotationMarker(prefix string, uid types.UID) string {
	return fmt.Sprintf("%s-%s", prefix, uid)
}

func upgradeE2EPausedRelease(in *operatorv1.KubeOVNInstallation) bool {
	if in == nil || in.Status.Upgrade == nil || in.Status.Upgrade.Phase == nil || in.Status.Upgrade.Reason == nil {
		return false
	}
	return *in.Status.Upgrade.Phase == operatorv1.UpgradePhasePaused && *in.Status.Upgrade.Reason == "UpgradePaused"
}

func upgradeE2ERequireCompletedUpgrade(in *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Expect(in).NotTo(gomega.BeNil())
	gomega.Expect(in.Status.Upgrade).NotTo(gomega.BeNil(), "status.upgrade must be present")
	gomega.Expect(in.Status.Upgrade.Phase).NotTo(gomega.BeNil())
	gomega.Expect(*in.Status.Upgrade.Phase).To(gomega.Equal(operatorv1.UpgradePhaseCompleted))
	gomega.Expect(in.Status.Upgrade.CompletedTime).NotTo(gomega.BeNil(), "status.upgrade.completedTime must be set")
	gomega.Expect(in.Status.Upgrade.CompletedTime.IsZero()).To(gomega.BeFalse())
}

func upgradeE2ERequireCompleteTarget(in *operatorv1.KubeOVNInstallation, targetVersion string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(in).NotTo(gomega.BeNil())
	gomega.Expect(upgradeE2EDerefString(in.Status.CurrentVersion)).To(gomega.Equal(targetVersion))
	gomega.Expect(upgradeE2EDerefString(in.Status.DesiredVersion)).To(gomega.Equal(targetVersion))
	gomega.Expect(upgradeE2EDerefString(in.Status.TemplateRevision)).To(gomega.Equal(upgradeE2EDerefString(in.Status.DesiredTemplateRevision)))
	gomega.Expect(in.Status.Components).NotTo(gomega.BeEmpty(), "status.components must report every managed workload")
	for _, component := range in.Status.Components {
		gomega.Expect(component.Version).NotTo(gomega.BeNil(), "status.components[%s] has no version", component.Name)
		gomega.Expect(*component.Version).To(gomega.Equal(targetVersion), "status.components[%s] version", component.Name)
		gomega.Expect(component.Desired).To(gomega.BeNumerically(">", 0), "status.components[%s] desired", component.Name)
		gomega.Expect(component.Ready).To(gomega.BeNumerically(">=", component.Desired), "status.components[%s] ready", component.Name)
		gomega.Expect(component.Updated).To(gomega.BeNumerically(">=", component.Desired), "status.components[%s] updated", component.Name)
	}
	upgradeE2ERequireCondition(in, "Available", metav1.ConditionTrue, "")
	upgradeE2ERequireCondition(in, "Progressing", metav1.ConditionFalse, "")
	upgradeE2ERequireCondition(in, "Degraded", metav1.ConditionFalse, "")
}

func upgradeE2ERequireCondition(in *operatorv1.KubeOVNInstallation, name string, status metav1.ConditionStatus, reason string) {
	ginkgo.GinkgoHelper()
	cond := meta.FindStatusCondition(in.Status.Conditions, name)
	gomega.Expect(cond).NotTo(gomega.BeNil(), "condition %s is missing", name)
	gomega.Expect(cond.Status).To(gomega.Equal(status), "condition %s status", name)
	if reason != "" {
		gomega.Expect(cond.Reason).To(gomega.Equal(reason), "condition %s reason", name)
	}
}

func upgradeE2EStatusObservedBundle(current, baseline *operatorv1.KubeOVNInstallation, baselineOperatorVersion, targetVersion, baselineVersion, baselineTemplate string) bool {
	if current == nil || baseline == nil || current.Status.DesiredVersion == nil || *current.Status.DesiredVersion != targetVersion {
		return false
	}
	if current.Status.DesiredTemplateRevision != nil && *current.Status.DesiredTemplateRevision != baselineTemplate {
		return true
	}
	if current.Status.OperatorVersion != nil && *current.Status.OperatorVersion != baselineOperatorVersion {
		return true
	}
	if current.Status.CurrentVersion != nil && *current.Status.CurrentVersion != baselineVersion {
		return true
	}
	if upgradeE2EPausedRelease(current) {
		return true
	}
	return false
}

func upgradeE2EFetchInstallation(ctx context.Context) (*operatorv1.KubeOVNInstallation, error) {
	current := &operatorv1.KubeOVNInstallation{}
	if err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current); err != nil {
		return nil, err
	}
	return current, nil
}

func upgradeE2EPatchInstallation(ctx context.Context, patch map[string]any) {
	ginkgo.GinkgoHelper()
	current := installation(ctx)
	raw, err := json.Marshal(patch)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, f.Client.Patch(ctx, current, client.RawPatch(types.MergePatchType, raw))).To(gomega.Succeed())
}

func upgradeE2ESetPaused(ctx context.Context, paused bool) {
	ginkgo.GinkgoHelper()
	current := installation(ctx)
	if upgradeE2EPausedValue(current) == paused {
		return
	}
	upgradeE2EPatchInstallation(ctx, map[string]any{
		"spec": map[string]any{"upgrade": map[string]any{"paused": paused}},
	})
}

func upgradeE2EEnsurePaused(ctx context.Context, paused bool) {
	ginkgo.GinkgoHelper()
	current, err := upgradeE2EFetchInstallation(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	if upgradeE2EPausedValue(current) != paused {
		upgradeE2EPatchInstallation(ctx, map[string]any{
			"spec": map[string]any{"upgrade": map[string]any{"paused": paused}},
		})
	}
}

func upgradeE2ESetControllerAnnotation(ctx context.Context, value string) {
	ginkgo.GinkgoHelper()
	upgradeE2EPatchInstallation(ctx, map[string]any{
		"spec": map[string]any{
			"config": map[string]any{
				"controller": map[string]any{
					"podAnnotations": map[string]any{upgradeE2EAnnotationKey: value},
				},
			},
		},
	})
}

func upgradeE2ERestoreControllerAnnotation(ctx context.Context, baseline *operatorv1.KubeOVNInstallation, marker string) {
	ginkgo.GinkgoHelper()
	var original *operatorv1.ControllerConfig
	if baseline.Spec.Config != nil {
		original = baseline.Spec.Config.Controller
	}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(operatorv1.GroupVersion.WithKind("KubeOVNInstallation"))
		if err := f.Client.Get(ctx, client.ObjectKeyFromObject(baseline), current); err != nil {
			return err
		}
		if current.GetUID() != baseline.UID {
			return fmt.Errorf("installation changed from UID %s to %s", baseline.UID, current.GetUID())
		}
		base := current.DeepCopy()
		changed, err := upgradeE2ERestoreControllerAnnotationValue(current, original, marker)
		if err != nil || !changed {
			return err
		}
		return f.Client.Patch(ctx, current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
}

func upgradeE2ERestoreControllerAnnotationValue(current *unstructured.Unstructured, original *operatorv1.ControllerConfig, marker string) (bool, error) {
	controller, _, err := unstructured.NestedMap(current.Object, "spec", "config", "controller")
	if err != nil {
		return false, err
	}
	annotations, _, err := unstructured.NestedStringMap(controller, "podAnnotations")
	if err != nil || annotations[upgradeE2EAnnotationKey] != marker {
		return false, err
	}
	var originalAnnotations map[string]string
	if original != nil {
		originalAnnotations = original.PodAnnotations
	}
	if value, present := originalAnnotations[upgradeE2EAnnotationKey]; present {
		annotations[upgradeE2EAnnotationKey] = value
	} else {
		delete(annotations, upgradeE2EAnnotationKey)
	}
	// An omitted map and an explicit empty map have different config hashes.
	if len(annotations) == 0 && originalAnnotations == nil {
		delete(controller, "podAnnotations")
	} else if err := unstructured.SetNestedStringMap(controller, annotations, "podAnnotations"); err != nil {
		return false, err
	}
	if len(controller) == 0 && original == nil {
		unstructured.RemoveNestedField(current.Object, "spec", "config", "controller")
		return true, nil
	}
	return true, unstructured.SetNestedMap(current.Object, controller, "spec", "config", "controller")
}

func upgradeE2ERequireControllerAnnotation(ctx context.Context, namespace, key, expected string) {
	ginkgo.GinkgoHelper()
	deployment, err := upgradeE2EFetchDeployment(ctx, namespace, "kube-ovn-controller")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(deployment.Spec.Template.Annotations).To(gomega.HaveKeyWithValue(key, expected))
}

func upgradeE2EFetchDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment); err != nil {
		return nil, err
	}
	return deployment, nil
}

func upgradeE2EMustFetchOperator(ctx context.Context) upgradeE2EOperatorState {
	ginkgo.GinkgoHelper()
	state, err := upgradeE2EFetchOperator(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return state
}

func upgradeE2EFetchOperator(ctx context.Context) (upgradeE2EOperatorState, error) {
	deployment, err := upgradeE2EFetchDeployment(ctx, f.OperatorNamespace, f.OperatorName)
	if err != nil {
		return upgradeE2EOperatorState{}, err
	}
	name, err := upgradeE2EOperatorContainerName(deployment.Spec.Template.Spec.Containers)
	if err != nil {
		return upgradeE2EOperatorState{}, err
	}
	container, found := upgradeE2EContainerByName(deployment.Spec.Template.Spec.Containers, name)
	if !found {
		return upgradeE2EOperatorState{}, fmt.Errorf("Operator container %q disappeared", name)
	}
	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}
	return upgradeE2EOperatorState{containerName: name, image: container.Image, desiredReplicas: desired}, nil
}

func upgradeE2EOperatorContainerName(containers []corev1.Container) (string, error) {
	for _, container := range containers {
		if container.Name == "operator" {
			return container.Name, nil
		}
	}
	if len(containers) == 1 {
		return containers[0].Name, nil
	}
	return "", fmt.Errorf("cannot identify the Operator container among %d containers", len(containers))
}

func upgradeE2EContainerByName(containers []corev1.Container, name string) (corev1.Container, bool) {
	for _, container := range containers {
		if container.Name == name {
			return container, true
		}
	}
	return corev1.Container{}, false
}

func upgradeE2ESetOperatorImage(ctx context.Context, image string) {
	ginkgo.GinkgoHelper()
	key := client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}
	deployment := &appsv1.Deployment{}
	gomega.ExpectWithOffset(1, f.Client.Get(ctx, key, deployment)).To(gomega.Succeed())
	name, err := upgradeE2EOperatorContainerName(deployment.Spec.Template.Spec.Containers)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	index := -1
	for i := range deployment.Spec.Template.Spec.Containers {
		if deployment.Spec.Template.Spec.Containers[i].Name == name {
			index = i
			break
		}
	}
	gomega.ExpectWithOffset(1, index).To(gomega.BeNumerically(">=", 0))
	if deployment.Spec.Template.Spec.Containers[index].Image != image {
		updated := deployment.DeepCopy()
		updated.Spec.Template.Spec.Containers[index].Image = image
		gomega.ExpectWithOffset(1, f.Client.Update(ctx, updated)).To(gomega.Succeed())
	}
	upgradeE2EWaitOperatorRollout(ctx, image)
}

func upgradeE2EWaitOperatorRollout(ctx context.Context, image string) {
	ginkgo.GinkgoHelper()
	key := client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}
	gomega.Eventually(func(g gomega.Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, key, deployment)).To(gomega.Succeed())
		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		g.Expect(desired).To(gomega.BeNumerically(">", 0))
		g.Expect(deployment.Status.ObservedGeneration).To(gomega.Equal(deployment.Generation))
		g.Expect(deployment.Status.UpdatedReplicas).To(gomega.BeNumerically(">=", desired))
		g.Expect(deployment.Status.ReadyReplicas).To(gomega.BeNumerically(">=", desired))

		pods, err := deploymentPods(ctx, f.Client, deployment)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		name, nameErr := upgradeE2EOperatorContainerName(deployment.Spec.Template.Spec.Containers)
		g.Expect(nameErr).NotTo(gomega.HaveOccurred())
		readyTarget := int32(0)
		readyOther := int32(0)
		for i := range pods {
			pod := &pods[i]
			if !frameworkPodReady(pod) {
				continue
			}
			container, found := upgradeE2EContainerByName(pod.Spec.Containers, name)
			g.Expect(found).To(gomega.BeTrue())
			if container.Image == image {
				readyTarget++
			} else {
				readyOther++
			}
		}
		g.Expect(readyTarget).To(gomega.BeNumerically(">=", desired))
		g.Expect(readyOther).To(gomega.Equal(int32(0)), "old Operator Pods are still Ready")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func upgradeE2EFetchOperatorReadyPodUIDs(ctx context.Context) ([]types.UID, error) {
	deployment, err := upgradeE2EFetchDeployment(ctx, f.OperatorNamespace, f.OperatorName)
	if err != nil {
		return nil, err
	}
	pods, err := deploymentPods(ctx, f.Client, deployment)
	if err != nil {
		return nil, err
	}
	uids := make([]types.UID, 0, len(pods))
	for i := range pods {
		if frameworkPodReady(&pods[i]) {
			uids = append(uids, pods[i].UID)
		}
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	return uids, nil
}

func upgradeE2EMustOperatorReadyPodUIDs(ctx context.Context) []types.UID {
	ginkgo.GinkgoHelper()
	uids, err := upgradeE2EFetchOperatorReadyPodUIDs(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return uids
}

func upgradeE2EMustFetchWorkloads(ctx context.Context, namespace string, installationUID types.UID) upgradeE2EWorkloadSnapshot {
	ginkgo.GinkgoHelper()
	snapshot, err := upgradeE2EFetchWorkloads(ctx, namespace, installationUID)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return snapshot
}

func upgradeE2EFetchWorkloads(ctx context.Context, namespace string, installationUID types.UID) (upgradeE2EWorkloadSnapshot, error) {
	result := upgradeE2EWorkloadSnapshot{
		deployments: map[string]upgradeE2EWorkload{},
		daemonSets:  map[string]upgradeE2EWorkload{},
	}

	deployments := &appsv1.DeploymentList{}
	if err := f.Client.List(ctx, deployments, client.InNamespace(namespace)); err != nil {
		return result, err
	}
	daemonSets := &appsv1.DaemonSetList{}
	if err := f.Client.List(ctx, daemonSets, client.InNamespace(namespace)); err != nil {
		return result, err
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := f.Client.List(ctx, replicaSets, client.InNamespace(namespace)); err != nil {
		return result, err
	}
	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(namespace)); err != nil {
		return result, err
	}

	replicaSetDeployment := map[types.UID]types.UID{}
	for i := range replicaSets.Items {
		replicaSet := &replicaSets.Items[i]
		if owner := metav1.GetControllerOfNoCopy(replicaSet); owner != nil && owner.Kind == "Deployment" {
			replicaSetDeployment[replicaSet.UID] = owner.UID
		}
	}
	podsByDeployment := map[types.UID][]string{}
	podsByDaemonSet := map[types.UID][]string{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := metav1.GetControllerOfNoCopy(pod)
		if pod.DeletionTimestamp != nil || owner == nil {
			continue
		}
		switch owner.Kind {
		case "ReplicaSet":
			if deploymentUID, found := replicaSetDeployment[owner.UID]; found {
				podsByDeployment[deploymentUID] = append(podsByDeployment[deploymentUID], string(pod.UID))
			}
		case "DaemonSet":
			podsByDaemonSet[owner.UID] = append(podsByDaemonSet[owner.UID], string(pod.UID))
		}
	}

	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if !upgradeE2EOwnedBy(deployment, installationUID) {
			continue
		}
		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		podUIDs := podsByDeployment[deployment.UID]
		sort.Strings(podUIDs)
		result.deployments[deployment.Name] = upgradeE2EWorkload{
			uid:                deployment.UID,
			generation:         deployment.Generation,
			observedGeneration: deployment.Status.ObservedGeneration,
			version:            deployment.Labels["app.kubernetes.io/version"],
			strategyType:       string(deployment.Spec.Strategy.Type),
			images:             upgradeE2EContainerImages(deployment.Spec.Template.Spec.Containers),
			podUIDs:            podUIDs,
			desired:            desired,
			updated:            deployment.Status.UpdatedReplicas,
			ready:              deployment.Status.ReadyReplicas,
		}
	}
	for i := range daemonSets.Items {
		daemonSet := &daemonSets.Items[i]
		if !upgradeE2EOwnedBy(daemonSet, installationUID) {
			continue
		}
		podUIDs := podsByDaemonSet[daemonSet.UID]
		sort.Strings(podUIDs)
		if daemonSet.Name == rolloutPingerName {
			result.pingerPods = make(map[string]*corev1.Pod, len(podUIDs))
			for j := range pods.Items {
				pod := &pods.Items[j]
				if pod.DeletionTimestamp == nil && !pod.Spec.HostNetwork && metav1.IsControlledBy(pod, daemonSet) {
					result.pingerPods[pod.Spec.NodeName] = pod
				}
			}
		}
		result.daemonSets[daemonSet.Name] = upgradeE2EWorkload{
			uid:                daemonSet.UID,
			generation:         daemonSet.Generation,
			observedGeneration: daemonSet.Status.ObservedGeneration,
			version:            daemonSet.Labels["app.kubernetes.io/version"],
			strategyType:       string(daemonSet.Spec.UpdateStrategy.Type),
			images:             upgradeE2EContainerImages(daemonSet.Spec.Template.Spec.Containers),
			podUIDs:            podUIDs,
			desired:            daemonSet.Status.DesiredNumberScheduled,
			updated:            daemonSet.Status.UpdatedNumberScheduled,
			ready:              daemonSet.Status.NumberReady,
		}
	}
	return result, nil
}

func upgradeE2EContainerImages(containers []corev1.Container) map[string]string {
	images := make(map[string]string, len(containers))
	for _, container := range containers {
		images[container.Name] = container.Image
	}
	return images
}

func upgradeE2EOwnedBy(workload metav1.Object, uid types.UID) bool {
	owner := metav1.GetControllerOfNoCopy(workload)
	return owner != nil && owner.Kind == "KubeOVNInstallation" && owner.UID == uid
}

func upgradeE2ERequireBaselineWorkloads(snapshot upgradeE2EWorkloadSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.Expect(snapshot.deployments).NotTo(gomega.BeEmpty(), "the fixture must expose managed Deployments")
	gomega.Expect(snapshot.daemonSets).NotTo(gomega.BeEmpty(), "the fixture must expose managed DaemonSets")
	central := 0
	for name, workload := range snapshot.deployments {
		if strings.HasPrefix(name, "ovn-central") {
			central++
		}
		gomega.Expect(workload.version).NotTo(gomega.BeEmpty(), "Deployment %s has no app.kubernetes.io/version label", name)
		gomega.Expect(workload.desired).To(gomega.BeNumerically(">", 0), "Deployment %s has no replicas", name)
		gomega.Expect(workload.observedGeneration).To(gomega.Equal(workload.generation), "Deployment %s is not observed", name)
		gomega.Expect(workload.ready).To(gomega.BeNumerically(">=", workload.desired), "Deployment %s is not Ready", name)
		gomega.Expect(workload.updated).To(gomega.BeNumerically(">=", workload.desired), "Deployment %s is not updated", name)
	}
	gomega.Expect(central).To(gomega.BeNumerically(">", 0), "the fixture must have per-member Central Deployments")
	for name, workload := range snapshot.daemonSets {
		gomega.Expect(workload.version).NotTo(gomega.BeEmpty(), "DaemonSet %s has no app.kubernetes.io/version label", name)
		gomega.Expect(workload.strategyType).NotTo(gomega.Equal(string(appsv1.OnDeleteDaemonSetStrategyType)),
			"upgrade suite requires RollingUpdate DaemonSets; use suite=rollout for OnDelete")
		gomega.Expect(workload.observedGeneration).To(gomega.Equal(workload.generation), "DaemonSet %s is not observed", name)
		gomega.Expect(workload.desired).To(gomega.BeNumerically(">", 0), "DaemonSet %s has no scheduled Pods", name)
		gomega.Expect(workload.ready).To(gomega.BeNumerically(">=", workload.desired), "DaemonSet %s is not Ready", name)
		gomega.Expect(workload.updated).To(gomega.BeNumerically(">=", workload.desired), "DaemonSet %s is not updated", name)
	}
}

func upgradeE2ERequireCentralCount(in *operatorv1.KubeOVNInstallation, snapshot upgradeE2EWorkloadSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.Expect(in.Status.Central).NotTo(gomega.BeNil(), "status.central must report the committed layout")
	gomega.Expect(in.Status.Central.Replicas).NotTo(gomega.BeNil(), "status.central.replicas must be set")
	gomega.Expect(*in.Status.Central.Replicas).To(gomega.BeElementOf(int32(1), int32(3)))
	central := 0
	for name := range snapshot.deployments {
		if strings.HasPrefix(name, "ovn-central") {
			central++
		}
	}
	gomega.Expect(central).To(gomega.Equal(int(*in.Status.Central.Replicas)), "managed Central Deployment count")
}

func upgradeE2ECentralPodUIDs(snapshot upgradeE2EWorkloadSnapshot) map[string][]string {
	result := map[string][]string{}
	for name, workload := range snapshot.deployments {
		if strings.HasPrefix(name, "ovn-central") {
			result[name] = slices.Clone(workload.podUIDs)
		}
	}
	return result
}

func upgradeE2EExpectWorkloadIdentity(want, got upgradeE2EWorkloadSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, upgradeE2ECompareWorkloadIdentity(want, got)).To(gomega.Succeed())
}

func upgradeE2EExpectWorkloadImages(want, got upgradeE2EWorkloadSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.Expect(got.deployments).To(gomega.HaveLen(len(want.deployments)))
	gomega.Expect(got.daemonSets).To(gomega.HaveLen(len(want.daemonSets)))
	for name, expected := range want.deployments {
		actual, ok := got.deployments[name]
		gomega.Expect(ok).To(gomega.BeTrue(), "managed Deployment %s disappeared", name)
		gomega.Expect(actual.images).To(gomega.Equal(expected.images), "Deployment %s images changed", name)
	}
	for name, expected := range want.daemonSets {
		actual, ok := got.daemonSets[name]
		gomega.Expect(ok).To(gomega.BeTrue(), "managed DaemonSet %s disappeared", name)
		gomega.Expect(actual.images).To(gomega.Equal(expected.images), "DaemonSet %s images changed", name)
	}
}

func upgradeE2ECompareWorkloadIdentity(want, got upgradeE2EWorkloadSnapshot) error {
	if len(want.deployments) != len(got.deployments) {
		return fmt.Errorf("managed Deployment count changed from %d to %d", len(want.deployments), len(got.deployments))
	}
	if len(want.daemonSets) != len(got.daemonSets) {
		return fmt.Errorf("managed DaemonSet count changed from %d to %d", len(want.daemonSets), len(got.daemonSets))
	}
	for name, expected := range want.deployments {
		actual, ok := got.deployments[name]
		if !ok {
			return fmt.Errorf("managed Deployment %s disappeared", name)
		}
		if err := upgradeE2ECompareWorkload(name, expected, actual); err != nil {
			return err
		}
	}
	for name, expected := range want.daemonSets {
		actual, ok := got.daemonSets[name]
		if !ok {
			return fmt.Errorf("managed DaemonSet %s disappeared", name)
		}
		if err := upgradeE2ECompareWorkload(name, expected, actual); err != nil {
			return err
		}
	}
	return nil
}

func upgradeE2ECompareWorkload(name string, expected, actual upgradeE2EWorkload) error {
	if expected.uid != actual.uid {
		return fmt.Errorf("%s UID changed from %s to %s", name, expected.uid, actual.uid)
	}
	if expected.generation != actual.generation {
		return fmt.Errorf("%s generation changed from %d to %d", name, expected.generation, actual.generation)
	}
	if expected.version != actual.version {
		return fmt.Errorf("%s version label changed from %q to %q", name, expected.version, actual.version)
	}
	if !reflect.DeepEqual(expected.images, actual.images) {
		return fmt.Errorf("%s container images changed", name)
	}
	if !slices.Equal(expected.podUIDs, actual.podUIDs) {
		return fmt.Errorf("%s Pod UIDs changed", name)
	}
	return nil
}

func upgradeE2EAssertConvergedWorkloads(snapshot upgradeE2EWorkloadSnapshot, targetVersion, imageDigest string) {
	ginkgo.GinkgoHelper()
	for name, workload := range snapshot.deployments {
		upgradeE2ERequireConvergedWorkload("Deployment", name, workload, targetVersion, imageDigest)
	}
	for name, workload := range snapshot.daemonSets {
		upgradeE2ERequireConvergedWorkload("DaemonSet", name, workload, targetVersion, imageDigest)
	}
}

func upgradeE2ERequireConvergedWorkload(kind, name string, workload upgradeE2EWorkload, targetVersion, imageDigest string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(workload.version).To(gomega.Equal(targetVersion), "%s %s version label", kind, name)
	gomega.Expect(workload.observedGeneration).To(gomega.Equal(workload.generation), "%s %s observation", kind, name)
	gomega.Expect(workload.desired).To(gomega.BeNumerically(">", 0), "%s %s desired count", kind, name)
	gomega.Expect(workload.ready).To(gomega.BeNumerically(">=", workload.desired), "%s %s ready count", kind, name)
	gomega.Expect(workload.updated).To(gomega.BeNumerically(">=", workload.desired), "%s %s updated count", kind, name)
	gomega.Expect(workload.images).NotTo(gomega.BeEmpty(), "%s %s has no container images", kind, name)
	if imageDigest == "" || name == "ovs-ovn-dpdk" {
		return
	}
	matchedDigest := false
	for _, image := range workload.images {
		if strings.Contains(image, imageDigest) {
			matchedDigest = true
			break
		}
	}
	gomega.Expect(matchedDigest).To(gomega.BeTrue(), "%s %s does not reference target digest %s", kind, name, imageDigest)
}

func upgradeE2ESubnetNames(in *operatorv1.KubeOVNInstallation) (string, string) {
	defaultName := upgradeE2EDefaultSubnetName
	joinName := upgradeE2EDefaultJoinName
	if in == nil || in.Spec.Config == nil || in.Spec.Config.Networking == nil {
		return defaultName, joinName
	}
	network := in.Spec.Config.Networking
	if network.Pods != nil && network.Pods.SubnetName != nil && strings.TrimSpace(*network.Pods.SubnetName) != "" {
		defaultName = strings.TrimSpace(*network.Pods.SubnetName)
	}
	if network.Join != nil && network.Join.SubnetName != nil && strings.TrimSpace(*network.Join.SubnetName) != "" {
		joinName = strings.TrimSpace(*network.Join.SubnetName)
	}
	return defaultName, joinName
}

func upgradeE2EMustFetchNetwork(ctx context.Context) upgradeE2ENetworkSnapshot {
	ginkgo.GinkgoHelper()
	snapshot, err := upgradeE2EFetchNetwork(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return snapshot
}

func upgradeE2EFetchNetwork(ctx context.Context) (upgradeE2ENetworkSnapshot, error) {
	result := upgradeE2ENetworkSnapshot{
		subnets: map[string]upgradeE2EObjectState{},
		ips:     map[string]upgradeE2EObjectState{},
	}
	subnets := &unstructured.UnstructuredList{}
	subnets.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "SubnetList"})
	if err := f.Client.List(ctx, subnets); err != nil {
		return result, err
	}
	for i := range subnets.Items {
		obj := &subnets.Items[i]
		raw, err := json.Marshal(obj.Object["spec"])
		if err != nil {
			return result, err
		}
		result.subnets[obj.GetName()] = upgradeE2EObjectState{uid: obj.GetUID(), specRaw: string(raw)}
	}
	ips := &unstructured.UnstructuredList{}
	ips.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "IPList"})
	if err := f.Client.List(ctx, ips); err != nil {
		return result, err
	}
	for i := range ips.Items {
		obj := &ips.Items[i]
		raw, err := json.Marshal(obj.Object["spec"])
		if err != nil {
			return result, err
		}
		result.ips[obj.GetName()] = upgradeE2EObjectState{uid: obj.GetUID(), specRaw: string(raw)}
	}
	return result, nil
}

func upgradeE2ERequireNetworkBaseline(snapshot upgradeE2ENetworkSnapshot, defaultSubnet, joinSubnet string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(snapshot.subnets).To(gomega.HaveKey(defaultSubnet), "default Subnet %q is missing", defaultSubnet)
	gomega.Expect(snapshot.subnets).To(gomega.HaveKey(joinSubnet), "join Subnet %q is missing", joinSubnet)
}

// A Pinger image rollout replaces one Pod per node. Its default IP object
// belongs to that Pod, so check release and reallocation instead of requiring
// the deleted Pod's IP to survive. All other allocations still compare by UID and spec.
func upgradeE2ECompareRolloutNetwork(want, got upgradeE2ENetworkSnapshot, before, after upgradeE2EWorkloadSnapshot) error {
	oldDS, newDS := before.daemonSets[rolloutPingerName], after.daemonSets[rolloutPingerName]
	if maps.Equal(oldDS.images, newDS.images) {
		return upgradeE2ECompareNetwork(want, got)
	}
	if oldDS.uid != newDS.uid {
		return fmt.Errorf("Pinger DaemonSet UID changed from %s to %s", oldDS.uid, newDS.uid)
	}
	want.ips = maps.Clone(want.ips)
	for node, old := range before.pingerPods {
		pod := after.pingerPods[node]
		if pod == nil || !frameworkPodReady(pod) {
			return fmt.Errorf("no Ready Pinger on node %s after upgrade", node)
		}
		if pod.UID == old.UID {
			continue
		}
		subnet, err := upgradeE2EPingerSubnet(want, old)
		if err != nil {
			return err
		}
		replacementSubnet, err := upgradeE2EPingerSubnet(got, pod)
		if err != nil {
			return err
		}
		if subnet != replacementSubnet {
			return fmt.Errorf("Pinger on node %s moved from Subnet %s to %s", node, subnet, replacementSubnet)
		}
		retired := old.Name + "." + old.Namespace
		if _, found := got.ips[retired]; found {
			return fmt.Errorf("retired Pinger IP allocation %s was not released", retired)
		}
		delete(want.ips, retired)
	}
	return upgradeE2ECompareNetwork(want, got)
}

func upgradeE2EPingerSubnet(network upgradeE2ENetworkSnapshot, pod *corev1.Pod) (string, error) {
	name := pod.Name + "." + pod.Namespace
	ip, ok := network.ips[name]
	if !ok {
		return "", fmt.Errorf("Pinger IP allocation %s is missing", name)
	}
	var spec struct{ PodName, Namespace, NodeName, Subnet, IPAddress string }
	if err := json.Unmarshal([]byte(ip.specRaw), &spec); err != nil {
		return "", fmt.Errorf("decode IP %s: %w", name, err)
	}
	addresses, assigned := frameworkPodIPs(pod), strings.Split(spec.IPAddress, ",")
	slices.Sort(addresses)
	slices.Sort(assigned)
	if spec.PodName != pod.Name || spec.Namespace != pod.Namespace || spec.NodeName != pod.Spec.NodeName ||
		spec.Subnet == "" || !slices.Equal(assigned, addresses) {
		return "", fmt.Errorf("IP %s does not match Pinger on node %s with addresses %v: %s", name, pod.Spec.NodeName, addresses, ip.specRaw)
	}
	return spec.Subnet, nil
}

func upgradeE2ECompareNetwork(want, got upgradeE2ENetworkSnapshot) error {
	for name, expected := range want.subnets {
		actual, ok := got.subnets[name]
		if !ok {
			return fmt.Errorf("Subnet %s disappeared", name)
		}
		if err := upgradeE2ECompareObject("Subnet", name, expected, actual); err != nil {
			return err
		}
	}
	for name, expected := range want.ips {
		actual, ok := got.ips[name]
		if !ok {
			return fmt.Errorf("IP allocation %s disappeared", name)
		}
		if err := upgradeE2ECompareObject("IP", name, expected, actual); err != nil {
			return err
		}
	}
	return nil
}

func upgradeE2ECompareObject(kind, name string, expected, actual upgradeE2EObjectState) error {
	if expected.uid != actual.uid {
		return fmt.Errorf("%s %s UID changed from %s to %s", kind, name, expected.uid, actual.uid)
	}
	if expected.specRaw != actual.specRaw {
		return fmt.Errorf("%s %s spec changed during upgrade", kind, name)
	}
	return nil
}

func upgradeE2EFetchSubnetCRD(ctx context.Context) (*apiextensionsv1.CustomResourceDefinition, error) {
	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := f.Client.Get(ctx, client.ObjectKey{Name: upgradeE2ESubnetCRDName}, crd); err != nil {
		return nil, err
	}
	return crd, nil
}

func upgradeE2ERemoveSubnetShortName(ctx context.Context) {
	ginkgo.GinkgoHelper()
	crd, err := upgradeE2EFetchSubnetCRD(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, crd.Spec.Names.ShortNames).To(gomega.ContainElement(upgradeE2ESubnetShortName))
	crd = crd.DeepCopy()
	crd.Spec.Names.ShortNames = slices.DeleteFunc(crd.Spec.Names.ShortNames, func(value string) bool {
		return value == upgradeE2ESubnetShortName
	})
	gomega.ExpectWithOffset(1, f.Client.Update(ctx, crd)).To(gomega.Succeed())
}

func upgradeE2ERestoreSubnetShortName(ctx context.Context) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		crd, err := upgradeE2EFetchSubnetCRD(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if slices.Contains(crd.Spec.Names.ShortNames, upgradeE2ESubnetShortName) {
			return
		}
		crd = crd.DeepCopy()
		crd.Spec.Names.ShortNames = append(crd.Spec.Names.ShortNames, upgradeE2ESubnetShortName)
		g.Expect(f.Client.Update(ctx, crd)).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func upgradeE2EFinalizeSubnetShortName(ctx context.Context) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		crd, err := upgradeE2EFetchSubnetCRD(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(crd.Spec.Names.ShortNames).To(gomega.ContainElement(upgradeE2ESubnetShortName))
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func upgradeE2EObservePausedConfig(ctx context.Context, baselineRevision int64, baselineHash, key, value string) (upgradeE2EPausedConfigOutcome, error) {
	current, err := upgradeE2EFetchInstallation(ctx)
	if err != nil {
		return upgradeE2EConfigPending, err
	}
	if current.Status.ObservedGeneration == nil || *current.Status.ObservedGeneration != current.Generation {
		return upgradeE2EConfigPending, nil
	}
	deployment, err := upgradeE2EFetchDeployment(ctx, upgradeE2EOperandNamespace(current), "kube-ovn-controller")
	if err != nil {
		return upgradeE2EConfigPending, err
	}
	appliedMarker := deployment.Spec.Template.Annotations[key] == value
	hashChanged := upgradeE2EDerefString(current.Status.AppliedConfigHash) != baselineHash
	revisionChanged := upgradeE2EDerefInt64(current.Status.AppliedRevision) > baselineRevision
	if appliedMarker && hashChanged && revisionChanged {
		return upgradeE2EConfigApplied, nil
	}
	deferred := current.Status.Upgrade != nil && strings.Contains(upgradeE2EDerefString(current.Status.Upgrade.Message), "Deferring spec.config")
	if !appliedMarker && !hashChanged && !revisionChanged && deferred {
		return upgradeE2EConfigDeferred, nil
	}
	return upgradeE2EConfigPending, nil
}

func upgradeE2EOperandNamespace(in *operatorv1.KubeOVNInstallation) string {
	if in != nil && in.Spec.Config != nil && in.Spec.Config.Namespace != nil {
		return strings.TrimSpace(*in.Spec.Config.Namespace)
	}
	return ""
}

func upgradeE2EQuietWindow() time.Duration {
	window := 3 * poll
	if window < 4*time.Second {
		window = 4 * time.Second
	}
	if window > 10*time.Second {
		window = 10 * time.Second
	}
	if timeout > 0 && window >= timeout/2 {
		window = timeout / 3
	}
	if window < 100*time.Millisecond {
		window = 100 * time.Millisecond
	}
	return window
}

func upgradeE2EDerefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func upgradeE2EDerefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}
