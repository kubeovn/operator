//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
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
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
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
	targetImage     string
	targetVersion   string
	versionChanged  bool
	templateChanges []string
	installation    *operatorv1.KubeOVNInstallation
	operator        upgradeE2EOperatorState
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
	template           *corev1.PodTemplateSpec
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

var _ = ginkgo.Describe("Kube-OVN Operator upgrades and configuration reconciliation", ginkgo.Label("upgrade"), ginkgo.Ordered, ginkgo.Serial, func() {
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

		source := upgradeE2EDerefString(baseline.Status.CurrentVersion)
		versionChanged, err := upgradeE2EVersionChange(source, expected.targetVersion)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		expected.versionChanged = versionChanged
		upgradeE2ERequireSafeRollback(baseline, versionChanged)
		if changes := frameworkEnvOrDefault("E2E_EXPECTED_TEMPLATE_CHANGES", ""); changes != "" {
			gomega.Expect(source).To(gomega.Equal(expected.targetVersion), "E2E_EXPECTED_TEMPLATE_CHANGES requires the same Kube-OVN tag")
			for raw := range strings.SplitSeq(changes, ",") {
				name := strings.TrimSpace(raw)
				gomega.Expect(baseline.Status.Components).To(gomega.ContainElement(gomega.HaveField("Name", name)), "unknown workload %q in E2E_EXPECTED_TEMPLATE_CHANGES", name)
				gomega.Expect(expected.templateChanges).NotTo(gomega.ContainElement(name), "duplicate workload %q in E2E_EXPECTED_TEMPLATE_CHANGES", name)
				expected.templateChanges = append(expected.templateChanges, name)
			}
		} else if !versionChanged && source != expected.targetVersion {
			// Changing the suffix rolls every managed image even with upgrades paused.
			for _, component := range baseline.Status.Components {
				expected.templateChanges = append(expected.templateChanges, component.Name)
			}
		}
		// Keep the same non-operand Pods and Service through every transition.
		verifyNetwork = networkStartRetentionCheck(ctx, baseline)
	})

	ginkgo.It("rolls only OVS for a CPU request change while version upgrades are paused", func(ctx ginkgo.SpecContext) {
		baseline := expected.installation
		_, original := frameworkAssertReconciliationReady(ctx, baseline)
		namespace := operandNamespace(ctx)
		beforeWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		upgradeE2ERequireBaselineWorkloads(beforeWorkloads)
		upgradeE2ERequireCentralCount(baseline, beforeWorkloads)
		version := upgradeE2EDerefString(baseline.Status.CurrentVersion)
		upgradeE2ERequireCompleteTarget(baseline, version)
		// Lower the request to avoid introducing a new scheduling constraint.
		beforeCPU := upgradeE2EOVSCPU(beforeWorkloads, "ovs-ovn")
		targetCPU := beforeCPU / 2
		if beforeCPU == 0 {
			targetCPU = 1
		}
		marker := fmt.Sprintf("%dm", targetCPU)
		affected := []string{"ovs-ovn"}
		if _, ok := beforeWorkloads.daemonSets["ovs-ovn-dpdk"]; ok {
			_, overridden, err := unstructured.NestedFieldNoCopy(original.Object, "spec", "config", "ovsOvn", "dpdkHybrid", "resources", "requests", "cpu")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			if !overridden && upgradeE2EOVSCPU(beforeWorkloads, "ovs-ovn-dpdk") != targetCPU {
				affected = append(affected, "ovs-ovn-dpdk")
			}
		}

		beforeConfigHash := upgradeE2EDerefString(baseline.Status.AppliedConfigHash)
		gomega.Expect(beforeConfigHash).NotTo(gomega.BeEmpty())
		beforeRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
		gomega.Expect(beforeRevision).To(gomega.BeNumerically(">", 0))

		restore := func(ctx context.Context) {
			upgradeE2ERestoreConfigField(ctx, original, marker, "ovsOvn", "resources", "requests", "cpu")
		}
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			restore(cleanupCtx)
			upgradeE2EEnsurePaused(cleanupCtx, false)
			waitReady(cleanupCtx)
		})

		ginkgo.By("pausing version upgrades and changing the OVS CPU request")
		upgradeE2ESetPaused(ctx, true)
		patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"ovsOvn":{"resources":{"requests":{"cpu":%q}}}}}}`, marker))

		updated := waitReady(ctx)
		gomega.Expect(upgradeE2EPausedValue(updated)).To(gomega.BeTrue())
		upgradeE2ERequireCompleteTarget(updated, version)
		gomega.Expect(upgradeE2EDerefInt64(updated.Status.AppliedRevision)).To(gomega.BeNumerically(">", beforeRevision))
		gomega.Expect(upgradeE2EDerefString(updated.Status.AppliedConfigHash)).NotTo(gomega.Equal(beforeConfigHash))
		gomega.Expect(updated.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))

		updatedWorkloads := upgradeE2EWaitOVSRollout(ctx, namespace, baseline.UID, beforeWorkloads, affected)
		for _, name := range affected {
			gomega.Expect(upgradeE2EOVSCPU(updatedWorkloads, name)).To(gomega.Equal(targetCPU), "%s CPU request", name)
		}
		verifyNetwork(ctx, updated)

		ginkgo.By("restoring the original configuration and clearing the release pause")
		restore(ctx)
		restored := waitReady(ctx)
		gomega.Expect(upgradeE2EPausedValue(restored)).To(gomega.BeTrue())
		gomega.Expect(restored.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
		gomega.Expect(upgradeE2EDerefString(restored.Status.AppliedConfigHash)).To(gomega.Equal(beforeConfigHash))
		upgradeE2ERequireCompleteTarget(restored, version)
		restoredWorkloads := upgradeE2EWaitOVSRollout(ctx, namespace, baseline.UID, updatedWorkloads, affected)
		for _, name := range affected {
			gomega.Expect(restoredWorkloads.daemonSets[name].template).To(gomega.Equal(beforeWorkloads.daemonSets[name].template), "%s template was not restored", name)
		}

		upgradeE2ESetPaused(ctx, false)
		final := waitReady(ctx)
		gomega.Expect(upgradeE2EPausedValue(final)).To(gomega.BeFalse())
		upgradeE2ERequireCondition(final, "Degraded", metav1.ConditionFalse, "")
		gomega.Expect(final.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
		verifyNetwork(ctx, final)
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
		gomega.Expect(baselineOperatorVersion).NotTo(gomega.BeEmpty())
		baselineRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
		baselineConfigHash := upgradeE2EDerefString(baseline.Status.AppliedConfigHash)

		_, original := frameworkAssertReconciliationReady(ctx, baseline)
		marker := upgradeE2EAnnotationMarker("release-target", baseline.UID)
		annotationPatched := false
		mainSucceeded := false

		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()

			// A failed rollout may already have changed operands even while
			// currentVersion still reports the previous release. Preserve the
			// target image and pause state for inspection.
			if annotationPatched {
				upgradeE2ERestoreConfigField(cleanupCtx, original, marker, "controller", "podAnnotations", upgradeE2EAnnotationKey)
			}
			if mainSucceeded {
				waitReady(cleanupCtx)
			}
		})

		ginkgo.By("pausing updates and replacing the Operator image through the management Deployment")
		upgradeE2ESetPaused(ctx, true)
		upgradeE2ESetOperatorImage(ctx, expected.targetImage)

		if expected.versionChanged {
			observed := upgradeE2EWaitPausedRelease(ctx, expected.targetVersion)
			ginkgo.By("verifying the staged release keeps the applied version, configuration and running Pods")
			gomega.Expect(upgradeE2EDerefString(observed.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefInt64(observed.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
			gomega.Expect(upgradeE2EDerefString(observed.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
			upgradeE2ERequireCondition(observed, "Available", metav1.ConditionTrue, "")
			upgradeE2ERequireCondition(observed, "Progressing", metav1.ConditionFalse, "")
			upgradeE2ERequireCondition(observed, "Upgradeable", metav1.ConditionFalse, "")

			stagedWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
			upgradeE2EExpectWorkloadIdentity(baselineWorkloads, stagedWorkloads)
			stagedNetwork := upgradeE2EMustFetchNetwork(ctx)
			gomega.Expect(upgradeE2ECompareNetwork(baselineNetwork, stagedNetwork)).To(gomega.Succeed())

			ginkgo.By("checking that a controlled CRD drift is not written back while the release is paused")
			upgradeE2ERemoveSubnetShortName(ctx)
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
			// The old leader can already have reported Ready for the paused generation.
			var targetOperator string
			gomega.Eventually(func(g gomega.Gomega) {
				current, err := upgradeE2EFetchInstallation(ctx)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				targetOperator = upgradeE2EDerefString(current.Status.OperatorVersion)
				g.Expect(targetOperator).NotTo(gomega.BeEmpty())
				g.Expect(upgradeE2EDerefString(current.Status.DesiredVersion)).To(gomega.Equal(expected.targetVersion))
				if baselineVersion == expected.targetVersion {
					g.Expect(targetOperator).NotTo(gomega.Equal(baselineOperatorVersion), "the target Operator must publish a different operatorVersion")
				}
			}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
			ginkgo.By("verifying the new Operator repairs drift without a version upgrade")
			upgradeE2ERemoveSubnetShortName(ctx)
			upgradeE2EFinalizeSubnetShortName(ctx)
			observed := waitReady(ctx)
			upgradeE2ERequireSameRelease(observed, baseline, targetOperator, expected.targetVersion)
			// A suffix change already committed a revision before the configuration edit.
			baselineRevision = upgradeE2EDerefInt64(observed.Status.AppliedRevision)
			workloads := upgradeE2EWaitTemplateRollout(ctx, namespace, baseline.UID, baselineWorkloads, expected.templateChanges)
			upgradeE2EAssertConvergedWorkloads(workloads, expected.targetVersion, observed.Status.Reconciliation)
			upgradeE2EWaitRolloutNetwork(ctx, baselineNetwork, baselineWorkloads, workloads)
		}

		ginkgo.By("submitting the latest configuration while version upgrades are paused")
		annotationPatched = true
		upgradeE2ESetControllerAnnotation(ctx, marker)

		if expected.versionChanged {
			checkpoint := upgradeE2EWaitPausedRelease(ctx, expected.targetVersion)
			gomega.Expect(upgradeE2EDerefString(checkpoint.Status.CurrentVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefInt64(checkpoint.Status.AppliedRevision)).To(gomega.Equal(baselineRevision))
			gomega.Expect(upgradeE2EDerefString(checkpoint.Status.AppliedConfigHash)).To(gomega.Equal(baselineConfigHash))
			controller, err := upgradeE2EFetchDeployment(ctx, namespace, "kube-ovn-controller")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(controller.Spec.Template.Annotations).NotTo(gomega.HaveKeyWithValue(upgradeE2EAnnotationKey, marker))
			upgradeE2EExpectWorkloadIdentity(baselineWorkloads, upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID))
		} else {
			updated := waitReady(ctx)
			gomega.Expect(updated.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
			gomega.Expect(upgradeE2EDerefString(updated.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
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

		finalWorkloads := upgradeE2EWaitWorkloads(ctx, namespace, baseline.UID, func(after upgradeE2EWorkloadSnapshot) error {
			return upgradeE2ECheckDaemonSetRollout(baselineWorkloads, after)
		})
		reconciliation, _ := frameworkAssertReconciliationReady(ctx, final)
		if expected.versionChanged {
			upgradeE2ERequireCompletedUpgrade(final)
			gomega.Expect(upgradeE2EDerefString(final.Status.Upgrade.FromVersion)).To(gomega.Equal(baselineVersion))
			gomega.Expect(upgradeE2EDerefString(final.Status.Upgrade.ToVersion)).To(gomega.Equal(expected.targetVersion))
			minimum, err := utilversion.ParseSemantic(reconciliation.Applied.Bundle.UpgradeFrom)
			gomega.Expect(err).NotTo(gomega.HaveOccurred(), "the applied bundle must record the minimum upgrade version")
			source, err := utilversion.ParseSemantic(baselineVersion)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(slices.Compare(source.Components(), minimum.Components())).To(gomega.BeNumerically(">=", 0), "upgraded from %s below the minimum %s", source, minimum)
		} else {
			gomega.Expect(final.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
		}
		upgradeE2EAssertConvergedWorkloads(finalWorkloads, expected.targetVersion, final.Status.Reconciliation)
		upgradeE2EFinalizeSubnetShortName(ctx)

		upgradeE2EWaitRolloutNetwork(ctx, baselineNetwork, baselineWorkloads, finalWorkloads)
		verifyNetwork(ctx, final)

		finalRevision := upgradeE2EDerefInt64(final.Status.AppliedRevision)
		gomega.Consistently(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefString(current.Status.DesiredVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(finalRevision))
			g.Expect(current.Status.Upgrade).To(gomega.Equal(final.Status.Upgrade))
			currentWorkloads, fetchErr := upgradeE2EFetchWorkloads(ctx, namespace, baseline.UID)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareWorkloadIdentity(finalWorkloads, currentWorkloads)).To(gomega.Succeed())
		}).WithContext(ctx).WithTimeout(upgradeE2EQuietWindow()).WithPolling(poll).Should(gomega.Succeed())

		mainSucceeded = true
	})

	ginkgo.It("keeps the upgrade history and running Pods stable across an Operator restart", func(ctx ginkgo.SpecContext) {
		baseline := waitReady(ctx).DeepCopy()
		namespace := operandNamespace(ctx)
		upgradeE2ERequireCompleteTarget(baseline, expected.targetVersion)
		if expected.versionChanged {
			upgradeE2ERequireCompletedUpgrade(baseline)
		}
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

		// The Installation can still report Ready from before the restart.
		ginkgo.By("waiting for the replacement Operator to repair fresh Subnet CRD drift")
		upgradeE2ERemoveSubnetShortName(ctx)
		upgradeE2EFinalizeSubnetShortName(ctx)
		reconciled := waitReady(ctx)
		verifyNetwork(ctx, reconciled)
		upgradeE2ERequireCompleteTarget(reconciled, expected.targetVersion)
		gomega.Expect(upgradeE2EDerefInt64(reconciled.Status.AppliedRevision)).To(gomega.Equal(revision))
		gomega.Expect(reconciled.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))

		gomega.Consistently(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2EDerefString(current.Status.CurrentVersion)).To(gomega.Equal(expected.targetVersion))
			g.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(revision))
			g.Expect(current.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
			currentWorkloads, fetchErr := upgradeE2EFetchWorkloads(ctx, namespace, baseline.UID)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareWorkloadIdentity(baselineWorkloads, currentWorkloads)).To(gomega.Succeed(),
				"a new Operator leader must not replay the completed update")
			currentNetwork, networkErr := upgradeE2EFetchNetwork(ctx)
			g.Expect(networkErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2ECompareNetwork(baselineNetwork, currentNetwork)).To(gomega.Succeed())
		}).WithContext(ctx).WithTimeout(upgradeE2EQuietWindow()).WithPolling(poll).Should(gomega.Succeed())
	})

	ginkgo.It("keeps the committed component version when switching back to the earlier Operator", func(ctx ginkgo.SpecContext) {
		baseline := waitReady(ctx).DeepCopy()
		namespace := operandNamespace(ctx)
		upgradeE2ERequireManagedUnpaused(baseline)
		upgradeE2ERequireCompleteTarget(baseline, expected.targetVersion)
		baselineWorkloads := upgradeE2EMustFetchWorkloads(ctx, namespace, baseline.UID)
		baselineNetwork := upgradeE2EMustFetchNetwork(ctx)
		baselineRevision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)

		sourceVersion := upgradeE2EDerefString(expected.installation.Status.CurrentVersion)
		sourceOperator := upgradeE2EDerefString(expected.installation.Status.OperatorVersion)
		targetOperator := upgradeE2EDerefString(baseline.Status.OperatorVersion)
		checkReady := func(ctx context.Context, operatorVersion, tag string) {
			// A Deployment rollout can finish while Ready still belongs to the old leader.
			gomega.Eventually(func(g gomega.Gomega) {
				current, err := upgradeE2EFetchInstallation(ctx)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(upgradeE2EDerefString(current.Status.OperatorVersion)).To(gomega.Equal(operatorVersion))
				g.Expect(upgradeE2EDerefString(current.Status.DesiredVersion)).To(gomega.Equal(tag))
			}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
			current := waitReady(ctx)
			upgradeE2ERequireManagedUnpaused(current)
			upgradeE2ERequireSameRelease(current, baseline, operatorVersion, tag)
			workloads := upgradeE2EWaitTemplateRollout(ctx, namespace, baseline.UID, baselineWorkloads, expected.templateChanges)
			upgradeE2EAssertConvergedWorkloads(workloads, tag, current.Status.Reconciliation)
			network := upgradeE2EWaitRolloutNetwork(ctx, baselineNetwork, baselineWorkloads, workloads)
			verifyNetwork(ctx, current)
			// Compare the next rollout against the Pods and allocations it replaces.
			baseline, baselineWorkloads, baselineNetwork = current, workloads, network
		}

		upgradeE2ERequireSafeRollback(installation(ctx), expected.versionChanged)
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			ginkgo.By("restoring the target Operator and checking the committed release")
			upgradeE2ESetOperatorImage(cleanupCtx, expected.targetImage)
			upgradeE2EEnsurePaused(cleanupCtx, false)
			checkReady(cleanupCtx, targetOperator, expected.targetVersion)
		})

		ginkgo.By("starting the earlier Operator against the committed release")
		upgradeE2ESetOperatorImage(ctx, expected.operator.image)
		if !expected.versionChanged {
			checkReady(ctx, sourceOperator, sourceVersion)
			return
		}

		ginkgo.By("checking that the earlier Operator refuses to downgrade the components")
		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := upgradeE2EFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(upgradeE2EDerefString(current.Status.OperatorVersion)).To(gomega.Equal(sourceOperator))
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

func upgradeE2ERequireSameRelease(current, baseline *operatorv1.KubeOVNInstallation, operatorVersion, tag string) {
	ginkgo.GinkgoHelper()
	upgradeE2ERequireCompleteTarget(current, tag)
	gomega.Expect(current.UID).To(gomega.Equal(baseline.UID))
	gomega.Expect(upgradeE2EDerefString(current.Status.OperatorVersion)).To(gomega.Equal(operatorVersion))
	revision := upgradeE2EDerefInt64(baseline.Status.AppliedRevision)
	if tag != upgradeE2EDerefString(baseline.Status.CurrentVersion) {
		revision++
	}
	gomega.Expect(upgradeE2EDerefInt64(current.Status.AppliedRevision)).To(gomega.Equal(revision))
	gomega.Expect(current.Status.AppliedConfigHash).To(gomega.Equal(baseline.Status.AppliedConfigHash))
	gomega.Expect(current.Status.Upgrade).To(gomega.Equal(baseline.Status.Upgrade))
}

func upgradeE2ERequireSafeRollback(in *operatorv1.KubeOVNInstallation, versionChanged bool) {
	ginkgo.GinkgoHelper()
	if policy := in.Spec.Upgrade; versionChanged && policy != nil && policy.AllowDowngrade != nil {
		gomega.Expect(*policy.AllowDowngrade).To(gomega.BeFalse(), "the downgrade rejection test requires spec.upgrade.allowDowngrade to be false or unset")
	}
}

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
	direction := slices.Compare(to.Components(), from.Components())
	if direction < 0 {
		return false, fmt.Errorf("target component version %q is below installed version %q", target, source)
	}
	return direction > 0, nil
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

func upgradeE2EWaitPausedRelease(ctx context.Context, targetVersion string) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	var observed *operatorv1.KubeOVNInstallation
	gomega.Eventually(func(g gomega.Gomega) {
		current, err := upgradeE2EFetchInstallation(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
		g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
		g.Expect(upgradeE2EDerefString(current.Status.DesiredVersion)).To(gomega.Equal(targetVersion))
		g.Expect(upgradeE2EPausedRelease(current)).To(gomega.BeTrue())
		observed = current
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return observed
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

func upgradeE2ERestoreConfigField(ctx context.Context, baseline *unstructured.Unstructured, marker string, field ...string) {
	ginkgo.GinkgoHelper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(operatorv1.GroupVersion.WithKind("KubeOVNInstallation"))
		if err := f.Client.Get(ctx, client.ObjectKeyFromObject(baseline), current); err != nil {
			return err
		}
		if current.GetUID() != baseline.GetUID() {
			return fmt.Errorf("installation changed from UID %s to %s", baseline.GetUID(), current.GetUID())
		}
		base := current.DeepCopy()
		changed, err := upgradeE2ERestoreConfigValue(current, baseline, marker, field...)
		if err != nil || !changed {
			return err
		}
		return f.Client.Patch(ctx, current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
}

func upgradeE2ERestoreConfigValue(current, baseline *unstructured.Unstructured, marker string, field ...string) (bool, error) {
	path := append([]string{"spec", "config"}, field...)
	value, _, err := unstructured.NestedFieldNoCopy(current.Object, path...)
	if err != nil || value != marker {
		return false, err
	}
	if original, found, err := unstructured.NestedFieldNoCopy(baseline.Object, path...); err != nil {
		return false, err
	} else if found {
		return true, unstructured.SetNestedField(current.Object, original, path...)
	}
	// Remove only parents created by the test. Explicit empty maps affect
	// the config hash, and an unrelated edit can add fields during rollout.
	unstructured.RemoveNestedField(current.Object, path...)
	for n := len(path) - 1; n > 2; n-- {
		if _, found, err := unstructured.NestedFieldNoCopy(baseline.Object, path[:n]...); err != nil || found {
			return true, err
		}
		parent, _, err := unstructured.NestedMap(current.Object, path[:n]...)
		if err != nil || len(parent) > 0 {
			return true, err
		}
		unstructured.RemoveNestedField(current.Object, path[:n]...)
	}
	return true, nil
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
			template:           &deployment.Spec.Template,
			images:             upgradeE2EContainerImages(&deployment.Spec.Template.Spec),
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
			template:           &daemonSet.Spec.Template,
			images:             upgradeE2EContainerImages(&daemonSet.Spec.Template.Spec),
			podUIDs:            podUIDs,
			desired:            daemonSet.Status.DesiredNumberScheduled,
			updated:            daemonSet.Status.UpdatedNumberScheduled,
			ready:              daemonSet.Status.NumberReady,
		}
	}
	return result, nil
}

func upgradeE2EContainerImages(spec *corev1.PodSpec) map[string]string {
	images := make(map[string]string, len(spec.InitContainers)+len(spec.Containers))
	for _, container := range spec.InitContainers {
		images["init/"+container.Name] = container.Image
	}
	for _, container := range spec.Containers {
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

func upgradeE2EOVSCPU(snapshot upgradeE2EWorkloadSnapshot, name string) int64 {
	ginkgo.GinkgoHelper()
	workload, ok := snapshot.daemonSets[name]
	gomega.Expect(ok).To(gomega.BeTrue(), "missing DaemonSet %s", name)
	container, found := upgradeE2EContainerByName(workload.template.Spec.Containers, "openvswitch")
	gomega.Expect(found).To(gomega.BeTrue(), "%s has no openvswitch container", name)
	return container.Resources.Requests.Cpu().MilliValue()
}

func upgradeE2EWaitOVSRollout(ctx context.Context, namespace string, uid types.UID, before upgradeE2EWorkloadSnapshot, affected []string) upgradeE2EWorkloadSnapshot {
	ginkgo.GinkgoHelper()
	after := upgradeE2EWaitTemplateRollout(ctx, namespace, uid, before, affected)
	upgradeE2EExpectWorkloadImages(before, after)
	return after
}

var errUpgradeE2ERolloutPending = errors.New("rollout pending")

// Only retry asynchronous Pod and IP cleanup. API failures and changes to
// unrelated workloads or allocations must fail even if the next sample recovers.
func upgradeE2EWaitRollout(ctx context.Context, check func(context.Context) error) error {
	var pending error
	err := wait.PollUntilContextTimeout(ctx, poll, timeout, true, func(ctx context.Context) (bool, error) {
		err := check(ctx)
		if errors.Is(err, errUpgradeE2ERolloutPending) {
			pending = err
			return false, nil
		}
		return err == nil, err
	})
	if wait.Interrupted(err) && pending != nil {
		return fmt.Errorf("%w: %w", err, pending)
	}
	return err
}

func upgradeE2EWaitTemplateRollout(ctx context.Context, namespace string, uid types.UID, before upgradeE2EWorkloadSnapshot, affected []string) upgradeE2EWorkloadSnapshot {
	ginkgo.GinkgoHelper()
	return upgradeE2EWaitWorkloads(ctx, namespace, uid, func(after upgradeE2EWorkloadSnapshot) error {
		return upgradeE2ECompareTemplateChanges(before, after, affected)
	})
}

func upgradeE2EWaitWorkloads(ctx context.Context, namespace string, uid types.UID, check func(upgradeE2EWorkloadSnapshot) error) upgradeE2EWorkloadSnapshot {
	ginkgo.GinkgoHelper()
	var after upgradeE2EWorkloadSnapshot
	err := upgradeE2EWaitRollout(ctx, func(ctx context.Context) error {
		var err error
		after, err = upgradeE2EFetchWorkloads(ctx, namespace, uid)
		if err != nil {
			return err
		}
		return check(after)
	})
	gomega.Expect(err).To(gomega.Succeed())
	return after
}

// A forward upgrade may change the set of workloads. Wait for the existing
// DaemonSets that changed images before sampling one Pinger Pod per node.
func upgradeE2ECheckDaemonSetRollout(before, after upgradeE2EWorkloadSnapshot) error {
	for name, current := range after.daemonSets {
		previous, ok := before.daemonSets[name]
		if !ok || maps.Equal(previous.images, current.images) {
			continue
		}
		if err := upgradeE2ECheckReplacedPods(name, previous, current); err != nil {
			return err
		}
	}
	return nil
}

// With maxSurge a Ready workload may still have old Pods.
func upgradeE2ECheckReplacedPods(name string, previous, current upgradeE2EWorkload) error {
	if len(current.podUIDs) != int(current.desired) {
		return fmt.Errorf("%w: %s has %d active Pods, want %d", errUpgradeE2ERolloutPending, name, len(current.podUIDs), current.desired)
	}
	for _, uid := range previous.podUIDs {
		if slices.Contains(current.podUIDs, uid) {
			return fmt.Errorf("%w: %s retained Pod %s from the previous template", errUpgradeE2ERolloutPending, name, uid)
		}
	}
	return nil
}

func upgradeE2EExpectWorkloadIdentity(want, got upgradeE2EWorkloadSnapshot) {
	ginkgo.GinkgoHelper()
	gomega.ExpectWithOffset(1, upgradeE2ECompareWorkloadIdentity(want, got)).To(gomega.Succeed())
}

func upgradeE2ECompareTemplateChanges(before, after upgradeE2EWorkloadSnapshot, expected []string) error {
	var changed []string
	var pending error
	check := func(old, updated map[string]upgradeE2EWorkload) error {
		if len(updated) != len(old) {
			return fmt.Errorf("managed workload count changed from %d to %d", len(old), len(updated))
		}
		for name, previous := range old {
			current, ok := updated[name]
			if !ok {
				return fmt.Errorf("managed workload %s disappeared", name)
			}
			if !slices.Contains(expected, name) {
				if err := upgradeE2ECompareWorkload(name, previous, current); err != nil {
					return err
				}
				continue
			}
			changed = append(changed, name)
			if current.uid != previous.uid {
				return fmt.Errorf("%s was recreated", name)
			}
			if current.generation <= previous.generation || reflect.DeepEqual(current.template, previous.template) {
				return fmt.Errorf("%s template did not change in a new generation", name)
			}
			if err := upgradeE2ECheckReplacedPods(name, previous, current); err != nil {
				pending = err
			}
		}
		return nil
	}
	if err := check(before.deployments, after.deployments); err != nil {
		return err
	}
	if err := check(before.daemonSets, after.daemonSets); err != nil {
		return err
	}
	slices.Sort(changed)
	if !slices.Equal(changed, slices.Sorted(slices.Values(expected))) {
		return fmt.Errorf("template changes for %v, expected %v", changed, expected)
	}
	return pending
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
	if !reflect.DeepEqual(expected.template, actual.template) {
		return fmt.Errorf("%s Pod template changed", name)
	}
	if !reflect.DeepEqual(expected.images, actual.images) {
		return fmt.Errorf("%s container images changed", name)
	}
	if !slices.Equal(expected.podUIDs, actual.podUIDs) {
		return fmt.Errorf("%s Pod UIDs changed", name)
	}
	return nil
}

func upgradeE2EAssertConvergedWorkloads(snapshot upgradeE2EWorkloadSnapshot, targetVersion string, record *operatorv1.ReconciliationStatus) {
	ginkgo.GinkgoHelper()
	gomega.Expect(record).NotTo(gomega.BeNil())
	gomega.Expect(record.Applied).NotTo(gomega.BeNil())
	registry, found, err := unstructured.NestedString(record.Applied.Config, "image", "registry")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(found).To(gomega.BeTrue())
	repository, found, err := unstructured.NestedString(record.Applied.Config, "image", "repositories", "kubeovn")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(found).To(gomega.BeTrue())
	targetImage := registry + "/" + repository + ":" + targetVersion
	// The live list is filtered by controller owner. Drive verification from
	// inventory so a missing or orphaned workload cannot silently drop out.
	live := make(map[string]upgradeE2EWorkload, len(snapshot.deployments)+len(snapshot.daemonSets))
	for name, workload := range snapshot.deployments {
		live[model.Key("Deployment", record.Namespace, name)] = workload
	}
	for name, workload := range snapshot.daemonSets {
		live[model.Key("DaemonSet", record.Namespace, name)] = workload
	}
	gomega.Expect(live).NotTo(gomega.BeEmpty(), "no Installation-owned workloads found")
	for key, entry := range record.Inventory {
		if entry.Kind != "Deployment" && entry.Kind != "DaemonSet" {
			continue
		}
		gomega.Expect(key).To(gomega.Equal(model.Key(entry.Kind, entry.Namespace, entry.Name)), "inventory key and identity differ")
		workload, ok := live[key]
		gomega.Expect(ok).To(gomega.BeTrue(), "%s is missing or no longer owned by this Installation", key)
		image := targetImage
		if entry.Kind == "DaemonSet" && entry.Name == "ovs-ovn-dpdk" {
			image += "-dpdk-x86"
		}
		upgradeE2ERequireConvergedWorkload(key, workload, targetVersion, image, entry)
		delete(live, key)
	}
	gomega.Expect(slices.Sorted(maps.Keys(live))).To(gomega.BeEmpty(), "owned workloads missing from inventory")
}

func upgradeE2ERequireConvergedWorkload(key string, workload upgradeE2EWorkload, targetVersion, image string, entry operatorv1.InventoryEntry) {
	ginkgo.GinkgoHelper()
	gomega.Expect(workload.uid).To(gomega.Equal(entry.UID), "%s inventory UID", key)
	gomega.Expect(workload.version).To(gomega.Equal(targetVersion), "%s version label", key)
	gomega.Expect(workload.observedGeneration).To(gomega.Equal(workload.generation), "%s observation", key)
	gomega.Expect(workload.desired).To(gomega.BeNumerically(">", 0), "%s desired count", key)
	gomega.Expect(workload.ready).To(gomega.BeNumerically(">=", workload.desired), "%s ready count", key)
	gomega.Expect(workload.updated).To(gomega.BeNumerically(">=", workload.desired), "%s updated count", key)

	// Admission can inject containers into the live template. The submitted
	// template identifies which init and regular containers the Operator owns.
	var managed struct {
		Spec struct {
			Template corev1.PodTemplateSpec `json:"template"`
		} `json:"spec"`
	}
	gomega.Expect(journal.Unpack(entry.Managed, &managed)).To(gomega.Succeed(), "%s inventory template", key)
	gomega.Expect(managed.Spec.Template.Spec.Containers).NotTo(gomega.BeEmpty(), "%s has no managed containers", key)
	for name := range upgradeE2EContainerImages(&managed.Spec.Template.Spec) {
		gomega.Expect(workload.images[name]).To(gomega.Equal(image), "%s container %s", key, name)
	}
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

func upgradeE2EWaitRolloutNetwork(ctx context.Context, want upgradeE2ENetworkSnapshot, before, after upgradeE2EWorkloadSnapshot) upgradeE2ENetworkSnapshot {
	ginkgo.GinkgoHelper()
	var got upgradeE2ENetworkSnapshot
	err := upgradeE2EWaitRollout(ctx, func(ctx context.Context) error {
		var err error
		got, err = upgradeE2EFetchNetwork(ctx)
		if err != nil {
			return err
		}
		return upgradeE2ECompareRolloutNetwork(want, got, before, after)
	})
	gomega.Expect(err).To(gomega.Succeed(), "upgrade must preserve Subnets and allocations for surviving endpoints")
	return got
}

// A Pinger template rollout replaces one Pod per node. Its default IP object
// belongs to that Pod, so check release and reallocation instead of requiring
// the deleted Pod's IP to survive. All other allocations still compare by UID and spec.
func upgradeE2ECompareRolloutNetwork(want, got upgradeE2ENetworkSnapshot, before, after upgradeE2EWorkloadSnapshot) error {
	oldDS, newDS := before.daemonSets[rolloutPingerName], after.daemonSets[rolloutPingerName]
	if maps.Equal(oldDS.images, newDS.images) && reflect.DeepEqual(oldDS.template, newDS.template) {
		return upgradeE2ECompareNetwork(want, got)
	}
	if oldDS.uid != newDS.uid {
		return fmt.Errorf("Pinger DaemonSet UID changed from %s to %s", oldDS.uid, newDS.uid)
	}
	var pending error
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
			pending = fmt.Errorf("%w: retired Pinger IP allocation %s was not released", errUpgradeE2ERolloutPending, retired)
		}
		delete(want.ips, retired)
	}
	if err := upgradeE2ECompareNetwork(want, got); err != nil {
		return err
	}
	return pending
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
	ginkgo.DeferCleanup(upgradeE2ERestoreSubnetShortName, ginkgo.NodeTimeout(timeout))
	gomega.ExpectWithOffset(1, f.Client.Update(ctx, crd)).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, crd.Spec.Names.ShortNames).NotTo(gomega.ContainElement(upgradeE2ESubnetShortName))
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
