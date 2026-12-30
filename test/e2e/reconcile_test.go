//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8slabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/config"
)

const (
	reconcileControllerDeployment = "kube-ovn-controller"
	reconcileMonitorDeployment    = "kube-ovn-monitor"
	reconcileCentralMemberLabel   = "operator.kubeovn.io/central-member"
	reconcileVersionLabel         = "app.kubernetes.io/version"
	reconcilePodAnnotation        = "e2e.kubeovn.io/reconcile-desired"
	reconcileExternalAnnotation   = "e2e.kubeovn.io/reconcile-external"
	reconcileExternalLabel        = "e2e.kubeovn.io/reconcile-external"
)

var _ = ginkgo.Describe("Declarative reconciliation", ginkgo.Label("reconcile"), ginkgo.Serial, func() {
	ginkgo.It("should apply a strategy-only change without restarting controller Pods", func(ctx ginkgo.SpecContext) {
		baseline := installation(ctx).DeepCopy()
		before := waitReady(ctx)
		gomega.Expect(before.Status.AppliedRevision).NotTo(gomega.BeNil())
		previousRevision := *before.Status.AppliedRevision

		namespace := operandNamespace(ctx)
		controller, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(controller.Spec.Replicas).NotTo(gomega.BeNil())
		gomega.Expect(*controller.Spec.Replicas).To(gomega.BeNumerically(">", 0))
		controllerUID := controller.UID
		monitorBefore, err := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		monitorStrategy := *monitorBefore.Spec.Strategy.DeepCopy()

		// The controller preserves an omitted strategy as an installed default.
		// Restore the effective Controller strategy explicitly so cleanup cannot retain the test target.
		restoreBaseline := baseline.DeepCopy()
		if restoreBaseline.Spec.Config == nil {
			restoreBaseline.Spec.Config = &operatorv1.Config{}
		}
		if restoreBaseline.Spec.Config.Controller == nil {
			restoreBaseline.Spec.Config.Controller = &operatorv1.ControllerConfig{}
		}
		restoreBaseline.Spec.Config.Controller.Strategy = reconcileDeploymentStrategy(controller.Spec.Strategy)
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			reconcileRestoreInstallation(cleanupCtx, restoreBaseline)
		})

		previousPods := reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(previousPods).NotTo(gomega.BeEmpty())

		targetType := appsv1.RecreateDeploymentStrategyType
		strategyPatch := map[string]any{
			"type":          string(targetType),
			"rollingUpdate": nil,
		}
		if controller.Spec.Strategy.Type == appsv1.RecreateDeploymentStrategyType {
			targetType = appsv1.RollingUpdateDeploymentStrategyType
			strategyPatch = map[string]any{
				"type": string(targetType),
				"rollingUpdate": map[string]any{
					"maxUnavailable": int64(0),
					"maxSurge":       int64(1),
				},
			}
		}

		ginkgo.By("changing only controller.spec.strategy")
		reconcilePatchSpec(ctx, map[string]any{
			"config": map[string]any{
				"controller": map[string]any{
					"strategy": strategyPatch,
				},
			},
		})

		gomega.Eventually(func(g gomega.Gomega) {
			live, getErr := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(live.Spec.Strategy.Type).To(gomega.Equal(targetType))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := reconcileFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.AppliedRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedRevision).To(gomega.BeNumerically(">", previousRevision))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
		waitReady(ctx)

		liveController, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(liveController.UID).To(gomega.Equal(controllerUID))
		gomega.Expect(reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)).To(gomega.Equal(previousPods))
		liveMonitor, err := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(liveMonitor.Spec.Strategy).To(gomega.Equal(monitorStrategy))
	})

	ginkgo.It("should treat an explicit effective default as a semantic no-op without a rollout", func(ctx ginkgo.SpecContext) {
		baseline := installation(ctx).DeepCopy()
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			reconcileRestoreInstallation(cleanupCtx, baseline)
		})

		before := waitReady(ctx)
		gomega.Expect(before.Status.AppliedRevision).NotTo(gomega.BeNil())
		gomega.Expect(before.Status.AppliedConfigHash).NotTo(gomega.BeNil())
		previousRevision := *before.Status.AppliedRevision
		previousConfigHash := *before.Status.AppliedConfigHash

		namespace := operandNamespace(ctx)
		controller, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(controller.Spec.Replicas).NotTo(gomega.BeNil())
		gomega.Expect(*controller.Spec.Replicas).To(gomega.BeNumerically(">", 0))
		controllerUID := controller.UID
		previousPods := reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(previousPods).NotTo(gomega.BeEmpty())

		ginkgo.By("toggling a controller field between its explicit and implicit default")
		patch, err := reconcileSemanticNoopControllerPatch(before)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if patch == nil {
			ginkgo.Skip("all tested controller fields have explicit non-default values")
		}
		updated := reconcilePatchSpec(ctx, map[string]any{"config": map[string]any{"controller": patch}})
		gomega.Expect(updated.Generation).To(gomega.BeNumerically(">", before.Generation))

		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := reconcileFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(conditionStatus(current, "Progressing")).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(current.Status.AppliedRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedRevision).To(gomega.Equal(previousRevision))
			g.Expect(current.Status.AppliedConfigHash).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedConfigHash).To(gomega.Equal(previousConfigHash))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
		waitReady(ctx)

		liveController, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(liveController.UID).To(gomega.Equal(controllerUID))
		gomega.Expect(reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)).To(gomega.Equal(previousPods))
	})

	ginkgo.It("should reconcile independent non-Central strategies and annotations without restarting Central Pods", func(ctx ginkgo.SpecContext) {
		baseline := installation(ctx).DeepCopy()

		waitReady(ctx)
		namespace := operandNamespace(ctx)
		controller, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		monitor, err := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "the ready Installation must create the monitor Deployment")
		gomega.Expect(monitor.Spec.Replicas).NotTo(gomega.BeNil())
		gomega.Expect(*monitor.Spec.Replicas).To(gomega.BeNumerically(">", 0), "the monitor Deployment must be enabled with at least one replica")
		restoreBaseline := reconcileBaselineWithStrategies(baseline, controller.Spec.Strategy, monitor.Spec.Strategy)
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			reconcileRestoreInstallation(cleanupCtx, restoreBaseline)
		})
		centralPodsBefore := reconcileCentralPodUIDs(ctx, namespace)
		gomega.Expect(centralPodsBefore).NotTo(gomega.BeEmpty())

		ginkgo.By("updating independent Controller and Monitor strategies and Pod annotations")
		reconcilePatchSpec(ctx, map[string]any{
			"config": map[string]any{
				"controller": map[string]any{
					"strategy": map[string]any{
						"type": string(appsv1.RollingUpdateDeploymentStrategyType),
						"rollingUpdate": map[string]any{
							"maxUnavailable": "100%",
							"maxSurge":       int64(0),
						},
					},
					"podAnnotations": map[string]any{reconcilePodAnnotation: "controller"},
				},
				"monitor": map[string]any{
					"strategy": map[string]any{
						"type":          string(appsv1.RecreateDeploymentStrategyType),
						"rollingUpdate": nil,
					},
					"podAnnotations": map[string]any{reconcilePodAnnotation: "monitor"},
				},
			},
		})

		for _, workload := range []struct {
			name  string
			value appsv1.DeploymentStrategyType
		}{
			{name: reconcileControllerDeployment, value: appsv1.RollingUpdateDeploymentStrategyType},
			{name: reconcileMonitorDeployment, value: appsv1.RecreateDeploymentStrategyType},
		} {
			gomega.Eventually(func(g gomega.Gomega) {
				deployment, getErr := reconcileGetDeployment(ctx, namespace, workload.name)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Strategy.Type).To(gomega.Equal(workload.value))
			}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
		}

		for _, workload := range []struct {
			name  string
			value string
		}{
			{name: reconcileControllerDeployment, value: "controller"},
			{name: reconcileMonitorDeployment, value: "monitor"},
		} {
			gomega.Eventually(func(g gomega.Gomega) {
				deployment, getErr := reconcileGetDeployment(ctx, namespace, workload.name)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())
				g.Expect(deployment.Spec.Template.Annotations).To(gomega.HaveKeyWithValue(reconcilePodAnnotation, workload.value))
			}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
			reconcileWaitDeploymentPodsAnnotation(ctx, namespace, workload.name, reconcilePodAnnotation, workload.value)
		}

		waitReady(ctx)
		gomega.Expect(reconcileCentralPodUIDs(ctx, namespace)).To(gomega.Equal(centralPodsBefore))

		centralPods := &corev1.PodList{}
		gomega.Expect(f.Client.List(ctx, centralPods, client.InNamespace(namespace), client.HasLabels{reconcileCentralMemberLabel})).To(gomega.Succeed())
		gomega.Expect(centralPods.Items).NotTo(gomega.BeEmpty())
		for i := range centralPods.Items {
			gomega.Expect(centralPods.Items[i].Annotations).NotTo(gomega.HaveKey(reconcilePodAnnotation))
		}
	})

	ginkgo.It("rejects an endpoint override before rollout and applies corrected Controller-only settings", func(ctx ginkgo.SpecContext) {
		baseline := waitReady(ctx)
		ns := operandNamespace(ctx)
		before, err := reconcileGetDeployment(ctx, ns, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		other, err := reconcileGetDeployment(ctx, ns, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func(cleanup ginkgo.SpecContext) { reconcileRestoreInstallation(cleanup, baseline) })
		ginkgo.By("submitting a valid CPU request together with a reserved environment variable")
		// Reduce the existing request to avoid introducing a new scheduling
		// requirement when testing a configuration-only rollout.
		main := before.Spec.Template.Spec.Containers[0]
		cpu := max(int64(1), main.Resources.Requests.Cpu().MilliValue()/2)
		overrides := map[string]any{
			"resources": map[string]any{"requests": map[string]any{"cpu": fmt.Sprintf("%dm", cpu)}},
			"extraEnv":  []operatorv1.EnvironmentVariable{{Name: "OVN_DB_IPS", Value: "invalid"}},
		}
		request := map[string]any{"config": map[string]any{"controller": overrides}}
		rejected := reconcilePatchSpec(ctx, request)
		gomega.Eventually(func(g gomega.Gomega) {
			current, err := reconcileFetchInstallation(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.ObservedGeneration).To(gomega.HaveValue(gomega.Equal(rejected.Generation)))
			degraded := apimeta.FindStatusCondition(current.Status.Conditions, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("controller.extraEnv"))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("OVN_DB_IPS"))
			g.Expect(current.Status.AppliedRevision).To(gomega.Equal(baseline.Status.AppliedRevision))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		unchanged, err := reconcileGetDeployment(ctx, ns, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(unchanged.UID).To(gomega.Equal(before.UID))
		gomega.Expect(unchanged.Generation).To(gomega.Equal(before.Generation))

		ginkgo.By("correcting only the extension and checking CPU, GOGC and the generated endpoints")
		env := []operatorv1.EnvironmentVariable{{Name: "GOGC", Value: "101"}}
		if c := baseline.Spec.Config.Controller; c != nil {
			for _, entry := range c.ExtraEnv {
				if entry.Name != "GOGC" {
					env = append(env, entry)
				}
			}
		}
		overrides["extraEnv"] = env
		desired := reconcilePatchSpec(ctx, request)
		current := waitReady(ctx)
		gomega.Expect(current.Generation).To(gomega.Equal(desired.Generation))
		gomega.Expect(centralE2EAppliedRevision(current)).To(gomega.BeNumerically(">", centralE2EAppliedRevision(baseline)))
		applied, err := reconcileGetDeployment(ctx, ns, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(applied.UID).To(gomega.Equal(before.UID))
		actual := applied.Spec.Template.Spec.Containers[0]
		gomega.Expect(actual.Resources.Requests.Cpu().MilliValue()).To(gomega.Equal(cpu))
		gomega.Expect(actual.Env).To(gomega.ContainElement(corev1.EnvVar{Name: "GOGC", Value: "101"}))
		for _, entry := range main.Env {
			if entry.Name == "OVN_DB_IPS" {
				gomega.Expect(actual.Env).To(gomega.ContainElement(entry))
			}
		}
		monitor, err := reconcileGetDeployment(ctx, ns, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(monitor.UID).To(gomega.Equal(other.UID))
		gomega.Expect(monitor.Generation).To(gomega.Equal(other.Generation))
	})

	ginkgo.It("should pause writes in Unmanaged and apply only the latest desired configuration on resume", func(ctx ginkgo.SpecContext) {
		baseline := installation(ctx).DeepCopy()
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			reconcileRestoreInstallation(cleanupCtx, baseline)
		})

		paused := waitReady(ctx)
		gomega.Expect(paused.Status.AppliedRevision).NotTo(gomega.BeNil())
		gomega.Expect(paused.Status.AppliedConfigHash).NotTo(gomega.BeNil())
		pausedRevision := *paused.Status.AppliedRevision
		pausedConfigHash := *paused.Status.AppliedConfigHash

		namespace := operandNamespace(ctx)
		controller, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		originalVersionLabel := controller.Labels[reconcileVersionLabel]
		gomega.Expect(originalVersionLabel).NotTo(gomega.BeEmpty())

		ginkgo.By("suspending management before changing desired state or a managed workload")
		reconcilePatchSpec(ctx, map[string]any{"managementState": string(operatorv1.ManagementStateUnmanaged)})
		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := reconcileFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionTrue))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		reconcilePatchDeploymentMetadata(ctx, namespace, reconcileControllerDeployment, func(deployment *appsv1.Deployment) {
			if deployment.Labels == nil {
				deployment.Labels = map[string]string{}
			}
			deployment.Labels[reconcileVersionLabel] = "e2e-manual-drift"
		})

		ginkgo.By("issuing intermediate and latest desired configurations while unmanaged")
		reconcilePatchSpec(ctx, map[string]any{
			"config": map[string]any{
				"controller": map[string]any{
					"podAnnotations": map[string]any{reconcilePodAnnotation: "intermediate"},
				},
			},
		})
		reconcilePatchSpec(ctx, map[string]any{
			"config": map[string]any{
				"controller": map[string]any{
					"podAnnotations": map[string]any{reconcilePodAnnotation: "latest"},
				},
			},
		})

		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := reconcileFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionTrue))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		live, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(live.Labels[reconcileVersionLabel]).To(gomega.Equal("e2e-manual-drift"))
		gomega.Expect(live.Spec.Template.Annotations).NotTo(gomega.HaveKey(reconcilePodAnnotation))

		stillPaused := installation(ctx)
		gomega.Expect(stillPaused.Status.AppliedRevision).NotTo(gomega.BeNil())
		gomega.Expect(*stillPaused.Status.AppliedRevision).To(gomega.Equal(pausedRevision))
		gomega.Expect(stillPaused.Status.AppliedConfigHash).NotTo(gomega.BeNil())
		gomega.Expect(*stillPaused.Status.AppliedConfigHash).To(gomega.Equal(pausedConfigHash))

		ginkgo.By("resuming management")
		reconcilePatchSpec(ctx, map[string]any{"managementState": string(operatorv1.ManagementStateManaged)})
		gomega.Eventually(func(g gomega.Gomega) {
			current, getErr := reconcileFetchInstallation(ctx)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionFalse))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			deployment, getErr := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(deployment.Labels[reconcileVersionLabel]).To(gomega.Equal(originalVersionLabel))
			g.Expect(deployment.Spec.Template.Annotations).To(gomega.HaveKeyWithValue(reconcilePodAnnotation, "latest"))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
		reconcileWaitDeploymentPodsAnnotation(ctx, namespace, reconcileControllerDeployment, reconcilePodAnnotation, "latest")
		waitReady(ctx)
	})

	ginkgo.It("should repair managed drift while preserving external workload metadata", func(ctx ginkgo.SpecContext) {
		waitReady(ctx)
		namespace := operandNamespace(ctx)
		controller, err := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		originalVersionLabel := controller.Labels[reconcileVersionLabel]
		gomega.Expect(originalVersionLabel).NotTo(gomega.BeEmpty())
		originalPods := reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)
		gomega.Expect(originalPods).NotTo(gomega.BeEmpty())

		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			reconcilePatchDeploymentMetadata(cleanupCtx, namespace, reconcileControllerDeployment, func(deployment *appsv1.Deployment) {
				delete(deployment.Annotations, reconcileExternalAnnotation)
				delete(deployment.Labels, reconcileExternalLabel)
				if deployment.Labels == nil {
					deployment.Labels = map[string]string{}
				}
				deployment.Labels[reconcileVersionLabel] = originalVersionLabel
			})
		})

		ginkgo.By("drifting a managed label and adding external metadata in the same update")
		reconcilePatchDeploymentMetadata(ctx, namespace, reconcileControllerDeployment, func(deployment *appsv1.Deployment) {
			if deployment.Annotations == nil {
				deployment.Annotations = map[string]string{}
			}
			if deployment.Labels == nil {
				deployment.Labels = map[string]string{}
			}
			deployment.Annotations[reconcileExternalAnnotation] = "preserve"
			deployment.Labels[reconcileExternalLabel] = "preserve"
			deployment.Labels[reconcileVersionLabel] = "e2e-drift"
		})

		gomega.Eventually(func(g gomega.Gomega) {
			deployment, getErr := reconcileGetDeployment(ctx, namespace, reconcileControllerDeployment)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(deployment.Labels[reconcileVersionLabel]).To(gomega.Equal(originalVersionLabel))
			g.Expect(deployment.Annotations[reconcileExternalAnnotation]).To(gomega.Equal("preserve"))
			g.Expect(deployment.Labels[reconcileExternalLabel]).To(gomega.Equal("preserve"))
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		waitReady(ctx)
		gomega.Expect(reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)).To(gomega.Equal(originalPods))
	})

	ginkgo.It("should recreate a missing non-Central workload and stay idempotent across Operator restart", func(ctx ginkgo.SpecContext) {
		waitReady(ctx)
		namespace := operandNamespace(ctx)
		monitor, err := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(monitor.Spec.Replicas).NotTo(gomega.BeNil())
		expectedReplicas := *monitor.Spec.Replicas
		gomega.Expect(expectedReplicas).To(gomega.BeNumerically(">", 0), "the monitor Deployment must be enabled with at least one replica")
		deletedUID := monitor.UID
		expectedSelector := monitor.Spec.Selector.DeepCopy()
		gomega.Expect(expectedSelector).NotTo(gomega.BeNil())

		ginkgo.By("deleting the monitor Deployment")
		gomega.Expect(f.Client.Delete(ctx, monitor, client.Preconditions{UID: &deletedUID})).To(gomega.Succeed())
		ginkgo.By("restarting the Operator before waiting for the missing Deployment to be repaired")
		restartOperator(ctx)

		gomega.Eventually(func(g gomega.Gomega) {
			recreated, getErr := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(recreated.UID).NotTo(gomega.Equal(deletedUID))
			g.Expect(recreated.DeletionTimestamp.IsZero()).To(gomega.BeTrue())
			g.Expect(recreated.Spec.Selector).To(gomega.Equal(expectedSelector))
			g.Expect(recreated.Status.ObservedGeneration).To(gomega.Equal(recreated.Generation))
			if recreated.Spec.Replicas != nil {
				g.Expect(recreated.Status.ReadyReplicas).To(gomega.Equal(*recreated.Spec.Replicas))
			}
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
		waitReady(ctx)

		recreated, err := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		recreatedUID := recreated.UID
		stable := waitReady(ctx)
		gomega.Expect(stable.Status.AppliedRevision).NotTo(gomega.BeNil())
		gomega.Expect(stable.Status.AppliedConfigHash).NotTo(gomega.BeNil())
		revision := *stable.Status.AppliedRevision
		configHash := *stable.Status.AppliedConfigHash
		controllerPods := reconcileDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)
		monitorPods := reconcileDeploymentPodUIDs(ctx, namespace, reconcileMonitorDeployment)
		centralPods := reconcileCentralPodUIDs(ctx, namespace)
		gomega.Expect(controllerPods).NotTo(gomega.BeEmpty())
		gomega.Expect(monitorPods).NotTo(gomega.BeEmpty())
		gomega.Expect(centralPods).NotTo(gomega.BeEmpty())

		gomega.Consistently(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Status.AppliedRevision).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedRevision).To(gomega.Equal(revision))
			g.Expect(current.Status.AppliedConfigHash).NotTo(gomega.BeNil())
			g.Expect(*current.Status.AppliedConfigHash).To(gomega.Equal(configHash))

			liveMonitor, getErr := reconcileGetDeployment(ctx, namespace, reconcileMonitorDeployment)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())
			g.Expect(liveMonitor.UID).To(gomega.Equal(recreatedUID))

			controllerUIDs, controllerErr := reconcileFetchDeploymentPodUIDs(ctx, namespace, reconcileControllerDeployment)
			g.Expect(controllerErr).NotTo(gomega.HaveOccurred())
			g.Expect(controllerUIDs).To(gomega.Equal(controllerPods))
			monitorUIDs, monitorErr := reconcileFetchDeploymentPodUIDs(ctx, namespace, reconcileMonitorDeployment)
			g.Expect(monitorErr).NotTo(gomega.HaveOccurred())
			g.Expect(monitorUIDs).To(gomega.Equal(monitorPods))
			centralUIDs, centralErr := reconcileFetchCentralPodUIDs(ctx, namespace)
			g.Expect(centralErr).NotTo(gomega.HaveOccurred())
			g.Expect(centralUIDs).To(gomega.Equal(centralPods))
		}, reconcileStabilityWindow(), poll).WithContext(ctx).Should(gomega.Succeed())
	})
})

func reconcilePatchSpec(ctx context.Context, spec map[string]any) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	payload, err := json.Marshal(map[string]any{"spec": spec})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return patchInstallation(ctx, string(payload))
}

func reconcileBaselineWithStrategies(
	baseline *operatorv1.KubeOVNInstallation,
	controller appsv1.DeploymentStrategy,
	monitor appsv1.DeploymentStrategy,
) *operatorv1.KubeOVNInstallation {
	restore := baseline.DeepCopy()
	if restore.Spec.Config == nil {
		restore.Spec.Config = &operatorv1.Config{}
	}
	if restore.Spec.Config.Controller == nil {
		restore.Spec.Config.Controller = &operatorv1.ControllerConfig{}
	}
	if restore.Spec.Config.Monitor == nil {
		restore.Spec.Config.Monitor = &operatorv1.MonitorConfig{}
	}
	restore.Spec.Config.Controller.Strategy = reconcileDeploymentStrategy(controller)
	restore.Spec.Config.Monitor.Strategy = reconcileDeploymentStrategy(monitor)
	return restore
}

func reconcileSemanticNoopControllerPatch(baseline *operatorv1.KubeOVNInstallation) (map[string]any, error) {
	spec, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&baseline.Spec)
	if err != nil {
		return nil, err
	}
	raw, _ := spec["config"].(map[string]any)
	current, _ := raw["controller"].(map[string]any)
	// Only Central's replica count affects the controller defaults tested here.
	input := map[string]any{}
	if central, ok := raw["central"].(map[string]any); ok {
		if replicas, set := central["replicas"]; set {
			input["central"] = map[string]any{"replicas": replicas}
		}
	}
	defaults, err := config.Resolve(input)
	if err != nil {
		return nil, err
	}
	controller := defaults["controller"].(map[string]any)
	for _, key := range []string{"replicas", "workerNum", "gcInterval", "inspectInterval", "ovnTimeout"} {
		if value, set := current[key]; !set {
			return map[string]any{key: controller[key]}, nil
		} else if value == controller[key] {
			return map[string]any{key: nil}, nil
		}
	}
	return nil, nil
}

func reconcileRestoreInstallation(ctx context.Context, baseline *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: baseline.Name}, current)).To(gomega.Succeed())
		previous := current.DeepCopy()
		if baseline.Spec.Config == nil {
			current.Spec.Config = nil
		} else {
			current.Spec.Config = baseline.Spec.Config.DeepCopy()
		}
		current.Spec.ManagementState = reconcileCopyManagementState(baseline.Spec.ManagementState)
		g.Expect(f.Client.Patch(ctx, current, client.MergeFrom(previous))).To(gomega.Succeed())
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
	waitReady(ctx)
}

func reconcileCopyManagementState(in *operatorv1.ManagementState) *operatorv1.ManagementState {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

func reconcileDeploymentStrategy(in appsv1.DeploymentStrategy) *operatorv1.DeploymentStrategy {
	out := &operatorv1.DeploymentStrategy{}
	strategyType := operatorv1.DeploymentStrategyType(in.Type)
	out.Type = &strategyType
	if in.RollingUpdate != nil {
		rolling := &operatorv1.RollingUpdateConfig{}
		if in.RollingUpdate.MaxUnavailable != nil {
			value := *in.RollingUpdate.MaxUnavailable
			rolling.MaxUnavailable = &value
		}
		if in.RollingUpdate.MaxSurge != nil {
			value := *in.RollingUpdate.MaxSurge
			rolling.MaxSurge = &value
		}
		out.RollingUpdate = rolling
	}
	return out
}

func reconcileFetchInstallation(ctx context.Context) (*operatorv1.KubeOVNInstallation, error) {
	current := &operatorv1.KubeOVNInstallation{}
	err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)
	return current, err
}

func reconcileGetDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)
	return deployment, err
}

func reconcilePatchDeploymentMetadata(ctx context.Context, namespace, name string, mutate func(*appsv1.Deployment)) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		deployment, err := reconcileGetDeployment(ctx, namespace, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		previous := deployment.DeepCopy()
		mutate(deployment)
		g.Expect(f.Client.Patch(ctx, deployment, client.MergeFrom(previous))).To(gomega.Succeed())
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
}

func reconcileDeploymentPodUIDs(ctx context.Context, namespace, name string) map[string]types.UID {
	ginkgo.GinkgoHelper()
	result, err := reconcileFetchDeploymentPodUIDs(ctx, namespace, name)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return result
}

func reconcileFetchDeploymentPodUIDs(ctx context.Context, namespace, name string) (map[string]types.UID, error) {
	deployment, err := reconcileGetDeployment(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	if deployment.Spec.Selector == nil {
		return nil, fmt.Errorf("deployment %s/%s has no selector", namespace, name)
	}
	selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("deployment %s/%s selector: %w", namespace, name, err)
	}
	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels(deployment.Spec.Selector.MatchLabels)); err != nil {
		return nil, err
	}
	result := map[string]types.UID{}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp.IsZero() && selector.Matches(k8slabels.Set(pod.Labels)) {
			result[pod.Name] = pod.UID
		}
	}
	return result, nil
}

func reconcileCentralPodUIDs(ctx context.Context, namespace string) map[string]types.UID {
	ginkgo.GinkgoHelper()
	result, err := reconcileFetchCentralPodUIDs(ctx, namespace)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return result
}

func reconcileFetchCentralPodUIDs(ctx context.Context, namespace string) (map[string]types.UID, error) {
	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(namespace), client.HasLabels{reconcileCentralMemberLabel}); err != nil {
		return nil, err
	}
	result := make(map[string]types.UID, len(pods.Items))
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp.IsZero() {
			result[pod.Name] = pod.UID
		}
	}
	return result, nil
}

func reconcileWaitDeploymentPodsAnnotation(ctx context.Context, namespace, deploymentName, key, value string) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		deployment, err := reconcileGetDeployment(ctx, namespace, deploymentName)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(deployment.Spec.Selector).NotTo(gomega.BeNil())
		pods := &corev1.PodList{}
		g.Expect(f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels(deployment.Spec.Selector.MatchLabels))).To(gomega.Succeed())
		selector, selectorErr := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
		g.Expect(selectorErr).NotTo(gomega.HaveOccurred())
		matched := 0
		for _, pod := range pods.Items {
			if !pod.DeletionTimestamp.IsZero() || !selector.Matches(k8slabels.Set(pod.Labels)) {
				continue
			}
			matched++
			g.Expect(pod.Annotations).To(gomega.HaveKeyWithValue(key, value))
		}
		g.Expect(matched).To(gomega.BeNumerically(">", 0))
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
}

func reconcileStabilityWindow() time.Duration {
	window := 3 * poll
	if window < 5*time.Second {
		window = 5 * time.Second
	}
	if window > 15*time.Second {
		window = 15 * time.Second
	}
	return window
}
