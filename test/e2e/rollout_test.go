//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	rolloutPingerName          = "kube-ovn-pinger"
	rolloutPingerContainerName = "pinger"
	rolloutMissingImage        = "localhost:1/kube-ovn-operator-e2e/pinger:missing"
)

// The rollout suite changes only the noncritical kube-ovn-pinger DaemonSet and
// restores its original configuration after each spec. It requires a healthy
// managed Installation whose pinger Pods are Ready.
var _ = ginkgo.Describe("Kube-OVN DaemonSet rollout", ginkgo.Label("rollout"), ginkgo.Serial, func() {
	ginkgo.It("should delegate a RollingUpdate DaemonSet rollout to Kubernetes", func(ctx ginkgo.SpecContext) {
		ginkgo.By("capturing the ready Installation and current pinger Pods")
		ready := waitReady(ctx)
		namespace := operandNamespace(ctx)
		originalSpec := ready.Spec.DeepCopy()
		baselineRevision := rolloutAppliedRevision(ready)

		originalDS, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		originalStrategy := *originalDS.Spec.UpdateStrategy.DeepCopy()
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			rolloutRestoreConfiguration(ctx, originalSpec, originalStrategy)
		})

		originalSeconds, err := rolloutPingerIntervalSeconds(originalDS)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		targetSeconds := originalSeconds + 30

		originalPods, err := rolloutDaemonSetPods(ctx, namespace, originalDS)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(originalPods).NotTo(gomega.BeEmpty(), "the pinger DaemonSet must have at least one running Pod")
		originalUIDs := make(map[types.UID]struct{}, len(originalPods))
		for i := range originalPods {
			originalUIDs[originalPods[i].UID] = struct{}{}
		}

		ginkgo.By("updating the pinger template and explicit RollingUpdate limits")
		patch := fmt.Sprintf(
			`{"spec":{"config":{"pinger":{"interval":%q,"updateStrategy":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":1,"maxSurge":0}}}}}}`,
			fmt.Sprintf("%ds", targetSeconds),
		)
		patchInstallation(ctx, patch)

		ginkgo.By("waiting for the Operator to render the requested strategy and template")
		gomega.Eventually(func(g gomega.Gomega) {
			ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(ds.Spec.UpdateStrategy.Type).To(gomega.Equal(appsv1.RollingUpdateDaemonSetStrategyType))
			g.Expect(ds.Spec.UpdateStrategy.RollingUpdate).NotTo(gomega.BeNil())
			g.Expect(ds.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable).To(gomega.HaveValue(gomega.Equal(intstr.FromInt32(1))))
			g.Expect(ds.Spec.UpdateStrategy.RollingUpdate.MaxSurge).To(gomega.HaveValue(gomega.Equal(intstr.FromInt32(0))))
			seconds, err := rolloutPingerIntervalSeconds(ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(seconds).To(gomega.Equal(targetSeconds))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("waiting for the DaemonSet controller to replace every Pod without manual deletion")
		gomega.Eventually(func(g gomega.Gomega) {
			ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(ds.Status.DesiredNumberScheduled).To(gomega.BeNumerically(">", 0))
			g.Expect(ds.Status.ObservedGeneration).To(gomega.Equal(ds.Generation))
			g.Expect(ds.Status.UpdatedNumberScheduled).To(gomega.Equal(ds.Status.DesiredNumberScheduled))
			g.Expect(ds.Status.NumberReady).To(gomega.Equal(ds.Status.DesiredNumberScheduled))

			pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(pods).To(gomega.HaveLen(int(ds.Status.DesiredNumberScheduled)))
			for i := range pods {
				g.Expect(originalUIDs).NotTo(gomega.HaveKey(pods[i].UID), "Kubernetes should have replaced the old pinger Pod")
				container := rolloutPingerContainer(&pods[i].Spec)
				g.Expect(container).NotTo(gomega.BeNil())
				g.Expect(container.Args).To(gomega.ContainElement(fmt.Sprintf("--interval=%d", targetSeconds)))
			}
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		converged := waitReady(ctx)
		gomega.Expect(conditionStatus(converged, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
		component := rolloutComponentStatus(converged, rolloutPingerName)
		gomega.Expect(component).NotTo(gomega.BeNil())
		gomega.Expect(component.Desired).To(gomega.BeNumerically(">", 0))
		gomega.Expect(component.Updated).To(gomega.Equal(component.Desired))
		gomega.Expect(component.Ready).To(gomega.Equal(component.Desired))
		gomega.Expect(component.ManualUpdateNodes).To(gomega.BeEmpty())
		gomega.Expect(component.Hung).To(gomega.BeNil())
		gomega.Expect(converged.Status.Upgrade).NotTo(gomega.BeNil())
		gomega.Expect(converged.Status.Upgrade.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*converged.Status.Upgrade.Phase).To(gomega.Equal(operatorv1.UpgradePhaseCompleted))
		gomega.Expect(rolloutAppliedRevision(converged)).To(gomega.BeNumerically(">", baselineRevision))
	})

	ginkgo.It("should wait for OnDelete replacement, follow the latest target and resume after manual deletion", func(ctx ginkgo.SpecContext) {
		ginkgo.By("capturing the ready Installation and pinger Pods before changing the strategy")
		ready := waitReady(ctx)
		namespace := operandNamespace(ctx)
		originalSpec := ready.Spec.DeepCopy()
		baselineRevision := rolloutAppliedRevision(ready)

		originalDS, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		originalStrategy := *originalDS.Spec.UpdateStrategy.DeepCopy()
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			rolloutRestoreConfiguration(ctx, originalSpec, originalStrategy)
		})

		originalSeconds, err := rolloutPingerIntervalSeconds(originalDS)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		firstTarget := originalSeconds + 30
		secondTarget := originalSeconds + 60

		originalPods, err := rolloutDaemonSetPods(ctx, namespace, originalDS)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(originalPods).NotTo(gomega.BeEmpty())
		originalByNode, expectedNodes, err := rolloutPodsByNode(originalPods)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		ginkgo.By("switching pinger to OnDelete with a new template")
		patchInstallation(ctx, fmt.Sprintf(
			`{"spec":{"config":{"pinger":{"interval":%q,"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}}}`,
			fmt.Sprintf("%ds", firstTarget),
		))
		snapshot := rolloutWaitManualUpdate(ctx, namespace, firstTarget, expectedNodes, originalByNode)
		gomega.Expect(snapshot.Status.Upgrade).NotTo(gomega.BeNil())
		gomega.Expect(snapshot.Status.Upgrade.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*snapshot.Status.Upgrade.Phase).NotTo(gomega.Equal(operatorv1.UpgradePhaseFailed))

		ginkgo.By("restarting the Operator and verifying the manual checkpoint remains pending")
		restartOperator(ctx)
		rolloutWaitManualUpdate(ctx, namespace, firstTarget, expectedNodes, originalByNode)

		ginkgo.By("submitting a newer desired template before the pending rollout finishes")
		patchInstallation(ctx, fmt.Sprintf(
			`{"spec":{"config":{"pinger":{"interval":%q}}}}`,
			fmt.Sprintf("%ds", secondTarget),
		))
		snapshot = rolloutWaitManualUpdate(ctx, namespace, secondTarget, expectedNodes, originalByNode)
		gomega.Expect(snapshot.Status.Upgrade).NotTo(gomega.BeNil())
		gomega.Expect(snapshot.Status.Upgrade.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*snapshot.Status.Upgrade.Phase).NotTo(gomega.Equal(operatorv1.UpgradePhaseFailed))

		ginkgo.By("deleting the healthy old Pods to let the DaemonSet create the latest target")
		ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		podsToReplace, err := rolloutDaemonSetPods(ctx, namespace, ds)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		for i := range podsToReplace {
			pod := &podsToReplace[i]
			err := f.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})
			if apierrors.IsNotFound(err) {
				continue
			}
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}

		gomega.Eventually(func(g gomega.Gomega) {
			ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(ds.Spec.UpdateStrategy.Type).To(gomega.Equal(appsv1.OnDeleteDaemonSetStrategyType))
			g.Expect(ds.Spec.UpdateStrategy.RollingUpdate).To(gomega.BeNil())
			g.Expect(ds.Status.DesiredNumberScheduled).To(gomega.BeNumerically(">", 0))
			g.Expect(ds.Status.ObservedGeneration).To(gomega.Equal(ds.Generation))
			g.Expect(ds.Status.UpdatedNumberScheduled).To(gomega.Equal(ds.Status.DesiredNumberScheduled))
			g.Expect(ds.Status.NumberReady).To(gomega.Equal(ds.Status.DesiredNumberScheduled))

			pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(pods).To(gomega.HaveLen(int(ds.Status.DesiredNumberScheduled)))
			for i := range pods {
				old, found := originalByNode[pods[i].Spec.NodeName]
				g.Expect(found).To(gomega.BeTrue())
				g.Expect(pods[i].UID).NotTo(gomega.Equal(old.UID))
				container := rolloutPingerContainer(&pods[i].Spec)
				g.Expect(container).NotTo(gomega.BeNil())
				g.Expect(container.Args).To(gomega.ContainElement(fmt.Sprintf("--interval=%d", secondTarget)))
			}
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		converged := waitReady(ctx)
		component := rolloutComponentStatus(converged, rolloutPingerName)
		gomega.Expect(component).NotTo(gomega.BeNil())
		gomega.Expect(component.Desired).To(gomega.Equal(component.Ready))
		gomega.Expect(component.ManualUpdateNodes).To(gomega.BeEmpty())
		gomega.Expect(component.Hung).To(gomega.BeNil())
		gomega.Expect(conditionStatus(converged, "Progressing")).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(converged.Status.Upgrade).NotTo(gomega.BeNil())
		gomega.Expect(converged.Status.Upgrade.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*converged.Status.Upgrade.Phase).To(gomega.Equal(operatorv1.UpgradePhaseCompleted))
		gomega.Expect(rolloutAppliedRevision(converged)).To(gomega.BeNumerically(">", baselineRevision))

		finalDS, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(finalDS.UID).To(gomega.Equal(originalDS.UID), "manual replacement must retain the DaemonSet identity")
	})

	ginkgo.It("should report a CrashLoopBackOff as RolloutHung and converge on a corrected latest target", func(ctx ginkgo.SpecContext) {
		ginkgo.By("capturing the ready Installation and baseline revision")
		ready := waitReady(ctx)
		namespace := operandNamespace(ctx)
		originalSpec := ready.Spec.DeepCopy()
		baselineRevision := rolloutAppliedRevision(ready)

		originalDS, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		originalStrategy := *originalDS.Spec.UpdateStrategy.DeepCopy()
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			rolloutRestoreConfiguration(ctx, originalSpec, originalStrategy)
		})

		ginkgo.By("giving pinger a memory limit that causes CrashLoopBackOff")
		patchInstallation(ctx, `{"spec":{"config":{"pinger":{"resources":{"requests":{"memory":"1Mi"},"limits":{"memory":"1Mi"}}}}}}`)

		ginkgo.By("waiting for the real container failure and the layered status warning")
		gomega.Eventually(func(g gomega.Gomega) {
			ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(rolloutHasContainerWaitingReason(pods, rolloutPingerContainerName, "CrashLoopBackOff")).To(gomega.BeTrue(),
				"the pinger container should be in CrashLoopBackOff")

			var current operatorv1.KubeOVNInstallation
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &current)).To(gomega.Succeed())
			degraded := rolloutCondition(&current, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Reason).To(gomega.Equal("RolloutHung"))
			g.Expect(degraded.Message).To(gomega.ContainSubstring(rolloutPingerName))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("CrashLoopBackOff"))
			g.Expect(conditionStatus(&current, "Available")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(conditionStatus(&current, "Upgradeable")).To(gomega.Equal(metav1.ConditionFalse))

			component := rolloutComponentStatus(&current, rolloutPingerName)
			g.Expect(component).NotTo(gomega.BeNil())
			g.Expect(component.Hung).NotTo(gomega.BeNil())
			g.Expect(*component.Hung).To(gomega.BeTrue())
			g.Expect(current.Status.Upgrade).NotTo(gomega.BeNil())
			g.Expect(current.Status.Upgrade.Phase).NotTo(gomega.BeNil())
			g.Expect(*current.Status.Upgrade.Phase).NotTo(gomega.Equal(operatorv1.UpgradePhaseCompleted))
			g.Expect(rolloutAppliedRevision(&current)).To(gomega.Equal(baselineRevision))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("submitting a corrected healthy target without any retry token")
		// Returning to the exact applied configuration would not commit a new revision.
		original := rolloutPingerContainer(&originalDS.Spec.Template.Spec)
		gomega.Expect(original).NotTo(gomega.BeNil())
		request := "50Mi"
		if original.Resources.Requests.Memory().String() == request {
			request = "100Mi"
		}
		patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"pinger":{"resources":{"requests":{"memory":%q},"limits":{"memory":"200Mi"}}}}}}`, request))
		converged := waitReady(ctx)
		gomega.Expect(rolloutAppliedRevision(converged)).To(gomega.BeNumerically(">", baselineRevision))
		gomega.Expect(conditionStatus(converged, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(conditionStatus(converged, "Upgradeable")).To(gomega.Equal(metav1.ConditionTrue))

		component := rolloutComponentStatus(converged, rolloutPingerName)
		gomega.Expect(component).NotTo(gomega.BeNil())
		gomega.Expect(component.Hung).To(gomega.BeNil())
		gomega.Expect(component.Ready).To(gomega.Equal(component.Desired))
		gomega.Expect(converged.Status.Upgrade).NotTo(gomega.BeNil())
		gomega.Expect(converged.Status.Upgrade.Phase).NotTo(gomega.BeNil())
		gomega.Expect(*converged.Status.Upgrade.Phase).To(gomega.Equal(operatorv1.UpgradePhaseCompleted))

		ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(ds.UID).To(gomega.Equal(originalDS.UID), "a failed rollout must be repaired in place without replacing the DaemonSet")
		container := rolloutPingerContainer(&ds.Spec.Template.Spec)
		gomega.Expect(container).NotTo(gomega.BeNil())
		gomega.Expect(container.Resources.Requests.Memory().String()).To(gomega.Equal(request))
		gomega.Expect(container.Resources.Limits.Memory().String()).To(gomega.Equal("200Mi"))
	})

	ginkgo.It("should report an unavailable pinger image and clear the fault after the image recovers", func(ctx ginkgo.SpecContext) {
		ginkgo.By("selecting a managed pinger Pod")
		ready := waitReady(ctx)
		baselineRevision := rolloutAppliedRevision(ready)
		namespace := operandNamespace(ctx)
		ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(pods).NotTo(gomega.BeEmpty())
		// Changing a running container's image leaves a terminated instance.
		// Kubelet can then report CrashLoopBackOff between pull attempts.
		// Inject the fault on a new Pod before its first pinger process starts.
		ginkgo.By("waiting for a fresh pinger Pod on the selected Node")
		old := &pods[0]
		gomega.Expect(frameworkPodReady(old)).To(gomega.BeTrue())
		gomega.Expect(f.Client.Delete(ctx, old, client.Preconditions{UID: &old.UID})).To(gomega.Succeed())
		var pod *corev1.Pod
		gomega.Eventually(func(g gomega.Gomega) {
			live, err := rolloutDaemonSetPods(ctx, namespace, ds)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			for i := range live {
				if live[i].Spec.NodeName == old.Spec.NodeName && live[i].UID != old.UID {
					pod = &live[i]
					break
				}
			}
			g.Expect(pod).NotTo(gomega.BeNil())
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(100 * time.Millisecond).Should(gomega.Succeed())
		containerIndex := rolloutContainerIndex(&pod.Spec, rolloutPingerContainerName)
		gomega.Expect(containerIndex).To(gomega.BeNumerically(">=", 0))
		originalImage := pod.Spec.Containers[containerIndex].Image
		gomega.Expect(originalImage).NotTo(gomega.BeEmpty())
		reasons := []string{"ErrImagePull", "ImagePullBackOff"}
		if pod.Spec.Containers[containerIndex].ImagePullPolicy == corev1.PullNever {
			reasons = []string{"ErrImageNeverPull"}
		}

		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			rolloutRestorePingerImage(ctx, pod, originalImage)
			waitReady(ctx)
		})

		ginkgo.By("making kubelet pull a missing image for the pinger container")
		patch, err := json.Marshal([]map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": pod.UID},
			{"op": "test", "path": fmt.Sprintf("/spec/containers/%d/image", containerIndex), "value": originalImage},
			{"op": "replace", "path": fmt.Sprintf("/spec/containers/%d/image", containerIndex), "value": rolloutMissingImage},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(f.Client.Patch(
			ctx,
			pod,
			client.RawPatch(types.JSONPatchType, patch),
		)).To(gomega.Succeed())

		ginkgo.By("waiting for the image pull failure to appear in the Pod and Installation status")
		gomega.Eventually(func(g gomega.Gomega) {
			currentPod := &corev1.Pod{}
			g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(pod), currentPod)).To(gomega.Succeed())
			g.Expect(currentPod.UID).To(gomega.Equal(pod.UID))
			g.Expect(rolloutHasContainerWaitingReason([]corev1.Pod{*currentPod}, rolloutPingerContainerName, reasons...)).To(gomega.BeTrue(),
				"the pinger container should report one of %v", reasons)

			var current operatorv1.KubeOVNInstallation
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &current)).To(gomega.Succeed())
			degraded := rolloutCondition(&current, "Degraded")
			g.Expect(degraded).NotTo(gomega.BeNil())
			g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(degraded.Reason).To(gomega.BeElementOf(reasons))
			g.Expect(degraded.Message).To(gomega.ContainSubstring(rolloutPingerName))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("Node " + pod.Spec.NodeName))
			g.Expect(degraded.Message).To(gomega.ContainSubstring("container " + rolloutPingerContainerName))
			g.Expect(degraded.Message).To(gomega.ContainSubstring(rolloutMissingImage))
			g.Expect(conditionStatus(&current, "Available")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(conditionStatus(&current, "Upgradeable")).To(gomega.Equal(metav1.ConditionFalse))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("restoring the cached image and waiting for the Operator to recover")
		rolloutRestorePingerImage(ctx, pod, originalImage)
		converged := waitReady(ctx)
		gomega.Expect(conditionStatus(converged, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))
		gomega.Expect(conditionStatus(converged, "Upgradeable")).To(gomega.Equal(metav1.ConditionTrue))
		component := rolloutComponentStatus(converged, rolloutPingerName)
		gomega.Expect(component).NotTo(gomega.BeNil())
		gomega.Expect(component.Ready).To(gomega.Equal(component.Desired))
		gomega.Expect(component.Hung).To(gomega.BeNil())
		gomega.Expect(rolloutAppliedRevision(converged)).To(gomega.Equal(baselineRevision), "a transient Pod fault must not advance the applied revision")

		finalDS, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(finalDS.UID).To(gomega.Equal(ds.UID), "image recovery must retain the DaemonSet identity")
		var finalPod corev1.Pod
		gomega.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(pod), &finalPod)).To(gomega.Succeed())
		gomega.Expect(finalPod.UID).To(gomega.Equal(pod.UID), "restoring the image must recover the same Pod without replacement")
		gomega.Expect(frameworkPodReady(&finalPod)).To(gomega.BeTrue())
	})
})

func rolloutFetchPingerDaemonSet(ctx context.Context, namespace string) (*appsv1.DaemonSet, error) {
	ds := &appsv1.DaemonSet{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: rolloutPingerName}, ds); err != nil {
		return nil, err
	}
	return ds, nil
}

func rolloutDaemonSetPods(ctx context.Context, namespace string, ds *appsv1.DaemonSet) ([]corev1.Pod, error) {
	selector, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
	if err != nil {
		return nil, err
	}
	list := &corev1.PodList{}
	if err := f.Client.List(ctx, list, client.InNamespace(namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, err
	}
	pods := make([]corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.DeletionTimestamp != nil || !metav1.IsControlledBy(pod, ds) {
			continue
		}
		pods = append(pods, *pod)
	}
	sort.Slice(pods, func(i, j int) bool {
		if pods[i].Spec.NodeName != pods[j].Spec.NodeName {
			return pods[i].Spec.NodeName < pods[j].Spec.NodeName
		}
		return pods[i].Name < pods[j].Name
	})
	return pods, nil
}

func rolloutPodsByNode(pods []corev1.Pod) (map[string]corev1.Pod, []string, error) {
	byNode := make(map[string]corev1.Pod, len(pods))
	for i := range pods {
		if pods[i].Spec.NodeName == "" {
			return nil, nil, fmt.Errorf("pinger Pod %s/%s is not scheduled", pods[i].Namespace, pods[i].Name)
		}
		if _, exists := byNode[pods[i].Spec.NodeName]; exists {
			return nil, nil, fmt.Errorf("multiple pinger Pods are assigned to Node %s", pods[i].Spec.NodeName)
		}
		byNode[pods[i].Spec.NodeName] = pods[i]
	}
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	return byNode, nodes, nil
}

func rolloutPingerContainer(pod *corev1.PodSpec) *corev1.Container {
	index := rolloutContainerIndex(pod, rolloutPingerContainerName)
	if index < 0 {
		return nil
	}
	return &pod.Containers[index]
}

func rolloutContainerIndex(pod *corev1.PodSpec, name string) int {
	for i := range pod.Containers {
		if pod.Containers[i].Name == name {
			return i
		}
	}
	return -1
}

func rolloutPingerIntervalSeconds(ds *appsv1.DaemonSet) (int, error) {
	container := rolloutPingerContainer(&ds.Spec.Template.Spec)
	if container == nil {
		return 0, fmt.Errorf("DaemonSet %s has no %s container", ds.Name, rolloutPingerContainerName)
	}
	for _, arg := range container.Args {
		value, found := strings.CutPrefix(arg, "--interval=")
		if !found {
			continue
		}
		value = strings.TrimSuffix(value, "s")
		seconds, err := strconv.Atoi(value)
		if err != nil {
			return 0, fmt.Errorf("parse pinger --interval %q: %w", arg, err)
		}
		return seconds, nil
	}
	return 0, fmt.Errorf("DaemonSet %s pinger container has no --interval argument", ds.Name)
}

func rolloutWaitManualUpdate(
	ctx context.Context,
	namespace string,
	targetSeconds int,
	expectedNodes []string,
	originalByNode map[string]corev1.Pod,
) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()

	var snapshot *operatorv1.KubeOVNInstallation
	gomega.Eventually(func(g gomega.Gomega) {
		ds, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ds.Spec.UpdateStrategy.Type).To(gomega.Equal(appsv1.OnDeleteDaemonSetStrategyType))
		g.Expect(ds.Spec.UpdateStrategy.RollingUpdate).To(gomega.BeNil())
		seconds, err := rolloutPingerIntervalSeconds(ds)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(seconds).To(gomega.Equal(targetSeconds))

		pods, err := rolloutDaemonSetPods(ctx, namespace, ds)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(pods).To(gomega.HaveLen(len(expectedNodes)))
		for i := range pods {
			old, found := originalByNode[pods[i].Spec.NodeName]
			g.Expect(found).To(gomega.BeTrue())
			g.Expect(pods[i].UID).To(gomega.Equal(old.UID), "healthy OnDelete Pods must remain untouched")
		}

		var current operatorv1.KubeOVNInstallation
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &current)).To(gomega.Succeed())
		progressing := rolloutCondition(&current, "Progressing")
		g.Expect(progressing).NotTo(gomega.BeNil())
		g.Expect(progressing.Status).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(progressing.Reason).To(gomega.Equal("ManualUpdateRequired"))
		g.Expect(conditionStatus(&current, "Available")).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(conditionStatus(&current, "Degraded")).To(gomega.Equal(metav1.ConditionFalse))

		component := rolloutComponentStatus(&current, rolloutPingerName)
		g.Expect(component).NotTo(gomega.BeNil())
		g.Expect(component.ManualUpdateNodes).To(gomega.Equal(expectedNodes))
		g.Expect(component.Hung).To(gomega.BeNil())
		snapshot = current.DeepCopy()
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return snapshot
}

func rolloutHasContainerWaitingReason(pods []corev1.Pod, containerName string, reasons ...string) bool {
	allowed := make(map[string]bool, len(reasons))
	for _, reason := range reasons {
		allowed[reason] = true
	}
	for i := range pods {
		for _, status := range pods[i].Status.ContainerStatuses {
			if status.Name != containerName || status.State.Waiting == nil {
				continue
			}
			if allowed[status.State.Waiting.Reason] {
				return true
			}
		}
	}
	return false
}

func rolloutRestorePingerImage(ctx context.Context, target *corev1.Pod, image string) {
	ginkgo.GinkgoHelper()

	var pod corev1.Pod
	err := f.Client.Get(ctx, client.ObjectKeyFromObject(target), &pod)
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(pod.UID).To(gomega.Equal(target.UID))
	index := rolloutContainerIndex(&pod.Spec, rolloutPingerContainerName)
	gomega.Expect(index).To(gomega.BeNumerically(">=", 0))
	if pod.Spec.Containers[index].Image == image {
		return
	}
	path := fmt.Sprintf("/spec/containers/%d/image", index)
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": target.UID},
		{"op": "test", "path": path, "value": rolloutMissingImage},
		{"op": "replace", "path": path, "value": image},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	err = f.Client.Patch(ctx, &pod, client.RawPatch(types.JSONPatchType, patch))
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func rolloutRestoreConfiguration(
	ctx context.Context,
	original *operatorv1.KubeOVNInstallationSpec,
	originalStrategy appsv1.DaemonSetUpdateStrategy,
) {
	ginkgo.GinkgoHelper()

	// The Operator deliberately retains an installed rollout strategy when it is
	// omitted from the CR. Record the original strategy explicitly before
	// restoring the exact original spec so a removed OnDelete selection cannot
	// leak into the next test.
	if original.Config == nil || original.Config.Pinger == nil || original.Config.Pinger.UpdateStrategy == nil {
		namespace := operandNamespace(ctx)
		live, err := rolloutFetchPingerDaemonSet(ctx, namespace)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if !reflect.DeepEqual(live.Spec.UpdateStrategy, originalStrategy) {
			raw, err := json.Marshal(originalStrategy)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"pinger":{"updateStrategy":%s}}}}`, raw))
			waitReady(ctx)
		}
	}
	rolloutRestoreSpecification(ctx, original)
	waitReady(ctx)
}

func rolloutRestoreSpecification(ctx context.Context, original *operatorv1.KubeOVNInstallationSpec) {
	ginkgo.GinkgoHelper()

	gomega.Eventually(func(g gomega.Gomega) {
		var current operatorv1.KubeOVNInstallation
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &current)).To(gomega.Succeed())
		previous := current.DeepCopy()
		current.Spec = *original.DeepCopy()
		if reflect.DeepEqual(current.Spec, previous.Spec) {
			return
		}
		g.Expect(f.Client.Patch(ctx, &current, client.MergeFrom(previous))).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func rolloutCondition(in *operatorv1.KubeOVNInstallation, name string) *metav1.Condition {
	for i := range in.Status.Conditions {
		if in.Status.Conditions[i].Type == name {
			return &in.Status.Conditions[i]
		}
	}
	return nil
}

func rolloutComponentStatus(in *operatorv1.KubeOVNInstallation, name string) *operatorv1.ComponentStatus {
	for i := range in.Status.Components {
		if in.Status.Components[i].Name == name {
			return &in.Status.Components[i]
		}
	}
	return nil
}

func rolloutAppliedRevision(in *operatorv1.KubeOVNInstallation) int64 {
	if in == nil || in.Status.AppliedRevision == nil {
		return 0
	}
	return *in.Status.AppliedRevision
}
