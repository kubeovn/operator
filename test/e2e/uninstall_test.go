//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	uninstallE2EEnvUID              = "E2E_UNINSTALL_UID"
	uninstallE2EInstallationFinal   = "operator.kubeovn.io/primary-cni-owner"
	uninstallE2EHoldFinalizer       = "e2e.operator.kubeovn.io/uninstall-hold"
	uninstallE2EInstallationWebhook = "validate-installation.operator.kubeovn.io"
	uninstallE2EController          = "kube-ovn-controller"
	uninstallE2ECNIDaemonSet        = "kube-ovn-cni"
	uninstallE2ENetworkWarning      = "Deleting KubeOVNInstallation/cluster"
	uninstallE2ENetworkImpact       = "interrupt Pod networking"
	uninstallE2ERetainedLabel       = "e2e.operator.kubeovn.io/retained"
)

type uninstallE2EWarningRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *uninstallE2EWarningRecorder) HandleWarningHeader(_ int, _, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, text)
}

func (r *uninstallE2EWarningRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = nil
}

func (r *uninstallE2EWarningRecorder) containsNetworkWarning() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, message := range r.messages {
		if strings.Contains(message, uninstallE2ENetworkWarning) && strings.Contains(message, uninstallE2ENetworkImpact) {
			return true
		}
	}
	return false
}

var _ = ginkgo.Describe("Kube-OVN protected uninstall", ginkgo.Label("uninstall"), ginkgo.Serial, ginkgo.Ordered, func() {
	var (
		expectedUID    types.UID
		namespace      string
		admission      client.Client
		warningRecords *uninstallE2EWarningRecorder
	)

	ginkgo.BeforeAll(func(ctx ginkgo.SpecContext) {
		ginkgo.By("verifying the disposable fixture UID and preparing a warning-capturing API client")
		requested := strings.TrimSpace(os.Getenv(uninstallE2EEnvUID))
		gomega.Expect(requested).NotTo(gomega.BeEmpty(), "%s must contain the UID of the Installation to uninstall", uninstallE2EEnvUID)

		ready := waitReady(ctx)
		gomega.Expect(ready.DeletionTimestamp).To(gomega.BeNil(), "the Installation must not already be terminating")
		gomega.Expect(string(ready.UID)).To(gomega.Equal(requested), "%s must exactly match KubeOVNInstallation/%s UID", uninstallE2EEnvUID, operatorv1.InstallationName)
		expectedUID = ready.UID
		namespace = operandNamespace(ctx)

		config := rest.CopyConfig(f.Config)
		warningRecords = &uninstallE2EWarningRecorder{}
		config.WarningHandler = warningRecords
		var err error
		admission, err = client.New(config, client.Options{Scheme: f.Client.Scheme()})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	})

	ginkgo.It("should reject ordinary or ambiguous deletion without changing the Installation", func(ctx ginkgo.SpecContext) {
		validOptions := []client.DeleteOption{
			client.GracePeriodSeconds(0),
			client.PropagationPolicy(metav1.DeletePropagationBackground),
		}
		cases := []struct {
			name    string
			options []client.DeleteOption
		}{
			{name: "missing DeleteOptions"},
			{name: "positive grace period", options: []client.DeleteOption{client.GracePeriodSeconds(1), client.PropagationPolicy(metav1.DeletePropagationBackground)}},
			{name: "missing propagation policy", options: []client.DeleteOption{client.GracePeriodSeconds(0)}},
			{name: "foreground propagation", options: []client.DeleteOption{client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationForeground)}},
			{name: "orphan propagation", options: []client.DeleteOption{client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationOrphan)}},
		}

		for _, tc := range cases {
			ginkgo.By("rejecting named deletion with " + tc.name)
			warningRecords.reset()
			options := append([]client.DeleteOption{}, tc.options...)
			options = append(options, client.DryRunAll)
			target := installation(ctx).DeepCopy()
			err := admission.Delete(ctx, target, options...)
			uninstallE2EExpectDenied(err, uninstallE2EInstallationWebhook, "ProtectedNetworkUninstall")
			gomega.Expect(warningRecords.containsNetworkWarning()).To(gomega.BeTrue(), "a rejected network deletion must include the disruption warning")
		}

		ginkgo.By("rejecting collection deletion")
		warningRecords.reset()
		err := admission.DeleteAllOf(ctx, &operatorv1.KubeOVNInstallation{}, client.DryRunAll)
		uninstallE2EExpectDenied(err, uninstallE2EInstallationWebhook, "ProtectedNetworkUninstall")
		gomega.Expect(warningRecords.containsNetworkWarning()).To(gomega.BeTrue(), "a rejected collection deletion must include the disruption warning")

		ginkgo.By("confirming all rejected dry-run requests left the live singleton untouched")
		live := waitReady(ctx)
		gomega.Expect(live.UID).To(gomega.Equal(expectedUID))
		gomega.Expect(live.DeletionTimestamp).To(gomega.BeNil())
		gomega.Expect(live.Finalizers).To(gomega.ContainElement(uninstallE2EInstallationFinal))

		ginkgo.By("rejecting an authorized delete while management is Unmanaged")
		baseline := live.Spec.DeepCopy().ManagementState
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			value := "null"
			if baseline != nil {
				value = fmt.Sprintf("%q", string(*baseline))
			}
			patchInstallation(cleanupCtx, fmt.Sprintf(`{"spec":{"managementState":%s}}`, value))
			if baseline == nil || *baseline == operatorv1.ManagementStateManaged {
				waitReady(cleanupCtx)
			}
		})
		patchInstallation(ctx, `{"spec":{"managementState":"Unmanaged"}}`)
		gomega.Eventually(func(g gomega.Gomega) {
			current := installation(ctx)
			g.Expect(current.UID).To(gomega.Equal(expectedUID))
			g.Expect(conditionStatus(current, "ReconciliationPaused")).To(gomega.Equal(metav1.ConditionTrue), "the Operator must settle the current pass and report ReconciliationPaused=True")
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		warningRecords.reset()
		current := installation(ctx)
		err = admission.Delete(ctx, current.DeepCopy(), append(validOptions, client.DryRunAll)...)
		uninstallE2EExpectDenied(err, uninstallE2EInstallationWebhook, "ManagementStateUnmanaged")
		gomega.Expect(warningRecords.containsNetworkWarning()).To(gomega.BeTrue(), "a managed-state rejection must include the disruption warning")

		stillPresent := installation(ctx)
		gomega.Expect(stillPresent.UID).To(gomega.Equal(expectedUID))
		gomega.Expect(stillPresent.DeletionTimestamp).To(gomega.BeNil())
	})

	ginkgo.It("should pause cleanup on a terminating dependency, resume after Operator restart, and preserve retained resources", func(ctx ginkgo.SpecContext) {
		ginkgo.By("verifying the guarded Installation is managed and ready")
		ready := waitReady(ctx)
		gomega.Expect(ready.UID).To(gomega.Equal(expectedUID))
		gomega.Expect(ready.DeletionTimestamp).To(gomega.BeNil())
		gomega.Expect(ready.Finalizers).To(gomega.ContainElement(uninstallE2EInstallationFinal))
		gomega.Expect(ready.Spec.ManagementState == nil || *ready.Spec.ManagementState == operatorv1.ManagementStateManaged).To(gomega.BeTrue())
		namespace = operandNamespace(ctx)

		suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
		tenantName := "e2e-uninstall-tenant-" + suffix
		secretName := "e2e-uninstall-secret-" + suffix
		tenant := &unstructured.Unstructured{}
		tenant.SetAPIVersion("kubeovn.io/v1")
		tenant.SetKind("BgpConf")
		tenant.SetName(tenantName)
		tenant.SetLabels(map[string]string{uninstallE2ERetainedLabel: "tenant"})
		tenant.Object["spec"] = map[string]any{}
		ginkgo.By("creating real tenant data and an unowned Secret that cleanup must leave intact")
		gomega.Expect(f.Client.Create(ctx, tenant)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			uninstallE2EDeleteIfPresent(cleanupCtx, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "kubeovn.io/v1",
				"kind":       "BgpConf",
				"metadata":   map[string]any{"name": tenantName},
			}})
		})
		tenantUID := tenant.GetUID()
		gomega.Expect(tenantUID).NotTo(gomega.BeEmpty())

		tenantSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName,
				Namespace: namespace,
				Labels:    map[string]string{uninstallE2ERetainedLabel: "tenant"},
			},
			Type: corev1.SecretTypeOpaque,
			StringData: map[string]string{
				"purpose": "retained-test-fixture",
			},
		}
		gomega.Expect(f.Client.Create(ctx, tenantSecret)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			uninstallE2EDeleteIfPresent(cleanupCtx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: namespace}})
		})
		secretUID := tenantSecret.UID
		gomega.Expect(secretUID).NotTo(gomega.BeEmpty())

		ginkgo.By("recording retained Kubernetes resources and any existing Helm history without reading Secret contents")
		operandNamespaceObject := &corev1.Namespace{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: namespace}, operandNamespaceObject)).To(gomega.Succeed())
		namespaceUID := operandNamespaceObject.UID

		crdList := &apiextensionsv1.CustomResourceDefinitionList{}
		gomega.Expect(f.Client.List(ctx, crdList)).To(gomega.Succeed())
		retainedCRDs := map[string]types.UID{}
		for i := range crdList.Items {
			crd := &crdList.Items[i]
			if crd.Spec.Group == "kubeovn.io" || crd.Spec.Group == "operator.kubeovn.io" {
				retainedCRDs[crd.Name] = crd.UID
			}
		}
		gomega.Expect(retainedCRDs).NotTo(gomega.BeEmpty(), "the ready Installation must have registered its CRDs")

		helmNamespaces := map[string]struct{}{namespace: {}}
		if ready.Spec.Adoption != nil && ready.Spec.Adoption.ReleaseNamespace != nil && strings.TrimSpace(*ready.Spec.Adoption.ReleaseNamespace) != "" {
			helmNamespaces[*ready.Spec.Adoption.ReleaseNamespace] = struct{}{}
		}
		retainedHelm := map[client.ObjectKey]types.UID{}
		for releaseNamespace := range helmNamespaces {
			secrets := &corev1.SecretList{}
			if err := f.Client.List(ctx, secrets, client.InNamespace(releaseNamespace)); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
			}
			for i := range secrets.Items {
				secret := &secrets.Items[i]
				if secret.Type == "helm.sh/release.v1" {
					retainedHelm[client.ObjectKeyFromObject(secret)] = secret.UID
				}
			}
		}

		operatorDeployment, err := uninstallE2EOperatorDeployment(ctx)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(operatorDeployment.UID).NotTo(gomega.BeEmpty())
		operatorUID := operatorDeployment.UID

		ginkgo.By("holding the Controller Deployment after its authorized deletion starts")
		uninstallE2EAddFinalizer(ctx, namespace, uninstallE2EController, uninstallE2EHoldFinalizer)
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			uninstallE2ERemoveFinalizer(cleanupCtx, namespace, uninstallE2EController, uninstallE2EHoldFinalizer)
		})

		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		ownedMembers := 0
		for i := range members.Items {
			if uninstallE2EOwnedBy(&members.Items[i], expectedUID) {
				ownedMembers++
			}
		}
		gomega.Expect(ownedMembers).To(gomega.BeNumerically(">", 0), "a ready Installation must own Central Member records")

		ginkgo.By("confirming the explicit zero-grace Background request is admitted as a dry run with a warning")
		warningRecords.reset()
		authorizedOptions := []client.DeleteOption{
			client.Preconditions{UID: &expectedUID},
			client.GracePeriodSeconds(0),
			client.PropagationPolicy(metav1.DeletePropagationBackground),
		}
		current := installation(ctx)
		err = admission.Delete(ctx, current.DeepCopy(), append(append([]client.DeleteOption{}, authorizedOptions...), client.DryRunAll)...)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(warningRecords.containsNetworkWarning()).To(gomega.BeTrue(), "an admitted network deletion must include the disruption warning")
		afterDryRun := installation(ctx)
		gomega.Expect(afterDryRun.UID).To(gomega.Equal(expectedUID))
		gomega.Expect(afterDryRun.DeletionTimestamp).To(gomega.BeNil(), "an authorized dry run must not start deletion")

		ginkgo.By("submitting the UID-guarded authorized uninstall")
		warningRecords.reset()
		gomega.Expect(admission.Delete(ctx, current.DeepCopy(), authorizedOptions...)).To(gomega.Succeed())
		gomega.Expect(warningRecords.containsNetworkWarning()).To(gomega.BeTrue(), "an admitted network deletion must include the disruption warning")

		blocker := fmt.Sprintf("Deployment/%s/%s", namespace, uninstallE2EController)
		gomega.Eventually(func(g gomega.Gomega) {
			deployment := &appsv1.Deployment{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: uninstallE2EController}, deployment)).To(gomega.Succeed())
			g.Expect(deployment.DeletionTimestamp).NotTo(gomega.BeNil(), "the Controller Deployment should be terminating behind the test finalizer")
			g.Expect(deployment.Finalizers).To(gomega.ContainElement(uninstallE2EHoldFinalizer))

			terminating := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, terminating)).To(gomega.Succeed())
			g.Expect(terminating.UID).To(gomega.Equal(expectedUID))
			g.Expect(terminating.DeletionTimestamp).NotTo(gomega.BeNil())
			g.Expect(terminating.Finalizers).To(gomega.ContainElement(uninstallE2EInstallationFinal))
			g.Expect(terminating.Status.Uninstall).NotTo(gomega.BeNil())
			g.Expect(terminating.Status.Uninstall.Phase).NotTo(gomega.BeNil())
			g.Expect(*terminating.Status.Uninstall.Phase).To(gomega.BeElementOf(operatorv1.UninstallPhaseDeleting, operatorv1.UninstallPhaseBlocked))
			g.Expect(terminating.Status.Uninstall.Reason).NotTo(gomega.BeNil())
			g.Expect(strings.TrimSpace(*terminating.Status.Uninstall.Reason)).NotTo(gomega.BeEmpty())
			g.Expect(terminating.Status.Uninstall.Message).NotTo(gomega.BeNil())
			g.Expect(strings.TrimSpace(*terminating.Status.Uninstall.Message)).NotTo(gomega.BeEmpty())
			g.Expect(terminating.Status.Uninstall.BlockingResources).To(gomega.ContainElement(blocker))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("verifying cleanup has not advanced to the node networking DaemonSet")
		cni := &appsv1.DaemonSet{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: uninstallE2ECNIDaemonSet}, cni)).To(gomega.Succeed())
		gomega.Expect(cni.DeletionTimestamp).To(gomega.BeNil(), "dependent node networking must remain until the Controller stage completes")
		currentMembers := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, currentMembers)).To(gomega.Succeed())
		remainingMembers := 0
		for i := range currentMembers.Items {
			if uninstallE2EOwnedBy(&currentMembers.Items[i], expectedUID) {
				remainingMembers++
			}
		}
		gomega.Expect(remainingMembers).To(gomega.Equal(ownedMembers), "Central member records must remain until the Controller stage completes")

		ginkgo.By("restarting the Operator while cleanup is blocked")
		restartOperator(ctx)
		afterRestart := &operatorv1.KubeOVNInstallation{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, afterRestart)).To(gomega.Succeed())
		gomega.Expect(afterRestart.UID).To(gomega.Equal(expectedUID))
		gomega.Expect(afterRestart.DeletionTimestamp).NotTo(gomega.BeNil())
		gomega.Expect(afterRestart.Finalizers).To(gomega.ContainElement(uninstallE2EInstallationFinal))
		held := &appsv1.Deployment{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: uninstallE2EController}, held)).To(gomega.Succeed())
		gomega.Expect(held.DeletionTimestamp).NotTo(gomega.BeNil())
		gomega.Expect(held.UID).NotTo(gomega.BeEmpty())

		ginkgo.By("releasing the test finalizer so cleanup resumes and converges")
		uninstallE2ERemoveFinalizer(ctx, namespace, uninstallE2EController, uninstallE2EHoldFinalizer)

		gomega.Eventually(func(g gomega.Gomega) {
			err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, &operatorv1.KubeOVNInstallation{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "the Installation should disappear after verified cleanup, got %v", err)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("confirming disposable inventory and Member records are absent")
		gomega.Eventually(func(g gomega.Gomega) {
			remaining, err := uninstallE2ERemainingOwned(ctx, namespace, expectedUID)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(remaining).To(gomega.BeEmpty())
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("confirming the management plane and admission protection remain available")
		gomega.Eventually(func(g gomega.Gomega) {
			deployment, err := uninstallE2EOperatorDeployment(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(deployment.UID).To(gomega.Equal(operatorUID))
			g.Expect(deployment.DeletionTimestamp).To(gomega.BeNil())
			g.Expect(deployment.Status.AvailableReplicas).To(gomega.BeNumerically(">", 0))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		admissionE2ECheckSingleton(ctx)
		// A request with valid coordinates and config passes CEL. Only the
		// Installation webhook rejects supplying config on an Adopt CREATE.
		ginkgo.By("checking that the Installation webhook still rejects an Adopt request with config")
		mode, release, releaseNamespace := operatorv1.AdoptionModeAdopt, "kube-ovn", "kube-system"
		invalidImport := &operatorv1.KubeOVNInstallation{
			ObjectMeta: metav1.ObjectMeta{Name: operatorv1.InstallationName},
			Spec: operatorv1.KubeOVNInstallationSpec{
				Adoption: &operatorv1.AdoptionSpec{Mode: &mode, ReleaseName: &release, ReleaseNamespace: &releaseNamespace},
				Config:   &operatorv1.Config{},
			},
		}
		err = f.Client.Create(ctx, invalidImport, client.DryRunAll)
		uninstallE2EExpectDenied(err, uninstallE2EInstallationWebhook, "ConfigImportRequired")

		ginkgo.By("confirming CRDs, the namespace, tenant data, unowned Secrets and existing Helm history were retained")
		for name, uid := range retainedCRDs {
			currentCRD := &apiextensionsv1.CustomResourceDefinition{}
			gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, currentCRD)).To(gomega.Succeed())
			gomega.Expect(currentCRD.UID).To(gomega.Equal(uid), "CRD %s must retain its identity", name)
		}

		retainedNamespace := &corev1.Namespace{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: namespace}, retainedNamespace)).To(gomega.Succeed())
		gomega.Expect(retainedNamespace.UID).To(gomega.Equal(namespaceUID))
		gomega.Expect(retainedNamespace.DeletionTimestamp).To(gomega.BeNil())

		liveTenant := &unstructured.Unstructured{}
		liveTenant.SetAPIVersion("kubeovn.io/v1")
		liveTenant.SetKind("BgpConf")
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: tenantName}, liveTenant)).To(gomega.Succeed())
		gomega.Expect(liveTenant.GetUID()).To(gomega.Equal(tenantUID))

		liveSecret := &corev1.Secret{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, liveSecret)).To(gomega.Succeed())
		gomega.Expect(liveSecret.UID).To(gomega.Equal(secretUID))

		for key, uid := range retainedHelm {
			history := &corev1.Secret{}
			gomega.Expect(f.Client.Get(ctx, key, history)).To(gomega.Succeed())
			gomega.Expect(history.Type).To(gomega.Equal("helm.sh/release.v1"))
			gomega.Expect(history.UID).To(gomega.Equal(uid), "existing Helm history %s/%s must retain its identity", key.Namespace, key.Name)
		}
	})
})

func uninstallE2EExpectDenied(err error, webhook, reason string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected Forbidden from %s, got %v", webhook, err)
	gomega.Expect(err.Error()).To(gomega.ContainSubstring(fmt.Sprintf("admission webhook %q denied the request", webhook)))
	gomega.Expect(err.Error()).To(gomega.ContainSubstring(reason))
}

func uninstallE2EOperatorDeployment(ctx context.Context) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	err := f.Client.Get(ctx, client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}, deployment)
	return deployment, err
}

func uninstallE2EOwnedBy(object metav1.Object, uid types.UID) bool {
	owner := metav1.GetControllerOf(object)
	return owner != nil && owner.UID == uid
}

func uninstallE2EAddFinalizer(ctx context.Context, namespace, name, finalizer string) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)).To(gomega.Succeed())
		if !slices.Contains(deployment.Finalizers, finalizer) {
			deployment.Finalizers = append(deployment.Finalizers, finalizer)
		}
		g.Expect(f.Client.Update(ctx, deployment)).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func uninstallE2ERemoveFinalizer(ctx context.Context, namespace, name, finalizer string) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		deployment := &appsv1.Deployment{}
		err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, deployment)
		if apierrors.IsNotFound(err) {
			return
		}
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if !slices.Contains(deployment.Finalizers, finalizer) {
			return
		}
		deployment.Finalizers = slices.DeleteFunc(deployment.Finalizers, func(value string) bool { return value == finalizer })
		g.Expect(f.Client.Update(ctx, deployment)).To(gomega.Succeed())
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
}

func uninstallE2EDeleteIfPresent(ctx context.Context, object client.Object) {
	ginkgo.GinkgoHelper()
	err := f.Client.Delete(ctx, object, client.GracePeriodSeconds(0))
	if apierrors.IsNotFound(err) {
		return
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func uninstallE2ERemainingOwned(ctx context.Context, namespace string, ownerUID types.UID) ([]string, error) {
	remaining := []string{}
	type listSpec struct {
		kind       string
		namespaced bool
		build      func() client.ObjectList
	}
	lists := []listSpec{
		{"Deployment", true, func() client.ObjectList { return &appsv1.DeploymentList{} }},
		{"StatefulSet", true, func() client.ObjectList { return &appsv1.StatefulSetList{} }},
		{"DaemonSet", true, func() client.ObjectList { return &appsv1.DaemonSetList{} }},
		{"ReplicaSet", true, func() client.ObjectList { return &appsv1.ReplicaSetList{} }},
		{"CronJob", true, func() client.ObjectList { return &batchv1.CronJobList{} }},
		{"Job", true, func() client.ObjectList { return &batchv1.JobList{} }},
		{"Service", true, func() client.ObjectList { return &corev1.ServiceList{} }},
		{"ServiceAccount", true, func() client.ObjectList { return &corev1.ServiceAccountList{} }},
		{"ConfigMap", true, func() client.ObjectList { return &corev1.ConfigMapList{} }},
		{"Secret", true, func() client.ObjectList { return &corev1.SecretList{} }},
		{"Role", true, func() client.ObjectList { return &rbacv1.RoleList{} }},
		{"RoleBinding", true, func() client.ObjectList { return &rbacv1.RoleBindingList{} }},
		{"ClusterRole", false, func() client.ObjectList { return &rbacv1.ClusterRoleList{} }},
		{"ClusterRoleBinding", false, func() client.ObjectList { return &rbacv1.ClusterRoleBindingList{} }},
		{"OVNCentralMember", false, func() client.ObjectList { return &operatorv1.OVNCentralMemberList{} }},
	}
	for _, spec := range lists {
		list := spec.build()
		options := []client.ListOption{}
		if spec.namespaced {
			options = append(options, client.InNamespace(namespace))
		}
		if err := f.Client.List(ctx, list, options...); err != nil {
			return nil, fmt.Errorf("list %s objects: %w", spec.kind, err)
		}
		objects, err := meta.ExtractList(list)
		if err != nil {
			return nil, fmt.Errorf("extract %s objects: %w", spec.kind, err)
		}
		for _, object := range objects {
			accessor, err := meta.Accessor(object)
			if err != nil {
				return nil, fmt.Errorf("access %s object: %w", spec.kind, err)
			}
			if uninstallE2EOwnedBy(accessor, ownerUID) {
				name := accessor.GetName()
				if namespace := accessor.GetNamespace(); namespace != "" {
					name = namespace + "/" + name
				}
				remaining = append(remaining, spec.kind+"/"+name)
			}
		}
	}

	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{"app.kubernetes.io/part-of": "kube-ovn"}); err != nil {
		return nil, fmt.Errorf("list residual Kube-OVN Pods: %w", err)
	}
	for i := range pods.Items {
		remaining = append(remaining, "Pod/"+pods.Items[i].Namespace+"/"+pods.Items[i].Name)
	}
	return remaining, nil
}
