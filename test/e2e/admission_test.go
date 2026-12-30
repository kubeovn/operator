//go:build e2e

package e2e

import (
	"context"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

var _ = ginkgo.Describe("Kube-OVN Operator admission", ginkgo.Label("admission"), ginkgo.Serial, func() {
	ginkgo.It("should reject a non-singleton Installation and allow a dry-run lifecycle change", func(ctx ginkgo.SpecContext) {
		current := installation(ctx)

		admissionE2ECheckSingleton(ctx)

		ginkgo.By("allowing a valid dry-run managementState update")
		target := operatorv1.ManagementStateUnmanaged
		if current.Spec.ManagementState != nil && *current.Spec.ManagementState == target {
			target = operatorv1.ManagementStateManaged
		}
		admissionE2EPatchInstallation(ctx, current, `{"spec":{"managementState":"`+string(target)+`"}}`)
	})

	ginkgo.It("should reject invalid configuration and immutable Installation changes without persisting them", func(ctx ginkgo.SpecContext) {
		current := installation(ctx)
		gomega.Expect(current.Spec.Config).NotTo(gomega.BeNil(), "the ready Installation must contain spec.config")
		gomega.Expect(current.Spec.Config.Namespace).NotTo(gomega.BeNil(), "the ready Installation must record spec.config.namespace")
		originalNamespace := *current.Spec.Config.Namespace
		replacementNamespace := "e2e-immutable-namespace"
		if originalNamespace == replacementNamespace {
			replacementNamespace += "-changed"
		}

		ginkgo.By("rejecting unsupported Central replica counts")
		for _, replicas := range []string{"0", "2", "4", "5"} {
			err := dryRunInstallationPatch(ctx, current, `{"spec":{"config":{"central":{"replicas":`+replicas+`}}}}`)
			admissionE2EExpectAdmissionRejected(err, "spec.config.central.replicas")
		}

		cases := []struct {
			name       string
			patch      string
			substrings []string
		}{
			{
				name:       "Recreate strategy with rollingUpdate limits",
				patch:      `{"spec":{"config":{"controller":{"strategy":{"type":"Recreate","rollingUpdate":{"maxUnavailable":"25%"}}}}}}`,
				substrings: []string{"Recreate cannot set rollingUpdate limits"},
			},
			{
				name:       "immutable namespace",
				patch:      `{"spec":{"config":{"namespace":"` + replacementNamespace + `"}}}`,
				substrings: []string{"config.namespace is immutable once set"},
			},
			{
				name:       "Adopt mode without release coordinates",
				patch:      `{"spec":{"adoption":{"mode":"Adopt","releaseName":null,"releaseNamespace":null}}}`,
				substrings: []string{"Adopt requires a source release name and namespace"},
			},
			{
				name:       "config removal",
				patch:      `{"spec":{"config":null}}`,
				substrings: []string{"spec.config cannot be removed"},
			},
		}

		for _, tc := range cases {
			ginkgo.By("rejecting " + tc.name)
			err := dryRunInstallationPatch(ctx, current, tc.patch)
			admissionE2EExpectAdmissionRejected(err, tc.substrings...)
		}

		// The CRD protects this path only after it has been explicitly set.
		ovs := current.Spec.Config.OVSOvn
		if ovs != nil && ovs.HostPaths != nil && ovs.HostPaths.OVN != nil {
			ginkgo.By("rejecting removal of the configured OVN storage path")
			err := dryRunInstallationPatch(ctx, current, `{"spec":{"config":{"ovsOvn":{"hostPaths":{"ovn":null}}}}}`)
			admissionE2EExpectAdmissionRejected(err, "config.ovsOvn.hostPaths.ovn is immutable once set")
		}

		live := installation(ctx)
		gomega.Expect(live.Spec.Config).To(gomega.Equal(current.Spec.Config), "rejected dry-run patches must not change the live configuration")
	})

	ginkgo.It("should allow administrator node placement changes while protecting Operator-managed Member fields", func(ctx ginkgo.SpecContext) {
		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		gomega.Expect(members.Items).NotTo(gomega.BeEmpty(), "a ready Installation must own at least one OVNCentralMember")
		member := members.Items[0].DeepCopy()
		originalNode := member.Spec.NodeName
		gomega.Expect(originalNode).NotTo(gomega.BeEmpty())

		ginkgo.By("allowing a dry-run nodeName-only administrator update")
		replacementNode := "e2e-admission-node"
		if originalNode == replacementNode {
			replacementNode += "-changed"
		}
		err := f.Client.Patch(
			ctx,
			member,
			client.RawPatch(types.MergePatchType, []byte(`{"spec":{"nodeName":"`+replacementNode+`"}}`)),
			client.DryRunAll,
		)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "an administrator may change only spec.nodeName")

		live := &operatorv1.OVNCentralMember{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: member.Name}, live)).To(gomega.Succeed())
		gomega.Expect(live.Spec.NodeName).To(gomega.Equal(originalNode), "dry-run placement change must not persist")

		ginkgo.By("rejecting administrator edits to Operator-managed Member metadata")
		err = f.Client.Patch(
			ctx,
			live.DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":["e2e.operator.kubeovn.io/protected"]}}`)),
			client.DryRunAll,
		)
		e2eExpectVAPDenied(err, e2ePolicyMember, "InvalidCentralMember", "metadata.finalizers is managed by the Operator")

		ginkgo.By("rejecting a change to the owning Installation reference")
		originalInstallationRef := live.Spec.InstallationRef
		err = f.Client.Patch(
			ctx,
			live.DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"spec":{"installationRef":{"uid":"00000000-0000-0000-0000-000000000000"}}}`)),
			client.DryRunAll,
		)
		admissionE2EExpectAdmissionRejected(err, "installationRef is immutable")

		after := &operatorv1.OVNCentralMember{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: member.Name}, after)).To(gomega.Succeed())
		gomega.Expect(after.Spec.NodeName).To(gomega.Equal(originalNode), "dry-run Member patches must not move the live member")
		gomega.Expect(after.Spec.InstallationRef).To(gomega.Equal(originalInstallationRef), "dry-run Member patches must not alter the live reference")

		ginkgo.By("rejecting administrator deletion of an Operator-managed Member")
		err = f.Client.Delete(ctx, live.DeepCopy(), client.DryRunAll)
		e2eExpectVAPDeniedPrefix(err, e2ePolicyMember, "MemberManagedByOperator")
		postDelete := &operatorv1.OVNCentralMember{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: member.Name}, postDelete)).To(gomega.Succeed())
		gomega.Expect(postDelete.UID).To(gomega.Equal(live.UID))
		gomega.Expect(postDelete.Spec.NodeName).To(gomega.Equal(originalNode))
		gomega.Expect(postDelete.Spec.InstallationRef).To(gomega.Equal(originalInstallationRef))
	})

	ginkgo.It("should keep Operator state out of ConfigMaps while protecting status and deletion through native policies", func(ctx ginkgo.SpecContext) {
		current := installation(ctx)
		namespace := operandNamespace(ctx)
		gomega.Expect(namespace).NotTo(gomega.BeEmpty(), "the ready Installation must configure a workload namespace")
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)

		ginkgo.By("allowing unrelated ConfigMaps")
		unrelated := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kube-ovn-e2e-unrelated-" + string(current.UID),
				Namespace: namespace,
			},
			Data: map[string]string{"purpose": "admission-control"},
		}
		gomega.Expect(f.Client.Create(ctx, unrelated)).To(gomega.Succeed())
		gomega.Expect(f.Client.Patch(
			ctx,
			unrelated.DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"data":{"updated":"true"}}`)),
		)).To(gomega.Succeed())
		gomega.Expect(f.Client.Delete(ctx, unrelated, client.Preconditions{UID: &unrelated.UID})).To(gomega.Succeed())

		ginkgo.By("allowing a ConfigMap in the old prototype state prefix because no policy matches ConfigMaps")
		prototypeArchive := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      e2eOperatorStateCMPrefix + "e2e-" + string(current.UID),
				Namespace: namespace,
			},
		}
		gomega.Expect(f.Client.Create(ctx, prototypeArchive)).To(gomega.Succeed())
		gomega.Expect(f.Client.Delete(ctx, prototypeArchive, client.Preconditions{UID: &prototypeArchive.UID})).To(gomega.Succeed())
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)

		ginkgo.By("rejecting administrator tampering with Installation status and pending state")
		beforeReconciliation, _ := frameworkAssertReconciliationReady(ctx, current)
		for _, patch := range []string{
			`{"status":{"reconciliation":{"pending":{"key":"Deployment/kube-ovn/ovn-central1","action":"delete"}}}}`,
			`{"status":{"reconciliation":null}}`,
		} {
			err := f.Client.Status().Patch(
				ctx,
				current.DeepCopy(),
				client.RawPatch(types.MergePatchType, []byte(patch)),
				client.DryRunAll,
			)
			e2eExpectVAPDenied(err, e2ePolicyStatus, "KubeOVNInstallation status may only be updated by the Kube-OVN Operator")
		}

		ginkgo.By("rejecting administrator tampering with Member status and replacement checkpoints")
		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		gomega.Expect(members.Items).NotTo(gomega.BeEmpty())
		// The forged checkpoint must pass CRD validation to exercise the status policy.
		forgedDigest := strings.Repeat("a", 64)
		err := f.Client.Status().Patch(
			ctx,
			members.Items[0].DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"status":{"replacementCheckpoint":{"current":{"digest":"`+forgedDigest+`","move":{"slot":"central-0"}}}}}`)),
			client.DryRunAll,
		)
		e2eExpectVAPDenied(err, e2ePolicyStatus, "MemberManagedByOperator", "OVNCentralMember status may only be updated by the Kube-OVN Operator")

		ginkgo.By("proving the native deletion guard and warning without changing the live Installation")
		warningClient, warnings := frameworkWarningClient()
		warnings.reset()
		err = warningClient.Delete(ctx, current.DeepCopy(), client.DryRunAll)
		e2eExpectVAPDenied(err, e2ePolicyInstallation, "ProtectedNetworkUninstall")
		gomega.Expect(warnings.contains(e2eNetworkWarningDelete, e2eNetworkWarningImpact)).To(gomega.BeTrue(), "a rejected network deletion must include the disruption warning")

		live := waitReady(ctx)
		gomega.Expect(live.UID).To(gomega.Equal(current.UID))
		gomega.Expect(live.DeletionTimestamp).To(gomega.BeNil())
		afterReconciliation, _ := frameworkAssertReconciliationReady(ctx, live)
		gomega.Expect(afterReconciliation.Applied.Revision).To(gomega.Equal(beforeReconciliation.Applied.Revision))
		gomega.Expect(afterReconciliation.Applied.ConfigHash).To(gomega.Equal(beforeReconciliation.Applied.ConfigHash))
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)
	})

	ginkgo.It("should keep deletion and status protection while the Operator is stopped", func(ctx ginkgo.SpecContext) {
		before := waitReady(ctx)
		beforeReconciliation, _ := frameworkAssertReconciliationReady(ctx, before)
		namespace := operandNamespace(ctx)
		operator := &appsv1.Deployment{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: f.OperatorNamespace, Name: f.OperatorName}, operator)).To(gomega.Succeed())
		replicas := ptr.Deref(operator.Spec.Replicas, 1)
		gomega.Expect(replicas).To(gomega.BeNumerically(">", 0))

		restoreNeeded := true
		restoreOperator := func(restoreCtx context.Context) {
			if restoreNeeded {
				scaleOperator(restoreCtx, operator, replicas)
				restoreNeeded = false
			}
		}
		ginkgo.DeferCleanup(func(cleanupCtx ginkgo.SpecContext) {
			restoreOperator(cleanupCtx)
		})
		scaleOperator(ctx, operator, 0)
		pods, err := deploymentPods(ctx, f.Client, operator)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(pods).To(gomega.BeEmpty(), "all old Operator Pods must exit before inspecting native admission")

		ginkgo.By("confirming the native delete guard and warning no longer depend on a running Operator or webhook")
		current := installation(ctx)
		warningClient, warnings := frameworkWarningClient()
		warnings.reset()
		err = warningClient.Delete(ctx, current.DeepCopy(), client.DryRunAll)
		e2eExpectVAPDenied(err, e2ePolicyInstallation, "ProtectedNetworkUninstall")
		gomega.Expect(warnings.contains(e2eNetworkWarningDelete, e2eNetworkWarningImpact)).To(gomega.BeTrue(), "a denied delete must include the disruption warning while the Operator is stopped")

		ginkgo.By("allowing an authorized dry-run delete with a warning while the Operator is stopped")
		authorized := []client.DeleteOption{
			client.Preconditions{UID: &current.UID},
			client.GracePeriodSeconds(0),
			client.PropagationPolicy(metav1.DeletePropagationBackground),
			client.DryRunAll,
		}
		warnings.reset()
		gomega.Expect(warningClient.Delete(ctx, current.DeepCopy(), authorized...)).To(gomega.Succeed())
		gomega.Expect(warnings.contains(e2eNetworkWarningDelete, e2eNetworkWarningImpact)).To(gomega.BeTrue(), "an admitted delete must include the disruption warning while the Operator is stopped")

		ginkgo.By("confirming /status remains protected while the Operator is stopped")
		err = f.Client.Status().Patch(
			ctx,
			current.DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"status":{"reconciliation":{"pending":{"key":"forged","action":"delete"}}}}`)),
			client.DryRunAll,
		)
		e2eExpectVAPDenied(err, e2ePolicyStatus, "KubeOVNInstallation status may only be updated by the Kube-OVN Operator")

		live := installation(ctx)
		gomega.Expect(live.UID).To(gomega.Equal(before.UID))
		gomega.Expect(live.DeletionTimestamp).To(gomega.BeNil())

		restoreOperator(ctx)
		after := waitReady(ctx)
		gomega.Expect(after.UID).To(gomega.Equal(before.UID))
		afterReconciliation, _ := frameworkAssertReconciliationReady(ctx, after)
		gomega.Expect(afterReconciliation.Applied.Revision).To(gomega.Equal(beforeReconciliation.Applied.Revision))
		gomega.Expect(afterReconciliation.Applied.ConfigHash).To(gomega.Equal(beforeReconciliation.Applied.ConfigHash))
		frameworkAssertNoOperatorStateConfigMap(ctx, namespace)
	})
})

func admissionE2ECheckSingleton(ctx context.Context) {
	ginkgo.GinkgoHelper()
	ginkgo.By("submitting a dry-run non-singleton Installation")
	nonSingleton := &operatorv1.KubeOVNInstallation{
		TypeMeta: metav1.TypeMeta{
			APIVersion: operatorv1.GroupVersion.String(),
			Kind:       "KubeOVNInstallation",
		},
		ObjectMeta: metav1.ObjectMeta{Name: "not-cluster"},
		Spec: operatorv1.KubeOVNInstallationSpec{
			Config: &operatorv1.Config{},
		},
	}
	err := f.Client.Create(ctx, nonSingleton, client.DryRunAll)
	// The CRD CEL rule or the native admission policy can reject this request.
	admissionE2EExpectAdmissionRejected(err, "NonSingletonInstallation", "KubeOVNInstallation must be named cluster")
}

func admissionE2EPatchInstallation(ctx ginkgo.SpecContext, current *operatorv1.KubeOVNInstallation, patch string) {
	ginkgo.GinkgoHelper()
	err := dryRunInstallationPatch(ctx, current, patch)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func admissionE2EExpectAdmissionRejected(err error, substrings ...string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(apierrors.IsInvalid(err) || apierrors.IsForbidden(err)).To(
		gomega.BeTrue(),
		"expected an Invalid or Forbidden admission response, got %v",
		err,
	)
	gomega.Expect(err.Error()).NotTo(gomega.ContainSubstring("admission webhook"))
	for _, substring := range substrings {
		gomega.Expect(err.Error()).To(gomega.ContainSubstring(substring))
	}
}
