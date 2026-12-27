//go:build e2e

package e2e

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	admissionE2EMemberWebhook    = "validate-member.operator.kubeovn.io"
	admissionE2EConfigMapWebhook = "validate-configmap.operator.kubeovn.io"
	admissionE2EJournalName      = "kube-ovn-operator-applied-config"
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

		live := installation(ctx)
		gomega.Expect(live.Spec.Config).NotTo(gomega.BeNil())
		gomega.Expect(live.Spec.Config.Namespace).NotTo(gomega.BeNil())
		gomega.Expect(*live.Spec.Config.Namespace).To(gomega.Equal(originalNamespace), "rejected dry-run patches must not change the live Installation")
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
		admissionE2EExpectWebhookDenied(err, admissionE2EMemberWebhook, "InvalidCentralMember")
		gomega.Expect(err.Error()).To(gomega.ContainSubstring("metadata.finalizers is managed by the Operator"))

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
		admissionE2EExpectWebhookDenied(err, admissionE2EMemberWebhook, "MemberManagedByOperator")
	})

	ginkgo.It("should protect the Operator journal while allowing unrelated ConfigMaps", func(ctx ginkgo.SpecContext) {
		current := installation(ctx)
		namespace := operandNamespace(ctx)
		gomega.Expect(namespace).NotTo(gomega.BeEmpty(), "the ready Installation must configure a workload namespace")

		ginkgo.By("allowing an unrelated ConfigMap outside the protected name prefix")
		unrelated := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kube-ovn-e2e-unrelated-" + string(current.UID),
				Namespace: namespace,
			},
			Data: map[string]string{"purpose": "admission-control"},
		}
		gomega.Expect(f.Client.Create(ctx, unrelated, client.DryRunAll)).To(gomega.Succeed())

		ginkgo.By("rejecting creation of a ConfigMap in the reserved journal namespace prefix")
		reservedArchive := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      admissionE2EJournalName + "-e2e-" + string(current.UID),
				Namespace: namespace,
			},
		}
		err := f.Client.Create(ctx, reservedArchive, client.DryRunAll)
		admissionE2EExpectWebhookDenied(err, admissionE2EConfigMapWebhook, "ProtectedOperatorRecord")

		ginkgo.By("rejecting ordinary updates and deletion of the active Operator journal")
		journal := &corev1.ConfigMap{}
		gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: admissionE2EJournalName}, journal)).To(gomega.Succeed(), "the ready Installation must have an active Operator journal")
		err = f.Client.Patch(
			ctx,
			journal.DeepCopy(),
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"e2e.operator.kubeovn.io/dry-run":"true"}}}`)),
			client.DryRunAll,
		)
		admissionE2EExpectWebhookDenied(err, admissionE2EConfigMapWebhook, "ProtectedOperatorRecord")

		err = f.Client.Delete(ctx, journal.DeepCopy(), client.DryRunAll)
		admissionE2EExpectWebhookDenied(err, admissionE2EConfigMapWebhook, "ProtectedOperatorRecord")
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
	// The CRD's CEL rule can reject this request before the webhook runs.
	admissionE2EExpectAdmissionRejected(err, "NonSingletonInstallation", "KubeOVNInstallation must be named cluster")
}

func admissionE2EPatchInstallation(ctx ginkgo.SpecContext, current *operatorv1.KubeOVNInstallation, patch string) {
	ginkgo.GinkgoHelper()
	err := dryRunInstallationPatch(ctx, current, patch)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func admissionE2EExpectWebhookDenied(err error, webhookName, reasonCode string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(apierrors.IsForbidden(err)).To(gomega.BeTrue(), "expected a Forbidden response from %s, got %v", webhookName, err)
	gomega.Expect(err.Error()).To(gomega.ContainSubstring(webhookName))
	gomega.Expect(err.Error()).To(gomega.ContainSubstring(reasonCode))
}

func admissionE2EExpectAdmissionRejected(err error, substrings ...string) {
	ginkgo.GinkgoHelper()
	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(apierrors.IsInvalid(err) || apierrors.IsForbidden(err)).To(
		gomega.BeTrue(),
		"expected an Invalid or Forbidden admission response, got %v",
		err,
	)
	for _, substring := range substrings {
		gomega.Expect(err.Error()).To(gomega.ContainSubstring(substring))
	}
}
