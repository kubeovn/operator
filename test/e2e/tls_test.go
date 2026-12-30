//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const (
	tlsE2ESecretName     = "kube-ovn-tls"
	tlsE2EMissingDataKey = "cacert"
)

var _ = ginkgo.Describe("Kube-OVN Operator OVN TLS", ginkgo.Label("tls"), ginkgo.Serial, func() {
	ginkgo.It("reports a deleted TLS Secret and accepts external restoration without taking ownership", func(ctx ginkgo.SpecContext) {
		namespace, original, _ := tlsE2ERequireEnabled(ctx)
		key := client.ObjectKeyFromObject(original)
		// Restore only the original credentials. A new external Secret must
		// not inherit the old UID or the Operator's ownership metadata.
		restore := func(ctx context.Context) error {
			return f.Client.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: original.Name},
				Type:       original.Type,
				Data:       original.Data,
			})
		}
		ginkgo.By("deleting the initialized Secret while keeping its credentials in memory")
		gomega.Expect(f.Client.Delete(ctx, original, client.Preconditions{UID: &original.UID})).To(gomega.Succeed())
		restored := false
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			if !restored {
				gomega.Expect(client.IgnoreAlreadyExists(restore(ctx))).To(gomega.Succeed())
			}
		})
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(tlsE2EConditionStatus(current, "Degraded")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(tlsE2EConditionReason(current, "Degraded")).To(gomega.Equal("InvalidTLSConfiguration"))
			g.Expect(current.Status.TLS).NotTo(gomega.BeNil())
			g.Expect(current.Status.TLS.EffectiveEnabled).To(gomega.HaveValue(gomega.BeFalse()))
			g.Expect(apierrors.IsNotFound(f.Client.Get(ctx, key, &corev1.Secret{}))).To(gomega.BeTrue())
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())

		ginkgo.By("restoring the original trust under a new Secret UID")
		gomega.Expect(restore(ctx)).To(gomega.Succeed())
		restored = true
		ready := waitReady(ctx)
		live := tlsE2EGetSecret(ctx, namespace)
		gomega.Expect(live.UID).NotTo(gomega.Equal(original.UID))
		gomega.Expect(metav1.IsControlledBy(live, ready)).To(gomega.BeFalse())
		gomega.Expect(ready.Status.Reconciliation.Inventory).NotTo(gomega.HaveKey("Secret/" + namespace + "/" + original.Name))
		tlsE2EAssertSecretDataUnchanged(original, live)
		tlsE2EAssertHealthMatchesSecret(ready, live)
		tlsE2EAssertNoSecretMaterial(ctx, ready, live)
	})

	ginkgo.It("reports an invalid TLS Secret without replacing credentials and recovers after administrator repair", func(ctx ginkgo.SpecContext) {
		namespace, original, _ := tlsE2ERequireEnabled(ctx)
		ginkgo.By("removing one data key while preserving the Secret identity")
		var missingValue []byte
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			gomega.Eventually(func() error {
				return tlsE2ERestoreSecretKey(cleanupCtx, namespace, original.UID, tlsE2EMissingDataKey, missingValue)
			}, timeout, poll).WithContext(cleanupCtx).Should(gomega.Succeed())
		})
		tlsE2ERemoveSecretKey(ctx, namespace, original.UID, tlsE2EMissingDataKey, &missingValue)

		ginkgo.By("observing InvalidTLSConfiguration without credential recreation")
		var faulted *operatorv1.KubeOVNInstallation
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Status.TLS).NotTo(gomega.BeNil(), "status.tls must describe the observed TLS state")
			g.Expect(current.Status.TLS.EffectiveEnabled).NotTo(gomega.BeNil())
			g.Expect(*current.Status.TLS.EffectiveEnabled).To(gomega.BeFalse(), "invalid credentials must not be reported as effective")
			g.Expect(tlsE2EConditionStatus(current, "Degraded")).To(gomega.Equal(metav1.ConditionTrue))
			g.Expect(tlsE2EConditionReason(current, "Degraded")).To(gomega.Equal("InvalidTLSConfiguration"))
			faulted = current
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		live := tlsE2EGetSecret(ctx, namespace)
		gomega.Expect(live.UID).To(gomega.Equal(original.UID), "the Operator must preserve the existing Secret instead of replacing it")
		expectedData := maps.Clone(original.Data)
		delete(expectedData, tlsE2EMissingDataKey)
		gomega.Expect(maps.EqualFunc(live.Data, expectedData, bytes.Equal)).To(gomega.BeTrue(), "only the removed CA key may differ during the fault")
		tlsE2EAssertNoSecretMaterial(ctx, faulted, original)

		ginkgo.By("restoring the administratively removed key and waiting for trust verification")
		gomega.Eventually(func() error {
			return tlsE2ERestoreSecretKey(ctx, namespace, original.UID, tlsE2EMissingDataKey, missingValue)
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		recovered := waitReady(ctx)
		repaired := tlsE2EGetSecret(ctx, namespace)
		gomega.Expect(repaired.UID).To(gomega.Equal(original.UID), "administrator repair must not require Secret recreation")
		tlsE2EAssertSecretDataUnchanged(original, repaired)
		tlsE2EAssertHealthMatchesSecret(recovered, repaired)
		tlsE2EAssertNoSecretMaterial(ctx, recovered, repaired)
	})

	ginkgo.It("rejects changing the active OVN TLS mode without rolling workloads or changing trust", func(ctx ginkgo.SpecContext) {
		namespace, original, owner := tlsE2ERequireEnabled(ctx)
		ginkgo.By("recording trust and workload templates before the rejected change")
		beforeWorkloads := tlsE2ESnapshotWorkloads(ctx, namespace, owner)
		gomega.Expect(beforeWorkloads).To(gomega.HaveKey("Deployment/kube-ovn-controller"))
		gomega.Expect(beforeWorkloads).To(gomega.HaveKey("DaemonSet/kube-ovn-cni"))
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			gomega.Eventually(func() error {
				return tlsE2ESetDesiredEnabled(cleanupCtx, true)
			}, timeout, poll).WithContext(cleanupCtx).Should(gomega.Succeed())
		})
		gomega.Eventually(func() error {
			return tlsE2ESetDesiredEnabled(ctx, false)
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		ginkgo.By("observing UnsupportedTLSTransition with the active trust and templates preserved")
		var rejected *operatorv1.KubeOVNInstallation
		gomega.Eventually(func(g gomega.Gomega) {
			current := &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
			g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
			g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
			fault := apimeta.FindStatusCondition(current.Status.Conditions, "Degraded")
			g.Expect(fault).NotTo(gomega.BeNil())
			g.Expect(fault.Status).To(gomega.Equal(metav1.ConditionTrue))
			// The controller may wrap the field-specific diagnostic in UnsafeConfigurationChange.
			g.Expect(strings.Contains(fault.Reason+" "+fault.Message, "UnsupportedTLSTransition")).To(gomega.BeTrue(), "expected UnsupportedTLSTransition diagnostic")
			g.Expect(current.Status.TLS).NotTo(gomega.BeNil())
			g.Expect(current.Status.TLS.EffectiveEnabled).NotTo(gomega.BeNil())
			g.Expect(*current.Status.TLS.EffectiveEnabled).To(gomega.BeTrue(), "rejected mode changes must leave active TLS enabled")
			rejected = current
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		live := tlsE2EGetSecret(ctx, namespace)
		gomega.Expect(live.UID).To(gomega.Equal(original.UID), "a rejected transition must not replace active trust")
		tlsE2EAssertSecretDataUnchanged(original, live)
		gomega.Expect(tlsE2ESnapshotWorkloads(ctx, namespace, owner)).To(gomega.Equal(beforeWorkloads), "a rejected transition must not change workload templates")
		tlsE2EAssertNoSecretMaterial(ctx, rejected, original)

		ginkgo.By("restoring the requested mode and confirming convergence")
		gomega.Eventually(func() error {
			return tlsE2ESetDesiredEnabled(ctx, true)
		}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())

		converged := waitReady(ctx)
		after := tlsE2EGetSecret(ctx, namespace)
		gomega.Expect(after.UID).To(gomega.Equal(original.UID))
		tlsE2EAssertSecretDataUnchanged(original, after)
		gomega.Expect(tlsE2ESnapshotWorkloads(ctx, namespace, owner)).To(gomega.Equal(beforeWorkloads))
		tlsE2EAssertHealthMatchesSecret(converged, after)
	})
})

func tlsE2ERequireEnabled(ctx context.Context) (string, *corev1.Secret, *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	current := waitReady(ctx)
	gomega.Expect(current.Spec.Config).NotTo(gomega.BeNil(), "the tls suite requires spec.config")
	gomega.Expect(tlsE2EDesiredEnabled(current)).To(gomega.BeTrue(), "the tls suite requires spec.config.networking.tls.enabled=true")
	namespace := operandNamespace(ctx)
	secret := tlsE2EGetSecret(ctx, namespace)
	gomega.Expect(secret.UID).NotTo(gomega.BeEmpty(), "kube-ovn-tls must exist in the API server")
	gomega.Expect(tlsE2EComplete(secret)).To(gomega.BeTrue(), "the tls suite requires a complete kube-ovn-tls Secret")
	tlsE2EAssertHealthMatchesSecret(current, secret)
	return namespace, secret, current
}

func tlsE2EAssertSecretDataUnchanged(before, after *corev1.Secret) {
	ginkgo.GinkgoHelper()
	// Keep the comparison boolean so an assertion failure cannot print the private key.
	gomega.Expect(maps.EqualFunc(before.Data, after.Data, bytes.Equal)).To(gomega.BeTrue(), "OVN TLS Secret data changed")
}

func tlsE2EConditionStatus(current *operatorv1.KubeOVNInstallation, conditionType string) metav1.ConditionStatus {
	for _, condition := range current.Status.Conditions {
		if condition.Type == conditionType {
			return condition.Status
		}
	}
	return ""
}

func tlsE2EConditionReason(current *operatorv1.KubeOVNInstallation, conditionType string) string {
	for _, condition := range current.Status.Conditions {
		if condition.Type == conditionType {
			return condition.Reason
		}
	}
	return ""
}

func tlsE2EDesiredEnabled(current *operatorv1.KubeOVNInstallation) bool {
	if current.Spec.Config == nil || current.Spec.Config.Networking == nil ||
		current.Spec.Config.Networking.TLS == nil || current.Spec.Config.Networking.TLS.Enabled == nil {
		return false
	}
	return *current.Spec.Config.Networking.TLS.Enabled
}

func tlsE2EGetSecret(ctx context.Context, namespace string) *corev1.Secret {
	ginkgo.GinkgoHelper()
	secret := &corev1.Secret{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: tlsE2ESecretName}, secret)).To(gomega.Succeed())
	return secret
}

func tlsE2ESecretHasKey(secret *corev1.Secret, key string) bool {
	value, exists := secret.Data[key]
	return exists && len(value) > 0
}

func tlsE2EComplete(secret *corev1.Secret) bool {
	return tlsE2ESecretHasKey(secret, "cacert") &&
		tlsE2ESecretHasKey(secret, "cert") &&
		tlsE2ESecretHasKey(secret, "key")
}

func tlsE2ERemoveSecretKey(ctx context.Context, namespace string, uid types.UID, key string, removed *[]byte) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func() error {
		live := &corev1.Secret{}
		if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: tlsE2ESecretName}, live); err != nil {
			return err
		}
		if live.UID != uid {
			return gomega.StopTrying(fmt.Sprintf("TLS Secret UID changed from %s to %s before fault injection", uid, live.UID))
		}
		value, exists := live.Data[key]
		if !exists || len(value) == 0 {
			if len(*removed) > 0 {
				return nil
			}
			return gomega.StopTrying(fmt.Sprintf("TLS Secret key %q disappeared before fault injection", key))
		}
		// Record the value from this exact revision before patching. If the
		// response is lost, cleanup still restores the material that was removed.
		*removed = append((*removed)[:0], value...)
		base := live.DeepCopy()
		delete(live.Data, key)
		return f.Client.Patch(ctx, live, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
}

func tlsE2ERestoreSecretKey(ctx context.Context, namespace string, uid types.UID, key string, value []byte) error {
	live := &corev1.Secret{}
	if err := f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: tlsE2ESecretName}, live); err != nil {
		return err
	}
	if tlsE2ESecretHasKey(live, key) {
		return nil
	}
	if len(value) == 0 {
		return gomega.StopTrying(fmt.Sprintf("no captured value is available to restore TLS Secret key %q", key))
	}
	if live.UID != uid {
		if tlsE2EComplete(live) {
			return nil
		}
		return gomega.StopTrying(fmt.Sprintf("TLS Secret was recreated with UID %s and is still incomplete", live.UID))
	}
	base := live.DeepCopy()
	if live.Data == nil {
		live.Data = map[string][]byte{}
	}
	live.Data[key] = append([]byte(nil), value...)
	return f.Client.Patch(ctx, live, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func tlsE2ESetDesiredEnabled(ctx context.Context, enabled bool) error {
	current := &operatorv1.KubeOVNInstallation{}
	if err := f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current); err != nil {
		return err
	}
	if tlsE2EDesiredEnabled(current) == enabled {
		return nil
	}
	if current.Spec.Config == nil || current.Spec.Config.Networking == nil || current.Spec.Config.Networking.TLS == nil {
		return errors.New("spec.config.networking.tls is not initialized")
	}
	base := current.DeepCopy()
	value := enabled
	current.Spec.Config.Networking.TLS.Enabled = &value
	return f.Client.Patch(ctx, current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func tlsE2EAssertHealthMatchesSecret(current *operatorv1.KubeOVNInstallation, secret *corev1.Secret) {
	ginkgo.GinkgoHelper()
	gomega.Expect(current.Status.TLS).NotTo(gomega.BeNil(), "status.tls must be populated")
	gomega.Expect(current.Status.TLS.EffectiveEnabled).NotTo(gomega.BeNil())
	gomega.Expect(*current.Status.TLS.EffectiveEnabled).To(gomega.BeTrue())

	block, _ := pem.Decode(secret.Data["cert"])
	gomega.Expect(block).NotTo(gomega.BeNil(), "kube-ovn-tls cert data must contain a PEM certificate")
	certificate, err := x509.ParseCertificate(block.Bytes)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "kube-ovn-tls cert data must parse")
	gomega.Expect(current.Status.TLS.NotAfterTime).NotTo(gomega.BeNil())
	gomega.Expect(current.Status.TLS.LastRotationTime).NotTo(gomega.BeNil())
	gomega.Expect(current.Status.TLS.NotAfterTime.Time.Equal(certificate.NotAfter)).To(gomega.BeTrue(), "status.tls.notAfterTime must reflect the live certificate")
	gomega.Expect(current.Status.TLS.LastRotationTime.Time.Equal(certificate.NotBefore)).To(gomega.BeTrue(), "status.tls.lastRotationTime must reflect the live certificate")
}

func tlsE2EAssertNoSecretMaterial(ctx context.Context, current *operatorv1.KubeOVNInstallation, secret *corev1.Secret) {
	ginkgo.GinkgoHelper()
	encodedCurrent, err := json.Marshal(current)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	raw := &unstructured.Unstructured{}
	raw.SetAPIVersion(operatorv1.GroupVersion.String())
	raw.SetKind("KubeOVNInstallation")
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, raw)).To(gomega.Succeed())
	encodedStatus, err := json.Marshal(raw.Object["status"])
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, key := range []string{"cacert", "cert", "key"} {
		value := secret.Data[key]
		if len(value) == 0 {
			continue
		}
		encodedString, err := json.Marshal(string(value))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(bytes.Contains(encodedCurrent, encodedString[1:len(encodedString)-1])).To(gomega.BeFalse(), "KubeOVNInstallation must not contain secret data")
		gomega.Expect(bytes.Contains(encodedStatus, encodedString[1:len(encodedString)-1])).To(gomega.BeFalse(), "KubeOVNInstallation status.reconciliation must not contain secret data")
		encodedValue := []byte(base64.StdEncoding.EncodeToString(value))
		gomega.Expect(bytes.Contains(encodedCurrent, encodedValue)).To(gomega.BeFalse(), "KubeOVNInstallation must not contain base64 secret data")
		gomega.Expect(bytes.Contains(encodedStatus, encodedValue)).To(gomega.BeFalse(), "KubeOVNInstallation status.reconciliation must not contain base64 secret data")
	}
	gomega.Expect(bytes.Contains(encodedCurrent, []byte("PRIVATE KEY"))).To(gomega.BeFalse(), "KubeOVNInstallation must not expose private key material")
	gomega.Expect(bytes.Contains(encodedStatus, []byte("PRIVATE KEY"))).To(gomega.BeFalse(), "KubeOVNInstallation status.reconciliation must not expose private key material")
}

type tlsE2EWorkloadSnapshot struct {
	UID          types.UID
	Generation   int64
	TemplateHash [sha256.Size]byte
}

func tlsE2ESnapshotWorkloads(ctx context.Context, namespace string, owner *operatorv1.KubeOVNInstallation) map[string]tlsE2EWorkloadSnapshot {
	ginkgo.GinkgoHelper()
	deployments := &appsv1.DeploymentList{}
	gomega.Expect(f.Client.List(ctx, deployments, client.InNamespace(namespace))).To(gomega.Succeed())
	daemonSets := &appsv1.DaemonSetList{}
	gomega.Expect(f.Client.List(ctx, daemonSets, client.InNamespace(namespace))).To(gomega.Succeed())
	snapshot := make(map[string]tlsE2EWorkloadSnapshot, len(deployments.Items)+len(daemonSets.Items))
	record := func(kind string, workload metav1.Object, template *corev1.PodTemplateSpec) {
		if !metav1.IsControlledBy(workload, owner) {
			return
		}
		encodedTemplate, err := json.Marshal(template)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		snapshot[kind+"/"+workload.GetName()] = tlsE2EWorkloadSnapshot{
			UID:          workload.GetUID(),
			Generation:   workload.GetGeneration(),
			TemplateHash: sha256.Sum256(encodedTemplate),
		}
	}
	for i := range deployments.Items {
		workload := &deployments.Items[i]
		record("Deployment", workload, &workload.Spec.Template)
	}
	for i := range daemonSets.Items {
		workload := &daemonSets.Items[i]
		record("DaemonSet", workload, &workload.Spec.Template)
	}
	return snapshot
}
