package manager

import (
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

func TestNewSchemeRegistersTypedAPIs(t *testing.T) {
	scheme := testScheme(t)
	for _, gvk := range []schema.GroupVersionKind{
		operatorv1alpha1.SchemeGroupVersion.WithKind("KubeOVNInstallation"),
		operatorv1alpha1.SchemeGroupVersion.WithKind("KubeOVNInstallationList"),
		operatorv1alpha1.SchemeGroupVersion.WithKind("OVNCentralMember"),
		operatorv1alpha1.SchemeGroupVersion.WithKind("OVNCentralMemberList"),
		admissionregistrationv1.SchemeGroupVersion.WithKind("ValidatingAdmissionPolicy"),
		admissionregistrationv1.SchemeGroupVersion.WithKind("ValidatingAdmissionPolicyBinding"),
		schema.FromAPIVersionAndKind("v1", "Pod"),
		schema.FromAPIVersionAndKind("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
	} {
		if !scheme.Recognizes(gvk) {
			t.Errorf("scheme does not recognize %v", gvk)
		}
	}
}
