package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var managementCRDNames = []string{
	"kubeovninstallations.operator.kubeovn.io",
	"ovncentralmembers.operator.kubeovn.io",
}

// admissionPolicyNames lists the stable native ValidatingAdmissionPolicy and
// identically named ValidatingAdmissionPolicyBinding pairs required before the
// Operator reports ready.
var admissionPolicyNames = []string{
	"kube-ovn-operator-installation",
	"kube-ovn-operator-member",
	"kube-ovn-operator-member-delete",
	"kube-ovn-operator-status",
	"kube-ovn-operator-network-warning",
}

type readinessCheck struct {
	reader  client.Reader
	timeout time.Duration
}

func (r readinessCheck) Check(req *http.Request) error {
	ctx := context.Background()
	if req != nil {
		ctx = req.Context()
	}
	return r.Verify(ctx)
}

// Verify checks the management CRDs and native admission policy pairs. Run
// calls it before starting reconciliation, and /readyz checks it continuously.
func (r readinessCheck) Verify(ctx context.Context) error {
	timeout := r.timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ensureManagementCRDs(ctx, r.reader); err != nil {
		return err
	}
	return ensureAdmissionPolicies(ctx, r.reader)
}

func ensureManagementCRDs(ctx context.Context, reader client.Reader) error {
	if reader == nil {
		return errors.New("management CRD reader is not configured")
	}
	for _, name := range managementCRDNames {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := reader.Get(ctx, types.NamespacedName{Name: name}, crd); err != nil {
			return fmt.Errorf("read management CRD %s: %w", name, err)
		}
		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		if !established {
			return fmt.Errorf("management CRD %s is not Established", name)
		}
	}
	return nil
}

func ensureAdmissionPolicies(ctx context.Context, reader client.Reader) error {
	if reader == nil {
		return errors.New("admission policy reader is not configured")
	}
	for _, name := range admissionPolicyNames {
		policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
		if err := reader.Get(ctx, types.NamespacedName{Name: name}, policy); err != nil {
			return fmt.Errorf("read ValidatingAdmissionPolicy %s: %w", name, err)
		}
		binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
		if err := reader.Get(ctx, types.NamespacedName{Name: name}, binding); err != nil {
			return fmt.Errorf("read ValidatingAdmissionPolicyBinding %s: %w", name, err)
		}
		if binding.Spec.PolicyName != name {
			return fmt.Errorf("ValidatingAdmissionPolicyBinding %s spec.policyName is %q, want %q", name, binding.Spec.PolicyName, name)
		}
		action := expectedAdmissionPolicyAction(name)
		if !slices.Contains(binding.Spec.ValidationActions, action) {
			return fmt.Errorf("ValidatingAdmissionPolicyBinding %s validationActions %v do not include required action %q", name, binding.Spec.ValidationActions, action)
		}
	}
	return nil
}

func expectedAdmissionPolicyAction(name string) admissionregistrationv1.ValidationAction {
	if name == "kube-ovn-operator-network-warning" {
		return admissionregistrationv1.Warn
	}
	return admissionregistrationv1.Deny
}
