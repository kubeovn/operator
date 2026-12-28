package manager

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testManagementCRDs(established ...bool) []client.Object {
	objects := make([]client.Object, 0, len(managementCRDNames))
	for i, name := range managementCRDNames {
		status := apiextensionsv1.ConditionFalse
		if i < len(established) && established[i] {
			status = apiextensionsv1.ConditionTrue
		}
		objects = append(objects, &apiextensionsv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: apiextensionsv1.CustomResourceDefinitionStatus{
				Conditions: []apiextensionsv1.CustomResourceDefinitionCondition{{
					Type:   apiextensionsv1.Established,
					Status: status,
				}},
			},
		})
	}
	return objects
}

func testAdmissionPolicies() []client.Object {
	objects := make([]client.Object, 0, len(admissionPolicyNames)*2)
	for _, name := range admissionPolicyNames {
		objects = append(objects,
			&admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: name}},
			testAdmissionPolicyBinding(name, name, testAdmissionPolicyAction(name)),
		)
	}
	return objects
}

func testAdmissionPolicyBinding(name, policyName string, actions ...admissionregistrationv1.ValidationAction) client.Object {
	return &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policyName,
			ValidationActions: actions,
		},
	}
}

func testAdmissionPolicyAction(name string) admissionregistrationv1.ValidationAction {
	if name == "kube-ovn-operator-network-warning" {
		return admissionregistrationv1.Warn
	}
	return admissionregistrationv1.Deny
}

func testAdmissionPoliciesWithout(name string, binding bool) []client.Object {
	objects := make([]client.Object, 0, len(admissionPolicyNames)*2)
	for _, policyName := range admissionPolicyNames {
		if policyName != name || binding {
			objects = append(objects, &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: policyName}})
		}
		if policyName != name || !binding {
			objects = append(objects, testAdmissionPolicyBinding(policyName, policyName, testAdmissionPolicyAction(policyName)))
		}
	}
	return objects
}

func testAdmissionPoliciesWithBinding(name, policyName string, actions ...admissionregistrationv1.ValidationAction) []client.Object {
	objects := make([]client.Object, 0, len(admissionPolicyNames)*2)
	for _, current := range admissionPolicyNames {
		objects = append(objects, &admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: current}})
		if current == name {
			objects = append(objects, testAdmissionPolicyBinding(name, policyName, actions...))
			continue
		}
		objects = append(objects, testAdmissionPolicyBinding(current, current, testAdmissionPolicyAction(current)))
	}
	return objects
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme() error = %v", err)
	}
	return scheme
}

func TestEnsureManagementCRDs(t *testing.T) {
	scheme := testScheme(t)
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true, true)...).Build()); err != nil {
		t.Fatalf("established CRDs rejected: %v", err)
	}
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true, false)...).Build()); err == nil || !strings.Contains(err.Error(), "not Established") {
		t.Fatalf("unestablished CRD error = %v", err)
	}
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true)...).Build()); err == nil {
		t.Fatal("missing management CRD was accepted")
	}
	if err := ensureManagementCRDs(context.Background(), nil); err == nil {
		t.Fatal("nil reader was accepted")
	}
}

func TestAdmissionPolicyNamesMatchContract(t *testing.T) {
	want := []string{
		"kube-ovn-operator-installation",
		"kube-ovn-operator-member",
		"kube-ovn-operator-member-delete",
		"kube-ovn-operator-status",
		"kube-ovn-operator-network-warning",
	}
	if len(admissionPolicyNames) != len(want) {
		t.Fatalf("admissionPolicyNames = %v, want %v", admissionPolicyNames, want)
	}
	for i, name := range want {
		if admissionPolicyNames[i] != name {
			t.Errorf("admissionPolicyNames[%d] = %q, want %q", i, admissionPolicyNames[i], name)
		}
	}
}

func TestExpectedAdmissionPolicyAction(t *testing.T) {
	for _, name := range admissionPolicyNames {
		want := admissionregistrationv1.Deny
		if name == "kube-ovn-operator-network-warning" {
			want = admissionregistrationv1.Warn
		}
		if got := expectedAdmissionPolicyAction(name); got != want {
			t.Errorf("expectedAdmissionPolicyAction(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestEnsureAdmissionPolicies(t *testing.T) {
	scheme := testScheme(t)
	if err := ensureAdmissionPolicies(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testAdmissionPolicies()...).Build()); err != nil {
		t.Fatalf("present admission policies rejected: %v", err)
	}
	for _, name := range admissionPolicyNames {
		t.Run("missing policy "+name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(testAdmissionPoliciesWithout(name, false)...).Build()
			err := ensureAdmissionPolicies(context.Background(), c)
			if err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicy "+name) {
				t.Fatalf("missing policy error = %v", err)
			}
		})
		t.Run("missing binding "+name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(testAdmissionPoliciesWithout(name, true)...).Build()
			err := ensureAdmissionPolicies(context.Background(), c)
			if err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding "+name) {
				t.Fatalf("missing binding error = %v", err)
			}
		})
		t.Run("wrong binding policy "+name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(testAdmissionPoliciesWithBinding(name, "other-policy", testAdmissionPolicyAction(name))...).Build()
			err := ensureAdmissionPolicies(context.Background(), c)
			if err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding "+name) || !strings.Contains(err.Error(), "spec.policyName") {
				t.Fatalf("wrong binding policy error = %v", err)
			}
		})
		t.Run("missing binding action "+name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(testAdmissionPoliciesWithBinding(name, name)...).Build()
			err := ensureAdmissionPolicies(context.Background(), c)
			want := string(testAdmissionPolicyAction(name))
			if err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding "+name) || !strings.Contains(err.Error(), want) {
				t.Fatalf("missing binding action error = %v", err)
			}
		})
		t.Run("wrong binding action "+name, func(t *testing.T) {
			wrong := admissionregistrationv1.Warn
			if name == "kube-ovn-operator-network-warning" {
				wrong = admissionregistrationv1.Deny
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(testAdmissionPoliciesWithBinding(name, name, wrong)...).Build()
			err := ensureAdmissionPolicies(context.Background(), c)
			want := string(testAdmissionPolicyAction(name))
			if err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding "+name) || !strings.Contains(err.Error(), want) {
				t.Fatalf("wrong binding action error = %v", err)
			}
		})
	}
	if err := ensureAdmissionPolicies(context.Background(), nil); err == nil {
		t.Fatal("nil reader was accepted")
	}
}

func TestReadinessCheck(t *testing.T) {
	scheme := testScheme(t)
	all := append(testManagementCRDs(true, true), testAdmissionPolicies()...)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(all...).Build()
	check := readinessCheck{reader: c, timeout: time.Second}
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err != nil {
		t.Fatalf("ready check failed: %v", err)
	}
	if err := check.Check(nil); err != nil {
		t.Fatalf("ready check with nil request failed: %v", err)
	}

	unestablished := append(testManagementCRDs(true, false), testAdmissionPolicies()...)
	check.reader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(unestablished...).Build()
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil || !strings.Contains(err.Error(), "not Established") {
		t.Fatalf("unestablished CRD error = %v", err)
	}

	missingBinding := append(testManagementCRDs(true, true), testAdmissionPoliciesWithout("kube-ovn-operator-status", true)...)
	check.reader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(missingBinding...).Build()
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding kube-ovn-operator-status") {
		t.Fatalf("missing policy binding error = %v", err)
	}

	missingMemberDelete := append(testManagementCRDs(true, true), testAdmissionPoliciesWithout("kube-ovn-operator-member-delete", true)...)
	check.reader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(missingMemberDelete...).Build()
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicyBinding kube-ovn-operator-member-delete") {
		t.Fatalf("missing member-delete binding error = %v", err)
	}

	inertMemberDelete := append(testManagementCRDs(true, true), testAdmissionPoliciesWithBinding("kube-ovn-operator-member-delete", "kube-ovn-operator-member-delete")...)
	check.reader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(inertMemberDelete...).Build()
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil || !strings.Contains(err.Error(), "validationActions") {
		t.Fatalf("inert member-delete binding error = %v", err)
	}

	check.reader = nil
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil {
		t.Fatal("nil reader was accepted")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil).WithContext(ctx)
	check.reader = contextReader{Reader: c}
	if err := check.Check(req); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled readiness check error = %v", err)
	}
}

func TestReadinessVerify(t *testing.T) {
	scheme := testScheme(t)
	all := append(testManagementCRDs(true, true), testAdmissionPolicies()...)
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(all...).Build()
	check := readinessCheck{reader: reader, timeout: time.Second}
	if err := check.Verify(context.Background()); err != nil {
		t.Fatalf("Verify() error = %v", err)
	}

	missing := append(testManagementCRDs(true, true),
		testAdmissionPoliciesWithout("kube-ovn-operator-member-delete", false)...)
	check.reader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(missing...).Build()
	if err := check.Verify(context.Background()); err == nil || !strings.Contains(err.Error(), "ValidatingAdmissionPolicy kube-ovn-operator-member-delete") {
		t.Fatalf("Verify() missing policy error = %v", err)
	}

	check.reader = nil
	if err := check.Verify(context.Background()); err == nil {
		t.Fatal("Verify() accepted a nil reader")
	}
}

type contextReader struct {
	client.Reader
}

func (r contextReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}
