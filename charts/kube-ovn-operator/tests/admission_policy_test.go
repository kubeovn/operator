package chart_test

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

const (
	admissionPolicyChartDir    = ".."
	admissionPolicyAPIVersion  = "admissionregistration.k8s.io/v1"
	admissionPolicyNetworkWarn = "Deleting KubeOVNInstallation/cluster removes the primary CNI and can interrupt Pod networking across the cluster."
)

var admissionPolicyNames = []string{
	"kube-ovn-operator-installation",
	"kube-ovn-operator-member",
	"kube-ovn-operator-member-delete",
	"kube-ovn-operator-status",
	"kube-ovn-operator-network-warning",
}

func TestAdmissionPolicyResources(t *testing.T) {
	for _, tc := range []struct {
		name      string
		release   string
		namespace string
	}{
		{name: "default management namespace", release: "kube-ovn-operator", namespace: "kube-ovn-system"},
		{name: "custom deployment namespace", release: "operator", namespace: "custom-operators"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rendered := admissionPolicyTemplate(t, tc.release, tc.namespace)
			objects := admissionPolicyDecodeObjects(t, rendered)
			username := "system:serviceaccount:" + tc.namespace + ":kube-ovn-operator"

			policies := map[string]admissionregistrationv1.ValidatingAdmissionPolicy{}
			bindings := map[string]admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
			for _, object := range objects {
				if object.GetAPIVersion() != admissionPolicyAPIVersion {
					continue
				}
				switch object.GetKind() {
				case "ValidatingAdmissionPolicy":
					var policy admissionregistrationv1.ValidatingAdmissionPolicy
					admissionPolicyDecode(t, object, &policy)
					policies[policy.Name] = policy
				case "ValidatingAdmissionPolicyBinding":
					var binding admissionregistrationv1.ValidatingAdmissionPolicyBinding
					admissionPolicyDecode(t, object, &binding)
					bindings[binding.Name] = binding
				}
			}
			if len(policies) != len(admissionPolicyNames) {
				t.Fatalf("rendered %d ValidatingAdmissionPolicies, want %d", len(policies), len(admissionPolicyNames))
			}
			if len(bindings) != len(admissionPolicyNames) {
				t.Fatalf("rendered %d ValidatingAdmissionPolicyBindings, want %d", len(bindings), len(admissionPolicyNames))
			}
			for _, name := range admissionPolicyNames {
				policy, ok := policies[name]
				if !ok {
					t.Fatalf("missing ValidatingAdmissionPolicy %s", name)
				}
				binding, ok := bindings[name]
				if !ok {
					t.Fatalf("missing ValidatingAdmissionPolicyBinding %s", name)
				}
				admissionPolicyAssertCommon(t, policy, binding)
			}

			admissionPolicyAssertInstallation(t, policies["kube-ovn-operator-installation"], bindings["kube-ovn-operator-installation"], username)
			admissionPolicyAssertMember(t, policies["kube-ovn-operator-member"], bindings["kube-ovn-operator-member"], username)
			admissionPolicyAssertMemberDelete(t, policies["kube-ovn-operator-member-delete"], bindings["kube-ovn-operator-member-delete"], username)
			admissionPolicyAssertStatus(t, policies["kube-ovn-operator-status"], bindings["kube-ovn-operator-status"], username)
			admissionPolicyAssertWarning(t, policies["kube-ovn-operator-network-warning"], bindings["kube-ovn-operator-network-warning"])
		})
	}
}

func TestAdmissionPolicyOLMPrerequisitesParity(t *testing.T) {
	chartObjects := admissionPolicyDecodeObjects(t, admissionPolicyTemplate(t, "kube-ovn-operator", "kube-ovn-operator-system"))
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "olm", "prerequisites.yaml"))
	if err != nil {
		t.Fatalf("read OLM prerequisites: %v", err)
	}
	olmObjects := admissionPolicyDecodeObjects(t, string(data))
	chart := admissionPolicyNormalizeObjects(t, chartObjects)
	olm := admissionPolicyNormalizeObjects(t, olmObjects)
	if len(olm) != 2*len(admissionPolicyNames) {
		t.Fatalf("OLM prerequisites contain %d policy/binding objects, want %d", len(olm), 2*len(admissionPolicyNames))
	}
	if !reflect.DeepEqual(olm, chart) {
		t.Fatalf("OLM prerequisites differ from Chart admission policies\nOLM: %v\nChart: %v", olm, chart)
	}
	for _, marker := range []string{"{{", "helm.sh", "app.kubernetes.io"} {
		if strings.Contains(string(data), marker) {
			t.Errorf("OLM prerequisites must not contain Helm/template marker %q", marker)
		}
	}
}

func admissionPolicyNormalizeObjects(t *testing.T, objects []*unstructured.Unstructured) map[string]string {
	t.Helper()
	normalized := map[string]string{}
	for _, object := range objects {
		if object.GetAPIVersion() != admissionPolicyAPIVersion {
			continue
		}
		switch object.GetKind() {
		case "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding":
		default:
			continue
		}
		encoded, err := json.Marshal(map[string]interface{}{
			"apiVersion": object.GetAPIVersion(),
			"kind":       object.GetKind(),
			"metadata":   map[string]interface{}{"name": object.GetName()},
			"spec":       object.Object["spec"],
		})
		if err != nil {
			t.Fatalf("marshal %s/%s: %v", object.GetKind(), object.GetName(), err)
		}
		key := object.GetKind() + "/" + object.GetName()
		if _, exists := normalized[key]; exists {
			t.Fatalf("duplicate object %s", key)
		}
		normalized[key] = string(encoded)
	}
	return normalized
}

func admissionPolicyAssertCommon(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	if policy.Annotations["helm.sh/resource-policy"] != "keep" {
		t.Errorf("policy %s does not retain protection on Helm uninstall: annotations=%v", policy.Name, policy.Annotations)
	}
	if binding.Annotations["helm.sh/resource-policy"] != "keep" {
		t.Errorf("binding %s does not retain protection on Helm uninstall: annotations=%v", binding.Name, binding.Annotations)
	}
	if binding.Spec.PolicyName != policy.Name {
		t.Errorf("binding %s targets policy %q, want %q", binding.Name, binding.Spec.PolicyName, policy.Name)
	}
	if policy.Spec.FailurePolicy == nil || *policy.Spec.FailurePolicy != admissionregistrationv1.Fail {
		t.Errorf("policy %s must fail closed", policy.Name)
	}
	if policy.Spec.MatchConstraints == nil || len(policy.Spec.MatchConstraints.ResourceRules) == 0 {
		t.Fatalf("policy %s has no matchConstraints resource rules", policy.Name)
	}
	if len(policy.Spec.MatchConditions) != 0 || len(policy.Spec.MatchConstraints.ExcludeResourceRules) != 0 {
		t.Errorf("policy %s must not use match filters or exclusions", policy.Name)
	}
	if policy.Spec.MatchConstraints.ObjectSelector != nil || policy.Spec.MatchConstraints.NamespaceSelector != nil {
		t.Errorf("policy %s must not use selectors", policy.Name)
	}
	if binding.Spec.MatchResources != nil {
		t.Errorf("binding %s must inherit policy match rules", binding.Name)
	}
	admissionPolicyAssertRules(t, policy)
	if len(policy.Spec.Validations) == 0 {
		t.Fatalf("policy %s has no validations", policy.Name)
	}
	for i, validation := range policy.Spec.Validations {
		if validation.Reason == nil || *validation.Reason != metav1.StatusReasonForbidden {
			t.Errorf("policy %s validation %d reason = %v, want Forbidden", policy.Name, i, validation.Reason)
		}
		if strings.TrimSpace(validation.Message) == "" || strings.ContainsAny(validation.Message, "\r\n") {
			t.Errorf("policy %s validation %d has invalid message %q", policy.Name, i, validation.Message)
		}
	}
}

func admissionPolicyAssertRules(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy) {
	t.Helper()
	allowed := map[string]bool{
		"kubeovninstallations":        true,
		"kubeovninstallations/status": true,
		"ovncentralmembers":           true,
		"ovncentralmembers/status":    true,
	}
	for _, rule := range policy.Spec.MatchConstraints.ResourceRules {
		if len(rule.ResourceNames) != 0 {
			t.Errorf("policy %s must enforce names in validations, not resourceNames: %v", policy.Name, rule.ResourceNames)
		}
		if len(rule.APIGroups) != 1 || rule.APIGroups[0] != "operator.kubeovn.io" {
			t.Errorf("policy %s has unexpected apiGroups: %v", policy.Name, rule.APIGroups)
		}
		if len(rule.APIVersions) != 1 || rule.APIVersions[0] != "v1alpha1" {
			t.Errorf("policy %s has unexpected apiVersions: %v", policy.Name, rule.APIVersions)
		}
		if len(rule.Resources) == 0 {
			t.Errorf("policy %s has an empty resource rule", policy.Name)
		}
		for _, resource := range rule.Resources {
			if strings.Contains(resource, "*") {
				t.Errorf("policy %s uses wildcard resource %q", policy.Name, resource)
			}
			if !allowed[resource] {
				t.Errorf("policy %s matches unexpected resource %q", policy.Name, resource)
			}
			if strings.Contains(resource, "configmap") {
				t.Errorf("policy %s must not match ConfigMaps", policy.Name)
			}
		}
		if rule.Scope == nil || *rule.Scope != admissionregistrationv1.ClusterScope {
			t.Errorf("policy %s rule scope = %v, want Cluster", policy.Name, rule.Scope)
		}
	}
}

func admissionPolicyAssertInstallation(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding, username string) {
	t.Helper()
	if policy.Spec.ParamKind != nil || binding.Spec.ParamRef != nil {
		t.Error("installation policy and binding must not use params")
	}
	admissionPolicyAssertActions(t, binding, admissionregistrationv1.Deny)
	rule := admissionPolicySingleRule(t, policy)
	admissionPolicyAssertOperations(t, policy.Name, rule, admissionregistrationv1.Create, admissionregistrationv1.Update, admissionregistrationv1.Delete)
	if len(rule.Resources) != 1 || rule.Resources[0] != "kubeovninstallations" {
		t.Errorf("installation policy resources = %v, want kubeovninstallations", rule.Resources)
	}
	messages := admissionPolicyMessages(policy)
	for _, expected := range []string{
		"ConfigImportRequired",
		"ProtectedNetworkUninstall",
		"PendingNetworkAction",
		"ManagementStateUnmanaged",
		"NonSingletonInstallation",
		"InvalidOperatorJournal",
		"metadata.finalizers is managed by the Operator",
		"metadata.ownerReferences is managed by the Operator",
	} {
		if !strings.Contains(messages, expected) {
			t.Errorf("installation policy messages missing %q", expected)
		}
	}
	admissionPolicyAssertPendingGuard(t, policy)
	admissionPolicyAssertIdentity(t, policy, username)
}

func admissionPolicyAssertPendingGuard(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy) {
	t.Helper()
	for _, validation := range policy.Spec.Validations {
		if !strings.HasPrefix(validation.Message, "PendingNetworkAction:") {
			continue
		}
		if !strings.Contains(validation.Expression, "oldObject.status.reconciliation.pending") ||
			!strings.Contains(validation.Expression, "(!has(dyn(oldObject.status.reconciliation).adoptionPending)") ||
			!strings.Contains(validation.Expression, "dyn(oldObject.status.reconciliation).adoptionPending != true") {
			t.Errorf("PendingNetworkAction validation does not guard generic pending with dyn adoptionPending compatibility: %s", validation.Expression)
		}
		if strings.Contains(validation.Expression, "has(oldObject.status.reconciliation.adoptionPending)") ||
			strings.Contains(validation.Expression, "oldObject.status.reconciliation.adoptionPending != true") {
			t.Errorf("PendingNetworkAction validation accesses adoptionPending through the pre-upgrade schema: %s", validation.Expression)
		}
		return
	}
	t.Error("installation policy has no PendingNetworkAction validation")
}

func admissionPolicyAssertMember(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding, username string) {
	t.Helper()
	if policy.Spec.ParamKind == nil || policy.Spec.ParamKind.APIVersion != "operator.kubeovn.io/v1alpha1" || policy.Spec.ParamKind.Kind != "KubeOVNInstallation" {
		t.Fatalf("member policy paramKind = %#v, want operator.kubeovn.io/v1alpha1 KubeOVNInstallation", policy.Spec.ParamKind)
	}
	if binding.Spec.ParamRef == nil || binding.Spec.ParamRef.Name != "cluster" {
		t.Fatalf("member binding paramRef = %#v, want name cluster", binding.Spec.ParamRef)
	}
	if binding.Spec.ParamRef.ParameterNotFoundAction == nil || *binding.Spec.ParamRef.ParameterNotFoundAction != admissionregistrationv1.DenyAction {
		t.Errorf("member binding parameterNotFoundAction = %v, want Deny", binding.Spec.ParamRef.ParameterNotFoundAction)
	}
	if binding.Spec.ParamRef.Namespace != "" {
		t.Errorf("cluster-scoped Installation parameter must not set a namespace: %q", binding.Spec.ParamRef.Namespace)
	}
	admissionPolicyAssertActions(t, binding, admissionregistrationv1.Deny)
	rule := admissionPolicySingleRule(t, policy)
	admissionPolicyAssertOperations(t, policy.Name, rule, admissionregistrationv1.Create, admissionregistrationv1.Update)
	if len(rule.Resources) != 1 || rule.Resources[0] != "ovncentralmembers" {
		t.Errorf("member policy resources = %v, want ovncentralmembers", rule.Resources)
	}
	messages := admissionPolicyMessages(policy)
	for _, expected := range []string{
		"InvalidCentralMember",
		"MemberManagedByOperator",
		"InstallationDeleting",
		"spec.installationRef is immutable",
		"metadata.ownerReferences is managed by the Operator",
		"metadata.finalizers is managed by the Operator",
		"the owning KubeOVNInstallation is being deleted",
	} {
		if !strings.Contains(messages, expected) {
			t.Errorf("member policy messages missing %q", expected)
		}
	}
	admissionPolicyAssertIdentity(t, policy, username)
}

func admissionPolicyAssertMemberDelete(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding, username string) {
	t.Helper()
	if policy.Spec.ParamKind != nil || binding.Spec.ParamRef != nil {
		t.Error("member delete policy and binding must not depend on parent params")
	}
	admissionPolicyAssertActions(t, binding, admissionregistrationv1.Deny)
	rule := admissionPolicySingleRule(t, policy)
	admissionPolicyAssertOperations(t, policy.Name, rule, admissionregistrationv1.Delete)
	if len(rule.Resources) != 1 || rule.Resources[0] != "ovncentralmembers" {
		t.Errorf("member delete policy resources = %v, want ovncentralmembers", rule.Resources)
	}
	messages := admissionPolicyMessages(policy)
	for _, expected := range []string{"MemberProtected", "InvalidCentralMember", "MemberManagedByOperator"} {
		if !strings.Contains(messages, expected) {
			t.Errorf("member delete policy messages missing %q", expected)
		}
	}
	admissionPolicyAssertIdentity(t, policy, username)
}

func admissionPolicyAssertStatus(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding, username string) {
	t.Helper()
	if policy.Spec.ParamKind != nil || binding.Spec.ParamRef != nil {
		t.Error("status policy must not use params")
	}
	admissionPolicyAssertActions(t, binding, admissionregistrationv1.Deny)
	rule := admissionPolicySingleRule(t, policy)
	admissionPolicyAssertOperations(t, policy.Name, rule, admissionregistrationv1.Update)
	wantResources := map[string]bool{
		"kubeovninstallations/status": true,
		"ovncentralmembers/status":    true,
	}
	if len(rule.Resources) != len(wantResources) {
		t.Fatalf("status policy resources = %v, want both status subresources", rule.Resources)
	}
	for _, resource := range rule.Resources {
		if !wantResources[resource] {
			t.Errorf("status policy has unexpected resource %q", resource)
		}
	}
	messages := admissionPolicyMessages(policy)
	for _, expected := range []string{
		"KubeOVNInstallation status may only be updated by the Kube-OVN Operator",
		"OVNCentralMember status may only be updated by the Kube-OVN Operator",
	} {
		if !strings.Contains(messages, expected) {
			t.Errorf("status policy messages missing %q", expected)
		}
	}
	admissionPolicyAssertIdentity(t, policy, username)
}

func admissionPolicyAssertWarning(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	if policy.Spec.ParamKind != nil || binding.Spec.ParamRef != nil {
		t.Error("network warning policy must not use params")
	}
	admissionPolicyAssertActions(t, binding, admissionregistrationv1.Warn)
	rule := admissionPolicySingleRule(t, policy)
	admissionPolicyAssertOperations(t, policy.Name, rule, admissionregistrationv1.Delete)
	if len(rule.Resources) != 1 || rule.Resources[0] != "kubeovninstallations" {
		t.Errorf("network warning policy resources = %v, want kubeovninstallations", rule.Resources)
	}
	if len(policy.Spec.Validations) != 1 {
		t.Fatalf("network warning policy validations = %d, want 1", len(policy.Spec.Validations))
	}
	validation := policy.Spec.Validations[0]
	if strings.TrimSpace(validation.Expression) != "false" {
		t.Errorf("network warning validation expression = %q, want always-failing validation", validation.Expression)
	}
	if validation.Message != admissionPolicyNetworkWarn {
		t.Errorf("network warning message = %q, want %q", validation.Message, admissionPolicyNetworkWarn)
	}
}

func admissionPolicyAssertIdentity(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy, username string) {
	t.Helper()
	encoded, err := json.Marshal(policy)
	if err != nil {
		t.Fatalf("marshal policy %s: %v", policy.Name, err)
	}
	if !strings.Contains(string(encoded), username) {
		t.Errorf("policy %s does not identify the deployment service account %q", policy.Name, username)
	}
}

func admissionPolicyAssertActions(t *testing.T, binding admissionregistrationv1.ValidatingAdmissionPolicyBinding, want admissionregistrationv1.ValidationAction) {
	t.Helper()
	if len(binding.Spec.ValidationActions) != 1 || binding.Spec.ValidationActions[0] != want {
		t.Errorf("binding %s validationActions = %v, want [%s]", binding.Name, binding.Spec.ValidationActions, want)
	}
}

func admissionPolicySingleRule(t *testing.T, policy admissionregistrationv1.ValidatingAdmissionPolicy) admissionregistrationv1.NamedRuleWithOperations {
	t.Helper()
	if policy.Spec.MatchConstraints == nil || len(policy.Spec.MatchConstraints.ResourceRules) != 1 {
		t.Fatalf("policy %s must have exactly one resource rule", policy.Name)
	}
	return policy.Spec.MatchConstraints.ResourceRules[0]
}

func admissionPolicyAssertOperations(t *testing.T, name string, rule admissionregistrationv1.NamedRuleWithOperations, want ...admissionregistrationv1.OperationType) {
	t.Helper()
	if len(rule.Operations) != len(want) {
		t.Errorf("policy %s operations = %v, want %v", name, rule.Operations, want)
		return
	}
	for _, operation := range want {
		found := false
		for _, got := range rule.Operations {
			if got == operation {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("policy %s operations = %v, missing %s", name, rule.Operations, operation)
		}
	}
}

func admissionPolicyMessages(policy admissionregistrationv1.ValidatingAdmissionPolicy) string {
	var messages []string
	for _, validation := range policy.Spec.Validations {
		messages = append(messages, validation.Message)
	}
	return strings.Join(messages, "\n")
}

func admissionPolicyTemplate(t *testing.T, release, namespace string) string {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		helm = "/opt/homebrew/bin/helm"
		if _, statErr := os.Stat(helm); statErr != nil {
			t.Skip("helm is not available")
		}
	}
	command := exec.Command(helm, "template", release, admissionPolicyChartDir, "--namespace", namespace)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, output)
	}
	return string(output)
}

func admissionPolicyDecodeObjects(t *testing.T, rendered string) []*unstructured.Unstructured {
	t.Helper()
	decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(rendered), 64*1024)
	var objects []*unstructured.Unstructured
	for {
		raw := map[string]interface{}{}
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered chart YAML: %v", err)
		}
		if len(raw) == 0 {
			continue
		}
		objects = append(objects, &unstructured.Unstructured{Object: raw})
	}
	return objects
}

func admissionPolicyDecode(t *testing.T, object *unstructured.Unstructured, target interface{}) {
	t.Helper()
	encoded, err := json.Marshal(object.Object)
	if err != nil {
		t.Fatalf("marshal %s/%s: %v", object.GetKind(), object.GetName(), err)
	}
	if err := json.Unmarshal(encoded, target); err != nil {
		t.Fatalf("decode %s/%s: %v", object.GetKind(), object.GetName(), err)
	}
}
