//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apimachinery/pkg/util/wait"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	testNamespace    = "kube-ovn-operator"
	testOperatorName = "kube-ovn-operator"
	testOperatorSA   = "system:serviceaccount:" + testNamespace + ":" + testOperatorName

	policyInstallation   = "kube-ovn-operator-installation"
	policyMember         = "kube-ovn-operator-member"
	policyMemberDelete   = "kube-ovn-operator-member-delete"
	policyStatus         = "kube-ovn-operator-status"
	policyNetworkWarning = "kube-ovn-operator-network-warning"

	legacyRecordName = "kube-ovn-operator-applied-config"
)

var requiredPolicyNames = []string{
	policyInstallation,
	policyMember,
	policyMemberDelete,
	policyStatus,
	policyNetworkWarning,
}

// TestMain configures controller-runtime logging before any envtest starts.
func TestMain(m *testing.M) {
	ctrl.SetLogger(klog.NewKlogr())
	code := m.Run()
	klog.Flush()
	os.Exit(code)
}

type warningRecorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *warningRecorder) HandleWarningHeader(_ int, _, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, text)
}

func (r *warningRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = nil
}

func (r *warningRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.messages...)
}

type chartFixtures struct {
	serviceAccounts     []*corev1.ServiceAccount
	clusterRoles        []*rbacv1.ClusterRole
	clusterRoleBindings []*rbacv1.ClusterRoleBinding
	policies            map[string]*admissionregistrationv1.ValidatingAdmissionPolicy
	bindings            map[string]*admissionregistrationv1.ValidatingAdmissionPolicyBinding
}

type testEnvironment struct {
	env        *envtest.Environment
	cfg        *rest.Config
	admin      client.Client
	operator   client.Client
	typedAdmin kubernetes.Interface
	warnings   *warningRecorder
}

func startTestEnvironment(t *testing.T) *testEnvironment {
	t.Helper()
	local := false
	env := &envtest.Environment{
		UseExistingCluster:    &local,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "charts", "kube-ovn-operator", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		env.DownloadBinaryAssets = true
		env.DownloadBinaryAssetsVersion = "1.34.1"
		env.BinaryAssetsDirectory = filepath.Join("..", "..", "bin", "envtest")
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	cfg.QPS = 100
	cfg.Burst = 200

	warnings := &warningRecorder{}
	adminCfg := rest.CopyConfig(cfg)
	adminCfg.WarningHandler = warnings
	scheme := testScheme(t)
	adminClient, err := client.New(adminCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	typedAdmin, err := kubernetes.NewForConfig(adminCfg)
	if err != nil {
		t.Fatal(err)
	}
	requireKubernetesVersion(t, typedAdmin)

	fixtures := renderChart(t)
	ctx := t.Context()
	if err := adminClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace}}); err != nil {
		t.Fatalf("create operator namespace: %v", err)
	}
	for _, account := range fixtures.serviceAccounts {
		if err := adminClient.Create(ctx, account.DeepCopy()); err != nil {
			t.Fatalf("create rendered ServiceAccount %s: %v", account.Name, err)
		}
	}
	for _, role := range fixtures.clusterRoles {
		if err := adminClient.Create(ctx, role.DeepCopy()); err != nil {
			t.Fatalf("create rendered ClusterRole %s: %v", role.Name, err)
		}
	}
	for _, binding := range fixtures.clusterRoleBindings {
		if err := adminClient.Create(ctx, binding.DeepCopy()); err != nil {
			t.Fatalf("create rendered ClusterRoleBinding %s: %v", binding.Name, err)
		}
	}
	for _, policy := range fixtures.policies {
		if err := adminClient.Create(ctx, policy.DeepCopy()); err != nil {
			t.Fatalf("create rendered ValidatingAdmissionPolicy %s: %v", policy.Name, err)
		}
	}
	for _, binding := range fixtures.bindings {
		if err := adminClient.Create(ctx, binding.DeepCopy()); err != nil {
			t.Fatalf("create rendered ValidatingAdmissionPolicyBinding %s: %v", binding.Name, err)
		}
	}

	token, err := typedAdmin.CoreV1().ServiceAccounts(testNamespace).CreateToken(ctx, testOperatorName,
		&authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("request Operator ServiceAccount token: %v", err)
	}
	operatorCfg := rest.CopyConfig(adminCfg)
	operatorCfg.BearerToken = token.Status.Token
	operatorCfg.BearerTokenFile = ""
	operatorCfg.CertData = nil
	operatorCfg.CertFile = ""
	operatorCfg.KeyData = nil
	operatorCfg.KeyFile = ""
	operatorCfg.Username = ""
	operatorCfg.Password = ""
	operatorCfg.Impersonate = rest.ImpersonationConfig{}
	operatorClient, err := client.New(operatorCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	typedOperator, err := kubernetes.NewForConfig(operatorCfg)
	if err != nil {
		t.Fatal(err)
	}
	review, err := typedOperator.AuthenticationV1().SelfSubjectReviews().Create(ctx,
		&authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("verify Operator ServiceAccount identity: %v", err)
	}
	if got := review.Status.UserInfo.Username; got != testOperatorSA {
		t.Fatalf("Operator token username = %q, want %q", got, testOperatorSA)
	}

	e := &testEnvironment{
		env: env, cfg: adminCfg, admin: adminClient, operator: operatorClient,
		typedAdmin: typedAdmin, warnings: warnings,
	}
	e.waitPoliciesActive(ctx, t)
	return e
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme,
		apiextensionsv1.AddToScheme,
		operatorv1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

func requireKubernetesVersion(t *testing.T, typed kubernetes.Interface) {
	t.Helper()
	info, err := typed.Discovery().ServerVersion()
	if err != nil {
		t.Fatalf("read Kubernetes server version: %v", err)
	}
	version, err := utilversion.ParseGeneric(info.GitVersion)
	if err != nil {
		t.Fatalf("parse Kubernetes server version %q: %v", info.GitVersion, err)
	}
	if !version.AtLeast(utilversion.MustParseGeneric("1.30.0")) {
		t.Fatalf("envtest Kubernetes version = %s, want >= 1.30.0 for native ValidatingAdmissionPolicy", info.GitVersion)
	}
}

func renderChart(t *testing.T) chartFixtures {
	t.Helper()
	ctx := t.Context()
	out, err := exec.CommandContext(ctx, "helm", "template", testOperatorName,
		filepath.Join("..", "..", "charts", "kube-ovn-operator"),
		"--namespace", testNamespace, "--kube-version", "1.30.0").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	fixtures := chartFixtures{
		policies: map[string]*admissionregistrationv1.ValidatingAdmissionPolicy{},
		bindings: map[string]*admissionregistrationv1.ValidatingAdmissionPolicyBinding{},
	}
	decoder := k8syaml.NewYAMLOrJSONDecoder(strings.NewReader(string(out)), 64*1024)
	for {
		raw := map[string]any{}
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered Chart YAML: %v", err)
		}
		if len(raw) == 0 {
			continue
		}
		object := &unstructured.Unstructured{Object: raw}
		gvk := object.GroupVersionKind()
		switch {
		case gvk.GroupVersion() == admissionregistrationv1.SchemeGroupVersion && object.GetKind() == "ValidatingAdmissionPolicy":
			policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, policy); err != nil {
				t.Fatalf("decode rendered ValidatingAdmissionPolicy: %v", err)
			}
			if _, exists := fixtures.policies[policy.Name]; exists {
				t.Fatalf("duplicate rendered ValidatingAdmissionPolicy %s", policy.Name)
			}
			fixtures.policies[policy.Name] = policy
		case gvk.GroupVersion() == admissionregistrationv1.SchemeGroupVersion && object.GetKind() == "ValidatingAdmissionPolicyBinding":
			binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, binding); err != nil {
				t.Fatalf("decode rendered ValidatingAdmissionPolicyBinding: %v", err)
			}
			if _, exists := fixtures.bindings[binding.Name]; exists {
				t.Fatalf("duplicate rendered ValidatingAdmissionPolicyBinding %s", binding.Name)
			}
			fixtures.bindings[binding.Name] = binding
		case gvk.GroupVersion() == admissionregistrationv1.SchemeGroupVersion && object.GetKind() == "ValidatingWebhookConfiguration":
			t.Fatalf("Chart must not render ValidatingWebhookConfiguration %s", object.GetName())
		case gvk.GroupVersion() == corev1.SchemeGroupVersion && object.GetKind() == "ServiceAccount":
			account := &corev1.ServiceAccount{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, account); err != nil {
				t.Fatalf("decode rendered ServiceAccount: %v", err)
			}
			fixtures.serviceAccounts = append(fixtures.serviceAccounts, account)
		case gvk.GroupVersion() == rbacv1.SchemeGroupVersion && object.GetKind() == "ClusterRole":
			role := &rbacv1.ClusterRole{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, role); err != nil {
				t.Fatalf("decode rendered ClusterRole: %v", err)
			}
			fixtures.clusterRoles = append(fixtures.clusterRoles, role)
		case gvk.GroupVersion() == rbacv1.SchemeGroupVersion && object.GetKind() == "ClusterRoleBinding":
			binding := &rbacv1.ClusterRoleBinding{}
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, binding); err != nil {
				t.Fatalf("decode rendered ClusterRoleBinding: %v", err)
			}
			fixtures.clusterRoleBindings = append(fixtures.clusterRoleBindings, binding)
		case object.GetKind() == "ConfigMap":
			t.Fatalf("default Chart render must not contain ConfigMap %s", object.GetName())
		case object.GetKind() == "Secret":
			t.Fatalf("default Chart render must not contain Secret %s (no admission CA or TLS)", object.GetName())
		case object.GetKind() == "Job":
			t.Fatalf("default Chart render must not contain init Job %s", object.GetName())
		case object.GetKind() == "Service" && strings.Contains(object.GetName(), "webhook"):
			t.Fatalf("default Chart render must not contain webhook Service %s", object.GetName())
		}
	}
	validateChartFixtures(t, fixtures)
	return fixtures
}

func validateChartFixtures(t *testing.T, fixtures chartFixtures) {
	t.Helper()
	var serviceAccount *corev1.ServiceAccount
	for _, account := range fixtures.serviceAccounts {
		if account.Name == testOperatorName {
			serviceAccount = account
		}
	}
	if serviceAccount == nil || serviceAccount.Namespace != testNamespace {
		t.Fatalf("rendered Operator ServiceAccount = %#v, want %s in namespace %s", serviceAccount, testOperatorName, testNamespace)
	}
	roleFound := false
	for _, role := range fixtures.clusterRoles {
		if role.Name == testOperatorName {
			roleFound = true
		}
	}
	bindingFound := false
	for _, binding := range fixtures.clusterRoleBindings {
		if binding.Name != testOperatorName {
			continue
		}
		bindingFound = true
		if binding.RoleRef.Kind != "ClusterRole" || binding.RoleRef.Name != testOperatorName {
			t.Fatalf("rendered ClusterRoleBinding %s roleRef = %#v", binding.Name, binding.RoleRef)
		}
		if len(binding.Subjects) != 1 || binding.Subjects[0].Kind != "ServiceAccount" ||
			binding.Subjects[0].Name != testOperatorName || binding.Subjects[0].Namespace != testNamespace {
			t.Fatalf("rendered ClusterRoleBinding %s subjects = %#v", binding.Name, binding.Subjects)
		}
	}
	if !roleFound || !bindingFound {
		t.Fatalf("rendered Operator RBAC missing: role=%v binding=%v", roleFound, bindingFound)
	}

	for _, name := range requiredPolicyNames {
		policy, ok := fixtures.policies[name]
		if !ok {
			t.Fatalf("Chart render is missing ValidatingAdmissionPolicy %s", name)
		}
		binding, ok := fixtures.bindings[name]
		if !ok {
			t.Fatalf("Chart render is missing ValidatingAdmissionPolicyBinding %s", name)
		}
		if binding.Spec.PolicyName != name {
			t.Fatalf("binding %s policyName = %q, want %q", name, binding.Spec.PolicyName, name)
		}
		if policy.Annotations["helm.sh/resource-policy"] != "keep" ||
			binding.Annotations["helm.sh/resource-policy"] != "keep" {
			t.Fatalf("policy/binding %s must carry helm.sh/resource-policy: keep", name)
		}
		actions := binding.Spec.ValidationActions
		if name == policyNetworkWarning {
			if !containsAction(actions, admissionregistrationv1.Warn) || containsAction(actions, admissionregistrationv1.Deny) {
				t.Fatalf("warning binding %s validationActions = %v, want Warn only", name, actions)
			}
		} else if !containsAction(actions, admissionregistrationv1.Deny) {
			t.Fatalf("binding %s validationActions = %v, want Deny", name, actions)
		}
	}
	for name, policy := range fixtures.policies {
		if _, exists := fixtures.bindings[name]; !exists {
			t.Fatalf("ValidatingAdmissionPolicy %s has no identically named binding", name)
		}
		if policy.Annotations["helm.sh/resource-policy"] != "keep" {
			t.Fatalf("policy %s must carry helm.sh/resource-policy: keep", name)
		}
		if policy.Spec.MatchConstraints == nil || len(policy.Spec.MatchConstraints.ResourceRules) == 0 {
			t.Fatalf("policy %s has no matchConstraints resource rules", name)
		}
		checkResourceRules(t, "policy "+name, policy.Spec.MatchConstraints.ResourceRules)
	}
	for name, binding := range fixtures.bindings {
		if _, exists := fixtures.policies[binding.Spec.PolicyName]; !exists {
			t.Fatalf("binding %s references missing policy %q", name, binding.Spec.PolicyName)
		}
		if binding.Spec.MatchResources != nil {
			checkResourceRules(t, "binding "+name, binding.Spec.MatchResources.ResourceRules)
		}
	}
}

func containsAction(actions []admissionregistrationv1.ValidationAction, want admissionregistrationv1.ValidationAction) bool {
	for _, action := range actions {
		if action == want {
			return true
		}
	}
	return false
}

func checkResourceRules(t *testing.T, owner string, rules []admissionregistrationv1.NamedRuleWithOperations) {
	t.Helper()
	for _, rule := range rules {
		if len(rule.Resources) == 0 {
			t.Fatalf("%s has a resource rule with no resources", owner)
		}
		for _, resource := range rule.Resources {
			if resource == "*" || strings.Contains(resource, "/*") {
				t.Fatalf("%s matches wildcard resource %q", owner, resource)
			}
			if resource == "configmaps" || strings.HasPrefix(resource, "configmaps/") {
				t.Fatalf("%s must not match ConfigMap resource %q", owner, resource)
			}
		}
	}
}

func (e *testEnvironment) waitPoliciesActive(ctx context.Context, t *testing.T) {
	t.Helper()
	probe := freshInstallation(model.Name, testConfig(testNamespace), nil)
	if err := e.admin.Create(ctx, probe); err != nil {
		t.Fatalf("create admission probe Installation: %v", err)
	}
	cleaned := false
	defer func() {
		if cleaned {
			return
		}
		_ = e.admin.Delete(context.WithoutCancel(ctx), probe,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
	}()

	var last string
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		adoptProbe := adoptInstallation()
		adoptProbe.Object["spec"].(map[string]any)["config"] = map[string]any{}
		if err := e.admin.Create(ctx, adoptProbe, client.DryRunAll); !isPolicyDenied(err, []string{policyInstallation}, "ConfigImportRequired") {
			last = fmt.Sprintf("Adopt config probe: %v", err)
			return false, nil
		}
		live := model.Installation()
		if err := e.admin.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
			return false, err
		}
		member := testMember(model.SlotName(0), live.GetUID(), "node-a")
		memberErr := e.admin.Create(ctx, member, client.DryRunAll)
		if !isPolicyDenied(memberErr, []string{policyMember}, "MemberManagedByOperator") {
			last = fmt.Sprintf("member create probe: %v", memberErr)
			return false, nil
		}
		tampered := live.DeepCopy()
		if err := unstructured.SetNestedField(tampered.Object, "v0.1.0", "status", "operatorVersion"); err != nil {
			return false, err
		}
		statusErr := e.admin.Status().Update(ctx, tampered, client.DryRunAll)
		if !isPolicyDenied(statusErr, []string{policyStatus}, "") {
			last = fmt.Sprintf("status update probe: %v", statusErr)
			return false, nil
		}
		memberProbe := testMember(model.SlotName(0), live.GetUID(), "node-a")
		if err := e.operator.Create(ctx, memberProbe); err != nil {
			last = fmt.Sprintf("member create probe: %v", err)
			return false, nil
		}
		memberDeleteErr := e.admin.Delete(ctx, memberProbe.DeepCopy(), client.DryRunAll)
		if !isPolicyDenied(memberDeleteErr, []string{policyMember, policyMemberDelete}, "MemberManagedByOperator") {
			_ = e.operator.Delete(context.WithoutCancel(ctx), memberProbe)
			last = fmt.Sprintf("member delete probe: %v", memberDeleteErr)
			return false, nil
		}
		if err := e.operator.Delete(ctx, memberProbe); err != nil {
			last = fmt.Sprintf("member probe cleanup: %v", err)
			return false, nil
		}
		e.warnings.reset()
		deleteErr := e.admin.Delete(ctx, live.DeepCopy(), client.DryRunAll,
			client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground))
		if deleteErr != nil || !hasNetworkWarning(e.warnings) {
			last = fmt.Sprintf("authorized delete probe: err=%v warnings=%v", deleteErr, e.warnings.snapshot())
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("native admission policies did not become active: %v (last: %s)", err, last)
	}
	e.warnings.reset()
	if err := e.admin.Delete(ctx, probe,
		client.GracePeriodSeconds(0), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatalf("delete admission probe Installation: %v", err)
	}
	cleaned = true
	err = wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := e.admin.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation())
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
	if err != nil {
		t.Fatalf("wait for admission probe Installation deletion: %v", err)
	}
	e.warnings.reset()
}

func testConfig(namespace string) map[string]any {
	return map[string]any{
		"namespace":  namespace,
		"central":    map[string]any{"replicas": int64(3)},
		"networking": map[string]any{"stack": "IPv4"},
	}
}

func freshInstallation(name string, config map[string]any, finalizers []string) *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(name)
	spec := map[string]any{"managementState": "Managed"}
	if config != nil {
		spec["config"] = config
	}
	obj.Object["spec"] = spec
	if len(finalizers) > 0 {
		obj.SetFinalizers(finalizers)
	}
	return obj
}

func adoptInstallation() *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.Object["spec"] = map[string]any{
		"managementState": "Managed",
		"adoption": map[string]any{
			"mode":             "Adopt",
			"releaseName":      "kube-ovn",
			"releaseNamespace": "kube-system",
		},
	}
	return obj
}

func testMember(name string, installationUID types.UID, nodeName string) *unstructured.Unstructured {
	obj := model.Member()
	obj.SetName(name)
	obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(installationUID)})
	obj.Object["spec"] = map[string]any{
		"installationRef": map[string]any{"name": model.Name, "uid": string(installationUID)},
		"nodeName":        nodeName,
	}
	return obj
}

func getTestInstallation(ctx context.Context, t *testing.T, c client.Client) *unstructured.Unstructured {
	t.Helper()
	obj := model.Installation()
	if err := c.Get(ctx, client.ObjectKey{Name: model.Name}, obj); err != nil {
		t.Fatalf("get KubeOVNInstallation/%s: %v", model.Name, err)
	}
	return obj
}

func openTestJournal(ctx context.Context, t *testing.T, c client.Client, installation *unstructured.Unstructured, namespace string) *journal.Store {
	t.Helper()
	store, err := journal.Open(ctx, &model.Pass{
		RenderInput:  model.RenderInput{UID: installation.GetUID(), Namespace: namespace},
		Installation: installation,
		Client:       c,
	})
	if err != nil {
		t.Fatalf("open status reconciliation checkpoint: %v", err)
	}
	return store
}

func isPolicyDenied(err error, policies []string, reason string) bool {
	if err == nil {
		return false
	}
	switch apierrors.ReasonForError(err) {
	case metav1.StatusReasonInvalid, metav1.StatusReasonForbidden,
		metav1.StatusReasonUnauthorized, metav1.StatusReasonRequestEntityTooLarge:
	default:
		return false
	}
	message := err.Error()
	matched := false
	for _, policy := range policies {
		if strings.Contains(message, "ValidatingAdmissionPolicy '"+policy+"'") ||
			strings.Contains(message, `ValidatingAdmissionPolicy "`+policy+`"`) {
			matched = true
			break
		}
	}
	return matched && (reason == "" || strings.Contains(message, reason))
}

func requirePolicyDenied(t *testing.T, err error, policy, reason string) {
	t.Helper()
	if !isPolicyDenied(err, []string{policy}, reason) {
		if err == nil {
			t.Fatalf("admission request succeeded, want ValidatingAdmissionPolicy %s denial containing %q", policy, reason)
		}
		t.Fatalf("admission error = %v, want ValidatingAdmissionPolicy %s denial containing %q", err, policy, reason)
	}
}

func requirePolicyDeniedAny(t *testing.T, err error, policies []string, reason string) {
	t.Helper()
	if !isPolicyDenied(err, policies, reason) {
		t.Fatalf("admission error = %v, want one of ValidatingAdmissionPolicy %v denial containing %q", err, policies, reason)
	}
}

func requireAPIRejected(t *testing.T, err error, substring string) {
	t.Helper()
	if err == nil {
		t.Fatal("admission request succeeded, want rejection")
	}
	if !apierrors.IsInvalid(err) && !apierrors.IsForbidden(err) {
		t.Fatalf("admission error = %v, want Invalid or Forbidden", err)
	}
	if substring != "" && !strings.Contains(err.Error(), substring) {
		t.Fatalf("admission error = %v, want substring %q", err, substring)
	}
}

func hasNetworkWarning(recorder *warningRecorder) bool {
	for _, message := range recorder.snapshot() {
		if !strings.Contains(message, policyNetworkWarning) {
			continue
		}
		tail := message
		if index := strings.LastIndex(message, ": "); index >= 0 {
			tail = message[index+2:]
		}
		lower := strings.ToLower(tail)
		if strings.Contains(lower, "network") || strings.Contains(lower, "cni") {
			return true
		}
	}
	return false
}

func requireNetworkWarning(t *testing.T, recorder *warningRecorder) {
	t.Helper()
	if !hasNetworkWarning(recorder) {
		t.Fatalf("network disruption warning missing; received %#v", recorder.snapshot())
	}
}

func installationReconciliation(t *testing.T, installation *unstructured.Unstructured) map[string]any {
	t.Helper()
	record, found, err := unstructured.NestedMap(installation.Object, "status", "reconciliation")
	if err != nil {
		t.Fatalf("decode status.reconciliation: %v", err)
	}
	if !found {
		t.Fatalf("status.reconciliation is missing: %#v", installation.Object["status"])
	}
	return record
}

func requireReconciliationIdentity(t *testing.T, installation *unstructured.Unstructured, namespace string) map[string]any {
	t.Helper()
	record := installationReconciliation(t, installation)
	if got, _ := record["installationUID"].(string); got != string(installation.GetUID()) {
		t.Fatalf("status.reconciliation.installationUID = %q, want %q", got, installation.GetUID())
	}
	if got, _ := record["namespace"].(string); got != namespace {
		t.Fatalf("status.reconciliation.namespace = %q, want %q", got, namespace)
	}
	return record
}

func requireNoPending(t *testing.T, record map[string]any) {
	t.Helper()
	if value, found := record["pending"]; found && value != nil {
		t.Fatalf("status.reconciliation.pending is present on a settled installation: %#v", value)
	}
}

func requirePending(t *testing.T, record map[string]any) {
	t.Helper()
	pending, found, err := unstructured.NestedMap(record, "pending")
	if err != nil || !found || len(pending) == 0 {
		t.Fatalf("status.reconciliation.pending = %#v found=%v err=%v, want unresolved intent", pending, found, err)
	}
}

func requireSettledReconciliation(t *testing.T, installation *unstructured.Unstructured, namespace string, revision int64) map[string]any {
	t.Helper()
	record := requireReconciliationIdentity(t, installation, namespace)
	requireNoPending(t, record)
	if value, found := record["cleanup"]; found && value != nil {
		t.Fatalf("status.reconciliation.cleanup is present on a settled installation: %#v", value)
	}
	if slot, _ := record["activeSlot"].(string); slot != "" {
		t.Fatalf("status.reconciliation.activeSlot = %q on a settled installation", slot)
	}
	if value, found := record["moveRef"]; found && value != nil {
		t.Fatalf("status.reconciliation.moveRef is present on a settled installation: %#v", value)
	}
	applied, found, err := unstructured.NestedMap(record, "applied")
	if err != nil || !found {
		t.Fatalf("status.reconciliation.applied missing: found=%v err=%v", found, err)
	}
	if got, found, err := unstructured.NestedInt64(applied, "revision"); err != nil || !found || got != revision {
		t.Fatalf("status.reconciliation.applied.revision = %d found=%v err=%v, want %d", got, found, err, revision)
	}
	if got, found, err := unstructured.NestedInt64(applied, "topologyRevision"); err != nil || !found || got <= 0 {
		t.Fatalf("status.reconciliation.applied.topologyRevision = %d found=%v err=%v, want positive", got, found, err)
	}
	if hash, found, err := unstructured.NestedString(applied, "configHash"); err != nil || !found || strings.TrimSpace(hash) == "" {
		t.Fatalf("status.reconciliation.applied.configHash = %q found=%v err=%v", hash, found, err)
	}
	if config, found, err := unstructured.NestedMap(applied, "config"); err != nil || !found || len(config) == 0 {
		t.Fatalf("status.reconciliation.applied.config empty: found=%v err=%v", found, err)
	}
	if bundle, found, err := unstructured.NestedMap(applied, "bundle"); err != nil || !found || len(bundle) == 0 {
		t.Fatalf("status.reconciliation.applied.bundle empty: found=%v err=%v", found, err)
	}
	appliedBindings, found, err := unstructured.NestedSlice(applied, "bindings")
	if err != nil || !found || len(appliedBindings) == 0 {
		t.Fatalf("status.reconciliation.applied.bindings empty: found=%v err=%v", found, err)
	}
	bindings, found, err := unstructured.NestedSlice(record, "bindings")
	if err != nil || !found || len(bindings) != len(appliedBindings) {
		t.Fatalf("status.reconciliation.bindings = %d found=%v err=%v, want %d", len(bindings), found, err, len(appliedBindings))
	}
	inventory, found, err := unstructured.NestedMap(record, "inventory")
	if err != nil || !found || len(inventory) == 0 {
		t.Fatalf("status.reconciliation.inventory empty: found=%v err=%v", found, err)
	}
	first, ok := bindings[0].(map[string]any)
	if !ok {
		t.Fatalf("status.reconciliation.bindings[0] = %#v", bindings[0])
	}
	for _, key := range []string{"node", "nodeUID", "address", "storageID", "storagePath"} {
		if value, _ := first[key].(string); strings.TrimSpace(value) == "" {
			t.Fatalf("status.reconciliation.bindings[0].%s is missing from %#v", key, first)
		}
	}
	standalone := first["standalone"] == true
	for _, key := range []string{"nbCID", "nbSID", "sbCID", "sbSID"} {
		if value, _ := first[key].(string); (strings.TrimSpace(value) == "") != standalone {
			t.Fatalf("unexpected %s for standalone=%v in %#v", key, standalone, first)
		}
	}
	if !reflect.DeepEqual(bindings, appliedBindings) {
		t.Fatalf("settled Central bindings differ from the applied snapshot: %v and %v", bindings, appliedBindings)
	}
	return record
}

func assertNoLegacyJournalConfigMaps(t *testing.T, c client.Client, namespace string) {
	t.Helper()
	configMaps := &corev1.ConfigMapList{}
	if err := c.List(t.Context(), configMaps, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list ConfigMaps in %s: %v", namespace, err)
	}
	for i := range configMaps.Items {
		name := configMaps.Items[i].Name
		if name == legacyRecordName || strings.HasPrefix(name, legacyRecordName+"-") {
			t.Fatalf("obsolete Operator state ConfigMap %s/%s exists", namespace, name)
		}
	}
}
