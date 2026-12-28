package render_test

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
	"github.com/kubeovn/kube-ovn-operator/pkg/resource"
)

const (
	baseTestNamespace = "custom-system"
	baseTestUID       = types.UID("cluster-uid")
	baseTestObjectUID = types.UID("object-uid")
	baseTestImage     = "registry.example/kube-ovn/nat-gw:v1.18.0@sha256:abc"
)

var baseTestCRDNames = []string{
	"bgp-confs.kubeovn.io",
	"dnsnameresolvers.kubeovn.io",
	"evpn-confs.kubeovn.io",
	"ippools.kubeovn.io",
	"ips.kubeovn.io",
	"iptables-dnat-rules.kubeovn.io",
	"iptables-eips.kubeovn.io",
	"iptables-fip-rules.kubeovn.io",
	"iptables-snat-rules.kubeovn.io",
	"ovn-dnat-rules.kubeovn.io",
	"ovn-eips.kubeovn.io",
	"ovn-fips.kubeovn.io",
	"ovn-snat-rules.kubeovn.io",
	"provider-networks.kubeovn.io",
	"qos-policies.kubeovn.io",
	"router-lb-rules.kubeovn.io",
	"security-groups.kubeovn.io",
	"subnets.kubeovn.io",
	"switch-lb-rules.kubeovn.io",
	"vips.kubeovn.io",
	"vlans.kubeovn.io",
	"vpc-dnses.kubeovn.io",
	"vpc-egress-gateways.kubeovn.io",
	"vpc-nat-gateways.kubeovn.io",
	"vpcs.kubeovn.io",
}

func baseTestInput() model.RenderInput {
	return model.RenderInput{
		Namespace: baseTestNamespace,
		UID:       baseTestUID,
		Config: map[string]any{
			"networking": map[string]any{
				"stack": "IPv4",
				"ipsec": map[string]any{"enabled": false},
			},
			"image": map[string]any{
				"pullSecrets": []any{"registry-pull"},
			},
			"natGw": map[string]any{"enabled": true},
		},
		Images: map[string]string{"natGw": baseTestImage},
	}
}

func baseTestRender(t *testing.T, input model.RenderInput) []client.Object {
	t.Helper()
	objects, err := render.Base(input)
	if err != nil {
		t.Fatalf("Base() error = %v", err)
	}
	return objects
}

func TestBasePackagedNetworkCRDs(t *testing.T) {
	t.Parallel()
	objects := baseTestRender(t, baseTestInput())

	var crds []*apiextv1.CustomResourceDefinition
	for _, object := range objects {
		if crd, ok := object.(*apiextv1.CustomResourceDefinition); ok {
			crds = append(crds, crd)
		}
	}
	if len(crds) != len(baseTestCRDNames) {
		t.Fatalf("CRD count = %d, want %d", len(crds), len(baseTestCRDNames))
	}

	expected := append([]string(nil), baseTestCRDNames...)
	sort.Strings(expected)
	actual := make([]string, 0, len(crds))
	for index, crd := range crds {
		actual = append(actual, crd.Name)
		if crd.Namespace != "" {
			t.Fatalf("CRD %s namespace = %q, want cluster scoped", crd.Name, crd.Namespace)
		}
		if len(crd.OwnerReferences) != 0 {
			t.Fatalf("CRD %s must not be owned by the Installation: %#v", crd.Name, crd.OwnerReferences)
		}
		if crd.Spec.Group != "kubeovn.io" {
			t.Fatalf("CRD %s group = %q, want kubeovn.io", crd.Name, crd.Spec.Group)
		}
		if len(crd.Spec.Versions) == 0 || crd.Spec.Versions[0].Schema == nil {
			t.Fatalf("CRD %s lost its packaged schema", crd.Name)
		}
		if crd.Name != expected[index] {
			t.Fatalf("CRD order at %d = %s, want %s", index, crd.Name, expected[index])
		}
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("CRD names = %v, want %v", actual, expected)
	}
}

func TestBaseDoesNotRenderPolicyAPIs(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		name := "default"
		if enabled {
			name = "enableAnp"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			in := baseTestInput()
			if enabled {
				in.Config["features"] = map[string]any{"enableAnp": true}
			}
			crds := map[string]bool{}
			for _, object := range baseTestRender(t, in) {
				crd, ok := object.(*apiextv1.CustomResourceDefinition)
				if !ok {
					continue
				}
				if crd.Spec.Group != "kubeovn.io" {
					t.Fatalf("Base rendered externally managed CRD %s in group %s", crd.Name, crd.Spec.Group)
				}
				crds[crd.Name] = true
			}
			if len(crds) != len(baseTestCRDNames) {
				t.Fatalf("CRD count = %d, want %d", len(crds), len(baseTestCRDNames))
			}
		})
	}
}

func TestClusterNetworkPolicyCRDProvidesLegacyUpgradeTarget(t *testing.T) {
	t.Parallel()
	crd, err := render.ClusterNetworkPolicyCRD()
	if err != nil {
		t.Fatalf("ClusterNetworkPolicyCRD() error = %v", err)
	}
	if crd.Name != "clusternetworkpolicies.policy.networking.k8s.io" ||
		crd.Spec.Group != "policy.networking.k8s.io" || crd.Spec.Names.Kind != "ClusterNetworkPolicy" {
		t.Fatalf("ClusterNetworkPolicy CRD identity = %s %s/%s", crd.Name, crd.Spec.Group, crd.Spec.Names.Kind)
	}
	if crd.UID != "" || crd.ResourceVersion != "" {
		t.Fatalf("ClusterNetworkPolicy CRD retained identity metadata: UID=%q RV=%q", crd.UID, crd.ResourceVersion)
	}
	versions := map[string]apiextv1.CustomResourceDefinitionVersion{}
	for _, version := range crd.Spec.Versions {
		if version.Schema == nil || version.Schema.OpenAPIV3Schema == nil {
			t.Fatalf("%s/%s has no schema", crd.Name, version.Name)
		}
		versions[version.Name] = version
	}
	alpha, alphaOK := versions["v1alpha2"]
	beta, betaOK := versions["v1beta1"]
	if !alphaOK || !alpha.Served || alpha.Storage {
		t.Fatalf("v1alpha2 version = %#v", alpha)
	}
	if !betaOK || !beta.Served || !beta.Storage {
		t.Fatalf("v1beta1 version = %#v", beta)
	}
}

func TestBaseRendersOnlySupportedBaseResources(t *testing.T) {
	t.Parallel()
	input := baseTestInput()
	objects := baseTestRender(t, input)

	if len(objects) != 56 {
		t.Fatalf("object count = %d, want 56", len(objects))
	}
	supports := map[string]bool{
		"kube-ovn-controller": true,
		"kube-ovn-cni":        true,
		"kube-ovn-pinger":     true,
		"kube-ovn-monitor":    true,
	}
	expectedPorts := map[string]int32{
		"kube-ovn-controller": 10660,
		"kube-ovn-cni":        10665,
		"kube-ovn-pinger":     8080,
		"kube-ovn-monitor":    10661,
	}
	expectedAccounts := map[string]bool{
		"ovn":                 false,
		"kube-ovn-controller": true,
		"ovn-ovs":             false,
		"kube-ovn-app":        false,
		"kube-ovn-cni":        false,
		"vpc-nat-gw":          false,
	}
	services := map[string]bool{}
	accounts := map[string]bool{}
	configMaps := map[string]bool{}

	for _, object := range objects {
		if len(object.GetOwnerReferences()) != 0 {
			t.Fatalf("%T %s rendered owner references; writer must attach ownership", object, object.GetName())
		}
		switch typed := object.(type) {
		case *corev1.ServiceAccount:
			if typed.Namespace != input.Namespace {
				t.Fatalf("ServiceAccount %s namespace = %q", typed.Name, typed.Namespace)
			}
			automount, ok := expectedAccounts[typed.Name]
			if !ok {
				t.Fatalf("unexpected ServiceAccount %s", typed.Name)
			}
			if typed.AutomountServiceAccountToken == nil || *typed.AutomountServiceAccountToken != automount {
				t.Fatalf("ServiceAccount %s automount = %v, want %t", typed.Name, typed.AutomountServiceAccountToken, automount)
			}
			if len(typed.ImagePullSecrets) != 0 {
				t.Fatalf("fresh ServiceAccount %s unexpectedly carries pull secrets: %#v", typed.Name, typed.ImagePullSecrets)
			}
			accounts[typed.Name] = true
		case *corev1.Service:
			if typed.Namespace != input.Namespace {
				t.Fatalf("Service %s namespace = %q", typed.Name, typed.Namespace)
			}
			if !supports[typed.Name] {
				t.Fatalf("unexpected Service %s", typed.Name)
			}
			if typed.Spec.Type != corev1.ServiceTypeClusterIP || len(typed.Spec.Ports) != 1 {
				t.Fatalf("Service %s spec = %#v", typed.Name, typed.Spec)
			}
			port := typed.Spec.Ports[0]
			if port.Name != "metrics" || port.Port != expectedPorts[typed.Name] || port.TargetPort.IntVal != expectedPorts[typed.Name] || port.Protocol != corev1.ProtocolTCP {
				t.Fatalf("Service %s port = %#v", typed.Name, port)
			}
			if typed.Spec.IPFamilyPolicy != nil {
				t.Fatalf("IPv4 Service %s IPFamilyPolicy = %v, want nil", typed.Name, typed.Spec.IPFamilyPolicy)
			}
			if typed.Labels["app.kubernetes.io/name"] != typed.Name || typed.Labels["app.kubernetes.io/part-of"] != "kube-ovn" {
				t.Fatalf("Service %s labels = %#v", typed.Name, typed.Labels)
			}
			if !reflect.DeepEqual(typed.Labels, typed.Spec.Selector) {
				t.Fatalf("Service %s selector = %#v, want %#v", typed.Name, typed.Spec.Selector, typed.Labels)
			}
			services[typed.Name] = true
		case *corev1.ConfigMap:
			if typed.Namespace != input.Namespace {
				t.Fatalf("ConfigMap %s namespace = %q", typed.Name, typed.Namespace)
			}
			configMaps[typed.Name] = true
			switch typed.Name {
			case "ovn-vpc-nat-config":
				if !reflect.DeepEqual(typed.Data, map[string]string{"image": baseTestImage}) {
					t.Fatalf("ovn-vpc-nat-config data = %#v", typed.Data)
				}
			case "ovn-vpc-nat-gw-config":
				if typed.Data["enable-vpc-nat-gw"] != "true" {
					t.Fatalf("ovn-vpc-nat-gw-config data = %#v", typed.Data)
				}
			default:
				t.Fatalf("unexpected ConfigMap %s", typed.Name)
			}
		case *corev1.Secret:
			t.Fatalf("Base rendered Secret %s; TLS secrets are owned by the native lifecycle", typed.Name)
		case *rbacv1.Role, *rbacv1.RoleBinding:
			if object.GetNamespace() != input.Namespace {
				t.Fatalf("%T %s namespace = %q", object, object.GetName(), object.GetNamespace())
			}
		case *rbacv1.ClusterRole, *rbacv1.ClusterRoleBinding, *apiextv1.CustomResourceDefinition:
			if object.GetNamespace() != "" {
				t.Fatalf("%T %s namespace = %q, want empty", object, object.GetName(), object.GetNamespace())
			}
		default:
			t.Fatalf("Base rendered unsupported object type %T", object)
		}
	}
	if len(accounts) != len(expectedAccounts) {
		t.Fatalf("ServiceAccounts = %v, want %v", accounts, expectedAccounts)
	}
	if len(services) != len(supports) {
		t.Fatalf("Services = %v, want %v", services, supports)
	}
	if len(configMaps) != 2 {
		t.Fatalf("ConfigMaps = %v", configMaps)
	}

	again := baseTestRender(t, input)
	if !reflect.DeepEqual(objects, again) {
		t.Fatal("Base() output is not deterministic")
	}
}

func TestBaseDualStackAndNATGatewaySwitch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		stack    string
		nat      bool
		dual     bool
		wantData string
	}{
		{name: "dual stack enabled", stack: "Dual", nat: true, dual: true, wantData: "true"},
		{name: "ipv6 disabled", stack: "IPv6", nat: false, dual: false, wantData: "false"},
		{name: "ipv4 explicit false", stack: "IPv4", nat: false, dual: false, wantData: "false"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			input := baseTestInput()
			input.Config["networking"].(map[string]any)["stack"] = test.stack
			input.Config["natGw"].(map[string]any)["enabled"] = test.nat
			objects := baseTestRender(t, input)

			for _, object := range objects {
				switch typed := object.(type) {
				case *corev1.Service:
					if test.dual {
						if typed.Spec.IPFamilyPolicy == nil || *typed.Spec.IPFamilyPolicy != corev1.IPFamilyPolicyPreferDualStack {
							t.Fatalf("Service %s policy = %v, want PreferDualStack", typed.Name, typed.Spec.IPFamilyPolicy)
						}
					} else if typed.Spec.IPFamilyPolicy != nil {
						t.Fatalf("Service %s policy = %v, want nil", typed.Name, typed.Spec.IPFamilyPolicy)
					}
				case *corev1.ConfigMap:
					if typed.Name == "ovn-vpc-nat-gw-config" && typed.Data["enable-vpc-nat-gw"] != test.wantData {
						t.Fatalf("NAT gateway data = %#v, want %s", typed.Data, test.wantData)
					}
				}
			}
		})
	}
}

func TestBaseRBACContract(t *testing.T) {
	t.Parallel()
	input := baseTestInput()
	objects := baseTestRender(t, input)

	clusterRoles := map[string]*rbacv1.ClusterRole{}
	roles := map[string]*rbacv1.Role{}
	clusterBindings := map[string]*rbacv1.ClusterRoleBinding{}
	roleBindings := map[string]*rbacv1.RoleBinding{}
	accounts := map[string]*corev1.ServiceAccount{}
	for _, object := range objects {
		switch typed := object.(type) {
		case *rbacv1.ClusterRole:
			clusterRoles[typed.Name] = typed
		case *rbacv1.Role:
			roles[typed.Name] = typed
		case *rbacv1.ClusterRoleBinding:
			clusterBindings[typed.Name] = typed
		case *rbacv1.RoleBinding:
			roleBindings[typed.Name] = typed
		case *corev1.ServiceAccount:
			accounts[typed.Name] = typed
		}
	}
	if len(clusterRoles) != 5 || len(roles) != 2 || len(clusterBindings) != 6 || len(roleBindings) != 6 || len(accounts) != 6 {
		t.Fatalf("RBAC counts: clusterRoles=%d roles=%d clusterBindings=%d roleBindings=%d accounts=%d", len(clusterRoles), len(roles), len(clusterBindings), len(roleBindings), len(accounts))
	}

	for _, name := range []string{"system:ovn", "system:ovn-ovs", "system:kube-ovn-app", "system:kube-ovn-cni"} {
		role := clusterRoles[name]
		if role == nil || role.Annotations["rbac.authorization.k8s.io/system-only"] != "true" {
			t.Fatalf("ClusterRole %s metadata = %#v", name, role)
		}
	}
	natRole := clusterRoles["system:vpc-nat-gw"]
	if natRole == nil || natRole.Labels["kubernetes.io/bootstrapping"] != "rbac-defaults" {
		t.Fatalf("ClusterRole system:vpc-nat-gw = %#v", natRole)
	}
	natBinding := clusterBindings["vpc-nat-gw"]
	if natBinding == nil || natBinding.Labels["kubernetes.io/bootstrapping"] != "rbac-defaults" || natBinding.Annotations["rbac.authorization.kubernetes.io/autoupdate"] != "true" {
		t.Fatalf("ClusterRoleBinding vpc-nat-gw = %#v", natBinding)
	}
	if !baseTestHasRule(natRole.Rules, "", "pods", "list", "watch") || !baseTestHasRule(natRole.Rules, "kubeovn.io", "vpc-nat-gateways", "list", "watch") {
		t.Fatalf("NAT gateway rules = %#v", natRole.Rules)
	}

	ovnRole := clusterRoles["system:ovn"]
	checks := []struct {
		group    string
		resource string
		verbs    []string
	}{
		{"kubeovn.io", "vpcs", []string{"create", "get", "list", "update", "patch", "watch", "delete"}},
		{"", "pods/exec", []string{"create"}},
		{"apps", "deployments/scale", []string{"update"}},
		{"discovery.k8s.io", "endpointslices", []string{"create", "delete", "get", "list", "update", "watch"}},
		{"networking.k8s.io", "servicecidrs", []string{"get", "list", "watch"}},
		{"apiextensions.k8s.io", "customresourcedefinitions", []string{"get"}},
	}
	for _, check := range checks {
		if !baseTestHasRule(ovnRole.Rules, check.group, check.resource, check.verbs...) {
			t.Fatalf("system:ovn lacks %s/%s %v", check.group, check.resource, check.verbs)
		}
	}
	if baseTestHasRule(ovnRole.Rules, "certificates.k8s.io", "certificatesigningrequests/status", "update") {
		t.Fatal("system:ovn grants IPsec CSR approval while IPsec is disabled")
	}
	if baseTestHasNamedRule(ovnRole.Rules, "certificates.k8s.io", "signers", []string{"kubeovn.io/signer"}, "approve", "sign") {
		t.Fatal("system:ovn grants signer approval while IPsec is disabled")
	}

	ovsRole := clusterRoles["system:ovn-ovs"]
	if !baseTestHasRule(ovsRole.Rules, "", "pods", "get", "list", "watch", "patch") {
		t.Fatalf("leader-checker Pod read/patch permission missing: %#v", ovsRole.Rules)
	}
	if !baseTestHasRule(ovsRole.Rules, "", "services", "get", "list", "watch") ||
		!baseTestHasRule(ovsRole.Rules, "discovery.k8s.io", "endpointslices", "get", "list", "watch") {
		t.Fatalf("leader-checker service/endpoint read permissions missing: %#v", ovsRole.Rules)
	}

	controllerSecrets := roles["kube-ovn-controller-secrets"]
	if controllerSecrets == nil ||
		!baseTestHasRule(controllerSecrets.Rules, "", "secrets", "create") ||
		!baseTestHasNamedRule(controllerSecrets.Rules, "", "secrets", []string{"kube-ovn-tls", "ovn-ipsec-ca", "ovn-ipsec-signer"}, "get", "update") {
		t.Fatalf("kube-ovn-controller-secrets rules = %#v", controllerSecrets)
	}
	secretReader := roles["secret-reader-ovn-ipsec"]
	if secretReader == nil || !baseTestHasNamedRule(secretReader.Rules, "", "secrets", []string{"ovn-ipsec-ca"}, "get", "list", "watch") {
		t.Fatalf("secret-reader-ovn-ipsec rules = %#v", secretReader)
	}

	expectedClusterBindings := map[string][2]string{
		"ovn":                 {"system:ovn", "ovn"},
		"kube-ovn-controller": {"system:ovn", "kube-ovn-controller"},
		"ovn-ovs":             {"system:ovn-ovs", "ovn-ovs"},
		"kube-ovn-app":        {"system:kube-ovn-app", "kube-ovn-app"},
		"kube-ovn-cni":        {"system:kube-ovn-cni", "kube-ovn-cni"},
		"vpc-nat-gw":          {"system:vpc-nat-gw", "vpc-nat-gw"},
	}
	for name, target := range expectedClusterBindings {
		binding := clusterBindings[name]
		if binding == nil || binding.RoleRef.Name != target[0] || len(binding.Subjects) != 1 ||
			binding.Subjects[0].Name != target[1] || binding.Subjects[0].Namespace != input.Namespace {
			t.Fatalf("ClusterRoleBinding %s = %#v", name, binding)
		}
	}
	expectedRoleBindings := map[string][2]string{
		"kube-ovn-controller-secrets": {"kube-ovn-controller-secrets", "kube-ovn-controller"},
		"ovn":                         {"extension-apiserver-authentication-reader", "ovn"},
		"kube-ovn-controller":         {"extension-apiserver-authentication-reader", "kube-ovn-controller"},
		"kube-ovn-app":                {"extension-apiserver-authentication-reader", "kube-ovn-app"},
		"kube-ovn-cni":                {"extension-apiserver-authentication-reader", "kube-ovn-cni"},
		"kube-ovn-cni-secret-reader":  {"secret-reader-ovn-ipsec", "kube-ovn-cni"},
	}
	for name, target := range expectedRoleBindings {
		binding := roleBindings[name]
		if binding == nil || binding.RoleRef.Name != target[0] || len(binding.Subjects) != 1 ||
			binding.Subjects[0].Name != target[1] || binding.Subjects[0].Namespace != input.Namespace {
			t.Fatalf("RoleBinding %s = %#v", name, binding)
		}
	}
}

func TestBaseIPsecRBACFollowsConfiguration(t *testing.T) {
	t.Parallel()
	input := baseTestInput()
	input.Config["networking"].(map[string]any)["ipsec"] = map[string]any{"enabled": true}
	objects := baseTestRender(t, input)

	var ovnRole *rbacv1.ClusterRole
	for _, object := range objects {
		if role, ok := object.(*rbacv1.ClusterRole); ok && role.Name == "system:ovn" {
			ovnRole = role
		}
	}
	if ovnRole == nil {
		t.Fatal("system:ovn ClusterRole missing")
	}
	if !baseTestHasRule(ovnRole.Rules, "certificates.k8s.io", "certificatesigningrequests/status", "update") ||
		!baseTestHasRule(ovnRole.Rules, "certificates.k8s.io", "certificatesigningrequests/approval", "update") {
		t.Fatalf("IPsec CSR update rules missing: %#v", ovnRole.Rules)
	}
	if !baseTestHasNamedRule(ovnRole.Rules, "certificates.k8s.io", "signers", []string{"kubeovn.io/signer"}, "approve", "sign") {
		t.Fatalf("IPsec signer rule missing: %#v", ovnRole.Rules)
	}
}

func TestBaseImportedPullSecretsStayOnServiceAccounts(t *testing.T) {
	t.Parallel()
	input := baseTestInput()
	input.Config["image"].(map[string]any)["pullSecrets"] = []any{"internal-a", "internal-b"}
	input.AccountPullSecrets = map[string]bool{
		"ovn":                 true,
		"kube-ovn-controller": true,
		"vpc-nat-gw":          true,
		"kube-ovn-cni":        false,
	}
	objects := baseTestRender(t, input)

	wanted := map[string][]string{
		"ovn":                 {"internal-a", "internal-b"},
		"kube-ovn-controller": {"internal-a", "internal-b"},
		"vpc-nat-gw":          {"internal-a", "internal-b"},
		"kube-ovn-cni":        nil,
		"ovn-ovs":             nil,
		"kube-ovn-app":        nil,
	}
	seen := 0
	for _, object := range objects {
		sa, ok := object.(*corev1.ServiceAccount)
		if !ok {
			continue
		}
		seen++
		expected := wanted[sa.Name]
		actual := make([]string, 0, len(sa.ImagePullSecrets))
		for _, ref := range sa.ImagePullSecrets {
			actual = append(actual, ref.Name)
		}
		if !reflect.DeepEqual(actual, expected) && (len(actual) != 0 || len(expected) != 0) {
			t.Fatalf("ServiceAccount %s pull secrets = %v, want %v", sa.Name, actual, expected)
		}
	}
	if seen != len(wanted) {
		t.Fatalf("ServiceAccount count = %d, want %d", seen, len(wanted))
	}

	clearInput := input
	clearInput.Config = map[string]any{
		"networking": map[string]any{"stack": "IPv4"},
		"image":      map[string]any{"pullSecrets": []any{}},
		"natGw":      map[string]any{"enabled": false},
	}
	for _, object := range baseTestRender(t, clearInput) {
		if sa, ok := object.(*corev1.ServiceAccount); ok && len(sa.ImagePullSecrets) != 0 {
			t.Fatalf("cleared pull secrets still present on ServiceAccount %s: %#v", sa.Name, sa.ImagePullSecrets)
		}
	}
}

func TestBaseRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*model.RenderInput)
		wantErr string
	}{
		{name: "empty namespace", mutate: func(in *model.RenderInput) { in.Namespace = "" }, wantErr: "namespace is required"},
		{name: "missing nat gateway image", mutate: func(in *model.RenderInput) { in.Images = nil }, wantErr: "natGw image is required"},
		{name: "blank nat gateway image", mutate: func(in *model.RenderInput) { in.Images["natGw"] = "  " }, wantErr: "natGw image is required"},
		{name: "bad nat gateway switch", mutate: func(in *model.RenderInput) {
			in.Config["natGw"].(map[string]any)["enabled"] = "true"
		}, wantErr: "natGw.enabled must be a boolean"},
		{name: "bad stack type", mutate: func(in *model.RenderInput) {
			in.Config["networking"].(map[string]any)["stack"] = int64(4)
		}, wantErr: "networking.stack must be a string"},
		{name: "bad ipsec switch", mutate: func(in *model.RenderInput) {
			in.Config["networking"].(map[string]any)["ipsec"] = map[string]any{"enabled": "yes"}
		}, wantErr: "networking.ipsec.enabled must be a boolean"},
		{name: "bad pull secrets type", mutate: func(in *model.RenderInput) {
			in.Config["image"].(map[string]any)["pullSecrets"] = "registry-pull"
		}, wantErr: "image.pullSecrets must be a list"},
		{name: "bad pull secret item", mutate: func(in *model.RenderInput) {
			in.Config["image"].(map[string]any)["pullSecrets"] = []any{"ok", int64(2)}
		}, wantErr: "image.pullSecrets[1] must be a string"},
		{name: "bad ANP switch", mutate: func(in *model.RenderInput) {
			in.Config["features"] = map[string]any{"enableAnp": "true"}
		}, wantErr: "features.enableAnp must be a boolean"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			input := baseTestInput()
			test.mutate(&input)
			_, err := render.Base(input)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("Base() error = %v, want containing %q", err, test.wantErr)
			}
		})
	}
}

func TestBaseMergeClearsManagedPullSecretsAndKeepsExternalDefaults(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	input := baseTestInput()
	input.AccountPullSecrets = map[string]bool{"kube-ovn-controller": true}
	input.Config["image"].(map[string]any)["pullSecrets"] = []any{"managed-pull"}

	previousSA := baseTestServiceAccount(t, input, "kube-ovn-controller")
	previousSA.OwnerReferences = []metav1.OwnerReference{model.Owner(input.UID)}
	previousSA.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "managed-pull"}}

	clearInput := input
	clearInput.Config = map[string]any{
		"networking": map[string]any{"stack": "IPv4"},
		"image":      map[string]any{"pullSecrets": []any{}},
		"natGw":      map[string]any{"enabled": true},
	}
	desiredSA := baseTestServiceAccount(t, clearInput, "kube-ovn-controller")
	desiredSA.OwnerReferences = []metav1.OwnerReference{model.Owner(input.UID)}

	liveSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kube-ovn-controller", Namespace: input.Namespace, UID: baseTestObjectUID,
			ResourceVersion: "9", OwnerReferences: []metav1.OwnerReference{model.Owner(input.UID)},
		},
		AutomountServiceAccountToken: desiredSA.AutomountServiceAccountToken,
		ImagePullSecrets: []corev1.LocalObjectReference{
			{Name: "external-default"},
			{Name: "managed-pull"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(liveSA).Build()

	written, changed, err := resource.Apply(context.Background(), c, desiredSA, previousSA, baseTestObjectUID, false)
	if err != nil || !changed {
		t.Fatalf("ServiceAccount Apply() changed=%t err=%v", changed, err)
	}
	sa := written.(*corev1.ServiceAccount)
	refs := make([]string, 0, len(sa.ImagePullSecrets))
	for _, ref := range sa.ImagePullSecrets {
		refs = append(refs, ref.Name)
	}
	if !reflect.DeepEqual(refs, []string{"external-default"}) {
		t.Fatalf("merged ServiceAccount pull secrets = %v, want [external-default]", refs)
	}
}

func baseTestServiceAccount(t *testing.T, input model.RenderInput, name string) *corev1.ServiceAccount {
	t.Helper()
	for _, object := range baseTestRender(t, input) {
		if sa, ok := object.(*corev1.ServiceAccount); ok && sa.Name == name {
			return sa.DeepCopy()
		}
	}
	t.Fatalf("ServiceAccount %s not rendered", name)
	return nil
}

func TestBaseMergePreservesControllerOwnedConfigAndExternalPullSecrets(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	input := baseTestInput()
	input.AccountPullSecrets = map[string]bool{"kube-ovn-controller": true}
	input.Config["image"].(map[string]any)["pullSecrets"] = []any{"new-pull"}

	objects := baseTestRender(t, input)
	var desiredCM *corev1.ConfigMap
	var desiredSA *corev1.ServiceAccount
	for _, object := range objects {
		switch typed := object.(type) {
		case *corev1.ConfigMap:
			if typed.Name == "ovn-vpc-nat-config" {
				desiredCM = typed.DeepCopy()
			}
		case *corev1.ServiceAccount:
			if typed.Name == "kube-ovn-controller" {
				desiredSA = typed.DeepCopy()
			}
		}
	}
	if desiredCM == nil || desiredSA == nil {
		t.Fatal("expected NAT gateway ConfigMap and controller ServiceAccount")
	}
	owner := model.Owner(input.UID)
	desiredCM.OwnerReferences = []metav1.OwnerReference{owner}
	desiredSA.OwnerReferences = []metav1.OwnerReference{owner}

	previousCM := desiredCM.DeepCopy()
	previousCM.Data = map[string]string{"image": "old-image"}
	previousSA := desiredSA.DeepCopy()
	previousSA.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "old-pull"}}

	liveCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-vpc-nat-config", Namespace: input.Namespace, UID: baseTestObjectUID,
			ResourceVersion: "7", OwnerReferences: []metav1.OwnerReference{owner},
		},
		Data: map[string]string{
			"image":           "old-image",
			"imagePullSecret": "tenant-secret",
			"external":        "keep",
		},
	}
	liveSA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kube-ovn-controller", Namespace: input.Namespace, UID: baseTestObjectUID,
			ResourceVersion: "8", OwnerReferences: []metav1.OwnerReference{owner},
		},
		AutomountServiceAccountToken: desiredSA.AutomountServiceAccountToken,
		ImagePullSecrets: []corev1.LocalObjectReference{
			{Name: "external-default"},
			{Name: "old-pull"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(liveCM, liveSA).Build()

	writtenCM, changed, err := resource.Apply(context.Background(), c, desiredCM, previousCM, baseTestObjectUID, false)
	if err != nil || !changed {
		t.Fatalf("ConfigMap Apply() changed=%t err=%v", changed, err)
	}
	cm := writtenCM.(*corev1.ConfigMap)
	if cm.Data["image"] != baseTestImage || cm.Data["imagePullSecret"] != "tenant-secret" || cm.Data["external"] != "keep" {
		t.Fatalf("merged ConfigMap data = %#v", cm.Data)
	}

	writtenSA, changed, err := resource.Apply(context.Background(), c, desiredSA, previousSA, baseTestObjectUID, false)
	if err != nil || !changed {
		t.Fatalf("ServiceAccount Apply() changed=%t err=%v", changed, err)
	}
	sa := writtenSA.(*corev1.ServiceAccount)
	refs := make([]string, 0, len(sa.ImagePullSecrets))
	for _, ref := range sa.ImagePullSecrets {
		refs = append(refs, ref.Name)
	}
	if !reflect.DeepEqual(refs, []string{"external-default", "new-pull"}) {
		t.Fatalf("merged ServiceAccount pull secrets = %v, want [external-default new-pull]", refs)
	}
}

func baseTestHasRule(rules []rbacv1.PolicyRule, apiGroup, resource string, verbs ...string) bool {
	for _, rule := range rules {
		if !baseTestContains(rule.APIGroups, apiGroup) || !baseTestContains(rule.Resources, resource) {
			continue
		}
		matches := true
		for _, verb := range verbs {
			if !baseTestContains(rule.Verbs, verb) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

func baseTestHasNamedRule(rules []rbacv1.PolicyRule, apiGroup, resource string, names []string, verbs ...string) bool {
	for _, rule := range rules {
		if !baseTestContains(rule.APIGroups, apiGroup) || !baseTestContains(rule.Resources, resource) {
			continue
		}
		if !baseTestContainsAll(rule.ResourceNames, names) {
			continue
		}
		matches := true
		for _, verb := range verbs {
			if !baseTestContains(rule.Verbs, verb) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

func baseTestContains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func baseTestContainsAll(values, wanted []string) bool {
	for _, item := range wanted {
		if !baseTestContains(values, item) {
			return false
		}
	}
	return true
}
