package render

import (
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	baseRBACAPIGroup = "rbac.authorization.k8s.io"
	baseSystemOnly   = "rbac.authorization.k8s.io/system-only"
)

func baseClusterRoles(in model.RenderInput) ([]client.Object, error) {
	ipsec, err := baseConfigBool(in.Config, false, "networking", "ipsec", "enabled")
	if err != nil {
		return nil, err
	}
	return []client.Object{
		baseOVNClusterRole(ipsec),
		baseOVSOVNClusterRole(),
		baseOVNAppClusterRole(),
		baseCNIClusterRole(),
		baseNATGatewayClusterRole(),
	}, nil
}

func baseOVNClusterRole(ipsec bool) *rbacv1.ClusterRole {
	rules := baseOVNCoreRules()
	if ipsec {
		rules = append(rules,
			baseRBACRule(
				[]string{"certificates.k8s.io"},
				[]string{"certificatesigningrequests/status", "certificatesigningrequests/approval"},
				[]string{"update"},
			),
			baseRBACRuleWithNames(
				[]string{"certificates.k8s.io"},
				[]string{"signers"},
				[]string{"kubeovn.io/signer"},
				[]string{"approve", "sign"},
			),
		)
	}
	rules = append(rules,
		baseRBACRule(
			[]string{"kubevirt.io"},
			[]string{"virtualmachineinstancemigrations"},
			[]string{"get", "list", "watch"},
		),
		baseRBACRule(
			[]string{"apiextensions.k8s.io"},
			[]string{"customresourcedefinitions"},
			[]string{"get"},
		),
	)
	return &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        "system:ovn",
			Annotations: map[string]string{baseSystemOnly: "true"},
		},
		Rules: rules,
	}
}

func baseOVNCoreRules() []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		baseRBACRule(
			[]string{"kubeovn.io"},
			[]string{
				"vpcs",
				"vpcs/status",
				"vpc-nat-gateways",
				"vpc-nat-gateways/status",
				"vpc-nat-gateways/finalizers",
				"vpc-egress-gateways",
				"vpc-egress-gateways/status",
				"subnets",
				"subnets/status",
				"ippools",
				"ippools/status",
				"ips",
				"vips",
				"vips/status",
				"vlans",
				"vlans/status",
				"provider-networks",
				"provider-networks/status",
				"security-groups",
				"security-groups/status",
				"iptables-eips",
				"iptables-fip-rules",
				"iptables-dnat-rules",
				"iptables-snat-rules",
				"iptables-eips/status",
				"iptables-fip-rules/status",
				"iptables-dnat-rules/status",
				"iptables-snat-rules/status",
				"ovn-eips",
				"ovn-fips",
				"ovn-snat-rules",
				"ovn-eips/status",
				"ovn-fips/status",
				"ovn-snat-rules/status",
				"ovn-dnat-rules",
				"ovn-dnat-rules/status",
				"switch-lb-rules",
				"switch-lb-rules/status",
				"router-lb-rules",
				"router-lb-rules/status",
				"vpc-dnses",
				"vpc-dnses/status",
				"dnsnameresolvers",
				"dnsnameresolvers/status",
				"qos-policies",
				"qos-policies/status",
				"bgp-confs",
				"evpn-confs",
			},
			[]string{"create", "get", "list", "update", "patch", "watch", "delete"},
		),
		baseRBACRule([]string{""}, []string{"pods", "namespaces"}, []string{"get", "list", "patch", "watch"}),
		baseRBACRule([]string{""}, []string{"nodes"}, []string{"get", "list", "patch", "update", "watch"}),
		baseRBACRule([]string{""}, []string{"pods/exec"}, []string{"create"}),
		baseRBACRule([]string{"k8s.cni.cncf.io"}, []string{"network-attachment-definitions"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{"", "networking.k8s.io"}, []string{"networkpolicies", "configmaps"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{"networking.k8s.io"}, []string{"servicecidrs"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{""}, []string{"configmaps"}, []string{"create", "update", "patch", "delete"}),
		baseRBACRule([]string{"apps"}, []string{"daemonsets", "replicasets"}, []string{"get"}),
		baseRBACRule([]string{"apps"}, []string{"deployments", "deployments/scale", "deployments/status"}, []string{"get", "list", "watch", "create", "update", "patch", "delete"}),
		baseRBACRule([]string{""}, []string{"services", "services/status"}, []string{"get", "list", "update", "patch", "create", "delete", "watch"}),
		baseRBACRule([]string{""}, []string{"endpoints"}, []string{"delete"}),
		baseRBACRule([]string{"discovery.k8s.io"}, []string{"endpointslices"}, []string{"create", "delete", "get", "list", "update", "watch"}),
		baseRBACRule([]string{"metallb.io"}, []string{"servicel2statuses"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{"apps"}, []string{"statefulsets"}, []string{"get", "list", "watch", "create", "delete", "update", "patch"}),
		baseRBACRule([]string{""}, []string{"events"}, []string{"create", "patch", "update"}),
		baseRBACRule([]string{"coordination.k8s.io"}, []string{"leases"}, []string{"create", "update", "patch", "get", "watch"}),
		baseRBACRule([]string{"kubevirt.io"}, []string{"virtualmachines", "virtualmachineinstances"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{"policy.networking.k8s.io"}, []string{"adminnetworkpolicies", "baselineadminnetworkpolicies", "clusternetworkpolicies"}, []string{"get", "list", "watch"}),
		baseRBACRule([]string{"authentication.k8s.io"}, []string{"tokenreviews"}, []string{"create"}),
		baseRBACRule([]string{"authorization.k8s.io"}, []string{"subjectaccessreviews"}, []string{"create"}),
		baseRBACRule([]string{"certificates.k8s.io"}, []string{"certificatesigningrequests"}, []string{"get", "list", "watch"}),
	}
}

func baseOVSOVNClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        "system:ovn-ovs",
			Annotations: map[string]string{baseSystemOnly: "true"},
		},
		Rules: []rbacv1.PolicyRule{
			// The leader checker reads its own workload identity and patches
			// the native leader labels on that Pod.
			baseRBACRule([]string{""}, []string{"pods"}, []string{"get", "list", "watch", "patch"}),
			baseRBACRule([]string{""}, []string{"services"}, []string{"get", "list", "watch"}),
			baseRBACRule([]string{"discovery.k8s.io"}, []string{"endpointslices"}, []string{"get", "list", "watch"}),
			baseRBACRule([]string{"apps"}, []string{"controllerrevisions"}, []string{"get", "list"}),
		},
	}
}

func baseOVNAppClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        "system:kube-ovn-app",
			Annotations: map[string]string{baseSystemOnly: "true"},
		},
		Rules: []rbacv1.PolicyRule{
			baseRBACRule([]string{""}, []string{"pods", "nodes"}, []string{"get", "list"}),
			baseRBACRule([]string{"apps"}, []string{"daemonsets"}, []string{"get"}),
			baseRBACRule([]string{"authentication.k8s.io"}, []string{"tokenreviews"}, []string{"create"}),
			baseRBACRule([]string{"authorization.k8s.io"}, []string{"subjectaccessreviews"}, []string{"create"}),
		},
	}
}

func baseCNIClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        "system:kube-ovn-cni",
			Annotations: map[string]string{baseSystemOnly: "true"},
		},
		Rules: []rbacv1.PolicyRule{
			baseRBACRule([]string{"kubeovn.io"}, []string{"subnets", "vlans", "provider-networks"}, []string{"get", "list", "watch"}),
			baseRBACRule([]string{"", "kubeovn.io"}, []string{"ovn-eips", "ovn-eips/status", "nodes", "nodes/status", "pods", "services"}, []string{"get", "list", "patch", "watch"}),
			baseRBACRule([]string{"kubeovn.io"}, []string{"ips"}, []string{"get", "update"}),
			baseRBACRule([]string{""}, []string{"events"}, []string{"create", "patch", "update"}),
			baseRBACRule([]string{""}, []string{"configmaps"}, []string{"get", "list", "watch"}),
			baseRBACRule([]string{"authentication.k8s.io"}, []string{"tokenreviews"}, []string{"create"}),
			baseRBACRule([]string{"authorization.k8s.io"}, []string{"subjectaccessreviews"}, []string{"create"}),
			baseRBACRule([]string{"certificates.k8s.io"}, []string{"certificatesigningrequests"}, []string{"create", "get", "list", "watch", "delete"}),
			baseRBACRule([]string{"networking.k8s.io"}, []string{"servicecidrs"}, []string{"get", "list", "watch"}),
		},
	}
}

func baseNATGatewayClusterRole() *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{
			Name:   "system:vpc-nat-gw",
			Labels: map[string]string{"kubernetes.io/bootstrapping": "rbac-defaults"},
		},
		Rules: []rbacv1.PolicyRule{
			baseRBACRule([]string{""}, []string{"services", "pods"}, []string{"list", "watch"}),
			baseRBACRule([]string{"kubeovn.io"}, []string{"iptables-eips", "subnets", "vpc-nat-gateways"}, []string{"list", "watch"}),
		},
	}
}

func baseRoles(in model.RenderInput) []client.Object {
	return []client.Object{
		&rbacv1.Role{
			TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "Role"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kube-ovn-controller-secrets",
				Namespace: in.Namespace,
			},
			Rules: []rbacv1.PolicyRule{
				baseRBACRule([]string{""}, []string{"secrets"}, []string{"create"}),
				baseRBACRuleWithNames(
					[]string{""},
					[]string{"secrets"},
					[]string{"kube-ovn-tls", "ovn-ipsec-ca", "ovn-ipsec-signer"},
					[]string{"get", "update"},
				),
			},
		},
		&rbacv1.Role{
			TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "Role"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "secret-reader-ovn-ipsec",
				Namespace: in.Namespace,
			},
			Rules: []rbacv1.PolicyRule{
				baseRBACRuleWithNames([]string{""}, []string{"secrets"}, []string{"ovn-ipsec-ca"}, []string{"get", "list", "watch"}),
			},
		},
	}
}

func baseClusterRoleBindings(in model.RenderInput) []client.Object {
	return []client.Object{
		baseClusterRoleBinding("ovn", "system:ovn", "ovn", in.Namespace, nil, nil),
		baseClusterRoleBinding("kube-ovn-controller", "system:ovn", "kube-ovn-controller", in.Namespace, nil, nil),
		baseClusterRoleBinding("ovn-ovs", "system:ovn-ovs", "ovn-ovs", in.Namespace, nil, nil),
		baseClusterRoleBinding("kube-ovn-app", "system:kube-ovn-app", "kube-ovn-app", in.Namespace, nil, nil),
		baseClusterRoleBinding("kube-ovn-cni", "system:kube-ovn-cni", "kube-ovn-cni", in.Namespace, nil, nil),
		baseClusterRoleBinding(
			"vpc-nat-gw",
			"system:vpc-nat-gw",
			"vpc-nat-gw",
			in.Namespace,
			map[string]string{"kubernetes.io/bootstrapping": "rbac-defaults"},
			map[string]string{"rbac.authorization.kubernetes.io/autoupdate": "true"},
		),
	}
}

func baseRoleBindings(in model.RenderInput) []client.Object {
	bindings := []client.Object{
		baseRoleBinding("kube-ovn-controller-secrets", "kube-ovn-controller-secrets", "kube-ovn-controller", in.Namespace),
		baseRoleBinding("ovn", "extension-apiserver-authentication-reader", "ovn", in.Namespace),
		baseRoleBinding("kube-ovn-controller", "extension-apiserver-authentication-reader", "kube-ovn-controller", in.Namespace),
		baseRoleBinding("kube-ovn-app", "extension-apiserver-authentication-reader", "kube-ovn-app", in.Namespace),
		baseRoleBinding("kube-ovn-cni", "extension-apiserver-authentication-reader", "kube-ovn-cni", in.Namespace),
		baseRoleBinding("kube-ovn-cni-secret-reader", "secret-reader-ovn-ipsec", "kube-ovn-cni", in.Namespace),
	}
	return bindings
}

func baseClusterRoleBinding(name, roleName, accountName, namespace string, labels, annotations map[string]string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      labels,
			Annotations: annotations,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: baseRBACAPIGroup,
			Kind:     "ClusterRole",
			Name:     roleName,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      "ServiceAccount",
			Name:      accountName,
			Namespace: namespace,
		}},
	}
}

func baseRoleBinding(name, roleName, accountName, namespace string) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: baseRBACAPIGroup + "/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: baseRBACAPIGroup,
			Kind:     "Role",
			Name:     roleName,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      "ServiceAccount",
			Name:      accountName,
			Namespace: namespace,
		}},
	}
}

func baseRBACRule(apiGroups, resources, verbs []string) rbacv1.PolicyRule {
	return rbacv1.PolicyRule{APIGroups: apiGroups, Resources: resources, Verbs: verbs}
}

func baseRBACRuleWithNames(apiGroups, resources, resourceNames, verbs []string) rbacv1.PolicyRule {
	rule := baseRBACRule(apiGroups, resources, verbs)
	rule.ResourceNames = resourceNames
	return rule
}
