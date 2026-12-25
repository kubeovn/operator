package health

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// Read only the fields owned by kube-ovn-controller that establish the
// network. In particular, a supported CIDR expansion must survive upgrades.
type networkObject struct {
	Spec struct {
		CIDR     string `json:"cidrBlock"`
		Protocol string `json:"protocol"`
		VPC      string `json:"vpc"`
	} `json:"spec"`
	Status struct {
		Default    bool   `json:"default"`
		Standby    bool   `json:"standby"`
		Router     string `json:"router"`
		Switch     string `json:"defaultLogicalSwitch"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
	} `json:"status"`
}

func checkNetwork(ctx context.Context, p *model.Pass) (string, error) {
	// These are the defaults in the Controller arguments for fresh installs.
	stack, err := networkString(p.Config, "IPv4", "stack")
	if err != nil {
		return "", err
	}
	if stack != "IPv4" && stack != "IPv6" && stack != "Dual" {
		return "", fmt.Errorf("invalid networking.stack %q", stack)
	}
	router, err := networkString(p.Config, "ovn-cluster", "defaultVpcName")
	if err != nil {
		return "", err
	}
	podsSubnet, err := networkString(p.Config, "ovn-default", "pods", "subnetName")
	if err != nil {
		return "", err
	}
	joinSubnet, err := networkString(p.Config, "join", "join", "subnetName")
	if err != nil {
		return "", err
	}
	podCIDRs, err := configuredSubnetCIDRs(p.Config, stack, "pods")
	if err != nil {
		return "", err
	}
	joinCIDRs, err := configuredSubnetCIDRs(p.Config, stack, "join")
	if err != nil {
		return "", err
	}

	var pending []string
	for _, target := range []struct {
		kind, name string
		cidrs      []netip.Prefix
	}{
		{kind: "Vpc", name: router},
		{kind: "Subnet", name: podsSubnet, cidrs: podCIDRs},
		{kind: "Subnet", name: joinSubnet, cidrs: joinCIDRs},
	} {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion("kubeovn.io/v1")
		obj.SetKind(target.kind)
		key := target.kind + " " + target.name
		err := p.Client.Get(ctx, client.ObjectKey{Name: target.name}, obj)
		if err != nil && !apierrors.IsNotFound(err) {
			return "", fmt.Errorf("read %s: %w", key, err)
		}
		if err != nil || obj.GetDeletionTimestamp() != nil {
			pending = append(pending, key+" is missing or terminating")
			continue
		}
		var network networkObject
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &network); err != nil {
			return "", fmt.Errorf("decode %s: %w", key, err)
		}
		if target.kind == "Vpc" {
			status := network.Status
			if !status.Standby || !status.Default || status.Router != "" && status.Router != router || status.Switch != "" && status.Switch != podsSubnet {
				pending = append(pending, key+" is not the active default VPC for "+podsSubnet)
			}
			continue
		}
		prefixes, err := network.prefixes()
		if err != nil {
			return "", fmt.Errorf("%s spec.cidrBlock: %w", key, err)
		}
		if !prefixesMatchStack(stack, prefixes, network.Spec.Protocol) {
			pending = append(pending, key+" does not have the expected "+stack+" address families")
		}
		if missing := uncoveredCIDRs(prefixes, target.cidrs); len(missing) > 0 {
			pending = append(pending, key+" does not cover configured CIDR "+strings.Join(missing, ", "))
		}
		if network.Spec.VPC != "" && network.Spec.VPC != router {
			pending = append(pending, key+" does not belong to "+router)
		}
		ready := false
		for _, condition := range network.Status.Conditions {
			if condition.Type == "Ready" {
				ready = condition.Status == "True"
				break
			}
		}
		if !ready {
			pending = append(pending, key+" is not Ready")
		}
	}
	return strings.Join(pending, "; "), nil
}

func networkString(config map[string]any, fallback string, path ...string) (string, error) {
	if config == nil {
		return fallback, nil
	}
	fullPath := append([]string{"networking"}, path...)
	value, found, err := unstructured.NestedString(config, fullPath...)
	if err != nil {
		return "", fmt.Errorf("invalid networking.%s: %w", strings.Join(path, "."), err)
	}
	if !found {
		return fallback, nil
	}
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("empty networking.%s", strings.Join(path, "."))
	}
	return value, nil
}

func configuredSubnetCIDRs(config map[string]any, stack, section string) ([]netip.Prefix, error) {
	defaults := map[string]map[string]string{
		"pods": {"v4": "10.16.0.0/16", "v6": "fd00:10:16::/112"},
		"join": {"v4": "100.64.0.0/16", "v6": "fd00:100:64::/112"},
	}[section]
	var prefixes []netip.Prefix
	for _, family := range []struct {
		key  string
		ipv6 bool
	}{
		{key: "v4"},
		{key: "v6", ipv6: true},
	} {
		if !familyActive(stack, family.key) {
			continue
		}
		raw, err := networkString(config, defaults[family.key], section, "cidr", family.key)
		if err != nil {
			return nil, err
		}
		field := "networking." + section + ".cidr." + family.key
		prefix, err := parseConfiguredPrefix(field, raw, family.ipv6)
		if err != nil {
			return nil, err
		}
		prefixes = append(prefixes, prefix)
	}
	return prefixes, nil
}

func familyActive(stack, family string) bool {
	switch stack {
	case "Dual":
		return true
	case "IPv4":
		return family == "v4"
	case "IPv6":
		return family == "v6"
	default:
		return false
	}
}

func parseConfiguredPrefix(field, raw string, ipv6 bool) (netip.Prefix, error) {
	prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("%s: %w", field, err)
	}
	if prefix.Addr().Is4In6() || prefix.Addr().Is4() == ipv6 {
		family := "IPv4"
		if ipv6 {
			family = "IPv6"
		}
		return netip.Prefix{}, fmt.Errorf("%s must be a valid %s CIDR", field, family)
	}
	if prefix.Addr() != prefix.Masked().Addr() {
		return netip.Prefix{}, fmt.Errorf("%s must be a network prefix without host bits", field)
	}
	return prefix.Masked(), nil
}

func (n *networkObject) prefixes() ([]netip.Prefix, error) {
	if strings.TrimSpace(n.Spec.CIDR) == "" {
		return nil, nil
	}
	parts := strings.Split(n.Spec.CIDR, ",")
	prefixes := make([]netip.Prefix, 0, len(parts))
	for _, raw := range parts {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return nil, errors.New("empty CIDR entry")
		}
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return nil, err
		}
		if prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("IPv4-mapped IPv6 CIDR %q is not supported", raw)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes, nil
}

func prefixesMatchStack(stack string, prefixes []netip.Prefix, protocol string) bool {
	var v4, v6 bool
	for _, prefix := range prefixes {
		v4 = v4 || prefix.Addr().Is4()
		v6 = v6 || prefix.Addr().Is6()
	}
	return v4 == (stack != "IPv6") && v6 == (stack != "IPv4") && (protocol == "" || protocol == stack)
}

func uncoveredCIDRs(prefixes, desired []netip.Prefix) []string {
	var missing []string
	for _, requirement := range desired {
		covered := false
		for _, live := range prefixes {
			if live.Addr().Is4() != requirement.Addr().Is4() || live.Bits() > requirement.Bits() {
				continue
			}
			if live.Contains(requirement.Addr()) {
				covered = true
				break
			}
		}
		if !covered {
			missing = append(missing, requirement.String())
		}
	}
	return missing
}
