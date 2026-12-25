package helmimport

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

var ranges = []struct{ key, legacy, flag string }{
	{"networking.pods.cidr", "POD_CIDR", "--default-cidr"},
	{"networking.pods.gateways", "POD_GATEWAY", "--default-gateway"},
	{"networking.services.cidr", "SVC_CIDR", "--service-cluster-ip-range"},
	{"networking.join.cidr", "JOIN_CIDR", "--node-switch-cidr"},
}

func families(stack string) []string {
	switch stack {
	case "IPv4":
		return []string{"v4"}
	case "IPv6":
		return []string{"v6"}
	case "Dual":
		return []string{"v4", "v6"}
	}
	return nil
}

func splitNetwork(key, raw string) (map[string]any, error) {
	group := map[string]any{}
	for part := range strings.SplitSeq(raw, ",") {
		part = strings.TrimSpace(part)
		var ip netip.Addr
		if strings.HasSuffix(key, ".cidr") {
			p, err := netip.ParsePrefix(part)
			if err != nil {
				return nil, fmt.Errorf("%s requires a CIDR", key)
			}
			ip = p.Addr()
			part = p.String()
		} else {
			ip, _ = netip.ParseAddr(part)
			part = ip.String()
		}
		family := "v4"
		if ip.Is6() {
			family = "v6"
		}
		if !ip.IsValid() || ip.Is4In6() || ip.Zone() != "" || group[family] != nil {
			return nil, fmt.Errorf("%s contains invalid or duplicate address family", key)
		}
		group[family] = part
	}
	return group, nil
}

func (s *snapshot) networks() error {
	legacy, _ := get(s.values, "networking.NET_STACK").(string)
	stack, _ := get(s.values, "networking.stack").(string)
	if legacy != "" {
		if stack != "" {
			return errors.New("ambiguous networking.stack and networking.NET_STACK")
		}
		stack = map[string]string{"ipv4": "IPv4", "ipv6": "IPv6", "dual_stack": "Dual"}[legacy]
	}
	active := families(stack)
	if len(active) == 0 {
		return errors.New("missing or unsupported networking stack")
	}
	put(s.Config, "networking.stack", stack)
	for _, f := range ranges {
		if legacy != "" {
			raw := get(s.values, legacy+"."+f.legacy)
			if raw == nil {
				continue
			}
			text, _ := raw.(string)
			group, err := splitNetwork(f.key, text)
			if err != nil {
				return err
			}
			if len(group) != len(active) || group[active[0]] == nil {
				return fmt.Errorf("%s conflicts with networking.NET_STACK", f.key)
			}
			put(s.Config, f.key, group)
		} else {
			for _, family := range active {
				path := f.key + "." + family
				if v := get(s.values, path); v != nil {
					put(s.Config, path, v)
				}
			}
		}
	}
	for _, family := range active {
		for dest, src := range map[string]string{"externalAddress": "externalAddresses", "externalDomain": "externalDomain"} {
			if v := get(s.values, "pinger.targets."+src+"."+family); v != nil {
				put(s.Config, "pinger.targets."+dest+"."+family, v)
			}
		}
	}
	overrides := map[string]any{}
	for i := range s.nodes {
		n := &s.nodes[i]
		if n.Labels["ovn.kubernetes.io/ovs_dp_type"] == "userspace" {
			continue
		}
		if v, ok := n.Annotations["ovn.kubernetes.io/tunnel_interface"]; ok {
			overrides[n.Name] = v
		}
	}
	if len(overrides) > 0 {
		put(s.Config, "agent.tunnelInterface.overrides", overrides)
	}
	return nil
}

func (s *snapshot) networkOptions(opts map[string]string) error {
	stack, _ := get(s.Config, "networking.stack").(string)
	active := families(stack)
	for _, f := range ranges {
		raw, ok := opts[f.flag]
		if !ok {
			continue
		}
		group, err := splitNetwork(f.key, raw)
		if err != nil {
			return err
		}
		if len(group) != len(active) || group[active[0]] == nil {
			return fmt.Errorf("%s conflicts with deployed network stack", f.flag)
		}
		if err := s.observe(f.key, group); err != nil {
			return err
		}
	}
	for flag, field := range map[string]string{"--external-address": "externalAddress", "--external-dns": "externalDomain"} {
		text, ok := opts[flag]
		if !ok {
			continue
		}
		key := "pinger.targets." + field
		var inputs []string
		for _, family := range active {
			if text == "" {
				put(s.Config, key+"."+family, "")
				continue
			}
			if v, ok := get(s.Config, key+"."+family).(string); ok && v != "" {
				inputs = append(inputs, v)
			}
		}
		if field == "externalDomain" && len(inputs) > 1 {
			inputs = inputs[1:]
		}
		if text != "" && text != strings.Join(inputs, ",") {
			put(s.Config, key+".override", text)
		}
	}
	return nil
}

func tlsVersion(raw string) (string, error) {
	v := strings.ToUpper(raw)
	v = strings.Replace(v, "TLSV", "TLS", 1)
	v = strings.Replace(v, "TLS1.", "TLS1", 1)
	switch v {
	case "":
		return "", nil
	case "TLS10", "TLS11", "TLS12", "TLS13":
		return v, nil
	default:
		return "", errors.New("unsupported TLS protocol version")
	}
}

// Preserve dormant Chart policy when neither DB TLS nor HTTPS is enabled.
// For an enabled consumer its omitted bounds must stay omitted.
func (s *snapshot) tlsDefaults() error {
	if _, ok := s.observed["networking.tls.minVersion"]; ok {
		return nil
	}
	for _, item := range []struct{ target, legacy, modern string }{
		{"minVersion", "TLS_MIN_VERSION", "tlsMinVersion"},
		{"maxVersion", "TLS_MAX_VERSION", "tlsMaxVersion"},
		{"cipherSuites", "TLS_CIPHER_SUITES", "tlsCipherSuites"},
	} {
		v := get(s.values, "networking."+item.legacy)
		if v == nil {
			v = get(s.values, "networking."+item.modern)
		}
		if v == nil || v == "" {
			continue
		}
		key := "networking.tls." + item.target
		if item.target == "cipherSuites" {
			list, ok := v.([]any)
			if !ok {
				return fmt.Errorf("%s requires a list", key)
			}
			for _, suite := range list {
				if _, ok := suite.(string); !ok {
					return fmt.Errorf("%s requires cipher names", key)
				}
			}
			put(s.Config, key, list)
		} else {
			raw, ok := v.(string)
			version, err := tlsVersion(raw)
			if !ok || err != nil {
				return fmt.Errorf("invalid %s", key)
			}
			put(s.Config, key, version)
		}
	}
	return nil
}

// Empty bounds are part of the comparison but are omitted in the API.
func (s *snapshot) tlsOptions(opts map[string]string, db bool) error {
	names := []string{"--tls-min-version", "--tls-max-version", "--tls-cipher-suites"}
	if db {
		names = []string{"TLS_MIN_VERSION", "TLS_MAX_VERSION", "TLS_CIPHER_SUITES"}
	}
	for i, key := range []string{"minVersion", "maxVersion", "cipherSuites"} {
		raw := opts[names[i]]
		var v any
		if i == 2 {
			suites := []any{}
			if raw != "" {
				for name := range strings.SplitSeq(raw, ",") {
					suites = append(suites, strings.TrimSpace(name))
				}
			}
			v = suites
		} else {
			version, err := tlsVersion(raw)
			if err != nil {
				return fmt.Errorf("networking.tls.%s: %w", key, err)
			}
			if version != "" {
				v = version
			}
		}
		if err := s.observe("networking.tls."+key, v); err != nil {
			return err
		}
	}
	return nil
}
