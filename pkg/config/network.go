package config

import (
	"crypto/tls"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

type familyDefaults struct {
	key, pods, gateway, services, join, ping, domain string
}

var families = []familyDefaults{
	{"v4", "10.16.0.0/16", "10.16.0.1", "10.96.0.0/12", "100.64.0.0/16", "1.1.1.1", "kube-ovn.io."},
	{"v6", "fd00:10:16::/112", "fd00:10:16::1", "fd00:10:96::/112", "fd00:100:64::/112", "2606:4700:4700::1111", "google.com."},
}

func (f familyDefaults) active(stack any) bool {
	return stack == "Dual" || stack == "IP"+f.key
}

type reservedPrefix struct {
	prefix netip.Prefix
	label  string
}

// Keep these aligned with Kube-OVN's subnet validation. A Pod, Service or join
// CIDR must not overlap addresses that the network stack reserves for special
// traffic.
var reservedPrefixes = []reservedPrefix{
	{mustMaskedPrefix("255.255.255.255/32"), "IPv4 broadcast CIDR 255.255.255.255/32"},
	{mustMaskedPrefix("224.0.0.0/4"), "IPv4 multicast CIDR 224.0.0.0/4"},
	{mustMaskedPrefix("127.0.0.0/8"), "IPv4 loopback CIDR 127.0.0.1/8"},
	{mustMaskedPrefix("0.0.0.0/32"), "IPv4 localnet CIDR 0.0.0.0/32"},
	{mustMaskedPrefix("169.254.0.0/16"), "IPv4 link-local CIDR 169.254.0.0/16"},
	{mustMaskedPrefix("::/128"), "IPv6 unspecified CIDR ::/128"},
	{mustMaskedPrefix("::1/128"), "IPv6 loopback CIDR ::1/128"},
	{mustMaskedPrefix("ff00::/8"), "IPv6 multicast CIDR ff00::/8"},
	{mustMaskedPrefix("fe80::/10"), "IPv6 link-local CIDR fe80::/10"},
}

func mustMaskedPrefix(value string) netip.Prefix {
	prefix, err := netip.ParsePrefix(value)
	if err != nil {
		panic(err)
	}
	return prefix.Masked()
}

func validateNetwork(cfg object) error {
	const prefix = root + ".networking."
	if err := oneOf(cfg, "networking.stack", "IPv4", "IPv6", "Dual"); err != nil {
		return err
	}
	for _, key := range []string{"networkType", "tunnelType"} {
		if err := oneOf(cfg, "networking."+key, "geneve"); err != nil {
			return err
		}
	}
	net := section(cfg, "networking")
	pods := section(net, "pods")
	if mtu := pods["mtu"].(int64); mtu < 0 || mtu > 9216 {
		return fmt.Errorf("%spods.mtu must be in [0,9216]", prefix)
	}
	for _, key := range []string{"defaultVpcName", "pods.subnetName", "join.subnetName", "vlan.providerName", "vlan.name"} {
		if name, ok := lookup(net, key).(string); ok {
			if err := checkName(prefix+key, name, validation.IsDNS1123Subdomain(name)); err != nil {
				return err
			}
		}
	}
	if pods["subnetName"] == lookup(net, "join.subnetName") {
		return fmt.Errorf("%sjoin.subnetName must differ from pods.subnetName", prefix)
	}
	if err := oneOf(cfg, "networking.pods.nicType", "veth-pair", "offload-port", "dpdk-port"); err != nil {
		return err
	}
	if ns, _ := lookup(net, "externalGateway.configNamespace").(string); ns != "" {
		if err := checkName(prefix+"externalGateway.configNamespace", ns, validation.IsDNS1123Label(ns)); err != nil {
			return err
		}
	}
	if vlan := section(net, "vlan"); vlan["id"] != nil {
		n, err := strconv.ParseUint(fmt.Sprint(vlan["id"]), 10, 12)
		if err != nil {
			return fmt.Errorf("%svlan.id must be an integer in [0,4095]", prefix)
		}
		vlan["id"] = int64(n)
	}
	pruneInactiveNetworkFamilies(cfg)
	var podRanges []netip.Prefix
	for _, family := range families {
		if !family.active(net["stack"]) {
			continue
		}
		pod, err := validateFamily(net, family.key)
		if err != nil {
			return err
		}
		podRanges = append(podRanges, pod)
	}
	if input := pods["excludeIps"].(string); input != "" {
		v, err := normalizeExclusions(input, podRanges)
		if err != nil {
			return fmt.Errorf("%spods.excludeIps: %w", prefix, err)
		}
		pods["excludeIps"] = v
	}
	if err := normalizeIPs(net, "nodeLocalDnsIp", "", prefix); err != nil {
		return err
	}
	if text, _ := net["skipConntrackDstCidrs"].(string); text != "" {
		parts := strings.Split(text, ",")
		for i, raw := range parts {
			part := strings.TrimSpace(raw)
			cidr, err := netip.ParsePrefix(part)
			if err != nil || cidr.Addr().Is4In6() {
				return fmt.Errorf("%sskipConntrackDstCidrs[%d] must be a CIDR", prefix, i)
			}
			parts[i] = cidr.Masked().String()
		}
		net["skipConntrackDstCidrs"] = strings.Join(parts, ",")
	}
	if err := validateTargets(section(section(cfg, "pinger"), "targets")); err != nil {
		return err
	}
	return validateTLS(section(net, "tls"))
}

func pruneInactiveNetworkFamilies(cfg object) {
	net := section(cfg, "networking")
	targets := section(section(cfg, "pinger"), "targets")
	for _, family := range families {
		if family.active(net["stack"]) {
			continue
		}
		for _, name := range []string{"pods", "services", "join"} {
			if cidrs := section(section(net, name), "cidr"); cidrs != nil {
				delete(cidrs, family.key)
			}
		}
		if gateways := section(section(net, "pods"), "gateways"); gateways != nil {
			delete(gateways, family.key)
		}
		for _, target := range []string{"externalAddress", "externalDomain"} {
			if values := section(targets, target); values != nil {
				delete(values, family.key)
			}
		}
	}
}

func validateFamily(net object, family string) (netip.Prefix, error) {
	const prefix = root + ".networking."
	var ranges [3]netip.Prefix
	names := []string{"pods", "services", "join"}
	for i, name := range names {
		cidrs := section(section(net, name), "cidr")
		field := prefix + name + ".cidr." + family
		cidr, err := netip.ParsePrefix(cidrs[family].(string))
		if err != nil || cidr.Addr().Is4In6() || cidr.Addr().Is4() != (family == "v4") {
			return netip.Prefix{}, fmt.Errorf("%s must be a valid IP%s CIDR", field, family)
		}
		if cidr.Addr() != cidr.Masked().Addr() {
			return netip.Prefix{}, fmt.Errorf("%s must be a network prefix without host bits", field)
		}
		if name != "services" && cidr.Bits() == cidr.Addr().BitLen() {
			return netip.Prefix{}, fmt.Errorf("%s must not be a single-address CIDR (/32 or /128)", field)
		}
		if name == "services" {
			minBits, maxBits := 12, 29
			if family == "v6" {
				minBits, maxBits = 108, 125
			}
			if cidr.Bits() < minBits {
				return netip.Prefix{}, fmt.Errorf("%s is too large for a Kubernetes Service CIDR; mask must be at least /%d", field, minBits)
			}
			if cidr.Bits() > maxBits {
				return netip.Prefix{}, fmt.Errorf("%s must contain at least 8 addresses", field)
			}
		}
		for _, reserved := range reservedPrefixes {
			if cidr.Overlaps(reserved.prefix) {
				return netip.Prefix{}, fmt.Errorf("%s conflicts with reserved %s", field, reserved.label)
			}
		}
		for j, other := range ranges[:i] {
			if cidr.Overlaps(other) {
				return netip.Prefix{}, fmt.Errorf("%s overlaps %s%s.cidr.%s", field, prefix, names[j], family)
			}
		}
		cidrs[family] = cidr.String()
		ranges[i] = cidr
	}
	gateways := section(section(net, "pods"), "gateways")
	field := prefix + "pods.gateways." + family
	gateway, err := netip.ParseAddr(gateways[family].(string))
	if err != nil || gateway.Zone() != "" || gateway.Is4In6() || gateway.Is4() != (family == "v4") || !ranges[0].Contains(gateway) {
		return netip.Prefix{}, fmt.Errorf("%s must be an IP in %spods.cidr.%s", field, prefix, family)
	}
	network, last := prefixBounds(ranges[0])
	if gateway == network {
		return netip.Prefix{}, fmt.Errorf("%s must not be the network address of %spods.cidr.%s", field, prefix, family)
	}
	// IPv6 has no broadcast address, so its all-ones host address is valid.
	if family == "v4" && gateway == last {
		return netip.Prefix{}, fmt.Errorf("%s must not be the broadcast address of %spods.cidr.%s", field, prefix, family)
	}
	gateways[family] = gateway.String()
	return ranges[0], nil
}

func prefixBounds(prefix netip.Prefix) (netip.Addr, netip.Addr) {
	prefix = prefix.Masked()
	network := prefix.Addr()
	raw := network.AsSlice()
	for bit := prefix.Bits(); bit < network.BitLen(); bit++ {
		raw[bit/8] |= 1 << (7 - uint(bit%8))
	}
	last, _ := netip.AddrFromSlice(raw)
	return network, last
}

func normalizeExclusions(input string, pods []netip.Prefix) (string, error) {
	if input == "" {
		return "", nil
	}
	parts := strings.Split(input, ",")
	for i, raw := range parts {
		part := strings.TrimSpace(raw)
		if part == "" {
			return "", fmt.Errorf("entry %d is empty", i)
		}
		first, last, isRange := strings.Cut(part, "..")
		first = strings.TrimSpace(first)
		start, err := netip.ParseAddr(first)
		if err != nil || start.Zone() != "" || start.Is4In6() {
			return "", fmt.Errorf("entry %d has an invalid start address", i)
		}
		end := start
		parts[i] = start.String()
		if isRange {
			last = strings.TrimSpace(last)
			end, err = netip.ParseAddr(last)
			if err != nil || end.Zone() != "" || end.Is4In6() || start.BitLen() != end.BitLen() || start.Compare(end) > 0 {
				return "", fmt.Errorf("entry %d must be an ordered range of one family", i)
			}
			parts[i] += ".." + end.String()
		}
		contained := false
		for _, pod := range pods {
			if pod.Contains(start) && pod.Contains(end) {
				contained = true
				break
			}
		}
		if !contained {
			return "", fmt.Errorf("entry %d must be inside the active Pod CIDR", i)
		}
	}
	return strings.Join(parts, ","), nil
}

func normalizeIPs(values object, key, family, prefix string) error {
	text, _ := values[key].(string)
	if text == "" {
		return nil
	}
	parts := strings.Split(text, ",")
	for i, raw := range parts {
		part := strings.TrimSpace(raw)
		ip, err := netip.ParseAddr(part)
		if err != nil || ip.Zone() != "" || ip.Is4In6() || family != "" && ip.Is4() != (family == "v4") {
			return fmt.Errorf("%s%s[%d] must be a valid IP%s address", prefix, key, i, family)
		}
		parts[i] = ip.String()
	}
	values[key] = strings.Join(parts, ",")
	return nil
}

func validateTargets(targets object) error {
	const prefix = root + ".pinger.targets."
	for _, key := range []string{"v4", "v6", "override"} {
		family := key
		if key == "override" {
			family = ""
		}
		if err := normalizeIPs(section(targets, "externalAddress"), key, family, prefix+"externalAddress."); err != nil {
			return err
		}
		if d, _ := section(targets, "externalDomain")[key].(string); d != "" {
			for name := range strings.SplitSeq(d, ",") {
				problems := validation.IsDNS1123Subdomain(strings.TrimSuffix(strings.ToLower(name), "."))
				if err := checkName(prefix+"externalDomain."+key, name, problems); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

var tlsVersionIndex = map[string]int{"TLS10": 0, "TLS11": 1, "TLS12": 2, "TLS13": 3}

const (
	tls10Mask = 1 << iota
	tls11Mask
	tls12Mask
	tls13Mask
)

// OVN's ovn-db-ssl-options.sh accepts these suites. Keep the protocol support
// bounds aligned with the TLS implementation used by the OVN packages.
var ovnCipherSuiteVersions = map[string]uint8{
	"TLS_AES_128_GCM_SHA256":                        tls13Mask,
	"TLS_AES_256_GCM_SHA384":                        tls13Mask,
	"TLS_CHACHA20_POLY1305_SHA256":                  tls13Mask,
	"TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA":          tls10Mask | tls11Mask | tls12Mask,
	"TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA":          tls10Mask | tls11Mask | tls12Mask,
	"TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA":            tls10Mask | tls11Mask | tls12Mask,
	"TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA":            tls10Mask | tls11Mask | tls12Mask,
	"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256":       tls12Mask,
	"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384":       tls12Mask,
	"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256":         tls12Mask,
	"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384":         tls12Mask,
	"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256":   tls12Mask,
	"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256": tls12Mask,
}

var goCipherSuiteVersions = func() map[string]uint8 {
	result := make(map[string]uint8)
	for _, suite := range tls.CipherSuites() {
		var mask uint8
		for _, version := range suite.SupportedVersions {
			switch version {
			case tls.VersionTLS10:
				mask |= tls10Mask
			case tls.VersionTLS11:
				mask |= tls11Mask
			case tls.VersionTLS12:
				mask |= tls12Mask
			case tls.VersionTLS13:
				mask |= tls13Mask
			}
		}
		if mask != 0 {
			result[suite.Name] = mask
		}
	}
	return result
}()

func validateTLS(settings object) error {
	const prefix = root + ".networking.tls."
	minName, _ := settings["minVersion"].(string)
	maxName, _ := settings["maxVersion"].(string)
	minIndex, minOK := tlsVersionIndex[minName]
	maxIndex, maxOK := tlsVersionIndex[maxName]
	if !minOK {
		return fmt.Errorf("%sminVersion must be TLS10, TLS11, TLS12 or TLS13", prefix)
	}
	if !maxOK {
		return fmt.Errorf("%smaxVersion must be TLS10, TLS11, TLS12 or TLS13", prefix)
	}
	if minIndex > maxIndex {
		return fmt.Errorf("%sminVersion must not exceed %smaxVersion", prefix, prefix)
	}
	selected := uint8(0)
	for i := minIndex; i <= maxIndex; i++ {
		selected |= 1 << i
	}
	suites, _ := settings["cipherSuites"].([]any)
	for i, raw := range suites {
		name := raw.(string)
		ovnMask, ovnOK := ovnCipherSuiteVersions[name]
		goMask, goOK := goCipherSuiteVersions[name]
		common := uint8(tls10Mask | tls11Mask | tls12Mask | tls13Mask)
		consumers := 0
		if settings["enabled"] == true {
			if !ovnOK {
				return fmt.Errorf("%scipherSuites[%d] %q is unsupported by OVN TLS", prefix, i, name)
			}
			common &= ovnMask
			consumers++
		}
		if settings["secureServing"] == true {
			if !goOK {
				return fmt.Errorf("%scipherSuites[%d] %q is unsupported by component HTTPS", prefix, i, name)
			}
			common &= goMask
			consumers++
		}
		if consumers == 0 {
			switch {
			case ovnOK && goOK:
				common = ovnMask & goMask
			case ovnOK:
				common = ovnMask
			case goOK:
				common = goMask
			default:
				return fmt.Errorf("%scipherSuites[%d] %q is unsupported", prefix, i, name)
			}
		}
		if common&selected == 0 {
			return fmt.Errorf("%scipherSuites[%d] %q is unsupported for the selected TLS versions", prefix, i, name)
		}
	}
	return nil
}
