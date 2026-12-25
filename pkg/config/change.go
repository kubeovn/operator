package config

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"strings"
)

const (
	unsafeChange = "UnsafeConfigurationChange"
	unsafeSubnet = "UnsafeDefaultSubnetChange"
	unsafeTLS    = "UnsupportedTLSTransition"
)

var (
	// ErrUnsafeConfigurationChange marks a change to an established identity
	// or another field that cannot be changed safely in place.
	ErrUnsafeConfigurationChange = errors.New(unsafeChange)
	// ErrUnsafeDefaultSubnetChange marks a change to the initialization inputs
	// of the applied default or join Subnets.
	ErrUnsafeDefaultSubnetChange = errors.New(unsafeSubnet)
	// ErrUnsupportedTLSTransition marks a change to the established OVN TLS
	// enabled/disabled mode.
	ErrUnsupportedTLSTransition = errors.New(unsafeTLS)
)

var fixedIdentities = []string{
	"namespace", "ovsOvn.hostPaths.ovn", "central.mode", "networking.networkType",
	"networking.defaultVpcName", "networking.pods.subnetName", "networking.join.subnetName",
}

// ValidateChange compares effective configuration after placement. The
// controller passes Resolve results. Partial objects also enforce the CRD rule
// forbidding removal of an explicitly supplied identity. The applied stack
// survives omission, unlike on a fresh installation.
func ValidateChange(applied, desired map[string]any) error {
	if applied == nil {
		return nil
	}
	if desired == nil {
		return fmt.Errorf("%w: %s cannot be removed", ErrUnsafeConfigurationChange, root)
	}
	for _, key := range fixedIdentities {
		if lookup(applied, key) != nil && lookup(desired, key) == nil {
			return immutable(ErrUnsafeConfigurationChange, key)
		}
	}
	oldStack := effective(applied, "networking.stack", "IPv4")
	if stack := effective(desired, "networking.stack", oldStack); !semanticEqual(stack, oldStack) {
		return immutable(ErrUnsafeConfigurationChange, "networking.stack")
	}
	for _, key := range fixedIdentities {
		if changed(applied, desired, key, lookup(freshDefaults, key)) {
			return immutable(ErrUnsafeConfigurationChange, key)
		}
	}
	for _, key := range []string{"central.replicas", "central.nodeSelector", "networking.tunnelType", "networking.pods.mtu", "agent.tunnelInterface.dpdk"} {
		if changed(applied, desired, key, lookup(freshDefaults, key)) {
			return immutable(ErrUnsafeConfigurationChange, key)
		}
	}
	if changed(applied, desired, "networking.tls.enabled", false) {
		return immutable(ErrUnsupportedTLSTransition, "networking.tls.enabled")
	}
	for _, family := range families {
		if !family.active(oldStack) {
			continue
		}
		for _, item := range []struct {
			key        string
			defaultVal any
			reason     error
		}{
			{"pods.cidr", family.pods, ErrUnsafeDefaultSubnetChange},
			{"pods.gateways", family.gateway, ErrUnsafeDefaultSubnetChange},
			{"join.cidr", family.join, ErrUnsafeDefaultSubnetChange},
			{"services.cidr", family.services, ErrUnsafeConfigurationChange},
		} {
			key := "networking." + item.key + "." + family.key
			a := effective(applied, key, item.defaultVal)
			b := effective(desired, key, item.defaultVal)
			if !semanticEqual(a, b) && !sameAddress(a, b) {
				return immutable(item.reason, key)
			}
		}
	}
	const excluded = "networking.pods.excludeIps"
	a := effective(applied, excluded, "")
	b := effective(desired, excluded, "")
	if !semanticEqual(a, b) && !sameExclusions(a, b) {
		return immutable(ErrUnsafeDefaultSubnetChange, excluded)
	}
	return compareInterfaces(applied, desired)
}

var freshDefaults = func() object {
	cfg := object{}
	applyDefaults(cfg)
	return cfg
}()

func immutable(reason error, key string) error {
	path := key
	if !strings.HasPrefix(key, root+".") && key != root {
		path = root + "." + key
	}
	return fmt.Errorf("%w: %s is immutable after placement", reason, path)
}

func effective(cfg object, key string, fallback any) any {
	if v := lookup(cfg, key); v != nil {
		return v
	}
	return fallback
}

func changed(a, b object, key string, fallback any) bool {
	return !semanticEqual(effective(a, key, fallback), effective(b, key, fallback))
}

// semanticEqual compares values without changing their representation in the
// effective configuration. Map order and Go container types do not affect the
// result, while explicit false, zero, empty strings and empty containers do.
func semanticEqual(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if an, ok := integerValue(a); ok {
		bn, ok := integerValue(b)
		return ok && an == bn
	}
	if ab, ok := boolValue(a); ok {
		bb, ok := boolValue(b)
		return ok && ab == bb
	}
	if as, ok := stringValue(a); ok {
		bs, ok := stringValue(b)
		return ok && as == bs
	}
	if am, ok := stringMap(a); ok {
		bm, ok := stringMap(b)
		if !ok || len(am) != len(bm) {
			return false
		}
		for k, v := range am {
			other, exists := bm[k]
			if !exists || !semanticEqual(v, other) {
				return false
			}
		}
		return true
	}
	if as, ok := anySlice(a); ok {
		bs, ok := anySlice(b)
		if !ok || len(as) != len(bs) {
			return false
		}
		for i := range as {
			if !semanticEqual(as[i], bs[i]) {
				return false
			}
		}
		return true
	}
	return false
}

func sameAddress(a, b any) bool {
	x, ok := stringValue(a)
	y, other := stringValue(b)
	if !ok || !other {
		return false
	}
	if x == y {
		return true
	}
	if strings.Contains(x, "/") || strings.Contains(y, "/") {
		left, err := netip.ParsePrefix(x)
		right, otherErr := netip.ParsePrefix(y)
		return err == nil && otherErr == nil && left == right
	}
	left, err := netip.ParseAddr(x)
	right, otherErr := netip.ParseAddr(y)
	return err == nil && otherErr == nil && left == right
}

func sameExclusions(a, b any) bool {
	x, ok := stringValue(a)
	y, other := stringValue(b)
	if !ok || !other {
		return false
	}
	if x == y {
		return true
	}
	left, leftOK := canonicalExclusions(x)
	right, rightOK := canonicalExclusions(y)
	return leftOK && rightOK && slices.Equal(left, right)
}

func canonicalExclusions(value string) ([]string, bool) {
	if value == "" {
		return nil, true
	}
	parts := strings.Split(value, ",")
	for i, raw := range parts {
		part := strings.TrimSpace(raw)
		if part == "" {
			return nil, false
		}
		first, last, isRange := strings.Cut(part, "..")
		start, err := netip.ParseAddr(strings.TrimSpace(first))
		if err != nil || start.Zone() != "" || start.Is4In6() {
			return nil, false
		}
		parts[i] = start.String()
		if isRange {
			end, err := netip.ParseAddr(strings.TrimSpace(last))
			if err != nil || end.Zone() != "" || end.Is4In6() || start.BitLen() != end.BitLen() || start.Compare(end) > 0 {
				return nil, false
			}
			parts[i] += ".." + end.String()
		}
	}
	return parts, true
}

func compareInterfaces(a, b object) error {
	const key = "agent.tunnelInterface."
	if changed(a, b, key+"default", "") {
		return immutable(ErrUnsafeConfigurationChange, key+"default")
	}
	def := effective(a, key+"default", "")
	left, _ := stringMap(lookup(a, key+"overrides"))
	right, _ := stringMap(lookup(b, key+"overrides"))
	// A nonempty annotation wins over --iface. There is no Node inventory
	// in a configuration snapshot, so compare the union of configured names.
	names := map[string]any{}
	maps.Copy(names, left)
	maps.Copy(names, right)
	for _, node := range slices.Sorted(maps.Keys(names)) {
		old, next := left[node], right[node]
		if old == nil || old == "" {
			old = def
		}
		if next == nil || next == "" {
			next = def
		}
		if !semanticEqual(old, next) {
			return immutable(ErrUnsafeConfigurationChange, key+"overrides."+node)
		}
	}
	return nil
}
