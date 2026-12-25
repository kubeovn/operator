package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

func validateWorkloads(cfg object) error {
	if err := validateScheduling("global", section(cfg, "global")); err != nil {
		return err
	}
	for _, name := range components {
		c := section(cfg, name)
		prefix := root + "." + name + "."
		if err := validateScheduling(name, c); err != nil {
			return err
		}
		if err := validateResources(prefix+"resources", section(c, "resources")); err != nil {
			return err
		}
		if err := validateStrategy(name, c); err != nil {
			return err
		}
		if err := validateExtensions(name, c); err != nil {
			return err
		}
		for _, probe := range []string{"startupProbe", "livenessProbe", "readinessProbe"} {
			for key, v := range section(c, probe) {
				n := v.(int64)
				if n < 0 || n == 0 && key != "initialDelaySeconds" {
					return fmt.Errorf("%s%s.%s requires a positive value except for a zero initial delay", prefix, probe, key)
				}
				if key == "successThreshold" && probe != "readinessProbe" && n != 1 {
					return fmt.Errorf("%s%s.successThreshold must be 1", prefix, probe)
				}
			}
		}
	}
	return validateDPDK(section(section(cfg, "ovsOvn"), "dpdkHybrid"))
}

func validateResources(path string, resources object) error {
	for _, key := range []string{"cpu", "memory", "ephemeralStorage"} {
		var request *resource.Quantity
		for _, kind := range []string{"requests", "limits"} {
			list := section(resources, kind)
			raw, found := list[key]
			if !found {
				continue
			}
			field := path + "." + kind + "." + key
			q, err := resource.ParseQuantity(fmt.Sprint(raw))
			if err != nil {
				return fmt.Errorf("%s: %w", field, err)
			}
			if q.Sign() < 0 {
				return fmt.Errorf("%s must be nonnegative", field)
			}
			if kind == "requests" {
				request = &q
			} else if request != nil && q.Cmp(*request) < 0 {
				return fmt.Errorf("%s must not be less than %s.requests.%s", field, path, key)
			}
			list[key] = q.String()
		}
	}
	return nil
}

func validateDPDK(dpdk object) error {
	const prefix = root + ".ovsOvn.dpdkHybrid."
	if err := validateResources(prefix+"resources", section(dpdk, "resources")); err != nil {
		return err
	}
	var size resource.Quantity
	if raw, ok := dpdk["hugepageSizeType"].(string); ok {
		value, found := strings.CutPrefix(raw, "hugepages-")
		q, err := resource.ParseQuantity(value)
		if !found || err != nil || q.Sign() <= 0 || q.String() != value {
			return fmt.Errorf("%shugepageSizeType must be a Kubernetes hugepages resource name", prefix)
		}
		size = q
	}
	if raw, ok := dpdk["hugepages"].(string); ok {
		q, err := resource.ParseQuantity(raw)
		if err != nil || q.Sign() <= 0 {
			return fmt.Errorf("%shugepages must be a positive memory quantity", prefix)
		}
		if size.Sign() > 0 {
			step, exact := size.AsInt64()
			amount, whole := q.AsInt64()
			if !exact || !whole || amount%step != 0 {
				return fmt.Errorf("%shugepages must be a multiple of hugepageSizeType", prefix)
			}
		}
		dpdk["hugepages"] = q.String()
	}
	return nil
}

func rolling(unavailable, surge any) object {
	return object{"type": "RollingUpdate", "rollingUpdate": object{"maxUnavailable": unavailable, "maxSurge": surge}}
}

func validateStrategy(name string, c object) error {
	if name == "central" {
		return nil
	}
	deployment := name == "controller" || name == "monitor"
	key, alternative := "updateStrategy", "OnDelete"
	if deployment {
		key, alternative = "strategy", "Recreate"
	}
	path := root + "." + name + "." + key
	strategy := section(c, key)
	if strategy == nil {
		// Only omission of the entire field selects the native asset.
		switch name {
		case "controller":
			c[key] = rolling("100%", "0%")
		case "monitor":
			c[key] = rolling(int64(1), int64(1))
		case "ovsOvn":
			c[key] = rolling(int64(0), int64(1))
		default:
			c[key] = rolling(int64(1), int64(0))
		}
		return nil
	}
	switch strategy["type"] {
	case alternative:
		if strategy["rollingUpdate"] != nil {
			return fmt.Errorf("%s.rollingUpdate cannot be set for %s", path, alternative)
		}
		return nil
	case nil, "RollingUpdate":
		if deployment {
			fill(strategy, rolling("25%", "25%"))
		} else {
			fill(strategy, rolling(int64(1), int64(0)))
		}
	default:
		return fmt.Errorf("%s.type must be RollingUpdate or %s", path, alternative)
	}
	limits := section(strategy, "rollingUpdate")
	var counts [2]int64
	for i, field := range []string{"maxUnavailable", "maxSurge"} {
		v := limits[field]
		n, isCount := v.(int64)
		if !isCount {
			number, percent := strings.CutSuffix(v.(string), "%")
			parsed, err := strconv.ParseUint(number, 10, 31)
			if !percent || !decimal(number) || err != nil {
				return fmt.Errorf("%s.rollingUpdate.%s must be an integer or percentage string", path, field)
			}
			n = int64(parsed)
			if n > 100 && (!deployment || i == 0) {
				return fmt.Errorf("%s.rollingUpdate.%s cannot exceed 100%%", path, field)
			}
			limits[field] = fmt.Sprintf("%d%%", n)
		}
		if n < 0 || n > math.MaxInt32 {
			return fmt.Errorf("%s.rollingUpdate.%s must be in [0,2147483647]", path, field)
		}
		counts[i] = n
	}
	if counts[0] == 0 && counts[1] == 0 {
		return fmt.Errorf("%s.rollingUpdate.maxUnavailable and maxSurge cannot both be zero", path)
	}
	if !deployment && counts[0] > 0 && counts[1] > 0 {
		return fmt.Errorf("%s.rollingUpdate.maxUnavailable and maxSurge cannot both be positive on a DaemonSet", path)
	}
	return nil
}

func validateScheduling(name string, c object) error {
	prefix := root + "." + name + "."
	for key, value := range section(c, "logging") {
		if value.(int64) < 0 {
			return fmt.Errorf("%slogging.%s must be nonnegative", prefix, key)
		}
	}
	for _, key := range []string{"nodeSelector", "podLabels", "podAnnotations"} {
		for label, v := range section(c, key) {
			path := prefix + key + "." + label
			if err := checkName(path, label, validation.IsQualifiedName(label)); err != nil {
				return err
			}
			if key == "podAnnotations" {
				continue
			}
			if err := checkName(path, v.(string), validation.IsValidLabelValue(v.(string))); err != nil {
				return err
			}
			if key == "podLabels" {
				switch label {
				case "app", "app.kubernetes.io/name", "app.kubernetes.io/part-of", "operator.kubeovn.io/installation-uid", "operator.kubeovn.io/central-member",
					"ovn-nb-leader", "ovn-sb-leader", "ovn-northd-leader":
					return fmt.Errorf("%s is managed by the Operator or leader checker", path)
				}
			}
		}
	}
	if priority, ok := c["priorityClassName"].(string); ok {
		if err := checkName(prefix+"priorityClassName", priority, validation.IsDNS1123Subdomain(priority)); err != nil {
			return err
		}
		switch name {
		case "central", "controller":
			if priority != "system-cluster-critical" {
				return fmt.Errorf("%spriorityClassName must be system-cluster-critical", prefix)
			}
		case "agent", "ovsOvn":
			if priority != "system-node-critical" {
				return fmt.Errorf("%spriorityClassName must be system-node-critical", prefix)
			}
		}
	}
	tolerations, _ := c["tolerations"].([]any)
	for i, item := range tolerations {
		t := item.(object)
		path := fmt.Sprintf("%stolerations[%d].", prefix, i)
		key, _ := t["key"].(string)
		if key != "" {
			if err := checkName(path+"key", key, validation.IsQualifiedName(key)); err != nil {
				return err
			}
		} else if t["operator"] != "Exists" {
			return fmt.Errorf("%skey is required unless operator is Exists", path)
		}
		v, _ := t["value"].(string)
		switch t["operator"] {
		case nil, "", "Equal":
			if err := checkName(path+"value", v, validation.IsValidLabelValue(v)); err != nil {
				return err
			}
		case "Exists":
			if v != "" {
				return fmt.Errorf("%svalue must be empty for Exists", path)
			}
		default:
			return fmt.Errorf("%soperator must be Exists or Equal", path)
		}
		switch t["effect"] {
		case nil, "", "NoSchedule", "PreferNoSchedule", "NoExecute":
		default:
			return fmt.Errorf("%seffect is not a valid taint effect", path)
		}
		if raw, exists := t["tolerationSeconds"]; exists {
			if raw.(int64) < 0 {
				return fmt.Errorf("%stolerationSeconds must be nonnegative", path)
			}
			if t["effect"] != "NoExecute" {
				return fmt.Errorf("%stolerationSeconds requires effect NoExecute", path)
			}
		}
	}
	return validateAffinity(prefix+"affinity", section(c, "affinity"))
}

func decimal(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
