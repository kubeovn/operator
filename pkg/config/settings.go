package config

import (
	"fmt"
	"net"
	"net/netip"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

func oneOf(cfg object, key string, choices ...string) error {
	if !slices.Contains(choices, lookup(cfg, key).(string)) {
		return fmt.Errorf("%s.%s must be one of %s", root, key, strings.Join(choices, ", "))
	}
	return nil
}

func checkName(field, name string, problems []string) error {
	if len(problems) > 0 {
		return fmt.Errorf("%s %q: %s", field, name, strings.Join(problems, ", "))
	}
	return nil
}

func validateSettings(cfg object) error {
	ns := cfg["namespace"].(string)
	if err := checkName(root+".namespace", ns, validation.IsDNS1123Label(ns)); err != nil {
		return err
	}
	if err := validateImages(section(cfg, "image")); err != nil {
		return err
	}
	if err := oneOf(cfg, "image.pullPolicy", "IfNotPresent", "Always", "Never"); err != nil {
		return err
	}
	if err := oneOf(cfg, "central.mode", "cluster"); err != nil {
		return err
	}
	if replicas := lookup(cfg, "central.replicas"); replicas != int64(1) && replicas != int64(3) {
		return fmt.Errorf("%s.central.replicas must be 1 or 3", root)
	}
	if err := validateService(section(section(cfg, "central"), "service")); err != nil {
		return err
	}
	if lookup(cfg, "cni.nonPrimaryCNI") == true {
		return fmt.Errorf("%s.cni.nonPrimaryCNI must be false for the primary CNI", root)
	}
	if err := oneOf(cfg, "networkPolicies.enforcement", "standard", "lax"); err != nil {
		return err
	}

	for _, key := range []string{"central.northd.threads", "controller.replicas", "controller.workerNum", "agent.ovsVsctlConcurrency", "monitor.replicas"} {
		if n, ok := lookup(cfg, key).(int64); ok && n < 1 {
			return fmt.Errorf("%s.%s must be at least 1", root, key)
		}
	}
	for _, key := range []string{
		"central.northd.probeIntervalMs", "central.databaseInactivityProbeIntervalMs", "central.leaderCheckIntervalSeconds",
		"ovsOvn.probeIntervals.southboundMs", "ovsOvn.probeIntervals.openFlowSeconds", "controller.ovsdb.maxRetries",
	} {
		if lookup(cfg, key).(int64) < 0 {
			return fmt.Errorf("%s.%s must be nonnegative", root, key)
		}
	}
	for _, key := range []string{
		"ovsOvn.hostPaths.ovn", "ovsOvn.hostPaths.ovs", "networking.ipsec.keysDirectory", "kubelet.directory", "logging.directory",
		"cni.configFile.hostDirectory", "cni.configFile.mountDirectory", "cni.tooling.hostDirectory", "cni.binaryDirectory",
	} {
		if dir, ok := lookup(cfg, key).(string); ok && (!path.IsAbs(dir) || slices.Contains(strings.Split(dir, "/"), "..")) {
			return fmt.Errorf("%s.%s must be an absolute directory without '..'", root, key)
		}
	}
	if source := lookup(cfg, "cni.configFile.sourceFile").(string); source == "" || strings.HasSuffix(source, "/") || slices.Contains(strings.Split(source, "/"), "..") {
		return fmt.Errorf("%s.cni.configFile.sourceFile must be a file path", root)
	}
	if priority := lookup(cfg, "cni.configFile.priority").(string); priority == "" || strings.Contains(priority, "/") {
		return fmt.Errorf("%s.cni.configFile.priority must be a filename prefix", root)
	}
	if lookup(cfg, "features.enableLoadbalancerService") == true && lookup(cfg, "loadBalancer.enabled") == false {
		return fmt.Errorf("%s.features.enableLoadbalancerService requires loadBalancer.enabled", root)
	}
	overrides := section(section(section(cfg, "agent"), "tunnelInterface"), "overrides")
	for name := range overrides {
		if err := checkName(root+".agent.tunnelInterface.overrides", name, validation.IsDNS1123Subdomain(name)); err != nil {
			return err
		}
	}
	return validateSampling(section(cfg, "aclSampling"))
}

var repositoryPattern = regexp.MustCompile(`^[a-z0-9]+(([._]|__|-+)[a-z0-9]+)*$`)

func repositoryValid(v string) bool {
	for segment := range strings.SplitSeq(v, "/") {
		if !repositoryPattern.MatchString(segment) {
			return false
		}
	}
	return true
}

func validateImages(image object) error {
	const prefix = root + ".image."
	// As in release.Images, a mirror may have a path prefix after its host.
	registry := image["registry"].(string)
	host, prefixPath, hasPath := strings.Cut(registry, "/")
	if strings.Contains(host, ":") && !strings.HasSuffix(host, "]") {
		h, port, err := net.SplitHostPort(host)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || parseErr != nil || n == 0 {
			return fmt.Errorf("%sregistry requires a host and valid optional port", prefix)
		}
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	if !validIP(host) && len(validation.IsDNS1123Subdomain(strings.ToLower(host))) != 0 || hasPath && !repositoryValid(prefixPath) {
		return fmt.Errorf("%sregistry must be a registry hostname with optional port and repository prefix", prefix)
	}
	repositories := section(image, "repositories")
	for _, key := range []string{"kubeovn", "natGw"} {
		if !repositoryValid(repositories[key].(string)) {
			return fmt.Errorf("%srepositories.%s must be a relative repository without tag or digest", prefix, key)
		}
	}
	names, _ := image["pullSecrets"].([]any)
	seen := make(map[string]bool, len(names))
	for i, v := range names {
		name := v.(string)
		if err := checkName(fmt.Sprintf("%spullSecrets[%d]", prefix, i), name, validation.IsDNS1123Subdomain(name)); err != nil {
			return err
		}
		if seen[name] {
			return fmt.Errorf("%spullSecrets[%d] duplicates an earlier Secret reference", prefix, i)
		}
		seen[name] = true
	}
	return nil
}

func validIP(v string) bool {
	ip, err := netip.ParseAddr(v)
	return err == nil && ip.Zone() == "" && !ip.Is4In6()
}

func validateService(service object) error {
	const prefix = root + ".central.service."
	switch service["type"] {
	case "ClusterIP", "NodePort", "LoadBalancer":
	default:
		return fmt.Errorf("%stype must be ClusterIP, NodePort or LoadBalancer", prefix)
	}
	if ip, _ := service["loadBalancerIP"].(string); ip != "" && (service["type"] != "LoadBalancer" || !validIP(ip)) {
		return fmt.Errorf("%sloadBalancerIP requires a valid IP and type LoadBalancer", prefix)
	}
	if policy, _ := service["externalTrafficPolicy"].(string); policy != "" && (service["type"] == "ClusterIP" || policy != "Cluster" && policy != "Local") {
		return fmt.Errorf("%sexternalTrafficPolicy must be Local or Cluster on a NodePort or LoadBalancer", prefix)
	}
	return nil
}

func validateSampling(acl object) error {
	const prefix = root + ".aclSampling."
	if acl["setID"].(int64) <= 0 {
		return fmt.Errorf("%ssetID must be positive", prefix)
	}
	if acl["localGroupID"].(int64) < 0 {
		return fmt.Errorf("%slocalGroupID must be nonnegative", prefix)
	}
	for _, key := range []string{"allowProbabilityPercent", "defaultDenyProbabilityPercent"} {
		if n := acl[key].(int64); n < 0 || n > 100 {
			return fmt.Errorf("%s%s must be in [0,100]", prefix, key)
		}
	}
	for _, pair := range [][2]string{{"appIDNew", "appIDEstablished"}, {"collectorIDAllow", "collectorIDDefaultDeny"}} {
		for _, key := range pair {
			if n := acl[key].(int64); n < 1 || n > 255 {
				return fmt.Errorf("%s%s must be in [1,255]", prefix, key)
			}
		}
		if acl[pair[0]] == acl[pair[1]] {
			return fmt.Errorf("%s%s and %s%s must differ", prefix, pair[0], prefix, pair[1])
		}
	}
	return nil
}

var secondsPattern = regexp.MustCompile(`^[0-9]+(ms|s|m|h)$`)

func validateTiming(cfg object) error {
	for _, key := range []string{
		"controller.gcInterval", "controller.inspectInterval", "controller.ovnTimeout", "controller.ovsdb.connectionTimeout", "controller.ovsdb.inactivityTimeout",
		"pinger.interval", "pinger.ovsPollInterval", "pinger.ovsTimeout", "monitor.pollInterval", "monitor.ovsTimeout",
	} {
		value := lookup(cfg, key).(string)
		d, err := time.ParseDuration(value)
		if err != nil || !secondsPattern.MatchString(value) || d%time.Second != 0 {
			return fmt.Errorf("%s.%s must be a nonnegative whole number of seconds expressed in ms, s, m or h", root, key)
		}
		parent, leaf, _ := strings.Cut(key, ".")
		dst := section(cfg, parent)
		if nested, k, ok := strings.Cut(leaf, "."); ok {
			dst = section(dst, nested)
			leaf = k
		}
		dst[leaf] = fmt.Sprintf("%ds", d/time.Second)
	}
	tls := section(section(cfg, "networking"), "tls")
	renewal, err := time.ParseDuration(tls["renewalCheckInterval"].(string))
	if err != nil || renewal < 0 {
		return fmt.Errorf("%s.networking.tls.renewalCheckInterval must be a nonnegative Go duration", root)
	}
	tls["renewalCheckInterval"] = durationString(renewal)
	const path = root + ".controller.leaderElection."
	leader := section(section(cfg, "controller"), "leaderElection")
	var timing [3]time.Duration
	for i, key := range []string{"leaseDuration", "renewDeadline", "retryPeriod"} {
		d, err := time.ParseDuration(leader[key].(string))
		if err != nil || d <= 0 {
			return fmt.Errorf("%s%s must be a positive Go duration", path, key)
		}
		leader[key] = durationString(d)
		timing[i] = d
	}
	if timing[0] <= timing[1] {
		return fmt.Errorf("%sleaseDuration must exceed renewDeadline", path)
	}
	// The controller uses client-go's 1.2 leader election retry jitter.
	if float64(timing[1]) <= 1.2*float64(timing[2]) {
		return fmt.Errorf("%srenewDeadline must exceed 1.2 times retryPeriod", path)
	}
	return nil
}

func durationString(d time.Duration) string {
	if d > 0 && d%time.Hour == 0 {
		return fmt.Sprintf("%dh", d/time.Hour)
	}
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", d/time.Second)
	}
	return d.String()
}
