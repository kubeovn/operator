package config

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestRejectInvalidFields(t *testing.T) {
	tests := []struct {
		path  string
		value any
	}{
		{"namespace", ""},
		{"namespace", "Network"},
		{"namespace", strings.Repeat("n", 64)},
		{"controller", true},
		{"controller.workerNum", float64(3)},
		{"agent.encapChecksum", "false"},
		{"features.enableAnp", nil},
		{"central.replicas", int64(0)},
		{"central.replicas", int64(2)},
		{"central.replicas", int64(4)},
		{"central.replicas", int64(5)},
		{"central.mode", "standalone"},
		{"central.storage", object{}},
		{"central.northd.threads", int64(0)},
		{"central.leaderCheckIntervalSeconds", int64(-1)},
		{"central.service.type", "ExternalName"},
		{"central.service.externalTrafficPolicy", "Local"},
		{"central.service.loadBalancerIP", "192.0.2.1"},
		{"controller.replicas", int64(0)},
		{"monitor.replicas", int64(-1)},
		{"controller.workerNum", int64(math.MaxInt32) + 1},
		{"agent.ovsVsctlConcurrency", int64(0)},
		{"controller.ovsdb.maxRetries", int64(-1)},
		{"global.logging.level", int64(-1)},
		{"central.logging.maxSizeMB", int64(-1)},
		{"controller.extraArg", []any{}},
		{"networking.mtu", int64(10)},
		{"networking.NET_STACK", "ipv4"},
		{"networking.stack", "DualStack"},
		{"networking.tunnelType", "vxlan"},
		{"networking.networkType", "vlan"},
		{"networking.pods.mtu", int64(-1)},
		{"networking.pods.mtu", int64(9217)},
		{"networking.pods.cidr", "10.0.0.0/8"},
		{"networking.pods.cidr.v4", "fd00::/48"},
		{"networking.pods.cidr.v4", "10.16.0.1/16"},
		{"networking.pods.cidr.v4", ""},
		{"networking.pods.gateways.v4", "10.17.0.1"},
		{"networking.pods.gateways.v4", "::1"},
		{"networking.services.cidr.v4", "10.16.0.0/18"},
		{"networking.join.cidr.v4", "10.0.0.0/8"},
		{"networking.join.cidr.v4", "10.96.8.0/24"},
		{"networking.pods.excludeIps", "10.16.0.4..10.16.0.1"},
		{"networking.pods.excludeIps", "10.16.0.1..10.18.0.2"},
		{"networking.pods.excludeIps", "10.16.0.1..fd00::1"},
		{"networking.pods.excludeIps", "bad"},
		{"networking.pods.excludeIps", "fd00:10:16::1"},
		{"networking.defaultVpcName", "bad name"},
		{"networking.join.subnetName", "ovn-default"},
		{"networking.vlan.id", int64(-1)},
		{"networking.vlan.id", "4096"},
		{"networking.vlan.id", "vlan"},
		{"networking.nodeLocalDnsIp", "not-an-ip"},
		{"networking.skipConntrackDstCidrs", "198.51.100.0/24,invalid"},
		{"networking.tls.minVersion", "TLS1.2"},
		{"networking.tls.maxVersion", "SSL3"},
		{"networking.tls.maxVersion", "TLS12"},
		{"networking.tls.cipherSuites", []any{"BAD"}},
		{"networking.tls.cipherSuites", []any{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"}},
		{"networking.tls.renewalCheckInterval", "-1s"},
		{"networking.ipsec.keysDirectory", "relative"},
		{"networking.externalGateway.configNamespace", "bad value"},
		{"controller.gcInterval", "0.5s"},
		{"controller.gcInterval", "1m30s"},
		{"controller.gcInterval", "500ms"},
		{"controller.inspectInterval", "-2s"},
		{"controller.ovsdb.connectionTimeout", "1ms"},
		{"controller.ovnTimeout", "10"},
		{"pinger.ovsPollInterval", "3500ms"},
		{"monitor.pollInterval", "1d"},
		{"controller.leaderElection.leaseDuration", "20s"},
		{"controller.leaderElection.renewDeadline", "7s"},
		{"controller.leaderElection.retryPeriod", "0s"},
		{"controller.leaderElection.renewDeadline", "oops"},
		{"ovsOvn.hostPaths.ovn", "relative"},
		{"ovsOvn.hostPaths.ovs", "/etc/../other"},
		{"ovsOvn.dpdkHybrid.hugepageSizeType", "2Mi"},
		{"ovsOvn.dpdkHybrid.hugepages", "bad"},
		{"ovsOvn.dpdkHybrid.resources.requests.cpu", int64(2)},
		{"cni.configFile.priority", int64(1)},
		{"cni.configFile.priority", "../a"},
		{"cni.configFile.sourceFile", ""},
		{"cni.binaryDirectory", "bin"},
		{"cni.nonPrimaryCNI", true},
		{"cni.tooling.hostDirectory", "bin"},
		{"kubelet.directory", ""},
		{"logging.directory", "log"},
		{"agent.tunnelInterface.overrides", object{"not a node": "ens3"}},
		{"agent.tunnelInterface.overrides", object{"worker-01": int64(1)}},
		{"features.enableTProxy", true},
		{"networkPolicies.enforcement", "unknown"},
		{"aclSampling.setID", int64(0)},
		{"aclSampling.appIDNew", int64(256)},
		{"aclSampling.collectorIDAllow", int64(2)},
		{"aclSampling.allowProbabilityPercent", int64(-1)},
		{"aclSampling.defaultDenyProbabilityPercent", int64(101)},
		{"pinger.targets.externalAddress.v4", "2001:db8::1"},
		{"pinger.targets.externalDomain.override", "bad domain"},
		{"image.registry", "https://registry.example"},
		{"image.registry", "registry.example:65536"},
		{"image.registry", "registry.io//a"},
		{"image.repositories.kubeovn", "org/kube-ovn:tag"},
		{"image.repositories.natGw", "gateway@sha256:abcdef"},
		{"image.repositories.natGw", "/gateway"},
		{"image.repositories.dpdk", "custom"},
		{"image.pullSecrets", "secret"},
		{"image.pullSecrets", []any{"Invalid_Secret"}},
		{"image.pullPolicy", "Sometimes"},
		{"image.tag", "v1.18"},
		{"global.nodeSelector", object{"bad key": "v"}},
		{"controller.nodeSelector", object{"role": "bad value"}},
		{"controller.resources.requests.ephemeral-storage", "1Gi"},
		{"controller.resources.requests.cpu", "bogus"},
		{"monitor.resources.limits.memory", "-1Mi"},
		{"agent.tolerations", []any{object{"operator": "Exists", "value": "a"}}},
		{"controller.tolerations", []any{object{"key": "k", "operator": "Other"}}},
		{"pinger.tolerations", []any{object{"key": "k", "tolerationSeconds": int64(10), "effect": "NoSchedule"}}},
		{"central.startupProbe.initialDelaySeconds", int64(-1)},
		{"controller.startupProbe.successThreshold", int64(2)},
		{"ovsOvn.readinessProbe.successThreshold", int64(0)},
		{"monitor.livenessProbe.periodSeconds", int64(0)},
		{"pinger.readinessProbe.timeoutSeconds", int64(-1)},
		{"agent.livenessProbe.failureThreshold", int64(0)},
		{"central.priorityClassName", "low"},
		{"ovsOvn.priorityClassName", "system-cluster-critical"},
		{"pinger.priorityClassName", ""},
		{"central.podLabels", object{"ovn-nb-leader": "true"}},
		{"agent.podLabels", object{"app.kubernetes.io/name": "foreign"}},
		{"agent.podAnnotations", object{"bad/annotation/key": "value"}},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) { invalid(t, input(tt.path, tt.value), tt.path) })
	}
	invalid(t, input("controller.resources", object{"requests": object{"memory": "2Gi"}, "limits": object{"memory": "2047Mi"}}), "controller.resources.limits.memory")
	invalid(t, input("central.service", object{"type": "LoadBalancer", "loadBalancerIP": "bad"}), "central.service.loadBalancerIP")
	invalid(t, input("ovsOvn.dpdkHybrid", object{"hugepageSizeType": "hugepages-2Mi", "hugepages": "3Mi"}), "ovsOvn.dpdkHybrid.hugepages")
	invalid(t, input("image.pullSecrets", []any{"secret", int64(1)}), "image.pullSecrets[1]")
}

func TestNetworkFamilies(t *testing.T) {
	v6 := resolved(t, input("networking.stack", "IPv6"))
	for path, want := range (object{
		"networking.pods.cidr": object{"v6": "fd00:10:16::/112"}, "networking.pods.gateways": object{"v6": "fd00:10:16::1"},
		"networking.join.cidr": object{"v6": "fd00:100:64::/112"}, "networking.services.cidr": object{"v6": "fd00:10:96::/112"},
		"pinger.targets.externalAddress.v4": nil,
	}) {
		expectAt(t, v6, path, want)
	}
	raw := input("networking.stack", "Dual")
	set(raw, "networking.pods.cidr.v6", "2001:0db8:0001::/64")
	set(raw, "networking.pods.gateways.v6", "2001:0db8:1:0:0::1")
	set(raw, "networking.pods.excludeIps", "10.16.0.2,2001:0db8:1::3..2001:db8:1::f")
	cfg := resolved(t, raw)
	expectAt(t, cfg, "networking.pods.cidr", object{"v4": "10.16.0.0/16", "v6": "2001:db8:1::/64"})
	expectAt(t, cfg, "networking.pods.gateways.v6", "2001:db8:1::1")
	expectAt(t, cfg, "networking.pods.excludeIps", "10.16.0.2,2001:db8:1::3..2001:db8:1::f")
	set(raw, "networking.join.cidr.v6", "2001:db8:1::/120")
	invalid(t, raw, "networking.join.cidr.v6")
	for key, v := range (object{"pods.cidr.v6": "10.0.0.0/8", "services.cidr.v6": "", "pods.gateways.v6": "fe80::1%eth0", "join.cidr.v6": "::/0"}) {
		cfg := input("networking.stack", "IPv6")
		set(cfg, "networking."+key, v)
		invalid(t, cfg, "networking."+key)
	}
}

func TestStrategies(t *testing.T) {
	for _, component := range []string{"controller", "monitor", "ovsOvn", "agent", "pinger"} {
		path := component + ".updateStrategy"
		stop, wrong := "OnDelete", "Recreate"
		def := rolling(int64(1), int64(0))
		deployment := component == "controller" || component == "monitor"
		if deployment {
			path = component + ".strategy"
			stop, wrong = wrong, stop
			def = rolling("25%", "25%")
		}
		expectAt(t, resolved(t, input(path, object{})), path, def)
		expectAt(t, resolved(t, input(path, object{"type": stop})), path, object{"type": stop})
		invalid(t, input(path, object{"type": wrong}), path+".type")
		invalid(t, input(path, object{"type": stop, "rollingUpdate": object{}}), path+".rollingUpdate")
		for _, bad := range []object{
			rolling("00%", int64(0)), rolling(int64(-1), "0%"), rolling("101%", "0%"), rolling("10", "0%"), rolling("bad", int64(0)),
			rolling(int64(math.MaxInt32)+1, int64(0)), rolling("0%", "-1%"), rolling("0%", true),
		} {
			invalid(t, input(path, bad), path+".rollingUpdate")
		}
		for _, ok := range []object{rolling(int64(0), "100%"), rolling("100%", int64(0)), rolling(int64(math.MaxInt32), int64(0))} {
			expectAt(t, resolved(t, input(path, ok)), path, ok)
		}
		if deployment {
			expectAt(t, resolved(t, input(path+".rollingUpdate.maxSurge", "0110%")), path, rolling("25%", "110%"))
		} else {
			invalid(t, input(path, rolling(int64(1), int64(1))), path+".rollingUpdate")
			invalid(t, input(path, rolling(int64(0), "101%")), path+".rollingUpdate.maxSurge")
		}
	}
}

func TestExtensions(t *testing.T) {
	args := []any{"--vmodule=pod*=3,service=2", "--cust-crd-retry-min-delay=2"}
	env := []any{object{"name": "GOMAXPROCS", "value": "3"}, object{"name": "GOGC", "value": "off"}}
	cfg := resolved(t, object{"controller": object{"extraArgs": args, "extraEnv": env}, "pinger": object{"extraArgs": []any{"--enable-verbose-conn-check=true"}}})
	expectAt(t, cfg, "controller.extraArgs", args)
	expectAt(t, cfg, "controller.extraEnv", env)
	expectAt(t, cfg, "monitor.extraArgs", nil)
	for _, arg := range []string{"--v", "--v=2", "--gc-interval=120", "--ovn-nb-addr=x", "--not-supported=1", "--enable-verbose-conn-check=true", "--vmodule=$(bad)", "--vmodule=a=1;echo x", "--log_file=/etc/log"} {
		invalid(t, input("controller.extraArgs", []any{arg}), "controller.extraArgs[0]")
	}
	invalid(t, input("controller.extraArgs", []any{"--vmodule=a=1", "--vmodule=b=3"}), "controller.extraArgs[1]")
	invalid(t, input("central.extraEnv", []any{object{"name": "NODE_IPS", "value": "x"}}), "central.extraEnv[0].name")
	for _, name := range []string{"GOGC-BAD", "OVN_DB_IPS", "KUBECONFIG", "TLS_MIN_VERSION", "POD_NAME", "PASSWORD", "UNSUPPORTED"} {
		invalid(t, input("controller.extraEnv", []any{object{"name": name, "value": "x"}}), "controller.extraEnv[0].name")
	}
	invalid(t, input("pinger.extraEnv", []any{object{"name": "GOGC"}}), "pinger.extraEnv[0].value")
	invalid(t, input("controller.extraEnv", []any{object{"value": "1"}}), "controller.extraEnv[0].name")
	invalid(t, input("agent.extraEnv", []any{object{"name": "GOGC", "valueFrom": object{}}}), "agent.extraEnv[0].valueFrom")
	invalid(t, input("controller.extraEnv", []any{env[0], env[0]}), "controller.extraEnv[1].name")
}

func TestScheduling(t *testing.T) {
	terms := object{"matchExpressions": []any{object{"key": "region", "operator": "In", "values": []any{"west"}}}}
	podTerm := object{"topologyKey": "kubernetes.io/hostname", "labelSelector": object{"matchLabels": object{"team": "infra"}}}
	valid := object{
		"nodeAffinity":    object{required: object{"nodeSelectorTerms": []any{terms}}, preferred: []any{object{"weight": int64(100), "preference": terms}}},
		"podAntiAffinity": object{required: []any{podTerm}},
		"podAffinity":     object{preferred: []any{object{"weight": int64(1), "podAffinityTerm": podTerm}}},
	}
	cfg := resolved(t, input("agent.affinity", valid))
	if !reflect.DeepEqual(lookup(cfg, "agent.affinity"), valid) {
		t.Fatal("affinity changed")
	}
	const base = "agent.affinity."
	invalid(t, input(base+"nodeAffinity.unknown", object{}), base+"nodeAffinity.unknown")
	invalid(t, input(base+"nodeAffinity."+required, object{}), base+"nodeAffinity."+required+".nodeSelectorTerms")
	invalid(t, input(base+"nodeAffinity."+preferred, []any{object{"weight": int64(101)}}), base+"nodeAffinity."+preferred+"[0].weight")
	invalid(t, input(base+"podAffinity."+required, []any{object{}}), base+"podAffinity."+required+"[0].topologyKey")
	invalid(t, input(base+"podAntiAffinity."+required, []any{object{"topologyKey": "zone", "labelSelector": object{"matchLabels": object{"key": "bad value"}}}}), base+"podAntiAffinity."+required+"[0].labelSelector")
	for _, bad := range []object{
		{"key": "zone", "operator": "In"},
		{"key": "zone", "operator": "Exists", "values": []any{"west"}},
		{"key": "k", "operator": "Gt", "values": []any{"many"}},
		{"key": "k", "operator": "Unknown"},
	} {
		path := base + "nodeAffinity." + required + ".nodeSelectorTerms"
		invalid(t, input(path, []any{object{"matchExpressions": []any{bad}}}), path+"[0].matchExpressions[0]")
	}
}
