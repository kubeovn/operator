package config

import (
	"encoding/json"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	sigsjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"

	api "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

func set(cfg object, path string, value any) {
	parts := strings.Split(path, ".")
	for _, part := range parts[:len(parts)-1] {
		if cfg[part] == nil {
			cfg[part] = object{}
		}
		cfg = cfg[part].(object)
	}
	cfg[parts[len(parts)-1]] = value
}

func input(path string, value any) object {
	cfg := object{}
	set(cfg, path, value)
	return cfg
}

func resolved(t *testing.T, raw object) object {
	t.Helper()
	got, err := Resolve(raw)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func expectAt(t *testing.T, cfg object, path string, want any) {
	t.Helper()
	if got := lookup(cfg, path); !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v (%T), want %#v (%T)", path, got, got, want, want)
	}
}

func invalid(t *testing.T, raw object, path string) {
	t.Helper()
	cfg, err := Resolve(raw)
	if err == nil || cfg != nil || !strings.Contains(err.Error(), "spec.config."+path) {
		t.Errorf("Resolve expected error at %s, got %v (returned config: %v)", path, err, cfg != nil)
	}
}

func TestFreshDefaults(t *testing.T) {
	if _, err := Resolve(nil); err == nil || !strings.Contains(err.Error(), "spec.config") {
		t.Fatal("nil spec.config must be rejected")
	}
	cfg := resolved(t, object{})
	for path, want := range (object{
		"namespace": "kube-system", "central.replicas": int64(3), "central.mode": "cluster", "central.nodeSelector": object{"kube-ovn/role": "master"},
		"central.service.type": "ClusterIP", "central.northd.threads": int64(1), "controller.replicas": int64(3), "monitor.replicas": int64(1),
		"networking.stack": "IPv4", "networking.pods.cidr": object{"v4": "10.16.0.0/16"}, "networking.pods.gateways": object{"v4": "10.16.0.1"},
		"networking.services.cidr.v4": "10.96.0.0/12", "networking.join.cidr.v4": "100.64.0.0/16",
		"networking.pods.mtu": int64(0), "networking.networkType": "geneve", "networking.tunnelType": "geneve", "networking.pods.subnetName": "ovn-default",
		"networking.pods.nicType": "veth-pair", "networkPolicies.enforcement": "standard",
		"networking.defaultVpcName": "ovn-cluster", "networking.join.subnetName": "join",
		"networking.tls.enabled": false, "networking.tls.secureServing": false, "networking.tls.minVersion": "TLS13", "networking.tls.maxVersion": "TLS13",
		"networking.tls.renewalCheckInterval": "8760h", "networking.tls.cipherSuites": nil,
		"image.registry": "docker.io", "image.repositories.kubeovn": "kubeovn/kube-ovn", "image.repositories.natGw": "kubeovn/vpc-nat-gateway",
		"image.pullPolicy": "IfNotPresent", "image.pullSecrets": nil,
		"controller.strategy": rolling("100%", "0%"), "monitor.strategy": rolling(int64(1), int64(1)),
		"agent.updateStrategy": rolling(int64(1), int64(0)), "pinger.updateStrategy": rolling(int64(1), int64(0)), "ovsOvn.updateStrategy": rolling(int64(0), int64(1)),
		"central.priorityClassName": "system-cluster-critical", "agent.priorityClassName": "system-node-critical",
		"ovsOvn.hostPaths.ovn": "/etc/origin/ovn", "ovsOvn.hostPaths.ovs": "/etc/origin/openvswitch", "cni.nonPrimaryCNI": false,
		"agent.encapChecksum": true, "agent.tolerations": nil, "controller.extraArgs": nil, "natGw.enabled": true,
	}) {
		expectAt(t, cfg, path, want)
	}
	if got := resolved(t, cfg); !reflect.DeepEqual(got, cfg) {
		t.Fatal("resolving the result changed defaults")
	}
	section(cfg, "central")["replicas"] = int64(1)
	expectAt(t, resolved(t, object{}), "central.replicas", int64(3))
}

func TestControllerReplicaDefaults(t *testing.T) {
	expectAt(t, resolved(t, input("central.replicas", int64(1))), "controller.replicas", int64(1))
	expectAt(t, resolved(t, input("controller.replicas", int64(1))), "controller.replicas", int64(1))
}

func TestCentralSelectorPresence(t *testing.T) {
	master := object{"kube-ovn/role": "master"}
	pool := object{"pool": "central"}
	for _, tc := range []struct {
		name string
		cfg  object
		want object
	}{
		{"omitted", object{}, master},
		{"null", input("central.nodeSelector", nil), master},
		{"typed nil", input("central.nodeSelector", map[string]string(nil)), master},
		{"empty", input("central.nodeSelector", object{}), object{}},
		{"inherited", input("global.nodeSelector", pool), pool},
		{"null inherits", object{"global": object{"nodeSelector": pool}, "central": object{"nodeSelector": nil}}, pool},
		{"empty overrides", object{"global": object{"nodeSelector": pool}, "central": object{"nodeSelector": object{}}}, object{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := resolved(t, tc.cfg)
			expectAt(t, cfg, "central.nodeSelector", tc.want)
			if err := ValidateChange(cfg, resolved(t, input("central.nodeSelector", tc.want))); err != nil {
				t.Fatal(err)
			}
		})
	}
	invalid(t, input("central.nodeSelector", ""), "central.nodeSelector")
	invalid(t, input("central.nodeSelector", object{"role": nil}), "central.nodeSelector.role")
}

func TestPresenceInheritanceAndReadBack(t *testing.T) {
	raw := object{
		"global": object{
			"nodeSelector": object{"kubernetes.io/os": "linux"}, "tolerations": []any{object{"operator": "Exists"}},
			"logging": object{"level": int64(4), "maxSizeMB": int64(200)},
		},
		"central":    object{"nodeSelector": object{}, "replicas": int64(1)},
		"image":      object{"pullSecrets": []any{}},
		"agent":      object{"encapChecksum": false, "tolerations": []any{}, "logging": object{"level": int64(0)}, "extraArgs": nil, "extraEnv": []any{}},
		"controller": object{"gcInterval": "0s", "ovsdb": object{"maxRetries": int64(0)}, "tolerations": []any(nil)},
		"networking": object{"tls": object{"renewalCheckInterval": "0s", "cipherSuites": []any{}, "secureServing": true, "enabled": false}},
		"natGw":      object{"enabled": false},
	}
	before := runtime.DeepCopyJSON(raw)
	cfg := resolved(t, raw)
	if !reflect.DeepEqual(raw, before) {
		t.Fatal("mutated raw config")
	}
	for path, want := range (object{
		"central.nodeSelector": object{}, "central.replicas": int64(1), "global.tolerations": []any{object{"operator": "Exists"}},
		"controller.nodeSelector": object{"kubernetes.io/os": "linux"}, "controller.tolerations": []any{object{"operator": "Exists"}},
		"controller.gcInterval": "0s", "controller.ovsdb.maxRetries": int64(0), "agent.logging.level": int64(0),
		"agent.logging.maxSizeMB": int64(200), "agent.encapChecksum": false, "agent.tolerations": []any{}, "agent.extraArgs": nil, "agent.extraEnv": []any{},
		"image.pullSecrets": []any{}, "networking.tls.cipherSuites": []any{}, "networking.tls.enabled": false, "networking.tls.secureServing": true,
		"networking.tls.renewalCheckInterval": "0s", "natGw.enabled": false,
	}) {
		expectAt(t, cfg, path, want)
	}
	if _, ok := section(cfg, "agent")["extraArgs"]; ok {
		t.Error("nil list was emitted")
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var typed api.Config
	if strict, err := sigsjson.UnmarshalStrict(encoded, &typed); err != nil || len(strict) > 0 {
		t.Fatalf("API rejected resolved config: %v %v", err, strict)
	}
	var read object
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(encoded, &read); err != nil {
		t.Fatal(err)
	}
	if got := resolved(t, read); !reflect.DeepEqual(got, cfg) {
		t.Fatal("read back changed the imported configuration")
	}
	lookup(cfg, "controller.tolerations").([]any)[0].(object)["key"] = "different"
	if !reflect.DeepEqual(raw, before) {
		t.Fatal("result aliases original inputs")
	}
	expectAt(t, cfg, "global.tolerations", []any{object{"operator": "Exists"}})
}

func TestValidSettings(t *testing.T) {
	raw := object{}
	for key, v := range (object{
		"namespace": strings.Repeat("a", 63), "controller.workerNum": int64(math.MaxInt32), "agent.ovsVsctlConcurrency": int64(1),
		"central.service": object{"type": "LoadBalancer", "loadBalancerIP": "2001:db8::c", "externalTrafficPolicy": "Local"},
		"image.registry":  "[2001:db8::1]:5000/mirror", "image.repositories.kubeovn": "team/project/kube-ovn", "image.pullPolicy": "Never", "image.pullSecrets": []any{"private.pull"},
		"networking.pods.mtu": int64(9216), "networking.vlan.id": "4095", "networking.externalGateway.configNamespace": "custom-ns",
		"networking.nodeLocalDnsIp": "169.254.20.10,fd00:0::53", "networking.skipConntrackDstCidrs": "198.51.100.0/24,fd00::/64",
		"networking.tls":        object{"enabled": true, "secureServing": false, "minVersion": "TLS12", "cipherSuites": []any{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "TLS_AES_128_GCM_SHA256"}},
		"controller.gcInterval": "90000ms", "controller.ovnTimeout": "1m",
		"controller.leaderElection": object{"leaseDuration": "15s", "renewDeadline": "10s", "retryPeriod": "1500ms"},
		"controller.resources":      object{"requests": object{"cpu": "0.5", "ephemeralStorage": "1024Mi"}, "limits": object{"cpu": int64(1), "memory": "1Gi"}},
		"controller.startupProbe":   object{"initialDelaySeconds": int64(0), "successThreshold": int64(1)},
		"monitor.priorityClassName": "monitor-high", "monitor.readinessProbe.successThreshold": int64(2),
		"monitor.podLabels": object{"example.com/abc": "x"}, "central.podAnnotations": object{"example.com/version": "a custom annotation"},
		"ovsOvn.dpdkHybrid":               object{"enabled": true, "hugepages": "1Gi", "hugepageSizeType": "hugepages-2Mi", "resources": object{"requests": object{"cpu": "1000m", "memory": "2Gi"}}},
		"agent.tunnelInterface.overrides": object{"worker-01.example.org": "ens3"}, "networkPolicies.enforcement": "lax",
		"aclSampling.appIDNew": int64(255), "aclSampling.allowProbabilityPercent": int64(0), "aclSampling.defaultDenyProbabilityPercent": int64(100),
		"pinger.interval": "1h", "cni.configFile.priority": "00", "cni.installCNIPlugins": false, "cni.tooling.mount": true,
	}) {
		set(raw, key, v)
	}
	cfg := resolved(t, raw)
	for path, want := range (object{
		"networking.vlan.id": int64(4095), "networking.pods.mtu": int64(9216), "networking.nodeLocalDnsIp": "169.254.20.10,fd00::53",
		"controller.gcInterval": "90s", "controller.ovnTimeout": "60s", "pinger.interval": "3600s", "controller.leaderElection.retryPeriod": "1.5s",
		"controller.resources.requests.cpu": "500m", "controller.resources.requests.ephemeralStorage": "1Gi", "controller.resources.limits.cpu": "1",
		"ovsOvn.dpdkHybrid.resources.requests.cpu": "1", "cni.configFile.priority": "00", "cni.installCNIPlugins": false, "cni.tooling.mount": true,
	}) {
		expectAt(t, cfg, path, want)
	}
	if got := resolved(t, cfg); !reflect.DeepEqual(got, cfg) {
		t.Fatal("normalization is not idempotent")
	}
}

func TestSchemaMatchesInstallationCRD(t *testing.T) {
	b, err := os.ReadFile("../../charts/kube-ovn-operator/crds/kubeovninstallations.operator.kubeovn.io.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd object
	if err := yaml.Unmarshal(b, &crd); err != nil {
		t.Fatal(err)
	}
	version := lookup(crd, "spec.versions").([]any)[0].(object)
	config := lookup(version, "schema.openAPIV3Schema.properties.spec.properties.config").(object)
	var verify func(string, object, *schema)
	verify = func(path string, open object, s *schema) {
		if s == nil {
			t.Errorf("%s is missing from config", path)
			return
		}
		if open["x-kubernetes-preserve-unknown-fields"] == true {
			return
		}
		if open["x-kubernetes-int-or-string"] == true {
			if s.kind != reflect.Interface {
				t.Errorf("%s must accept integers and strings", path)
			}
			return
		}
		var expected string
		switch s.kind {
		case reflect.Struct:
			expected = "object"
			props := section(open, "properties")
			if len(s.fields) != len(props) {
				t.Errorf("%s field count %d, want %d", path, len(s.fields), len(props))
			}
			for k, v := range props {
				verify(path+"."+k, v.(object), s.fields[k])
			}
		case reflect.Map:
			expected = "object"
			verify(path+".*", section(open, "additionalProperties"), s.elem)
		case reflect.Slice:
			expected = "array"
			verify(path+"[]", section(open, "items"), s.elem)
		case reflect.Int32, reflect.Int64:
			expected = "integer"
		case reflect.Bool:
			expected = "boolean"
		case reflect.String:
			expected = "string"
		}
		if expected != open["type"] {
			t.Errorf("%s type %s, want %v", path, expected, open["type"])
		}
	}
	verify(root, config, configSchema)
}

func TestFreshInstallExample(t *testing.T) {
	data, err := os.ReadFile("../../examples/fresh-install.yaml")
	if err != nil {
		t.Fatal(err)
	}
	b, err := yaml.YAMLToJSONStrict(data)
	if err != nil {
		t.Fatal(err)
	}
	var installation object
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(b, &installation); err != nil {
		t.Fatal(err)
	}
	cfg := resolved(t, lookup(installation, "spec.config").(object))
	expectAt(t, cfg, "namespace", "kube-system")
	expectAt(t, cfg, "networking.pods.cidr.v4", "192.0.2.0/24")
	expectAt(t, cfg, "networking.tls.enabled", true)
	expectAt(t, cfg, "networking.tls.secureServing", true)
	expectAt(t, cfg, "central.replicas", int64(3))
	expectAt(t, cfg, "agent.tunnelInterface.default", "eth0")
}

func TestImportedSettings(t *testing.T) {
	raw := object{
		"central": object{"replicas": int64(1)},
		"controller": object{
			"strategy":  rolling(int64(0), "50%"),
			"ovsdb":     object{"connectionTimeout": "0s", "maxRetries": int64(0)},
			"extraArgs": []any{"--vmodule=client=2"},
			"extraEnv":  []any{object{"name": "GOGC", "value": "off"}},
		},
		"monitor":         object{"strategy": object{"type": "Recreate"}},
		"image":           object{"registry": "mirror.example/acp", "repositories": object{"natGw": "custom/nat"}},
		"networking":      object{"tls": object{"enabled": false, "secureServing": true, "minVersion": "TLS12", "cipherSuites": []any{"TLS_AES_128_GCM_SHA256"}, "renewalCheckInterval": "0s"}},
		"networkPolicies": object{"enabled": false, "enforcement": "lax"},
		"loadBalancer":    object{"enabled": false}, "natGw": object{"enabled": false},
	}
	got := resolved(t, raw)
	for _, path := range []string{
		"central.replicas", "controller.strategy", "controller.ovsdb.connectionTimeout", "controller.ovsdb.maxRetries",
		"controller.extraArgs", "controller.extraEnv", "monitor.strategy", "image.registry", "image.repositories.natGw",
		"networking.tls.enabled", "networking.tls.secureServing", "networking.tls.minVersion", "networking.tls.renewalCheckInterval", "networking.tls.cipherSuites",
		"networkPolicies", "loadBalancer.enabled", "natGw.enabled",
	} {
		expectAt(t, got, path, lookup(raw, path))
	}
	if next := resolved(t, got); !reflect.DeepEqual(next, got) {
		t.Error("import read-back changes the resolved values")
	}
}
