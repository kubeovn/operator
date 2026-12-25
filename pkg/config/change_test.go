package config

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

func TestValidateChangeRejectsImmutableFields(t *testing.T) {
	applied := resolved(t, object{})
	tests := []struct {
		path   string
		value  any
		reason string
	}{
		{"namespace", "other", unsafeChange},
		{"ovsOvn.hostPaths.ovn", "/data/ovn", unsafeChange},
		{"central.mode", "standalone", unsafeChange},
		{"central.replicas", int64(1), unsafeChange},
		{"central.nodeSelector", object{}, unsafeChange},
		{"networking.networkType", "vlan", unsafeChange},
		{"networking.tunnelType", "vxlan", unsafeChange},
		{"networking.defaultVpcName", "new-vpc", unsafeChange},
		{"networking.pods.subnetName", "new-pods", unsafeChange},
		{"networking.join.subnetName", "new-join", unsafeChange},
		{"networking.stack", "Dual", unsafeChange},
		{"networking.pods.mtu", int64(1400), unsafeChange},
		{"networking.services.cidr.v4", "10.200.0.0/16", unsafeChange},
		{"networking.pods.cidr.v4", "10.16.0.0/15", unsafeSubnet},
		{"networking.pods.gateways.v4", "10.16.0.2", unsafeSubnet},
		{"networking.pods.excludeIps", "10.16.0.9", unsafeSubnet},
		{"networking.join.cidr.v4", "100.128.0.0/16", unsafeSubnet},
		{"networking.tls.enabled", true, unsafeTLS},
		{"agent.tunnelInterface.default", "eth0", unsafeChange},
		{"agent.tunnelInterface.dpdk", "br-ext", unsafeChange},
		{"agent.tunnelInterface.overrides", object{"worker-01": "eth1"}, unsafeChange},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			desired := runtime.DeepCopyJSON(applied)
			set(desired, tt.path, tt.value)
			set(desired, "monitor.replicas", int64(3))
			err := ValidateChange(applied, desired)
			if err == nil || !strings.Contains(err.Error(), "spec.config."+tt.path) || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("want %s at %s, got %v", tt.reason, tt.path, err)
			}
		})
	}
	for _, path := range fixedIdentities {
		if err := ValidateChange(input(path, lookup(applied, path)), object{}); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("removing explicit %s: %v", path, err)
		}
	}
	if err := ValidateChange(object{}, input("namespace", "custom")); err == nil {
		t.Error("changed an omitted namespace")
	}
	if err := ValidateChange(applied, nil); err == nil {
		t.Error("removed entire config")
	}
}

func TestValidateChangeAllowsTuningAndEquivalentInputs(t *testing.T) {
	desired := object{}
	for key, value := range (object{
		"central.northd.threads": int64(4), "central.resources.limits.cpu": "2000m", "central.service.type": "NodePort",
		"controller.replicas": int64(2), "controller.workerNum": int64(6), "controller.gcInterval": "0s",
		"controller.extraEnv": []any{object{"name": "GOMAXPROCS", "value": "2"}}, "controller.nodeSelector": object{"role": "master"},
		"monitor.strategy.type": "Recreate", "agent.updateStrategy.type": "OnDelete", "agent.encapChecksum": false,
		"agent.tunnelInterface.overrides": object{}, "ovsOvn.hostPaths.ovs": "/data/ovs", "ovsOvn.probeIntervals.southboundMs": int64(0),
		"cni.configFile.sourceFile": "/configs/custom.conflist", "cni.tooling.mount": false, "cni.installCNIPlugins": false,
		"image.pullPolicy": "Always", "image.repositories.natGw": "custom/gateway", "image.pullSecrets": []any{},
		"networking.tls.secureServing": true, "networking.tls.minVersion": "TLS12", "networking.tls.renewalCheckInterval": "0s",
		"networking.pods.mtu": int64(0), "features.enableAnp": true, "natGw.enabled": false, "networkPolicies.enabled": false,
	}) {
		set(desired, key, value)
	}
	want := resolved(t, desired)
	applied := resolved(t, object{})
	for _, baseline := range []object{nil, {}, applied} {
		if err := ValidateChange(baseline, want); err != nil {
			t.Fatal(err)
		}
	}
	if err := ValidateChange(want, applied); err != nil {
		t.Fatal(err)
	}
}

func TestValidateChangePreservesStackAndComparesEffectiveAddresses(t *testing.T) {
	applied := input("networking.stack", "Dual")
	set(applied, "networking.pods.excludeIps", "fd00:10:16::5..fd00:10:16::9")
	desired := object{}
	set(desired, "networking.pods.gateways.v6", "fd00:10:0016:0::1")
	set(desired, "networking.pods.cidr.v6", "fd00:0010:16::/112")
	set(desired, "networking.pods.excludeIps", "fd00:10:0016::5..fd00:10:16:0::9")
	if err := ValidateChange(applied, desired); err != nil {
		t.Fatal(err)
	}
	set(desired, "networking.pods.gateways.v6", "fd00:10:16::2")
	if err := ValidateChange(applied, desired); err == nil || !strings.Contains(err.Error(), "UnsafeDefaultSubnetChange") {
		t.Fatalf("gateway change: %v", err)
	}
	before := input("agent.tunnelInterface.default", "eth0")
	after := input("agent.tunnelInterface.default", "eth0")
	set(after, "agent.tunnelInterface.overrides", object{"worker-01": "eth0", "worker-02": ""})
	if err := ValidateChange(before, after); err != nil {
		t.Fatal(err)
	}
	set(after, "agent.tunnelInterface.overrides", object{"worker-01": "eth1"})
	if err := ValidateChange(after, before); err == nil || !strings.Contains(err.Error(), "overrides.worker-01") {
		t.Fatalf("removing interface override: %v", err)
	}
}
