//go:build kindfixtures

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	sigsjson "sigs.k8s.io/json"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/config"
)

var fixtureFamilies = map[string]struct {
	stack, pods, services  string
	podCIDRs, serviceCIDRs map[string]any
}{
	"ipv4": {"IPv4", "10.16.0.0/16", "10.96.0.0/12", map[string]any{"v4": "10.16.0.0/16"}, map[string]any{"v4": "10.96.0.0/12"}},
	"ipv6": {"IPv6", "fd00:10:16::/56", "fd00:10:96::/112", map[string]any{"v6": "fd00:10:16::/56"}, map[string]any{"v6": "fd00:10:96::/112"}},
	"dual": {"Dual", "10.16.0.0/16,fd00:10:16::/56", "10.96.0.0/12,fd00:10:96::/112", map[string]any{"v4": "10.16.0.0/16", "v6": "fd00:10:16::/56"}, map[string]any{"v4": "10.96.0.0/12", "v6": "fd00:10:96::/112"}},
}

func TestKindFixturesTopologyAndConfiguration(t *testing.T) {
	cases := []struct {
		suite, family   string
		nodes, replicas int
		registry        string
	}{
		{"management", "ipv4", 1, 1, ""},
		{"single", "ipv4", 2, 1, ""},
		{"install", "ipv6", 3, 3, ""},
		{"replace", "dual", 4, 3, "registry.example.test/kube-ovn"},
		{"placement", "ipv4", 5, 3, ""},
		{"placement", "ipv4", 6, 3, ""},
	}
	for _, tc := range cases {
		suite, family, registry := tc.suite, tc.family, tc.registry
		nodes, replicas := tc.nodes, tc.replicas
		t.Run(fmt.Sprintf("%s-%d-%s", family, nodes, suite), func(t *testing.T) {
			state, extra := t.TempDir(), []string{}
			if registry != "" {
				extra = append(extra, "E2E_IMAGE_REGISTRY="+registry)
			}
			runKindFixture(t, state, suite, family, nodes, replicas, extra...)
			selector := map[string]any{"kube-ovn/role": "master"}
			if suite == "install" || suite == "replace" || suite == "single" {
				selector = map[string]any{}
			}
			assertKindProfile(t, fixtureFile(t, state, "kind.json"), nodes, family, selector)
			raw := fixtureFile(t, state, "installation.json")
			root := fixtureDecode[map[string]any](t, raw)
			rawSpec := root["spec"].(map[string]any)
			fixtureEqual(t, "Installation", []any{root["apiVersion"], root["kind"], root["metadata"].(map[string]any)["name"], rawSpec["managementState"]}, []any{operatorv1.GroupVersion.String(), "KubeOVNInstallation", operatorv1.InstallationName, "Managed"})
			configMap := rawSpec["config"].(map[string]any)
			fixtureEqual(t, "operand namespace", configMap["namespace"], "kube-system")
			fixtureEqual(t, "central.replicas", configMap["central"].(map[string]any)["replicas"], int64(replicas))
			fixtureAssertOperatorDefaults(t, state, nodes)
			fixtureEqual(t, "operand global overrides", configMap["global"], nil)
			if registry != "" {
				fixtureEqual(t, "image.registry", configMap["image"].(map[string]any)["registry"], registry)
			}
			resolved, err := config.Resolve(configMap)
			if err != nil {
				t.Fatalf("pkg/config.Resolve rejected generated spec.config: %v", err)
			}
			profile := fixtureFamilies[family]
			networking := resolved["networking"].(map[string]any)
			fixtureEqual(t, "resolved network", []any{networking["stack"], networking["pods"].(map[string]any)["cidr"], networking["services"].(map[string]any)["cidr"]}, []any{profile.stack, profile.podCIDRs, profile.serviceCIDRs})
			central := resolved["central"].(map[string]any)
			fixtureEqual(t, "resolved Central", []any{central["replicas"], central["nodeSelector"]}, []any{int64(replicas), selector})
			controller := resolved["controller"].(map[string]any)
			fixtureEqual(t, "resolved controller.replicas", controller["replicas"], int64(replicas))
			fixtureEqual(t, "controller nodeSelector override", controller["nodeSelector"], nil)
			fixtureEqual(t, "controller tolerations override", controller["tolerations"], nil)
		})
	}
}

func TestKindWorkerFaultPlacement(t *testing.T) {
	for _, tc := range []struct {
		suite                     string
		nodes, voters             int
		operatorNodes, candidates []int
	}{
		{"worker", 3, 1, []int{0}, []int{0, 1, 2}},
		{"failover", 3, 1, []int{1, 2}, []int{0, 1, 2}},
		{"central-failure", 4, 3, []int{0}, []int{1, 2, 3}},
		{"replace-offline", 4, 3, []int{0, 1}, []int{0, 1, 2, 3}},
	} {
		t.Run(tc.suite, func(t *testing.T) {
			state := t.TempDir()
			request := runKindFixture(t, state, tc.suite, "ipv4", tc.nodes, tc.voters)
			kind := fixtureDecode[map[string]any](t, fixtureFile(t, state, "kind.json"))
			values := fixtureDecode[map[string]any](t, fixtureFile(t, state, "operator.json"))
			operator := values["operator"].(map[string]any)["nodeSelector"].(map[string]any)
			var operatorNodes, candidates []int
			for i, item := range kind["nodes"].([]any) {
				labels := item.(map[string]any)["labels"].(map[string]any)
				if labels["operator.kubeovn.io/e2e-operator"] == operator["operator.kubeovn.io/e2e-operator"] {
					operatorNodes = append(operatorNodes, i)
				}
				if labels["kube-ovn/role"] == request.Spec.Config.Central.NodeSelector["kube-ovn/role"] {
					candidates = append(candidates, i)
				}
			}
			fixtureEqual(t, "eligible Operator hosts", operatorNodes, tc.operatorNodes)
			var wantReplicas any // Omit the override to exercise the Chart default.
			if len(tc.operatorNodes) == 1 {
				wantReplicas = int64(1)
			}
			fixtureEqual(t, "Operator replica override", values["operator"].(map[string]any)["replicas"], wantReplicas)
			fixtureEqual(t, "eligible Central hosts", candidates, tc.candidates)
		})
	}
}

func TestKindFixturesChartManagementAndAdoption(t *testing.T) {
	t.Run("chart-values", func(t *testing.T) {
		state := t.TempDir()
		runKindFixture(t, state, "chart", "ipv4", 3, 3, "E2E_OPERAND_NAMESPACE=network-components")
		fixtureAssertOperatorDefaults(t, state, 3)
		raw := fixtureFile(t, state, "installation.json")
		values := fixtureDecode[map[string]any](t, fixtureFile(t, state, "values.json"))
		image := values["operator"].(map[string]any)["image"].(map[string]any)
		fixtureEqual(t, "chart values", []any{values["cluster"].(map[string]any)["create"], image["repository"], image["tag"]}, []any{true, "localhost:5000/kubeovn/operator", "dev"})
		fixtureEqual(t, "chart cluster.spec", values["cluster"].(map[string]any)["spec"], fixtureDecode[map[string]any](t, raw)["spec"])
		configMap := values["cluster"].(map[string]any)["spec"].(map[string]any)["config"].(map[string]any)
		fixtureEqual(t, "chart operand namespace", configMap["namespace"], "network-components")
		fixtureEqual(t, "chart operand global overrides", configMap["global"], nil)
	})
	t.Run("management-values", func(t *testing.T) {
		state := t.TempDir()
		runKindFixture(t, state, "management", "ipv4", 1, 1)
		fixtureAssertOperatorDefaults(t, state, 1)
		operator := fixtureDecode[map[string]any](t, fixtureFile(t, state, "operator.json"))
		image := operator["operator"].(map[string]any)["image"].(map[string]any)
		fixtureEqual(t, "chart values", []any{operator["cluster"].(map[string]any)["create"], image["repository"], image["tag"]}, []any{false, "localhost:5000/kubeovn/operator", "dev"})
	})
	t.Run("explicit-default-namespace", func(t *testing.T) {
		state := t.TempDir()
		runKindFixture(t, state, "chart", "ipv4", 1, 1, "E2E_OPERATOR_NAMESPACE=default")
		for _, name := range []string{"operator.json", "values.json"} {
			values := fixtureDecode[map[string]any](t, fixtureFile(t, state, name))
			fixtureEqual(t, name+" operator namespace", values["operator"].(map[string]any)["namespace"], "default")
		}
	})
	for _, suite := range []string{"adopt", "adopt-edit", "adopt-failure"} {
		t.Run(suite, func(t *testing.T) {
			state := t.TempDir()
			runKindFixture(t, state, suite, "ipv4", 3, 3, "E2E_HELM_RELEASE=legacy-ovn", "E2E_HELM_NAMESPACE=legacy-system")
			fixtureAssertOperatorDefaults(t, state, 3)
			request := fixtureDecode[map[string]any](t, fixtureFile(t, state, "installation.json"))
			spec := request["spec"].(map[string]any)
			if _, found := spec["config"]; found {
				t.Fatal("Adopt must omit spec.config to import the source storage path")
			}
			fixtureEqual(t, "adoption", spec["adoption"], map[string]any{"mode": "Adopt", "releaseName": "legacy-ovn", "releaseNamespace": "legacy-system"})
			fixtureEqual(t, "upgrade", spec["upgrade"], map[string]any{"paused": true})
			values := fixtureDecode[map[string]any](t, fixtureFile(t, state, "values.json"))
			spec["config"] = nil
			fixtureEqual(t, "Helm adoption clears the default config", values["cluster"].(map[string]any)["spec"], spec)
		})
	}
}

func runKindFixture(t *testing.T, state, suite, family string, nodes, replicas int, extra ...string) *operatorv1.KubeOVNInstallation {
	t.Helper()
	profile := fixtureFamilies[family]
	command := exec.Command("python3", "../../hack/e2e/fixtures.py")
	command.Env = append([]string{
		"PATH=" + os.Getenv("PATH"), "KIND_STATE_DIR=" + state, "KIND_SUITE=" + suite,
		fmt.Sprintf("KIND_NODES=%d", nodes), fmt.Sprintf("CENTRAL_REPLICAS=%d", replicas),
		"E2E_IP_FAMILY=" + family, "KIND_POD_CIDR=" + profile.pods, "KIND_SERVICE_CIDR=" + profile.services,
		"OPERATOR_IMAGE=localhost:5000/kubeovn/operator:dev",
		"E2E_OPERAND_NAMESPACE=kube-system",
	}, extra...)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("fixtures.py failed: %v\n%s", err, output)
	}
	request := fixtureDecode[operatorv1.KubeOVNInstallation](t, fixtureFile(t, state, "installation.json"))
	if strings.HasPrefix(suite, "adopt") {
		return &request
	}
	cfg := request.Spec.Config
	if cfg == nil || cfg.OVSOvn == nil || cfg.OVSOvn.HostPaths == nil || cfg.OVSOvn.HostPaths.OVN == nil {
		t.Fatal("missing Kind OVN storage path")
	}
	fixtureEqual(t, "Kind OVN storage path", *cfg.OVSOvn.HostPaths.OVN, "/var/lib/kube-ovn-e2e/ovn")
	return &request
}

func fixtureFile(t *testing.T, state, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(state, name))
	if err != nil {
		t.Fatalf("read generated %s: %v", name, err)
	}
	return data
}

func fixtureDecode[T any](t *testing.T, data []byte) T {
	t.Helper()
	var result T
	strict, err := sigsjson.UnmarshalStrict(data, &result)
	if err != nil || len(strict) != 0 {
		t.Fatalf("decode fixture: %v %v", err, strict)
	}
	return result
}

func fixtureEqual(t *testing.T, name string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %#v, want %#v", name, got, want)
	}
}

func fixtureAssertOperatorDefaults(t *testing.T, state string, eligible int) {
	t.Helper()
	want := map[string]any{"image": map[string]any{
		"repository": "localhost:5000/kubeovn/operator",
		"tag":        "dev",
		"pullPolicy": "IfNotPresent",
	}}
	if eligible == 1 {
		want["replicas"] = int64(1)
	}
	for _, name := range []string{"operator.json", "values.json"} {
		root := fixtureDecode[map[string]any](t, fixtureFile(t, state, name))
		operator := root["operator"].(map[string]any)
		_, hasTolerations := operator["tolerations"]
		fixtureEqual(t, name+" operator.tolerations present", hasTolerations, false)
		fixtureEqual(t, name+" operator options", operator, want)
	}
}

func assertKindProfile(t *testing.T, data []byte, nodes int, family string, selector map[string]any) {
	t.Helper()
	kind := fixtureDecode[map[string]any](t, data)
	fixtureEqual(t, "Kind identity", []any{kind["kind"], kind["apiVersion"]}, []any{"Cluster", "kind.x-k8s.io/v1alpha4"})
	profile := fixtureFamilies[family]
	networking := kind["networking"].(map[string]any)
	fixtureEqual(t, "Kind networking", []any{networking["disableDefaultCNI"], networking["ipFamily"], networking["podSubnet"], networking["serviceSubnet"]}, []any{true, family, profile.pods, profile.services})
	items := kind["nodes"].([]any)
	roles := make([]string, len(items))
	wantLabels := map[string]any{"type": "kind"}
	for key, value := range selector {
		wantLabels[key] = value
	}
	for i, item := range items {
		roles[i] = item.(map[string]any)["role"].(string)
		fixtureEqual(t, "Kind node labels", item.(map[string]any)["labels"], wantLabels)
	}
	fixtureEqual(t, "Kind node roles", strings.Join(roles, ","), "control-plane"+strings.Repeat(",worker", nodes-1))
}
