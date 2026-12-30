//go:build integration

package integration

import (
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// TestInstallationAndMemberAPI verifies the frozen CRDs and defaulting through
// the API server with the native admission policies active.
func TestInstallationAndMemberAPI(t *testing.T) {
	env := startTestEnvironment(t)
	ctx := t.Context()

	wrong := freshInstallation("wrong", testConfig(testNamespace), nil)
	err := env.admin.Create(ctx, wrong, client.DryRunAll)
	requireAPIRejected(t, err, "NonSingletonInstallation")

	t.Run("workload namespace defaults only for fresh installations", func(t *testing.T) {
		for _, tc := range []struct {
			request *unstructured.Unstructured
			want    string
		}{
			{freshInstallation(model.Name, map[string]any{}, nil), "kube-system"},
			{freshInstallation(model.Name, testConfig("network-components"), nil), "network-components"},
			{adoptInstallation(), ""},
		} {
			if err := env.admin.Create(ctx, tc.request, client.DryRunAll); err != nil {
				t.Fatal(err)
			}
			got, found, err := unstructured.NestedString(tc.request.Object, "spec", "config", "namespace")
			if err != nil || found != (tc.want != "") || got != tc.want {
				t.Fatalf("workload namespace = %q, found=%v err=%v, want %q", got, found, err, tc.want)
			}
		}
	})

	t.Run("config guards match runtime validation", func(t *testing.T) {
		for _, tc := range []struct {
			path  string
			value any
		}{
			{"networking.pods.nicType", "veth"},
			{"networkPolicies.enforcement", "unknown"},
			{"controller.startupProbe.successThreshold", int64(2)},
			{"controller.strategy.rollingUpdate.maxSurge", "1"},
			{"monitor.strategy.rollingUpdate.maxUnavailable", "101%"},
			{"agent.livenessProbe.successThreshold", int64(2)},
			{"ovsOvn.updateStrategy.rollingUpdate.maxUnavailable", int64(-1)},
			{"agent.updateStrategy.rollingUpdate.maxSurge", "101%"},
			{"pinger.updateStrategy.rollingUpdate.maxUnavailable", int64(2147483648)},
		} {
			t.Run(tc.path, func(t *testing.T) {
				config := testConfig(testNamespace)
				if err := unstructured.SetNestedField(config, tc.value, strings.Split(tc.path, ".")...); err != nil {
					t.Fatal(err)
				}
				err := env.admin.Create(ctx, freshInstallation(model.Name, config, nil), client.DryRunAll)
				requireAPIRejected(t, err, tc.path)
			})
		}
		config := testConfig(testNamespace)
		if err := unstructured.SetNestedField(config, int64(2), "controller", "readinessProbe", "successThreshold"); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(config, map[string]any{
			"maxUnavailable": "0100%", "maxSurge": int64(0),
		}, "ovsOvn", "updateStrategy", "rollingUpdate"); err != nil {
			t.Fatal(err)
		}
		for component, limits := range map[string]map[string]any{
			"controller": {"maxUnavailable": int64(0), "maxSurge": int64(1)},
			"monitor":    {"maxUnavailable": "25%", "maxSurge": "50%"},
		} {
			if err := unstructured.SetNestedMap(config, limits, component, "strategy", "rollingUpdate"); err != nil {
				t.Fatal(err)
			}
		}
		if err := env.admin.Create(ctx, freshInstallation(model.Name, config, nil), client.DryRunAll); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("network settings preserve omissions and explicit choices", func(t *testing.T) {
		for _, tc := range []struct{ pods, policies map[string]any }{
			{map[string]any{}, map[string]any{}},
			{map[string]any{"nicType": "veth-pair"}, map[string]any{"enforcement": "standard"}},
			{map[string]any{"nicType": "offload-port"}, map[string]any{"enforcement": "lax"}},
			{map[string]any{"nicType": "dpdk-port"}, map[string]any{}},
		} {
			want := map[string]any{
				"networking":      map[string]any{"pods": tc.pods},
				"networkPolicies": tc.policies,
			}
			obj := freshInstallation(model.Name, want, nil).DeepCopy()
			if err := env.admin.Create(ctx, obj, client.DryRunAll); err != nil {
				t.Fatalf("network settings %v: %v", want, err)
			}
			for key, expected := range want {
				got, _, err := unstructured.NestedMap(obj.Object, "spec", "config", key)
				if err != nil || !reflect.DeepEqual(got, expected) {
					t.Errorf("spec.config.%s = %v, want %v, err=%v", key, got, expected, err)
				}
			}
		}
	})

	config := testConfig(testNamespace)
	config["central"].(map[string]any)["nodeSelector"] = nil
	installation := freshInstallation(model.Name, config, nil)
	if err := env.admin.Create(ctx, installation); err != nil {
		t.Fatal(err)
	}
	if installation.GetUID() == "" {
		t.Fatal("Installation has no API-assigned UID")
	}
	var typed operatorv1alpha1.KubeOVNInstallation
	if err := env.admin.Get(ctx, client.ObjectKey{Name: model.Name}, &typed); err != nil {
		t.Fatal(err)
	}
	if typed.UID == "" || typed.Spec.ManagementState == nil || *typed.Spec.ManagementState != "Managed" {
		t.Fatalf("typed Installation defaulting = UID %q managementState %v", typed.UID, typed.Spec.ManagementState)
	}
	if policy := typed.Spec.Upgrade; policy == nil || policy.AllowDowngrade == nil || *policy.AllowDowngrade {
		t.Fatalf("spec.upgrade.allowDowngrade must default to false, got %+v", policy)
	}
	if typed.Spec.Config == nil || typed.Spec.Config.Central == nil {
		t.Fatal("typed API lost Central configuration")
	}
	if _, found, err := unstructured.NestedFieldNoCopy(installation.Object, "spec", "config", "central", "nodeSelector"); err != nil || found {
		t.Fatalf("API did not prune a null Central selector: found=%v err=%v", found, err)
	}
	typed.Spec.Config.Central.NodeSelector = map[string]string{}
	if err := env.admin.Update(ctx, &typed); err != nil {
		t.Fatal(err)
	}

	live := getTestInstallation(ctx, t, env.admin)
	if selector, found, err := unstructured.NestedMap(live.Object, "spec", "config", "central", "nodeSelector"); err != nil || !found || len(selector) != 0 {
		t.Fatalf("explicit empty Central selector did not survive a typed update: selector=%v found=%v err=%v", selector, found, err)
	}
	generation := live.GetGeneration()
	if err := unstructured.SetNestedField(live.Object, "v0.1.0", "status", "operatorVersion"); err != nil {
		t.Fatal(err)
	}
	if err := env.operator.Status().Update(ctx, live); err != nil {
		t.Fatalf("Operator ServiceAccount status update was rejected: %v", err)
	}
	live = getTestInstallation(ctx, t, env.admin)
	if live.GetGeneration() != generation {
		t.Fatalf("status write changed generation from %d to %d", generation, live.GetGeneration())
	}
	if got, _, _ := unstructured.NestedString(live.Object, "status", "operatorVersion"); got != "v0.1.0" {
		t.Fatalf("status.operatorVersion = %q, want v0.1.0", got)
	}

	t.Run("Installation status rejects zero observedGeneration", func(t *testing.T) {
		invalid := live.DeepCopy()
		if err := unstructured.SetNestedField(invalid.Object, int64(0), "status", "observedGeneration"); err != nil {
			t.Fatal(err)
		}
		err := env.operator.Status().Update(ctx, invalid, client.DryRunAll)
		requireAPIRejected(t, err, "observedGeneration")
	})

	if err := unstructured.SetNestedField(live.Object, int64(2), "spec", "config", "central", "replicas"); err != nil {
		t.Fatal(err)
	}
	err = env.admin.Update(ctx, live)
	requireAPIRejected(t, err, "central.replicas")

	member := testMember(model.SlotName(0), live.GetUID(), "node-a")
	if err := env.operator.Create(ctx, member); err != nil {
		t.Fatalf("Operator create OVNCentralMember: %v", err)
	}
	if member.GetUID() == "" {
		t.Fatal("OVNCentralMember has no API-assigned UID")
	}
	liveMember := model.Member()
	if err := env.admin.Get(ctx, client.ObjectKey{Name: member.GetName()}, liveMember); err != nil {
		t.Fatal(err)
	}
	t.Run("Member replacement checkpoint boundary values", func(t *testing.T) {
		checkpoint := map[string]any{"current": map[string]any{
			"digest": strings.Repeat("a", 64),
			"move": map[string]any{
				"replacement":         map[string]any{"targetGeneration": int64(1)},
				"joinNorthboundIndex": int64(0),
			},
		}}
		valid := liveMember.DeepCopy()
		if err := unstructured.SetNestedMap(valid.Object, checkpoint, "status", "replacementCheckpoint"); err != nil {
			t.Fatal(err)
		}
		if err := env.operator.Status().Update(ctx, valid, client.DryRunAll); err != nil {
			t.Fatalf("valid replacement checkpoint rejected: %v", err)
		}
		for _, tc := range []struct {
			path  string
			value int64
		}{
			{"status.replacementCheckpoint.current.move.replacement.targetGeneration", 0},
			{"status.replacementCheckpoint.current.move.joinNorthboundIndex", -1},
		} {
			invalid := liveMember.DeepCopy()
			if err := unstructured.SetNestedMap(invalid.Object, checkpoint, "status", "replacementCheckpoint"); err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedField(invalid.Object, tc.value, strings.Split(tc.path, ".")...); err != nil {
				t.Fatal(err)
			}
			err := env.operator.Status().Update(ctx, invalid, client.DryRunAll)
			requireAPIRejected(t, err, strings.TrimPrefix(tc.path, "status."))
		}
	})
	if err := unstructured.SetNestedField(liveMember.Object, "node-b", "spec", "nodeName"); err != nil {
		t.Fatal(err)
	}
	if err := env.admin.Update(ctx, liveMember); err != nil {
		t.Fatalf("administrator nodeName-only Member update was rejected: %v", err)
	}
	if got, _, _ := unstructured.NestedString(liveMember.Object, "spec", "nodeName"); got != "node-b" {
		t.Fatalf("Member nodeName = %q, want node-b", got)
	}
	liveMember = model.Member()
	if err := env.admin.Get(ctx, client.ObjectKey{Name: member.GetName()}, liveMember); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(liveMember.Object, "foreign", "spec", "installationRef", "uid"); err != nil {
		t.Fatal(err)
	}
	err = env.admin.Update(ctx, liveMember, client.DryRunAll)
	requireAPIRejected(t, err, "installationRef is immutable")

	if err := env.operator.Delete(ctx, member, client.DryRunAll); err != nil {
		t.Fatalf("Operator Member delete dry-run was rejected: %v", err)
	}
	if err := env.admin.Get(ctx, client.ObjectKey{Name: member.GetName()}, model.Member()); err != nil {
		t.Fatalf("operator dry-run delete removed the live member: %v", err)
	}
}
