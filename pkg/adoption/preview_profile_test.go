package adoption

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestPausedPreviewRequiresCompatibleBundle(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	f.pass.Paused = true
	prepare := func(reason string, count int) string {
		t.Helper()
		result, err := Prepare(t.Context(), f.pass)
		if err != nil || result.Reason != reason {
			t.Fatalf("Prepare() = %+v, %v, want %s", result, err, reason)
		}
		if transferStarted(f.pass) || mapBool(f.pass.State.Adoption, adoptionNetworkWriteStarted) {
			t.Fatal("paused preview started network handover")
		}
		plans := &corev1.ConfigMapList{}
		if err := f.client.List(t.Context(), plans, client.MatchingLabels{"operator.kubeovn.io/adoption-plan": "true"}); err != nil {
			t.Fatal(err)
		}
		if len(plans.Items) != count {
			t.Fatalf("published %d previews, want %d", len(plans.Items), count)
		}
		status := mapOf(f.pass.Status["adoption"])
		name := mapString(nestedMap(status, "planRef"), "name")
		if reason == "UnsupportedReleaseProfile" {
			if name != "" {
				t.Fatalf("unsupported source advertised preview %q", name)
			}
			return ""
		}
		cm := &corev1.ConfigMap{}
		if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: name}, cm); err != nil {
			t.Fatal(err)
		}
		var plan previewPlan
		if err := json.Unmarshal([]byte(cm.Data["plan.json"]), &plan); err != nil {
			t.Fatal(err)
		}
		if got, want := plan.TargetImages["natGw"], "registry.example/vpc-nat-gateway@"+f.pass.Bundle.Digests["natGw"]; got != want {
			t.Fatalf("preview NAT image = %q, want %q", got, want)
		}
		return name
	}

	f.pass.Bundle.MinimumAdoptVersion = testTargetVersion
	prepare("UnsupportedReleaseProfile", 0)
	f.pass.Bundle.MinimumAdoptVersion = testSourceVersion
	first := prepare("UpgradePaused", 1)
	f.pass.Bundle.Digests["natGw"] = "sha256:" + strings.Repeat("b", 64)
	second := prepare("UpgradePaused", 2)
	if first == second {
		t.Fatal("changing just the NAT image digest reused the stale plan")
	}
	f.pass.Bundle.MinimumAdoptVersion = testTargetVersion
	prepare("UnsupportedReleaseProfile", 2)
	f.pass.Bundle.MinimumAdoptVersion = testSourceVersion
	if restored := prepare("UpgradePaused", 2); restored != second {
		t.Fatalf("restored preview = %q, want %q", restored, second)
	}
}

func TestPreviewPreservesRealAddressesAndRedactsCredentials(t *testing.T) {
	const (
		name        = "kube-ovn-controller"
		placeholder = "192.0.2.10"
		ref         = "<allocated-member-service-ip-0>"
		token       = "test-only-sensitive-value"
	)
	deployment := testPreviewDeployment(testNamespace, name, nil, nil)
	deployment.Spec.Template.Spec.Containers = []corev1.Container{{
		Name: name,
		Env: []corev1.EnvVar{
			{Name: "NODE_IPS", Value: "192.0.2.10,192.0.2.100"},
			{Name: "OVN_DB_IPS", Value: placeholder},
			{Name: "LOCAL_SERVICE_IP", Value: placeholder},
			{Name: "OVN_SB_ADDR", Value: "ssl:192.0.2.10:6642"},
			{Name: "API_TOKEN", Value: token},
		},
	}}
	live := previewLiveObject(t, deployment)
	live.SetUID("controller-uid")
	deployment.Spec.Template.Spec.Containers[0].Image = "new-image"
	key := model.Key("Deployment", testNamespace, name)
	p := &model.Pass{State: &model.State{Source: map[string]types.UID{key: live.GetUID()}}}
	resources, _, err := previewResources(p, map[string]client.Object{key: deployment},
		map[string]*unstructured.Unstructured{key: live}, []string{placeholder})
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range resources[0].Changes {
		if change.Path != "spec.template.spec.containers" {
			continue
		}
		for side, data := range map[string]any{"source": change.Source, "target": change.Target} {
			var containers []corev1.Container
			raw, err := json.Marshal(data)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, &containers); err != nil {
				t.Fatal(err)
			}
			address := placeholder
			if side == "target" {
				address = ref
			}
			want := []string{"192.0.2.10,192.0.2.100", address, address, "ssl:" + address + ":6642", "<redacted>"}
			if len(containers) != 1 || len(containers[0].Env) != len(want) {
				t.Fatalf("%s: missing preview environment", side)
			}
			for i, variable := range containers[0].Env {
				if variable.Value != want[i] {
					t.Errorf("%s: unexpected value for %s", side, variable.Name)
				}
			}
		}
		return
	}
	t.Fatal("preview omitted container changes")
}
