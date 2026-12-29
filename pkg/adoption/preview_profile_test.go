package adoption

import (
	"context"
	"encoding/json"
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
	prepare := func(reason string) string {
		t.Helper()
		result, err := Prepare(t.Context(), f.pass)
		if err != nil || result.Reason != reason {
			t.Fatalf("Prepare() = %+v, %v, want %s", result, err, reason)
		}
		if transferStarted(f.pass) || mapBool(f.pass.State.Adoption, adoptionNetworkWriteStarted) {
			t.Fatal("paused preview started network handover")
		}
		configMaps := &corev1.ConfigMapList{}
		if err := f.client.List(t.Context(), configMaps); err != nil {
			t.Fatal(err)
		}
		if len(configMaps.Items) != 1 || configMaps.Items[0].Name != f.configMap.Name {
			t.Fatalf("preview created unexpected ConfigMaps: %#v", configMaps.Items)
		}
		status := mapOf(f.pass.Status["adoption"])
		hash := mapString(status, adoptionPlanHash)
		if reason == "UnsupportedReleaseProfile" {
			if hash != "" {
				t.Fatalf("unsupported source advertised preview %q", hash)
			}
			if _, exists := status[adoptionPlan]; exists {
				t.Fatal("status.adoption duplicated the preview plan")
			}
			return ""
		}
		if hash == "" {
			t.Fatal("supported preview did not advertise planHash")
		}
		plan := nestedMap(f.pass.State.Adoption, adoptionPlan)
		if len(plan) == 0 {
			t.Fatal("supported preview did not persist the structured plan")
		}
		recomputed, err := canonicalHash(plan)
		if err != nil {
			t.Fatal(err)
		}
		if recomputed != hash {
			t.Fatalf("planHash = %q, want canonical digest %q", hash, recomputed)
		}
		if _, exists := status[adoptionPlan]; exists {
			t.Fatal("status.adoption duplicated the preview plan")
		}
		for _, data := range []map[string]any{status, f.pass.State.Adoption, plan} {
			if got := mapString(data, "sourceImageDigest"); got != testSourceImageDigest {
				t.Fatalf("source image digest = %q, want %q", got, testSourceImageDigest)
			}
		}
		targetImages := nestedMap(plan, "targetImages")
		if got, want := mapString(targetImages, "natGw"), "registry.example/vpc-nat-gateway:"+f.pass.Bundle.Version; got != want {
			t.Fatalf("preview NAT image = %q, want %q", got, want)
		}
		if got, want := mapString(targetImages, "kubeovn"), "registry.example/kube-ovn:"+f.pass.Bundle.Version; got != want {
			t.Fatalf("preview Kube-OVN image = %q, want %q", got, want)
		}
		return hash
	}

	f.pass.Bundle.MinimumAdoptVersion = testTargetVersion
	prepare("UnsupportedReleaseProfile")
	f.pass.Bundle.MinimumAdoptVersion = testSourceVersion
	first := prepare("UpgradePaused")
	f.pass.Bundle.Version = "v1.16.1"
	second := prepare("UpgradePaused")
	if first == second {
		t.Fatal("changing the target image tag reused the stale plan")
	}
	f.pass.Bundle.MinimumAdoptVersion = testTargetVersion
	prepare("UnsupportedReleaseProfile")
	f.pass.Bundle.MinimumAdoptVersion = testSourceVersion
	if restored := prepare("UpgradePaused"); restored != second {
		t.Fatalf("restored preview = %q, want %q", restored, second)
	}
}

func TestPreviewOmitsUnavailableSourceDigest(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		source := f.helmSource()
		source.ImageDigest = ""
		return source, nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("paused Prepare() = %#v, %v", res, err)
	}
	state := f.pass.State.Adoption
	for _, data := range []map[string]any{mapOf(f.pass.Status["adoption"]), state, nestedMap(state, adoptionPlan)} {
		if _, ok := data["sourceImageDigest"]; ok {
			t.Fatal("preview published an unavailable source digest")
		}
	}
	if err := verifyFrozenPreview(f.pass); err != nil {
		t.Fatalf("preview without a single source digest: %v", err)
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
