package adoption

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	sigsjson "sigs.k8s.io/json"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestSyncAdoptionStatusWithholdsPlanHashWhilePreTransferTargetIsUnsupported(t *testing.T) {
	p := &model.Pass{
		State:  model.NewState("installation-uid"),
		Status: map[string]any{},
		Paused: true,
	}
	state := adoptionState(p)
	state[adoptionPlanHash] = "plan-hash"
	state[adoptionPlan] = map[string]any{
		"schemaVersion": int64(1),
		"targetVersion": "v1.16.0",
	}
	originalPlan := deepCopyMap(nestedMap(state, adoptionPlan))

	setPhase(p, checkpointState{phase: phasePaused, reason: "UpgradePaused"})
	assertPlanHashProjected(t, p, "plan-hash")
	assertNoPlanProjected(t, p)

	setPhase(p, checkpointState{
		phase:   phasePreparingTarget,
		reason:  "UnsupportedReleaseProfile",
		message: "target release profile does not support the adopted source",
	})
	assertNoPlanHashProjected(t, p)
	assertPlanRecordPreserved(t, p, originalPlan, "plan-hash")

	setPhase(p, checkpointState{phase: phasePaused, reason: "UpgradePaused"})
	assertPlanHashProjected(t, p, "plan-hash")
	assertPlanRecordPreserved(t, p, originalPlan, "plan-hash")

	state["reason"] = "UnsupportedReleaseProfile"
	markTransferStarted(p)
	syncAdoptionStatus(p)
	assertPlanHashProjected(t, p, "plan-hash")

	delete(state, adoptionTransferStarted)
	state[adoptionNetworkWriteStarted] = true
	syncAdoptionStatus(p)
	assertPlanHashProjected(t, p, "plan-hash")
	assertPlanRecordPreserved(t, p, originalPlan, "plan-hash")

	delete(state, adoptionPlan)
	syncAdoptionStatus(p)
	assertNoPlanHashProjected(t, p)
}

func assertPlanHashProjected(t *testing.T, p *model.Pass, want string) {
	t.Helper()
	status := mapOf(p.Status["adoption"])
	if got := mapString(status, adoptionPlanHash); got != want {
		t.Fatalf("status.adoption.planHash = %q, want %q", got, want)
	}
}

func assertNoPlanHashProjected(t *testing.T, p *model.Pass) {
	t.Helper()
	status := mapOf(p.Status["adoption"])
	if got := mapString(status, adoptionPlanHash); got != "" {
		t.Fatalf("status.adoption.planHash = %q, want omitted", got)
	}
}

func assertNoPlanProjected(t *testing.T, p *model.Pass) {
	t.Helper()
	status := mapOf(p.Status["adoption"])
	if got, ok := status[adoptionPlan]; ok {
		t.Fatalf("status.adoption.plan = %#v, want omitted", got)
	}
	if got, ok := status["planRef"]; ok {
		t.Fatalf("status.adoption.planRef = %#v, want omitted", got)
	}
}

func assertPlanRecordPreserved(t *testing.T, p *model.Pass, wantPlan map[string]any, wantHash string) {
	t.Helper()
	state := adoptionState(p)
	if got := nestedMap(state, adoptionPlan); !reflect.DeepEqual(got, wantPlan) {
		t.Fatalf("state.adoption.plan = %#v, want %#v", got, wantPlan)
	}
	if got := mapString(state, adoptionPlanHash); got != wantHash {
		t.Fatalf("state.adoption.planHash = %q, want %q", got, wantHash)
	}
}

func TestFrozenPreviewSurvivesStructuredStateRestart(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("paused Prepare() = %#v, %v", res, err)
	}
	originalPlan := deepCopyMap(nestedMap(f.pass.State.Adoption, adoptionPlan))
	originalHash := adoptString(f.pass, adoptionPlanHash)
	if len(originalPlan) == 0 || originalHash == "" {
		t.Fatal("paused Prepare did not persist the preview")
	}

	// Simulate persisting the journal in Installation status.reconciliation
	// and loading it after an Operator restart.
	f.pass.State.Adoption = roundTripAdoption(t, f.pass.State.Adoption)
	f.pass.Status = map[string]any{}
	f.writer.state = f.pass.State
	restoredPlan := nestedMap(f.pass.State.Adoption, adoptionPlan)
	if got, ok := restoredPlan["helmRevision"].(int64); !ok || got != 5 {
		t.Fatalf("restored helmRevision = %#v, want int64(5)", restoredPlan["helmRevision"])
	}
	if got, ok := nestedMap(nestedMap(restoredPlan, "config"), "central")["replicas"].(int64); !ok || got != 3 {
		t.Fatalf("restored config replicas = %#v, want int64(3)", nestedMap(nestedMap(restoredPlan, "config"), "central")["replicas"])
	}
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("restarted paused Prepare() = %#v, %v", res, err)
	}
	if got := adoptString(f.pass, adoptionPlanHash); got != originalHash {
		t.Fatalf("plan hash changed across restart from %s to %s", originalHash, got)
	}
	if got := nestedMap(f.pass.State.Adoption, adoptionPlan); !reflect.DeepEqual(got, originalPlan) {
		t.Fatalf("plan changed across restart from %#v to %#v", originalPlan, got)
	}

	f.pass.Paused = false
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("resumed Prepare() = %#v, %v", res, err)
	}
	if _, err := Migrate(t.Context(), f.pass); err != nil || !transferStarted(f.pass) {
		t.Fatalf("start Migrate() = %v, transferStarted=%v", err, transferStarted(f.pass))
	}
	frozenPlan := deepCopyMap(nestedMap(f.pass.State.Adoption, adoptionPlan))
	frozenHash := adoptString(f.pass, adoptionPlanHash)

	f.pass.State.Adoption = roundTripAdoption(t, f.pass.State.Adoption)
	f.pass.Status = map[string]any{}
	f.writer.state = f.pass.State
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("restarted frozen Prepare() = %#v, %v", res, err)
	}
	if got := adoptString(f.pass, adoptionPlanHash); got != frozenHash {
		t.Fatalf("frozen plan hash changed across restart from %s to %s", frozenHash, got)
	}
	if got := nestedMap(f.pass.State.Adoption, adoptionPlan); !reflect.DeepEqual(got, frozenPlan) {
		t.Fatalf("frozen plan changed across restart from %#v to %#v", frozenPlan, got)
	}
	assertPlanHashProjected(t, f.pass, frozenHash)
}

func roundTripAdoption(t *testing.T, adoption map[string]any) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(adoption)
	if err != nil {
		t.Fatalf("encode adoption state: %v", err)
	}
	out := map[string]any{}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(encoded, &out); err != nil {
		t.Fatalf("decode adoption state: %v", err)
	}
	return out
}

func TestFrozenPreviewRejectsMissingMutatedAndForeignPlans(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, state, plan map[string]any, hash string)
		want   string
	}{
		{
			name: "missing plan",
			mutate: func(_ *testing.T, state, _ map[string]any, _ string) {
				delete(state, adoptionPlan)
			},
			want: "no frozen preview plan",
		},
		{
			name: "missing hash",
			mutate: func(_ *testing.T, state, _ map[string]any, _ string) {
				delete(state, adoptionPlanHash)
			},
			want: "no frozen preview plan hash",
		},
		{
			name: "mutated without hash update",
			mutate: func(_ *testing.T, _, plan map[string]any, _ string) {
				plan["targetVersion"] = "v9.9.9"
			},
			want: "content changed",
		},
		{
			name: "mutated numeric type",
			mutate: func(_ *testing.T, _, plan map[string]any, _ string) {
				plan["helmRevision"] = float64(5)
			},
			want: "numeric",
		},
		{
			name: "foreign Installation",
			mutate: func(t *testing.T, state, plan map[string]any, _ string) {
				plan["installationUID"] = "other-installation"
				state[adoptionPlanHash] = mustCanonicalHash(t, plan)
			},
			want: "belongs to Installation",
		},
		{
			name: "foreign release",
			mutate: func(t *testing.T, state, plan map[string]any, _ string) {
				plan["releaseName"] = "other-release"
				state[adoptionPlanHash] = mustCanonicalHash(t, plan)
			},
			want: "does not match the adopted release",
		},
		{
			name: "altered source evidence",
			mutate: func(t *testing.T, state, plan map[string]any, _ string) {
				plan["sourceHash"] = strings.Repeat("f", 64)
				state[adoptionPlanHash] = mustCanonicalHash(t, plan)
			},
			want: "does not match recorded Helm source evidence",
		},
		{
			name: "unsupported schema",
			mutate: func(t *testing.T, state, plan map[string]any, _ string) {
				plan["schemaVersion"] = int64(2)
				state[adoptionPlanHash] = mustCanonicalHash(t, plan)
			},
			want: "schema version 2 is unsupported",
		},
		{
			name: "unknown schema field",
			mutate: func(t *testing.T, state, plan map[string]any, _ string) {
				plan["unexpected"] = true
				state[adoptionPlanHash] = mustCanonicalHash(t, plan)
			},
			want: "decode adoption preview",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := startedAdoptionFixture(t)
			state := adoptionState(f.pass)
			plan := nestedMap(state, adoptionPlan)
			hash := adoptString(f.pass, adoptionPlanHash)
			tc.mutate(t, state, plan, hash)

			res, err := Prepare(t.Context(), f.pass)
			if err != nil {
				t.Fatalf("Prepare() error = %v", err)
			}
			if res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, tc.want) {
				t.Fatalf("Prepare() = %#v, want RecoveryRequired containing %q", res, tc.want)
			}
			if adoptString(f.pass, "phase") != phaseRecoveryRequired {
				t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phaseRecoveryRequired)
			}
		})
	}
}

func startedAdoptionFixture(t *testing.T) *adoptionFixture {
	t.Helper()
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("paused Prepare() = %#v, %v", res, err)
	}
	f.pass.Paused = false
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("resumed Prepare() = %#v, %v", res, err)
	}
	if _, err := Migrate(t.Context(), f.pass); err != nil || !transferStarted(f.pass) {
		t.Fatalf("start Migrate() = %v, transferStarted=%v", err, transferStarted(f.pass))
	}
	return f
}

func mustCanonicalHash(t *testing.T, value any) string {
	t.Helper()
	hash, err := canonicalHash(value)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}
	return hash
}

func TestFreshImportResetsStalePreviewState(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	state := adoptionState(f.pass)
	state[adoptionPlan] = map[string]any{"schemaVersion": int64(1), "targetVersion": "stale"}
	state[adoptionPlanHash] = "stale-plan-hash"
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("Prepare() = %#v, %v", res, err)
	}
	plan := nestedMap(state, adoptionPlan)
	if got := mapString(plan, "targetVersion"); got != testTargetVersion {
		t.Fatalf("rebuilt preview targetVersion = %q, want %q", got, testTargetVersion)
	}
	if got := adoptString(f.pass, adoptionPlanHash); got == "" || got == "stale-plan-hash" {
		t.Fatalf("planHash = %q, want fresh preview hash", got)
	}
}

func TestPersistedPreviewRedactsSecretsTokensTLSAndConfigMapData(t *testing.T) {
	const (
		token      = "test-only-token-value"
		tlsCert    = "-----BEGIN CERTIFICATE-----\ntest-certificate-content\n-----END CERTIFICATE-----"
		caCert     = "test-only-ca-certificate-content"
		dataValue  = "test-only-configmap-data-value"
		dbPassword = "test-only-database-password"
	)
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	liveConfigMap := &corev1.ConfigMap{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), liveConfigMap); err != nil {
		t.Fatalf("get source ConfigMap: %v", err)
	}
	liveConfigMap.Data = map[string]string{
		"mode":     dataValue,
		"tls.crt":  tlsCert,
		"ca.crt":   caCert,
		"password": dbPassword,
		"token":    token,
	}
	if err := f.client.Update(t.Context(), liveConfigMap); err != nil {
		t.Fatalf("update source ConfigMap: %v", err)
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("Prepare() = %#v, %v", res, err)
	}

	raw, err := json.Marshal(nestedMap(f.pass.State.Adoption, adoptionPlan))
	if err != nil {
		t.Fatalf("marshal persisted plan: %v", err)
	}
	serialized := string(raw)
	for _, secret := range []string{token, tlsCert, caCert, dataValue, dbPassword} {
		if strings.Contains(serialized, secret) {
			t.Errorf("persisted preview leaked %q", secret)
		}
	}
	plan := nestedMap(f.pass.State.Adoption, adoptionPlan)
	typedPlan, err := decodePreviewPlan(plan)
	if err != nil {
		t.Fatalf("decode persisted preview plan: %v", err)
	}
	if len(typedPlan.Bindings) != len(f.bindings) || len(typedPlan.MemberServices) != len(f.bindings) {
		t.Fatalf("persisted preview lost required plan fields: bindings=%d memberServices=%d",
			len(typedPlan.Bindings), len(typedPlan.MemberServices))
	}
	if got := mapString(mapOf(f.pass.Status["adoption"]), adoptionPlanHash); got == "" {
		t.Fatal("supported preview did not surface planHash")
	}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), liveConfigMap); err != nil {
		t.Fatalf("re-read source ConfigMap: %v", err)
	}
	if !reflect.DeepEqual(liveConfigMap.Data, map[string]string{
		"mode":     dataValue,
		"tls.crt":  tlsCert,
		"ca.crt":   caCert,
		"password": dbPassword,
		"token":    token,
	}) {
		t.Fatalf("source ConfigMap data was changed: %#v", liveConfigMap.Data)
	}
	configMaps := &corev1.ConfigMapList{}
	if err := f.client.List(t.Context(), configMaps); err != nil {
		t.Fatalf("list ConfigMaps: %v", err)
	}
	if len(configMaps.Items) != 1 || configMaps.Items[0].Name != f.configMap.Name {
		t.Fatalf("preview created unexpected ConfigMaps: %#v", configMaps.Items)
	}
}

func TestSanitizePreviewRedactsNestedSensitiveValues(t *testing.T) {
	const (
		token = "test-only-nested-token"
		cert  = "-----BEGIN CERTIFICATE-----\ncontent\n-----END CERTIFICATE-----"
		data  = "test-only-nested-data"
	)
	raw := map[string]any{
		"config": map[string]any{
			"extraEnv": []any{
				map[string]any{"name": "TEST_API_TOKEN", "value": token},
				map[string]any{"name": "SAFE_SETTING", "value": "safe"},
			},
		},
		"changes": []any{
			map[string]any{
				"path": "data.mode",
				"source": map[string]any{
					"data": map[string]any{"mode": data},
				},
				"target": map[string]any{
					"data": map[string]any{"mode": "<redacted>"},
				},
			},
			map[string]any{
				"path":   "spec.template.spec.containers",
				"target": map[string]any{"env": []any{map[string]any{"name": "TLS", "value": cert}}},
			},
		},
	}
	sanitized := sanitizePreviewValue(raw).(map[string]any)
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{token, cert, data} {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("sanitized preview leaked %q", secret)
		}
	}
	env := nestedMap(sanitized, "config")["extraEnv"].([]any)
	if mapString(env[0].(map[string]any), "name") != "TEST_API_TOKEN" ||
		mapString(env[0].(map[string]any), "value") != "<redacted>" {
		t.Fatalf("token environment was not redacted: %#v", env[0])
	}
	if mapString(env[1].(map[string]any), "value") != "safe" {
		t.Fatalf("non-sensitive environment changed: %#v", env[1])
	}
}

func TestCompleteAdoptionStateRetainsPreviewOnce(t *testing.T) {
	state := model.NewState("installation-uid")
	plan := map[string]any{
		"schemaVersion":   int64(1),
		"installationUID": "installation-uid",
		"config":          map[string]any{"replicas": int64(3)},
	}
	state.Adoption = map[string]any{
		adoptionPlan:     plan,
		adoptionPlanHash: "plan-hash",
		"phase":          "Verifying",
	}
	state.LastAdoption = map[string]any{
		"releaseName":      "kube-ovn",
		"releaseNamespace": "kube-system",
	}
	CompleteAdoptionState(state)
	if _, exists := state.Adoption[adoptionPlan]; exists {
		t.Fatal("completed adoption kept the active preview payload")
	}
	if _, exists := state.Adoption[adoptionPlanHash]; exists {
		t.Fatal("completed adoption kept the active preview hash")
	}
	if got := nestedMap(state.LastAdoption, adoptionPlan); !reflect.DeepEqual(got, plan) {
		t.Fatalf("LastAdoption.plan = %#v, want %#v", got, plan)
	}
	if got := mapString(state.LastAdoption, adoptionPlanHash); got != "plan-hash" {
		t.Fatalf("LastAdoption.planHash = %q, want plan-hash", got)
	}
	plan["config"].(map[string]any)["replicas"] = int64(1)
	if got := nestedMap(nestedMap(state.LastAdoption, adoptionPlan), "config"); got["replicas"] != int64(3) {
		t.Fatalf("LastAdoption.plan aliases active preview state: %#v", got)
	}
	CompleteAdoptionState(state)
	if got := nestedMap(state.LastAdoption, adoptionPlan); !reflect.DeepEqual(got, map[string]any{
		"schemaVersion":   int64(1),
		"installationUID": "installation-uid",
		"config":          map[string]any{"replicas": int64(3)},
	}) {
		t.Fatalf("repeated completion changed LastAdoption.plan: %#v", got)
	}
}
