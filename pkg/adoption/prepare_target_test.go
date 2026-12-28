package adoption

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func rejectInvalidTargetConfig() {
	resolve := resolveConfig
	resolveConfig = func(raw map[string]any) (map[string]any, error) {
		if reject, _ := raw["invalid"].(bool); reject {
			return nil, errors.New("invalid target configuration")
		}
		return resolve(raw)
	}
}

func updateTargetConfig(t *testing.T, f *adoptionFixture, update func(map[string]any)) {
	t.Helper()
	live := model.Installation()
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	if update == nil {
		unstructured.RemoveNestedField(live.Object, "spec", "config")
	} else {
		config, _, err := unstructured.NestedMap(live.Object, "spec", "config")
		if err != nil {
			t.Fatal(err)
		}
		if config == nil {
			config = map[string]any{}
		}
		update(config)
		if err := unstructured.SetNestedMap(live.Object, config, "spec", "config"); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.client.Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	config, found, err := unstructured.NestedMap(live.Object, "spec", "config")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		config = nil
	}
	f.pass.Installation = live.DeepCopy()
	f.pass.Config = config
}

func TestInvalidEditedTargetHidesPreviewAndPreservesVerifiedImport(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	rejectInvalidTargetConfig()
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("initial paused Prepare() = %#v, %v", res, err)
	}
	state := adoptionState(f.pass)
	originalImport := deepCopyMap(nestedMap(state, adoptionConfigImport))
	originalImported := deepCopyMap(nestedMap(state, adoptionImportedConfig))
	originalSourceHash, originalConfigHash := adoptString(f.pass, "sourceHash"), adoptString(f.pass, "configHash")
	originalRevision := mapInt64Value(state, "helmRevision")
	originalPlan := nestedMap(state, adoptionPlan)
	originalPlanHash := adoptString(f.pass, adoptionPlanHash)
	originalPlanSourceHash, originalPlanConfigHash := mapString(originalPlan, "sourceHash"), mapString(originalPlan, "configHash")
	if originalPlanHash == "" {
		t.Fatal("initial paused preview was not persisted")
	}

	updateTargetConfig(t, f, func(config map[string]any) { config["invalid"] = true })
	saves := f.writer.saveCount
	res, err := Prepare(t.Context(), f.pass)
	if err != nil || res.Done || res.Reason != "InvalidConfiguration" ||
		res.Message != "live imported configuration is invalid: invalid target configuration" {
		t.Fatalf("invalid target Prepare() = %#v, %v", res, err)
	}
	if f.writer.saveCount != saves || transferStarted(f.pass) || mapBool(state, adoptionNetworkWriteStarted) {
		t.Fatal("invalid target wrote state or started transfer")
	}
	if !reflect.DeepEqual(nestedMap(state, adoptionConfigImport), originalImport) ||
		!reflect.DeepEqual(nestedMap(state, adoptionImportedConfig), originalImported) ||
		adoptString(f.pass, "sourceHash") != originalSourceHash ||
		adoptString(f.pass, "configHash") != originalConfigHash ||
		mapInt64Value(state, "helmRevision") != originalRevision {
		t.Fatal("invalid target lost verified import evidence")
	}
	if _, exists := state[adoptionPlan]; exists {
		t.Fatal("invalid target kept stale preview in state")
	}
	if _, exists := state[adoptionPlanHash]; exists {
		t.Fatal("invalid target kept stale planHash in state")
	}
	status := mapOf(f.pass.Status["adoption"])
	if mapString(status, adoptionPlanHash) != "" || mapString(status, "reason") != "InvalidConfiguration" ||
		mapString(status, "message") != res.Message ||
		mapString(nestedMap(status, adoptionConfigImport), "phase") != "Succeeded" {
		t.Fatalf("invalid target status = %#v", status)
	}

	updateTargetConfig(t, f, func(config map[string]any) {
		delete(config, "invalid")
		config["controller"] = map[string]any{"workerNum": int64(5)}
	})
	res, err = Prepare(t.Context(), f.pass)
	if err != nil || res.Done || res.Reason != "UpgradePaused" {
		t.Fatalf("corrected target Prepare() = %#v, %v", res, err)
	}
	correctedHash := adoptString(f.pass, adoptionPlanHash)
	correctedPlan := nestedMap(state, adoptionPlan)
	if correctedHash == "" || correctedHash == originalPlanHash ||
		mapString(correctedPlan, "sourceHash") != originalPlanSourceHash ||
		mapString(correctedPlan, "configHash") == originalPlanConfigHash {
		t.Fatalf("corrected preview hash=%q plan=%#v", correctedHash, correctedPlan)
	}
	if recomputed, err := canonicalHash(correctedPlan); err != nil || recomputed != correctedHash {
		t.Fatalf("corrected plan hash = %q, canonical %q, err=%v", correctedHash, recomputed, err)
	}
	if !reflect.DeepEqual(nestedMap(state, adoptionConfigImport), originalImport) ||
		!reflect.DeepEqual(nestedMap(state, adoptionImportedConfig), originalImported) ||
		adoptString(f.pass, "sourceHash") != originalSourceHash ||
		adoptString(f.pass, "configHash") != originalConfigHash ||
		mapInt64Value(state, "helmRevision") != originalRevision {
		t.Fatal("corrected target changed verified import evidence")
	}
	status = mapOf(f.pass.Status["adoption"])
	if mapString(status, adoptionPlanHash) != correctedHash || mapString(status, "reason") != "UpgradePaused" {
		t.Fatalf("corrected target status = %#v", status)
	}

	f.pass.Paused = false
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("resumed Prepare() = %#v, %v", res, err)
	}
	if _, err := Migrate(t.Context(), f.pass); err != nil || !transferStarted(f.pass) {
		t.Fatalf("start Migrate() error = %v, transferStarted=%v", err, transferStarted(f.pass))
	}
	frozenPlan := deepCopyMap(nestedMap(state, adoptionPlan))
	frozenHash := adoptString(f.pass, adoptionPlanHash)
	updateTargetConfig(t, f, func(config map[string]any) { config["invalid"] = true })
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Done || res.Reason != "InvalidConfiguration" {
		t.Fatalf("frozen invalid target Prepare() = %#v, %v", res, err)
	}
	if !reflect.DeepEqual(nestedMap(state, adoptionPlan), frozenPlan) ||
		adoptString(f.pass, adoptionPlanHash) != frozenHash ||
		mapString(mapOf(f.pass.Status["adoption"]), adoptionPlanHash) != frozenHash {
		t.Fatal("invalid target did not preserve frozen preview")
	}
}

func assertConfigImportRequired(t *testing.T, f *adoptionFixture) {
	t.Helper()
	res, err := Prepare(t.Context(), f.pass)
	if err != nil || res.Done || res.Reason != "ConfigImportRequired" {
		t.Fatalf("Prepare() = %#v, %v, want ConfigImportRequired", res, err)
	}
	if adoptString(f.pass, "phase") != phaseImportFailed ||
		mapString(nestedMap(adoptionState(f.pass), adoptionConfigImport), "phase") != "Failed" {
		t.Fatalf("failed import state = %#v/%#v", adoptionState(f.pass)["phase"], adoptionState(f.pass)[adoptionConfigImport])
	}
}

func TestExistingImportFailurePathsRetained(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   string
		value any
	}{
		{"pending import invalid target", "invalid", true},
		{"pending import target mismatch", "targetRevision", int64(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAdoptionFixture(t, 3)
			stubAdoptionFunctions(t)
			rejectInvalidTargetConfig()
			f.installJournal(checkpointApplyPending)
			nestedMap(adoptionState(f.pass), adoptionConfigImport)["phase"] = "Pending"
			updateTargetConfig(t, f, func(config map[string]any) { config[tc.key] = tc.value })
			assertConfigImportRequired(t, f)
		})
	}
	t.Run("verified config removed", func(t *testing.T) {
		f, _ := pausedAdoptionWithEditedTarget(t)
		updateTargetConfig(t, f, nil)
		assertConfigImportRequired(t, f)
	})
}
