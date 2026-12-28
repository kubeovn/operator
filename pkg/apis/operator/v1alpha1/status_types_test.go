package v1alpha1

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sigsjson "sigs.k8s.io/json"
	sigsyaml "sigs.k8s.io/yaml"
)

func testReconciliationStatus() *ReconciliationStatus {
	now := metav1.NewTime(time.Unix(1766400200, 0).UTC())
	return &ReconciliationStatus{
		InstallationUID: types.UID("installation-uid"),
		Namespace:       "kube-ovn",
		Applied: &AppliedSnapshot{
			Revision:         3,
			TopologyRevision: 2,
			Config: JSONObject{
				"namespace": "kube-ovn",
				"central": map[string]any{
					"replicas": int64(3),
					"mode":     "cluster",
				},
				"networking": map[string]any{
					"tls": map[string]any{"enabled": true, "secureServing": false},
				},
				"largeInteger": int64(9007199254740993),
				"list":         []any{"first", int64(2), map[string]any{"nestedFlag": false}},
			},
			ConfigHash: strings.Repeat("a", 64),
			Bundle: &ReleaseBundle{
				OperatorVersion:     "1.0.0",
				Version:             "v1.18.0",
				TemplateRevision:    "rev-2",
				ProfileID:           "profile-1",
				Digests:             map[string]string{"kubeovn": "sha256:" + strings.Repeat("b", 64)},
				Architectures:       []string{"amd64", "arm64"},
				UpgradeFrom:         []string{"v1.16.23"},
				MinimumAdoptVersion: "v1.16.23",
			},
			Bindings: []MemberBinding{{
				Node:        "node-a",
				NodeUID:     types.UID("node-a-uid"),
				Address:     "10.0.0.11",
				StorageID:   "disk-a",
				StoragePath: "/var/lib/ovn",
				NBCID:       "11111111-1111-4111-8111-111111111111",
				NBSID:       "22222222-2222-4222-8222-222222222222",
				SBCID:       "33333333-3333-4333-8333-333333333333",
				SBSID:       "44444444-4444-4444-8444-444444444444",
				StartupIPs:  []string{"10.0.0.11"},
				Mode:        "seed",
			}},
			CompletedAt: &now,
			Generation:  3,
		},
		Bindings: []MemberBinding{{
			Node:        "node-a",
			NodeUID:     types.UID("node-a-uid"),
			Address:     "10.0.0.11",
			StorageID:   "disk-a",
			StoragePath: "/var/lib/ovn",
			NBCID:       "11111111-1111-4111-8111-111111111111",
			NBSID:       "22222222-2222-4222-8222-222222222222",
			SBCID:       "33333333-3333-4333-8333-333333333333",
			SBSID:       "44444444-4444-4444-8444-444444444444",
			StartupIPs:  []string{"10.0.0.11"},
			Mode:        "seed",
		}},
		Inventory: map[string]InventoryEntry{
			"Deployment/kube-ovn/ovn-central1": {
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Namespace:  "kube-ovn",
				Name:       "ovn-central1",
				UID:        types.UID("deployment-uid"),
				Managed:    []byte("compressed-managed-fields"),
				Retain:     true,
			},
		},
		Pending: &PendingIntent{
			Entry: &InventoryEntry{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Namespace:  "kube-ovn",
				Name:       "ovn-central1",
				UID:        types.UID("deployment-uid"),
				Managed:    []byte("pending-managed-fields"),
			},
			Key:             "Deployment/kube-ovn/ovn-central1",
			Action:          "update",
			Hash:            strings.Repeat("c", 64),
			UID:             types.UID("deployment-uid"),
			RequestUID:      types.UID("installation-uid"),
			ResourceVersion: "42",
			Generation:      3,
		},
		Cleanup: &CleanupPlan{
			Entries: []InventoryEntry{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Namespace:  "kube-ovn",
				Name:       "ovn-central1",
				UID:        types.UID("deployment-uid"),
			}},
			WorkloadOwners: []WorkloadOwner{{
				Namespace: "kube-ovn",
				ParentUID: types.UID("parent-uid"),
				UID:       types.UID("owner-uid"),
			}},
			NextStage: 2,
		},
		ActiveSlot: "central-0",
		MoveRef: &MoveReference{
			Name:   "central-0",
			UID:    types.UID("member-uid"),
			Digest: strings.Repeat("d", 64),
		},
		Inputs:       JSONObject{"central": map[string]any{"replicas": int64(3)}},
		Release:      &ReleaseBundle{Version: "v1.18.0", ProfileID: "profile-1"},
		LastAdoption: JSONObject{"releaseName": "network", "helmRevision": int64(7)},
		Bootstrap: &BootstrapState{
			Phase:           ptr("Completed"),
			StartedCentral0: ptr(true),
			StartedCentral1: ptr(true),
			StartedCentral2: ptr(true),
		},
		Adoption: JSONObject{
			"networkWriteStarted": true,
			"pendingPodPatch":     "ovn-central1",
			"planHash":            "plan-hash",
			"plan":                testStructuredAdoptionPlan(),
		},
		Upgrade: &UpgradeState{
			ReleaseConfig: JSONObject{
				"central":      map[string]any{"replicas": int64(3)},
				"largeInteger": int64(9007199254740993),
				"list":         []any{"first", int64(2), map[string]any{"nestedFlag": false}},
			},
			VersionPin: map[string]string{"node-a": "", "node-b": "false"},
			Completed: &UpgradeStatus{
				AttemptID:          ptr("upgrade-1"),
				ReleaseProfileID:   ptr("profile-2"),
				FromVersion:        ptr("v1.16.23"),
				ToVersion:          ptr("v1.18.0"),
				SourceImageDigest:  ptr("sha256:" + strings.Repeat("1", 64)),
				TargetImageDigest:  ptr("sha256:" + strings.Repeat("2", 64)),
				Phase:              ptr(UpgradePhaseCompleted),
				Checkpoint:         &UpgradeCheckpoint{Stage: UpgradeStagePostVerification, Step: "done", State: UpgradeCheckpointStateApplied, Target: ptr("v1.18.0"), Observation: ptr("observed")},
				ObservedGeneration: ptr(int64(3)),
				StartedTime:        &now,
				CompletedTime:      &now,
				Reason:             ptr("Upgraded"),
				Message:            ptr("completed"),
			},
		},
		Progress: map[string]ProgressRecord{
			"central-migration": {
				Signature:        ptr("migration-signature"),
				ElapsedNanos:     ptr(int64(150)),
				Active:           ptr(false),
				LastActiveTime:   ptr("2025-12-22T00:00:00Z"),
				LastProgressTime: ptr("2025-12-22T00:00:01Z"),
			},
			"rollout:Deployment/ovn-central1": {
				Signature:        ptr("rollout-signature"),
				ElapsedNanos:     ptr(int64(500)),
				Active:           ptr(true),
				LastActiveTime:   ptr("2025-12-22T00:00:02Z"),
				LastProgressTime: ptr("2025-12-22T00:00:03Z"),
			},
		},
		Overrides: map[string]NodeOverrideRecord{
			"node-a": {
				UID:          ptr("node-a-uid"),
				Value:        ptr("eth1"),
				PendingUID:   ptr("node-a-old-uid"),
				PendingValue: ptr("eth0"),
			},
		},
		Source:         map[string]types.UID{"Deployment/kube-ovn/ovn-central": types.UID("source-uid")},
		SharedTemplate: []byte(`{"apiVersion":"apps/v1","kind":"Deployment"}`),
		Adopted:        true,
		TLSInitialized: true,
	}
}

func testMemberWithCheckpoint() *OVNCentralMember {
	member := testMember()
	member.Status.ReplacementCheckpoint = &ReplacementCheckpoint{
		Current: ReplacementCheckpointEntry{
			Digest: strings.Repeat("e", 64),
			Move: &ReplacementMove{
				Slot: ptr("central-0"),
				Replacement: &ReplacementMoveDetails{
					MemberUID:        ptr("member-uid"),
					SourceNode:       ptr("node-a"),
					TargetNode:       ptr("node-b"),
					TargetNodeUID:    ptr("node-b-uid"),
					TargetGeneration: ptr(int64(4)),
					Stage:            ptr("JoiningNewMember"),
					Northbound: &ReplacementRaftChange{
						Phase:       ptr("CatchingUp"),
						OldServerID: ptr("old-nb-id"),
						NewServerID: ptr("new-nb-id"),
					},
					Southbound: &ReplacementRaftChange{
						Phase:       ptr("Pending"),
						OldServerID: ptr("old-sb-id"),
						NewServerID: ptr("new-sb-id"),
					},
				},
				TargetAddress:       ptr("10.0.0.12"),
				TargetStorageID:     ptr("disk-b"),
				TargetStoragePath:   ptr("/var/lib/ovn"),
				JoinNorthboundIndex: ptr(int64(9007199254740993)),
				JoinSouthboundIndex: ptr(int64(1)),
				Retarget: &ReplacementRetarget{
					TargetNode:        ptr("node-c"),
					TargetNodeUID:     ptr("node-c-uid"),
					TargetAddress:     ptr("10.0.0.13"),
					TargetStorageID:   ptr("disk-c"),
					TargetStoragePath: ptr("/var/lib/ovn"),
					TargetGeneration:  ptr(int64(5)),
					NBPhase:           ptr("Removing"),
					SBPhase:           ptr("Removed"),
					NBSID:             ptr("new-nb-id"),
					SBSID:             ptr("new-sb-id"),
				},
				RetiredNorthboundSIDs: []string{"retired-nb-1"},
				RetiredSouthboundSIDs: []string{"retired-sb-1"},
				RecoveryRequired:      ptr(false),
				RecoveryMessage:       ptr(""),
			},
		},
		Previous: &ReplacementCheckpointEntry{
			Digest: strings.Repeat("f", 64),
			Move: &ReplacementMove{
				Slot: ptr("central-0"),
				Replacement: &ReplacementMoveDetails{
					TargetNode: ptr("node-c"),
				},
				RetiredNorthboundSIDs: []string{},
				RetiredSouthboundSIDs: []string{},
			},
		},
	}
	return member
}

func testStructuredAdoptionPlan() map[string]any {
	return map[string]any{
		"schemaVersion":     int64(1),
		"installationUID":   "installation-uid",
		"releaseName":       "network",
		"releaseNamespace":  "kube-ovn",
		"helmRevision":      int64(7),
		"sourceHash":        strings.Repeat("a", 64),
		"configHash":        strings.Repeat("b", 64),
		"sourceVersion":     "v1.16.23",
		"targetVersion":     "v1.18.0",
		"versionChanged":    true,
		"sourceImageDigest": "sha256:" + strings.Repeat("c", 64),
		"targetImageDigest": "sha256:" + strings.Repeat("d", 64),
		"sourceImages":      map[string]any{"kubeovn": "registry.example/kube-ovn:v1.16.23"},
		"targetImages":      map[string]any{"kubeovn": "registry.example/kube-ovn:v1.18.0"},
		"imageChanges": []any{map[string]any{
			"component": "kubeovn", "source": "v1.16.23", "target": "v1.18.0",
		}},
		"bindings": []any{map[string]any{
			"member": "central-0", "node": "node-a", "address": "10.0.0.11", "storagePath": "/var/lib/ovn",
			"northboundCID": "nb-cid", "northboundSID": "nb-sid", "southboundCID": "sb-cid", "southboundSID": "sb-sid",
		}},
		"resources": []any{map[string]any{
			"action": "update", "apiVersion": "apps/v1", "kind": "Deployment", "namespace": "kube-ovn", "name": "ovn-central1", "uid": "deployment-uid",
			"sourceRelease":   map[string]any{"name": "network", "namespace": "kube-ovn"},
			"controllerOwner": map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "name": "ovn-central1"},
			"managedWorkload": true,
			"selector":        map[string]any{"app": "ovn-central"},
			"podLabels":       map[string]any{"app": "ovn-central"},
			"changes":         []any{map[string]any{"path": "spec.replicas", "source": int64(1), "target": int64(3)}},
			"desired":         map[string]any{"replicas": int64(3), "nested": map[string]any{"enabled": true}},
		}},
		"memberServices": []any{map[string]any{
			"member": "central-0", "namespace": "kube-ovn", "name": "ovn-central1", "clusterIP": "10.96.0.10",
			"uid": "svc-uid", "type": "ClusterIP", "selector": map[string]any{"app": "ovn-central"}, "ports": "6641/TCP",
		}},
		"create": []any{map[string]any{"action": "create", "kind": "Service", "namespace": "kube-ovn", "name": "ovn-central1"}},
		"config": map[string]any{
			"central":       map[string]any{"replicas": int64(3)},
			"largeInteger":  int64(9007199254740993),
			"dynamicNested": map[string]any{"enabled": true},
		},
		"driftSummary": "none",
		"restartPolicy": map[string]any{
			"sharedReplicas":      int64(1),
			"dedicatedReplicas":   int64(3),
			"restartMode":         "in-place-original-storage",
			"sequence":            "serial-per-member",
			"retainSharedRelease": true,
		},
	}
}

func TestReconciliationStatusJSONRoundTrip(t *testing.T) {
	installation := testInstallation()
	installation.Status.Reconciliation = testReconciliationStatus()

	data, err := json.Marshal(installation)
	if err != nil {
		t.Fatalf("marshal installation: %v", err)
	}
	if strings.Contains(string(data), ":null") {
		t.Fatalf("installation JSON contains null fields: %s", data)
	}
	raw := marshalMap(t, installation)
	status := raw["status"].(map[string]any)
	reconciliation := status["reconciliation"].(map[string]any)
	if reconciliation["installationUID"] != "installation-uid" || reconciliation["namespace"] != "kube-ovn" {
		t.Fatalf("required reconciliation identity lost: %#v", reconciliation)
	}
	applied := reconciliation["applied"].(map[string]any)
	config := applied["config"].(map[string]any)
	if central := config["central"].(map[string]any); central["replicas"] != float64(3) {
		t.Fatalf("applied.config dynamic value lost: %#v", central)
	}
	binding := applied["bindings"].([]any)[0].(map[string]any)
	for _, key := range []string{"node", "nodeUID", "address", "storageID", "storagePath", "nbCID", "nbSID", "sbCID", "sbSID", "startupIPs", "mode"} {
		if _, exists := binding[key]; !exists {
			t.Fatalf("binding is missing lower-camel key %q: %#v", key, binding)
		}
	}
	moveRef := reconciliation["moveRef"].(map[string]any)
	for _, key := range []string{"name", "uid", "digest"} {
		if _, exists := moveRef[key]; !exists {
			t.Fatalf("moveRef is missing %q: %#v", key, moveRef)
		}
	}

	var decoded KubeOVNInstallation
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal installation: %v", err)
	}
	if !equality.Semantic.DeepEqual(installation, &decoded) {
		t.Fatalf("installation changed across JSON round trip")
	}
	decodedConfig := decoded.Status.Reconciliation.Applied.Config
	if got, ok := decodedConfig["largeInteger"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("decoded dynamic integer = %#v (%T), want int64 9007199254740993", decodedConfig["largeInteger"], decodedConfig["largeInteger"])
	}
	if got, ok := decodedConfig["central"].(map[string]any)["replicas"].(int64); !ok || got != 3 {
		t.Fatalf("decoded nested integer = %#v (%T), want int64 3", decodedConfig["central"].(map[string]any)["replicas"], decodedConfig["central"].(map[string]any)["replicas"])
	}
	decodedPlan, ok := decoded.Status.Reconciliation.Adoption["plan"].(map[string]any)
	if !ok {
		t.Fatalf("decoded adoption plan = %#v", decoded.Status.Reconciliation.Adoption["plan"])
	}
	decodedConfigPlan := decodedPlan["config"].(map[string]any)
	if got, ok := decodedConfigPlan["largeInteger"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("decoded adoption plan integer = %#v (%T), want int64 9007199254740993", decodedConfigPlan["largeInteger"], decodedConfigPlan["largeInteger"])
	}
	reencoded, err := json.Marshal(&decoded)
	if err != nil {
		t.Fatalf("re-marshal installation: %v", err)
	}
	if !strings.Contains(string(reencoded), "9007199254740993") {
		t.Fatalf("dynamic integer lost precision after round trip: %s", reencoded)
	}
}

func TestAdoptionAndLastAdoptionPlansRetainIntegers(t *testing.T) {
	cases := []struct {
		name  string
		apply func(*ReconciliationStatus)
		get   func(*ReconciliationStatus) JSONObject
		other func(*ReconciliationStatus) JSONObject
	}{
		{
			name: "adoption preview plan",
			apply: func(r *ReconciliationStatus) {
				r.Adoption = JSONObject{"phase": "Previewed", "planHash": "plan-hash", "plan": testStructuredAdoptionPlan()}
			},
			get:   func(r *ReconciliationStatus) JSONObject { return r.Adoption },
			other: func(r *ReconciliationStatus) JSONObject { return r.LastAdoption },
		},
		{
			name: "committed lastAdoption plan",
			apply: func(r *ReconciliationStatus) {
				r.Adopted = true
				r.LastAdoption = JSONObject{"planHash": "plan-hash", "plan": testStructuredAdoptionPlan()}
			},
			get:   func(r *ReconciliationStatus) JSONObject { return r.LastAdoption },
			other: func(r *ReconciliationStatus) JSONObject { return r.Adoption },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			installation := testInstallation()
			installation.Status.Reconciliation = &ReconciliationStatus{
				InstallationUID: types.UID("installation-uid"),
				Namespace:       "kube-ovn",
			}
			tc.apply(installation.Status.Reconciliation)
			data, err := json.Marshal(installation)
			if err != nil {
				t.Fatalf("marshal installation: %v", err)
			}
			if got := strings.Count(string(data), `"plan"`); got != 1 {
				t.Fatalf("plan payload appears %d times, want exactly once: %s", got, data)
			}
			if !strings.Contains(string(data), "9007199254740993") {
				t.Fatalf("structured plan integer was not emitted safely: %s", data)
			}
			var decoded KubeOVNInstallation
			if err := json.Unmarshal(data, &decoded); err != nil {
				t.Fatalf("unmarshal installation: %v", err)
			}
			reconciled := decoded.Status.Reconciliation
			plan, ok := tc.get(reconciled)["plan"].(map[string]any)
			if !ok {
				t.Fatalf("decoded plan = %#v", tc.get(reconciled)["plan"])
			}
			planConfig := plan["config"].(map[string]any)
			if got, ok := planConfig["largeInteger"].(int64); !ok || got != 9007199254740993 {
				t.Fatalf("decoded plan config largeInteger = %#v (%T)", planConfig["largeInteger"], planConfig["largeInteger"])
			}
			if got, ok := plan["helmRevision"].(int64); !ok || got != 7 {
				t.Fatalf("decoded plan helmRevision = %#v (%T)", plan["helmRevision"], plan["helmRevision"])
			}
			resources := plan["resources"].([]any)
			change := resources[0].(map[string]any)["changes"].([]any)[0].(map[string]any)
			if got, ok := change["target"].(int64); !ok || got != 3 {
				t.Fatalf("decoded plan change target = %#v (%T)", change["target"], change["target"])
			}
			if _, exists := tc.other(reconciled)["plan"]; exists {
				t.Fatalf("plan payload duplicated in both adoption and lastAdoption: %#v", tc.other(reconciled))
			}
			reencoded, err := json.Marshal(&decoded)
			if err != nil {
				t.Fatalf("re-marshal installation: %v", err)
			}
			if !strings.Contains(string(reencoded), "9007199254740993") {
				t.Fatalf("plan integer lost precision after round trip: %s", reencoded)
			}
		})
	}
}

func TestMemberCheckpointJSONRoundTrip(t *testing.T) {
	member := testMemberWithCheckpoint()
	data, err := json.Marshal(member)
	if err != nil {
		t.Fatalf("marshal member: %v", err)
	}
	if strings.Contains(string(data), ":null") {
		t.Fatalf("member JSON contains null fields: %s", data)
	}
	raw := marshalMap(t, member)
	status := raw["status"].(map[string]any)
	checkpoint := status["replacementCheckpoint"].(map[string]any)
	current := checkpoint["current"].(map[string]any)
	for _, key := range []string{"digest", "move"} {
		if _, exists := current[key]; !exists {
			t.Fatalf("current checkpoint is missing %q: %#v", key, current)
		}
	}
	previous := checkpoint["previous"].(map[string]any)
	if _, exists := previous["digest"]; !exists {
		t.Fatalf("previous checkpoint is missing digest: %#v", previous)
	}
	move := current["move"].(map[string]any)
	if move["slot"] != "central-0" {
		t.Fatalf("move slot lost: %#v", move)
	}
	if replacement := move["replacement"].(map[string]any); replacement["targetNode"] != "node-b" {
		t.Fatalf("move replacement lost: %#v", replacement)
	}

	var decoded OVNCentralMember
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal member: %v", err)
	}
	if !equality.Semantic.DeepEqual(member, &decoded) {
		t.Fatalf("member changed across JSON round trip")
	}
	decodedMove := decoded.Status.ReplacementCheckpoint.Current.Move
	if decodedMove == nil || decodedMove.JoinNorthboundIndex == nil || *decodedMove.JoinNorthboundIndex != 9007199254740993 {
		t.Fatalf("decoded move joinNorthboundIndex = %#v, want 9007199254740993", decodedMove)
	}
	if decodedMove.Replacement == nil || decodedMove.Replacement.TargetNode == nil || *decodedMove.Replacement.TargetNode != "node-b" {
		t.Fatalf("decoded move replacement target = %#v", decodedMove.Replacement)
	}
	reencoded, err := json.Marshal(&decoded)
	if err != nil {
		t.Fatalf("re-marshal member: %v", err)
	}
	if !strings.Contains(string(reencoded), "9007199254740993") {
		t.Fatalf("move integer lost precision after round trip: %s", reencoded)
	}
}

func TestJSONObjectIntegerSafeDeepCopy(t *testing.T) {
	original := JSONObject{
		"large": int64(9007199254740993),
		"nested": map[string]any{
			"list": []any{int64(1), map[string]any{"flag": true}},
		},
	}
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded JSONObject
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if got, ok := decoded["large"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("unmarshal integer = %#v (%T)", decoded["large"], decoded["large"])
	}
	copied := decoded.DeepCopy()
	if !equality.Semantic.DeepEqual(decoded, copied) {
		t.Fatalf("DeepCopy differs: %#v vs %#v", decoded, copied)
	}
	decoded["large"] = int64(0)
	decoded["nested"].(map[string]any)["list"].([]any)[1].(map[string]any)["flag"] = false
	if copied["large"] != int64(9007199254740993) {
		t.Fatal("DeepCopy shares scalar map entry")
	}
	nested := copied["nested"].(map[string]any)["list"].([]any)[1].(map[string]any)
	if nested["flag"] != true {
		t.Fatal("DeepCopy shares nested map")
	}
}

func TestStatusDeepCopyIsolation(t *testing.T) {
	installation := testInstallation()
	installation.Status.Reconciliation = testReconciliationStatus()
	copied := installation.DeepCopy()
	if !equality.Semantic.DeepEqual(installation, copied) {
		t.Fatal("DeepCopy differs from original")
	}

	original := installation.Status.Reconciliation
	original.Applied.Config["largeInteger"] = int64(1)
	original.Applied.Config["central"].(map[string]any)["replicas"] = int64(9)
	original.Applied.Config["list"].([]any)[2].(map[string]any)["nestedFlag"] = true
	original.Applied.Bindings[0].StartupIPs[0] = "changed"
	original.Bindings[0].Node = "changed"
	original.Inventory["Deployment/kube-ovn/ovn-central1"].Managed[0] = 'X'
	entry := original.Pending.Entry
	entry.Managed[0] = 'Y'
	original.Cleanup.Entries[0].Name = "changed"
	original.Cleanup.WorkloadOwners[0].UID = types.UID("changed")
	original.MoveRef.Digest = "changed"
	original.Inputs["central"].(map[string]any)["replicas"] = int64(9)
	*original.Bootstrap.Phase = "changed"
	*original.Bootstrap.StartedCentral0 = false
	original.Adoption["pendingPodPatch"] = "changed"
	original.Adoption["plan"].(map[string]any)["config"].(map[string]any)["largeInteger"] = int64(9)
	original.Adoption["plan"].(map[string]any)["config"].(map[string]any)["central"].(map[string]any)["replicas"] = int64(9)
	original.Upgrade.ReleaseConfig["largeInteger"] = int64(9)
	original.Upgrade.ReleaseConfig["central"].(map[string]any)["replicas"] = int64(9)
	original.Upgrade.VersionPin["node-a"] = "changed"
	*original.Upgrade.Completed.Reason = "changed"
	original.Upgrade.Completed.Checkpoint.Step = "changed"
	*original.Progress["rollout:Deployment/ovn-central1"].ElapsedNanos = 9
	*original.Progress["rollout:Deployment/ovn-central1"].Signature = "changed"
	*original.Overrides["node-a"].Value = "eth9"
	*original.Overrides["node-a"].PendingValue = "eth8"
	original.Source["Deployment/kube-ovn/ovn-central"] = types.UID("changed")
	original.SharedTemplate[0] = 'X'
	*installation.Status.Adoption.PlanHash = "changed"

	cp := copied.Status.Reconciliation
	if cp.Applied.Config["largeInteger"] != int64(9007199254740993) {
		t.Fatal("copy shares applied config map")
	}
	if cp.Applied.Config["central"].(map[string]any)["replicas"] != int64(3) {
		t.Fatal("copy shares nested applied config map")
	}
	if cp.Applied.Config["list"].([]any)[2].(map[string]any)["nestedFlag"] != false {
		t.Fatal("copy shares nested applied config slice")
	}
	if cp.Applied.Bindings[0].StartupIPs[0] != "10.0.0.11" || cp.Bindings[0].Node != "node-a" {
		t.Fatal("copy shares binding slice")
	}
	if cp.Inventory["Deployment/kube-ovn/ovn-central1"].Managed[0] != 'c' {
		t.Fatal("copy shares inventory managed bytes")
	}
	if cp.Pending.Entry.Managed[0] != 'p' {
		t.Fatal("copy shares pending entry bytes")
	}
	if cp.Cleanup.Entries[0].Name != "ovn-central1" || cp.Cleanup.WorkloadOwners[0].UID != types.UID("owner-uid") {
		t.Fatal("copy shares cleanup plan")
	}
	if cp.MoveRef.Digest != strings.Repeat("d", 64) {
		t.Fatal("copy shares moveRef")
	}
	if cp.Inputs["central"].(map[string]any)["replicas"] != int64(3) {
		t.Fatal("copy shares inputs")
	}
	if *cp.Bootstrap.Phase != "Completed" || *cp.Bootstrap.StartedCentral0 != true ||
		cp.Adoption["pendingPodPatch"] != "ovn-central1" ||
		cp.Upgrade.VersionPin["node-a"] != "" ||
		*cp.Progress["rollout:Deployment/ovn-central1"].ElapsedNanos != int64(500) ||
		*cp.Progress["rollout:Deployment/ovn-central1"].Signature != "rollout-signature" ||
		*cp.Overrides["node-a"].Value != "eth1" ||
		*cp.Overrides["node-a"].PendingValue != "eth0" {
		t.Fatal("copy shares scoped lifecycle state")
	}
	if cp.Upgrade.ReleaseConfig["largeInteger"] != int64(9007199254740993) ||
		cp.Upgrade.ReleaseConfig["central"].(map[string]any)["replicas"] != int64(3) {
		t.Fatal("copy shares upgrade releaseConfig")
	}
	if *cp.Upgrade.Completed.Reason != "Upgraded" || cp.Upgrade.Completed.Checkpoint.Step != "done" {
		t.Fatal("copy shares upgrade completed status")
	}
	if cp.Adoption["plan"].(map[string]any)["config"].(map[string]any)["largeInteger"] != int64(9007199254740993) ||
		cp.Adoption["plan"].(map[string]any)["config"].(map[string]any)["central"].(map[string]any)["replicas"] != int64(3) {
		t.Fatal("copy shares structured adoption plan")
	}
	if cp.Source["Deployment/kube-ovn/ovn-central"] != types.UID("source-uid") {
		t.Fatal("copy shares source map")
	}
	if string(cp.SharedTemplate) != `{"apiVersion":"apps/v1","kind":"Deployment"}` {
		t.Fatal("copy shares sharedTemplate bytes")
	}
	if *copied.Status.Adoption.PlanHash != strings.Repeat("f", 64) {
		t.Fatal("copy shares adoption planHash pointer")
	}

	member := testMemberWithCheckpoint()
	memberCopy := member.DeepCopy()
	*member.Status.ReplacementCheckpoint.Current.Move.JoinNorthboundIndex = 1
	*member.Status.ReplacementCheckpoint.Current.Move.Replacement.TargetNode = "changed"
	*member.Status.ReplacementCheckpoint.Current.Move.Retarget.TargetNode = "changed"
	member.Status.ReplacementCheckpoint.Current.Move.RetiredNorthboundSIDs[0] = "changed"
	member.Status.ReplacementCheckpoint.Previous.Digest = "changed"
	if *memberCopy.Status.ReplacementCheckpoint.Current.Move.JoinNorthboundIndex != int64(9007199254740993) {
		t.Fatal("member DeepCopy shares checkpoint move")
	}
	if *memberCopy.Status.ReplacementCheckpoint.Current.Move.Replacement.TargetNode != "node-b" {
		t.Fatal("member DeepCopy shares nested checkpoint move")
	}
	if *memberCopy.Status.ReplacementCheckpoint.Current.Move.Retarget.TargetNode != "node-c" ||
		memberCopy.Status.ReplacementCheckpoint.Current.Move.RetiredNorthboundSIDs[0] != "retired-nb-1" {
		t.Fatal("member DeepCopy shares retarget or retired IDs")
	}
	if memberCopy.Status.ReplacementCheckpoint.Previous.Digest != strings.Repeat("f", 64) {
		t.Fatal("member DeepCopy shares previous checkpoint")
	}
}

func TestNewStatusValueJSONContainsNoNulls(t *testing.T) {
	for _, value := range []any{
		ReconciliationStatus{},
		&ReconciliationStatus{InstallationUID: "uid", Namespace: "ns"},
		AppliedSnapshot{},
		MemberBinding{},
		PendingIntent{},
		CleanupPlan{},
		MoveReference{Name: "central-0", UID: "member-uid", Digest: "digest"},
		ReplacementCheckpoint{},
		ReplacementCheckpointEntry{},
		BootstrapState{},
		ProgressRecord{},
		NodeOverrideRecord{},
		UpgradeState{},
		UpgradeStatus{},
		UpgradeCheckpoint{},
		ReplacementMove{},
		ReplacementMoveDetails{},
		ReplacementRaftChange{},
		ReplacementRetarget{},
	} {
		_ = marshalMap(t, value)
	}
}

func loadCRD(t *testing.T, name string) (*apiextensionsv1.CustomResourceDefinition, []byte) {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "charts", "kube-ovn-operator", "crds", name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := sigsyaml.UnmarshalStrict(data, &crd); err != nil {
		t.Fatalf("decode CRD %s: %v", name, err)
	}
	return &crd, data
}

func verifySchema(t *testing.T, path string, schema apiextensionsv1.JSONSchemaProps, typ reflect.Type) {
	t.Helper()
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == reflect.TypeFor[JSONObject]() {
		if schema.Type != "object" {
			t.Errorf("%s type = %q, want object: %#v", path, schema.Type, schema)
		}
		return
	}
	if typ == reflect.TypeFor[metav1.Time]() {
		if schema.Type != "string" || schema.Format != "date-time" {
			t.Errorf("%s must be a date-time string: %#v", path, schema)
		}
		return
	}
	if typ == reflect.TypeFor[[]byte]() {
		if schema.Type != "string" {
			t.Errorf("%s must be a base64 string: %#v", path, schema)
		}
		return
	}
	switch typ.Kind() {
	case reflect.Struct:
		if schema.Type != "object" {
			t.Errorf("%s type = %q, want object", path, schema.Type)
			return
		}
		fields := map[string]reflect.Type{}
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if field.IsExported() && tag != "" && tag != "-" {
				fields[tag] = field.Type
			}
		}
		if len(fields) != len(schema.Properties) {
			t.Errorf("%s property count = %d, want %d", path, len(schema.Properties), len(fields))
		}
		for name, fieldType := range fields {
			property, ok := schema.Properties[name]
			if !ok {
				t.Errorf("%s.%s is missing from CRD schema", path, name)
				continue
			}
			verifySchema(t, path+"."+name, property, fieldType)
		}
		for name := range schema.Properties {
			if _, ok := fields[name]; !ok {
				t.Errorf("%s.%s is not declared by Go type %s", path, name, typ.Name())
			}
		}
	case reflect.Map:
		if schema.Type != "object" {
			t.Errorf("%s type = %q, want object", path, schema.Type)
			return
		}
		if schema.AdditionalProperties == nil || schema.AdditionalProperties.Schema == nil {
			t.Errorf("%s map lacks additionalProperties schema: %#v", path, schema)
			return
		}
		verifySchema(t, path+".*", *schema.AdditionalProperties.Schema, typ.Elem())
	case reflect.Slice:
		if schema.Type != "array" {
			t.Errorf("%s type = %q, want array", path, schema.Type)
			return
		}
		if schema.Items == nil || schema.Items.Schema == nil {
			t.Errorf("%s array lacks items schema: %#v", path, schema)
			return
		}
		verifySchema(t, path+"[]", *schema.Items.Schema, typ.Elem())
	case reflect.String:
		if schema.Type != "string" {
			t.Errorf("%s type = %q, want string", path, schema.Type)
		}
	case reflect.Int, reflect.Int32, reflect.Int64:
		if schema.Type != "integer" {
			t.Errorf("%s type = %q, want integer", path, schema.Type)
		}
	case reflect.Bool:
		if schema.Type != "boolean" {
			t.Errorf("%s type = %q, want boolean", path, schema.Type)
		}
	default:
		t.Errorf("%s has unsupported Go type %s", path, typ)
	}
}

func assertAdoptionPlanSchema(t *testing.T, plan apiextensionsv1.JSONSchemaProps) {
	t.Helper()
	if plan.Type != "object" || plan.XPreserveUnknownFields != nil {
		t.Fatalf("adoption.plan must be a structured object: %#v", plan)
	}
	expected := map[string]string{
		"schemaVersion":     "integer",
		"installationUID":   "string",
		"releaseName":       "string",
		"releaseNamespace":  "string",
		"helmRevision":      "integer",
		"sourceHash":        "string",
		"configHash":        "string",
		"sourceVersion":     "string",
		"targetVersion":     "string",
		"versionChanged":    "boolean",
		"sourceImageDigest": "string",
		"targetImageDigest": "string",
		"sourceImages":      "object",
		"targetImages":      "object",
		"imageChanges":      "array",
		"bindings":          "array",
		"resources":         "array",
		"memberServices":    "array",
		"create":            "array",
		"config":            "object",
		"driftSummary":      "string",
		"restartPolicy":     "object",
	}
	if len(plan.Properties) != len(expected) {
		t.Errorf("adoption.plan properties = %d, want %d: %#v", len(plan.Properties), len(expected), plan.Properties)
	}
	for name, kind := range expected {
		property, ok := plan.Properties[name]
		if !ok || property.Type != kind || property.Description == "" {
			t.Errorf("adoption.plan.%s = %#v, want described %s", name, property, kind)
		}
	}
	for _, name := range []string{"config"} {
		property := plan.Properties[name]
		if property.XPreserveUnknownFields == nil || !*property.XPreserveUnknownFields {
			t.Errorf("adoption.plan.%s must preserve variable configuration: %#v", name, property)
		}
	}
	for _, name := range []string{"sourceImages", "targetImages"} {
		property := plan.Properties[name]
		if property.AdditionalProperties == nil || property.AdditionalProperties.Schema == nil ||
			property.AdditionalProperties.Schema.Type != "string" {
			t.Errorf("adoption.plan.%s must be a string map: %#v", name, property)
		}
	}
	for name, expectedKeys := range map[string][]string{
		"imageChanges":   {"component", "source", "target"},
		"bindings":       {"member", "node", "address", "storagePath", "northboundCID", "northboundSID", "southboundCID", "southboundSID"},
		"memberServices": {"member", "namespace", "name", "clusterIP", "uid", "type", "selector", "ports"},
	} {
		items := plan.Properties[name].Items.Schema
		if items == nil || len(items.Properties) != len(expectedKeys) {
			t.Errorf("adoption.plan.%s items = %#v", name, items)
			continue
		}
		for _, key := range expectedKeys {
			if _, ok := items.Properties[key]; !ok {
				t.Errorf("adoption.plan.%s items lacks production key %q", name, key)
			}
		}
	}
	resources := plan.Properties["resources"].Items.Schema
	if resources == nil {
		t.Fatal("adoption.plan.resources lacks item schema")
	}
	resourceKeys := []string{
		"action", "apiVersion", "kind", "namespace", "name", "uid",
		"sourceRelease", "controllerOwner", "managedWorkload", "selector", "podLabels", "changes", "desired",
	}
	if len(resources.Properties) != len(resourceKeys) {
		t.Errorf("adoption.plan.resources properties = %d, want %d", len(resources.Properties), len(resourceKeys))
	}
	for _, key := range resourceKeys {
		if _, ok := resources.Properties[key]; !ok {
			t.Errorf("adoption.plan.resources lacks production key %q", key)
		}
	}
	if !reflect.DeepEqual(*plan.Properties["create"].Items.Schema, *resources) {
		t.Error("adoption.plan.create items must share the resource schema")
	}
	if desired := resources.Properties["desired"]; desired.XPreserveUnknownFields == nil || !*desired.XPreserveUnknownFields {
		t.Errorf("adoption.plan.resources.desired must preserve rendered content: %#v", desired)
	}
	changes := resources.Properties["changes"].Items.Schema
	if changes == nil || len(changes.Properties) != 3 {
		t.Fatalf("adoption.plan.resources.changes items = %#v", changes)
	}
	for _, key := range []string{"source", "target"} {
		property := changes.Properties[key]
		if property.XPreserveUnknownFields == nil || !*property.XPreserveUnknownFields {
			t.Errorf("adoption.plan.resources.changes.%s must preserve variable values: %#v", key, property)
		}
	}
	policies := plan.Properties["restartPolicy"]
	for key, kind := range map[string]string{
		"sharedReplicas":      "integer",
		"dedicatedReplicas":   "integer",
		"restartMode":         "string",
		"sequence":            "string",
		"retainSharedRelease": "boolean",
	} {
		property, ok := policies.Properties[key]
		if !ok || property.Type != kind || property.Description == "" {
			t.Errorf("adoption.plan.restartPolicy.%s = %#v, want described %s", key, property, kind)
		}
	}
}

func enumMatches(schema apiextensionsv1.JSONSchemaProps, want ...string) bool {
	return slices.EqualFunc(schema.Enum, want, func(value apiextensionsv1.JSON, expected string) bool {
		return string(value.Raw) == `"`+expected+`"`
	})
}

func TestCRDStatusSchemasMatchTypes(t *testing.T) {
	installationCRD, installationData := loadCRD(t, "kubeovninstallations.operator.kubeovn.io.yaml")
	memberCRD, memberData := loadCRD(t, "ovncentralmembers.operator.kubeovn.io.yaml")

	installationVersion := installationCRD.Spec.Versions[0]
	status := installationVersion.Schema.OpenAPIV3Schema.Properties["status"]
	reconciliation, ok := status.Properties["reconciliation"]
	if !ok {
		t.Fatal("installation status schema lacks reconciliation")
	}
	required := map[string]bool{}
	for _, name := range reconciliation.Required {
		required[name] = true
	}
	for _, name := range []string{"installationUID", "namespace"} {
		if !required[name] {
			t.Errorf("reconciliation required list lacks %q: %v", name, reconciliation.Required)
		}
	}
	verifySchema(t, "status.reconciliation", reconciliation, reflect.TypeFor[ReconciliationStatus]())
	adoptionPending, ok := reconciliation.Properties["adoptionPending"]
	if !ok {
		t.Fatal("status.reconciliation schema lacks adoptionPending")
	}
	if adoptionPending.Type != "boolean" || adoptionPending.XPreserveUnknownFields != nil {
		t.Fatalf("status.reconciliation.adoptionPending must be a boolean: %#v", adoptionPending)
	}
	if required["adoptionPending"] {
		t.Fatal("status.reconciliation.adoptionPending must be optional")
	}
	adoptionPendingDescription := strings.ToLower(adoptionPending.Description)
	for _, want := range []string{"derived", "workflow checkpoint", "same status commit", "status.reconciliation.pending", "status.reconciliation.adoptionPending"} {
		if !strings.Contains(adoptionPendingDescription, strings.ToLower(want)) {
			t.Errorf("status.reconciliation.adoptionPending description lacks %q: %q", want, adoptionPending.Description)
		}
	}

	applied := reconciliation.Properties["applied"]
	config := applied.Properties["config"]
	if config.Type != "object" || config.XPreserveUnknownFields == nil || !*config.XPreserveUnknownFields {
		t.Fatalf("applied.config must preserve unknown lower-camel values: %#v", config)
	}
	for _, path := range []string{"inputs", "adoption", "lastAdoption"} {
		property := reconciliation.Properties[path]
		if property.XPreserveUnknownFields == nil || !*property.XPreserveUnknownFields {
			t.Errorf("status.reconciliation.%s must preserve variable content: %#v", path, property)
		}
	}
	for _, key := range []string{
		"node", "nodeUID", "address", "storageID", "storagePath",
		"nbCID", "nbSID", "sbCID", "sbSID", "startupIPs", "mode",
	} {
		if _, ok := applied.Properties["bindings"].Items.Schema.Properties[key]; !ok {
			t.Errorf("applied binding schema lacks %q", key)
		}
	}
	moveRef := reconciliation.Properties["moveRef"]
	if got := strings.Join(moveRef.Required, ","); got != "name,uid,digest" {
		t.Errorf("moveRef required = %q, want name,uid,digest", got)
	}
	adoptionStatus := status.Properties["adoption"]
	verifySchema(t, "status.adoption", adoptionStatus, reflect.TypeFor[AdoptionStatus]())
	planHash, ok := adoptionStatus.Properties["planHash"]
	if !ok {
		t.Fatal("status.adoption schema lacks planHash")
	}
	if planHash.Type != "string" || planHash.Format != "" || planHash.Pattern != "" || planHash.MinLength != nil {
		t.Fatalf("status.adoption.planHash must be an unconstrained string: %#v", planHash)
	}
	if !strings.Contains(planHash.Description, "status.reconciliation.adoption.plan") ||
		!strings.Contains(planHash.Description, "lastAdoption.plan") {
		t.Errorf("status.adoption.planHash description does not identify the plan location: %q", planHash.Description)
	}
	if !strings.Contains(planHash.Description, "invalid pre-transfer edit") {
		t.Errorf("status.adoption.planHash description does not explain pre-transfer invalid edit withholding: %q", planHash.Description)
	}
	for _, field := range []string{"adoption", "lastAdoption"} {
		property := reconciliation.Properties[field]
		if property.Type != "object" || property.XPreserveUnknownFields == nil || !*property.XPreserveUnknownFields {
			t.Errorf("status.reconciliation.%s must preserve structured dynamic state: %#v", field, property)
		}
		if !strings.Contains(property.Description, "plan") {
			t.Errorf("status.reconciliation.%s description does not describe the plan: %q", field, property.Description)
		}
	}
	plan := reconciliation.Properties["lastAdoption"].Properties["plan"]
	if !reflect.DeepEqual(plan, reconciliation.Properties["adoption"].Properties["plan"]) {
		t.Fatal("reconciliation adoption and lastAdoption plan schemas differ")
	}
	assertAdoptionPlanSchema(t, plan)
	for _, view := range []apiextensionsv1.JSONSchemaProps{reconciliation.Properties["adoption"], reconciliation.Properties["lastAdoption"]} {
		if !reflect.DeepEqual(view.Properties["configImport"].Properties["phase"].Enum, adoptionStatus.Properties["configImport"].Properties["phase"].Enum) ||
			!reflect.DeepEqual(view.Properties["lastCheckpoint"].Enum, adoptionStatus.Properties["lastCheckpoint"].Enum) {
			t.Error("internal adoption enums drift from public status.adoption")
		}
	}
	if !reflect.DeepEqual(reconciliation.Properties["bootstrap"].Properties["phase"].Enum, status.Properties["bootstrap"].Properties["phase"].Enum) ||
		!enumMatches(reconciliation.Properties["pending"].Properties["action"], "create", "update", "delete") {
		t.Error("reconciliation bootstrap or pending enum drift")
	}

	bootstrap := reconciliation.Properties["bootstrap"]
	if bootstrap.Type != "object" || bootstrap.XPreserveUnknownFields != nil {
		t.Fatalf("status.reconciliation.bootstrap must be a fixed object: %#v", bootstrap)
	}
	for key, kind := range map[string]string{
		"phase":           "string",
		"startedCentral0": "boolean",
		"startedCentral1": "boolean",
		"startedCentral2": "boolean",
	} {
		property, ok := bootstrap.Properties[key]
		if !ok || property.Type != kind || property.Description == "" {
			t.Errorf("bootstrap.%s = %#v, want described %s", key, property, kind)
		}
	}
	if len(bootstrap.Properties) != 4 {
		t.Errorf("bootstrap properties = %d, want 4: %#v", len(bootstrap.Properties), bootstrap.Properties)
	}

	progress := reconciliation.Properties["progress"]
	if progress.Type != "object" || progress.XPreserveUnknownFields != nil ||
		progress.AdditionalProperties == nil || progress.AdditionalProperties.Schema == nil {
		t.Fatalf("status.reconciliation.progress must be a typed map: %#v", progress)
	}
	progressRecord := *progress.AdditionalProperties.Schema
	for key, kind := range map[string]string{
		"signature":        "string",
		"elapsedNanos":     "integer",
		"active":           "boolean",
		"lastActiveTime":   "string",
		"lastProgressTime": "string",
	} {
		property, ok := progressRecord.Properties[key]
		if !ok || property.Type != kind || property.Description == "" {
			t.Errorf("progress value %s = %#v, want described %s", key, property, kind)
		}
	}
	if len(progressRecord.Properties) != 5 {
		t.Errorf("progress record properties = %d, want 5", len(progressRecord.Properties))
	}

	overrides := reconciliation.Properties["overrides"]
	if overrides.Type != "object" || overrides.XPreserveUnknownFields != nil ||
		overrides.AdditionalProperties == nil || overrides.AdditionalProperties.Schema == nil {
		t.Fatalf("status.reconciliation.overrides must be a typed map: %#v", overrides)
	}
	overrideRecord := *overrides.AdditionalProperties.Schema
	for _, key := range []string{"uid", "value", "pendingUID", "pendingValue"} {
		property, ok := overrideRecord.Properties[key]
		if !ok || property.Type != "string" || property.Description == "" {
			t.Errorf("override value %s = %#v, want described string", key, property)
		}
	}
	if len(overrideRecord.Properties) != 4 {
		t.Errorf("override record properties = %d, want 4", len(overrideRecord.Properties))
	}

	upgrade := reconciliation.Properties["upgrade"]
	if upgrade.Type != "object" || upgrade.XPreserveUnknownFields != nil {
		t.Fatalf("status.reconciliation.upgrade must be a fixed object: %#v", upgrade)
	}
	releaseConfig := upgrade.Properties["releaseConfig"]
	if releaseConfig.XPreserveUnknownFields == nil || !*releaseConfig.XPreserveUnknownFields {
		t.Fatalf("upgrade.releaseConfig must preserve dynamic configuration: %#v", releaseConfig)
	}
	if pin := upgrade.Properties["versionPin"]; pin.Type != "object" ||
		pin.AdditionalProperties == nil || pin.AdditionalProperties.Schema == nil ||
		pin.AdditionalProperties.Schema.Type != "string" {
		t.Fatalf("upgrade.versionPin must be a string map: %#v", pin)
	}
	completed := upgrade.Properties["completed"]
	if completed.Type != "object" || completed.XPreserveUnknownFields != nil ||
		len(completed.Properties) != 13 {
		t.Fatalf("upgrade.completed must describe the upgrade status snapshot: %#v", completed)
	}
	if checkpointStatus, ok := completed.Properties["checkpoint"]; !ok ||
		checkpointStatus.Type != "object" || len(checkpointStatus.Properties) != 5 {
		t.Fatalf("upgrade.completed.checkpoint = %#v", checkpointStatus)
	}

	memberStatus := memberCRD.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"]
	checkpoint, ok := memberStatus.Properties["replacementCheckpoint"]
	if !ok {
		t.Fatal("member status schema lacks replacementCheckpoint")
	}
	if got := strings.Join(checkpoint.Required, ","); got != "current" {
		t.Errorf("replacementCheckpoint required = %q, want current", got)
	}
	verifySchema(t, "status.replacementCheckpoint", checkpoint, reflect.TypeFor[ReplacementCheckpoint]())
	move := checkpoint.Properties["current"].Properties["move"]
	if move.Type != "object" || move.XPreserveUnknownFields != nil {
		t.Fatalf("replacementCheckpoint.current.move must be a fixed object: %#v", move)
	}
	if !reflect.DeepEqual(move, checkpoint.Properties["previous"].Properties["move"]) {
		t.Fatal("replacementCheckpoint current and previous move schemas differ")
	}
	for key, kind := range map[string]string{
		"slot":                  "string",
		"replacement":           "object",
		"targetAddress":         "string",
		"targetStorageId":       "string",
		"targetStoragePath":     "string",
		"joinNorthboundIndex":   "integer",
		"joinSouthboundIndex":   "integer",
		"retarget":              "object",
		"retiredNorthboundSids": "array",
		"retiredSouthboundSids": "array",
		"recoveryRequired":      "boolean",
		"recoveryMessage":       "string",
	} {
		property, ok := move.Properties[key]
		if !ok || property.Type != kind || property.Description == "" {
			t.Errorf("move.%s = %#v, want described %s", key, property, kind)
		}
	}
	if got := len(move.Properties); got != 12 {
		t.Errorf("move properties = %d, want 12", got)
	}
	replacement := move.Properties["replacement"]
	if got := len(replacement.Properties); got != 8 {
		t.Errorf("move.replacement properties = %d, want 8", got)
	}
	for _, key := range []string{"memberUid", "sourceNode", "targetNode", "targetNodeUid", "targetGeneration", "stage", "northbound", "southbound"} {
		if _, ok := replacement.Properties[key]; !ok {
			t.Errorf("move.replacement lacks production key %q", key)
		}
	}
	raftChange := replacement.Properties["northbound"]
	if raftChange.Type != "object" || len(raftChange.Properties) != 3 ||
		!reflect.DeepEqual(raftChange, replacement.Properties["southbound"]) {
		t.Errorf("move raft change schema = %#v", raftChange)
	}
	for _, key := range []string{"phase", "oldServerID", "newServerID"} {
		if _, ok := raftChange.Properties[key]; !ok {
			t.Errorf("move raft change lacks production key %q", key)
		}
	}
	retarget := move.Properties["retarget"]
	if got := len(retarget.Properties); got != 10 {
		t.Errorf("move.retarget properties = %d, want 10", got)
	}
	for _, key := range []string{
		"targetNode", "targetNodeUid", "targetAddress", "targetStorageId", "targetStoragePath",
		"targetGeneration", "nbPhase", "sbPhase", "nbSid", "sbSid",
	} {
		if _, ok := retarget.Properties[key]; !ok {
			t.Errorf("move.retarget lacks production key %q", key)
		}
	}
	publicMove := memberStatus.Properties["replacement"]
	publicRaft := publicMove.Properties["northbound"]
	if move.Properties["slot"].Pattern != "^central-[0-2]$" ||
		!reflect.DeepEqual(replacement.Properties["stage"].Enum, publicMove.Properties["stage"].Enum) ||
		!reflect.DeepEqual(raftChange.Properties["phase"].Enum, publicRaft.Properties["phase"].Enum) ||
		!reflect.DeepEqual(publicMove.Properties["southbound"].Properties["phase"].Enum, publicRaft.Properties["phase"].Enum) {
		t.Error("replacement move enums drift from public replacement schema")
	}
	if raftChange.Properties["oldServerID"].Format != "uuid" || raftChange.Properties["newServerID"].Format != "uuid" ||
		raftChange.Properties["oldServerID"].Format != publicRaft.Properties["oldServerID"].Format ||
		raftChange.Properties["newServerID"].Format != publicRaft.Properties["newServerID"].Format ||
		retarget.Properties["nbSid"].Format != "uuid" || retarget.Properties["sbSid"].Format != "uuid" ||
		move.Properties["retiredNorthboundSids"].Items.Schema.Format != "uuid" ||
		move.Properties["retiredSouthboundSids"].Items.Schema.Format != "uuid" ||
		!enumMatches(retarget.Properties["nbPhase"], "Pending", "Removing", "Removed") ||
		!enumMatches(retarget.Properties["sbPhase"], "Pending", "Removing", "Removed") {
		t.Error("move server ID format or retarget phase enum drift")
	}
	if _, ok := checkpoint.Properties["previous"]; !ok {
		t.Fatal("replacementCheckpoint schema lacks optional previous")
	}
	for _, field := range []string{"current", "previous"} {
		if got := strings.Join(checkpoint.Properties[field].Required, ","); got != "digest,move" {
			t.Errorf("replacementCheckpoint.%s required = %q, want digest,move", field, got)
		}
	}

	configSchema := installationVersion.Schema.OpenAPIV3Schema.Properties["spec"].Properties["config"]
	foundEscaped := false
	for _, rule := range configSchema.XValidations {
		if strings.Contains(rule.Rule, "oldSelf.__namespace__") && strings.Contains(rule.Rule, "self.__namespace__") {
			foundEscaped = true
		}
		if strings.Contains(rule.Rule, "oldSelf.namespace") || strings.Contains(rule.Rule, "self.namespace") {
			t.Errorf("spec.config rule uses unescaped CEL namespace keyword: %q", rule.Rule)
		}
	}
	if !foundEscaped {
		t.Fatal("spec.config namespace rule must use __namespace__ for Kubernetes 1.30.3")
	}

	rootValidations := installationVersion.Schema.OpenAPIV3Schema.XValidations
	if len(rootValidations) == 0 || !strings.Contains(rootValidations[0].Rule, "self.metadata.name == 'cluster'") {
		t.Fatalf("singleton validation lost: %#v", rootValidations)
	}
	memberRoot := memberCRD.Spec.Versions[0].Schema.OpenAPIV3Schema.XValidations
	if len(memberRoot) == 0 || !strings.Contains(memberRoot[0].Rule, "central-0") || !strings.Contains(memberRoot[0].Rule, "workloadRef") {
		t.Fatalf("member slot validation lost: %#v", memberRoot)
	}
	memberSpec := memberCRD.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	refRules := memberSpec.Properties["installationRef"].XValidations
	if len(refRules) == 0 || refRules[0].Rule != "self == oldSelf" {
		t.Fatalf("member installationRef immutability lost: %#v", refRules)
	}

	adoptionMode := installationVersion.Schema.OpenAPIV3Schema.Properties["spec"].
		Properties["adoption"].Properties["mode"]
	if !strings.Contains(adoptionMode.Description, "ValidatingAdmissionPolicy") {
		t.Errorf("adoption mode description does not describe native ValidatingAdmissionPolicy: %q", adoptionMode.Description)
	}
	if !strings.Contains(status.Description, "status.reconciliation") || !strings.Contains(strings.ToLower(status.Description), "not atomic") {
		t.Errorf("installation status description does not describe reconciliation status and non-atomic cross-resource writes: %q", status.Description)
	}
	if !strings.Contains(memberStatus.Description, "replacementCheckpoint") || !strings.Contains(strings.ToLower(memberStatus.Description), "not atomic") {
		t.Errorf("member status description does not describe checkpoint and non-atomic cross-resource writes: %q", memberStatus.Description)
	}
	if !strings.Contains(memberStatus.Description, "status.reconciliation.moveRef") || strings.Contains(memberStatus.Description, "Installation status.moveRef") {
		t.Errorf("member status description must reference status.reconciliation.moveRef: %q", memberStatus.Description)
	}

	for name, data := range map[string][]byte{
		"installation": installationData,
		"member":       memberData,
	} {
		text := strings.ToLower(string(data))
		for _, stale := range []string{"webhook", "journal", "preview configmap"} {
			if strings.Contains(text, stale) {
				t.Errorf("%s CRD still contains stale description text %q", name, stale)
			}
		}
	}
}

func TestReconciliationStatusAdoptionPendingJSON(t *testing.T) {
	status := &ReconciliationStatus{InstallationUID: "installation-uid", Namespace: "kube-ovn"}
	omitted := encodeTypedObject(t, status)
	if _, exists := omitted["adoptionPending"]; exists {
		t.Fatalf("false adoptionPending was marshaled: %#v", omitted)
	}
	status.AdoptionPending = true
	present := encodeTypedObject(t, status)
	if present["adoptionPending"] != true {
		t.Fatalf("true adoptionPending = %#v, want true", present["adoptionPending"])
	}
	data, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ReconciliationStatus
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal reconciliation status: %v", err)
	}
	if !decoded.AdoptionPending {
		t.Fatal("adoptionPending did not survive JSON round trip")
	}
	status.AdoptionPending = false
	data, err = json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "adoptionPending") {
		t.Fatalf("false adoptionPending was serialized: %s", data)
	}
}

func TestAdoptionViewAndMoveDigestSchemas(t *testing.T) {
	installationCRD, _ := loadCRD(t, "kubeovninstallations.operator.kubeovn.io.yaml")
	memberCRD, _ := loadCRD(t, "ovncentralmembers.operator.kubeovn.io.yaml")
	status := installationCRD.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"]
	reconciliation := status.Properties["reconciliation"]
	public := status.Properties["adoption"]
	publicImport := public.Properties["configImport"]
	publicTarget := public.Properties["sharedReplicasTarget"]
	publicCheckpoint := public.Properties["lastCheckpoint"]
	for _, name := range []string{"adoption", "lastAdoption"} {
		view := reconciliation.Properties[name]
		configImport := view.Properties["configImport"]
		if configImport.Type != publicImport.Type || len(configImport.Required) != 0 {
			t.Errorf("status.reconciliation.%s.configImport must be an optional object", name)
		}
		for key, want := range publicImport.Properties {
			if got, ok := configImport.Properties[key]; !ok || got.Type != want.Type || got.Format != want.Format {
				t.Errorf("status.reconciliation.%s.configImport.%s = %#v, want %#v", name, key, got, want)
			}
		}
		if _, ok := configImport.Properties["installationUID"]; ok {
			t.Errorf("status.reconciliation.%s.configImport declares installationUID", name)
		}
		if got := view.Properties["lastCheckpoint"]; got.Type != publicCheckpoint.Type {
			t.Errorf("status.reconciliation.%s.lastCheckpoint type = %q", name, got.Type)
		}
		if got := view.Properties["sharedReplicasTarget"]; got.Type != publicTarget.Type ||
			!reflect.DeepEqual(got.Minimum, publicTarget.Minimum) || !reflect.DeepEqual(got.Maximum, publicTarget.Maximum) {
			t.Errorf("status.reconciliation.%s.sharedReplicasTarget = %#v", name, got)
		}
	}
	active := reconciliation.Properties["adoption"]
	for key, kind := range map[string]string{
		"currentMember": "string", "scaleWriteStarted": "boolean",
		"pendingMetadataObject": "string", "pendingPodPatch": "string",
	} {
		if got := active.Properties[key]; got.Type != kind {
			t.Errorf("status.reconciliation.adoption.%s type = %q, want %q", key, got.Type, kind)
		}
	}
	if _, ok := public.Properties["scaleWriteStarted"]; ok {
		t.Error("status.adoption declares scaleWriteStarted")
	}
	checkpoint := memberCRD.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"].Properties["replacementCheckpoint"]
	for name, digest := range map[string]apiextensionsv1.JSONSchemaProps{
		"moveRef.digest":  reconciliation.Properties["moveRef"].Properties["digest"],
		"current.digest":  checkpoint.Properties["current"].Properties["digest"],
		"previous.digest": checkpoint.Properties["previous"].Properties["digest"],
	} {
		if digest.Type != "string" || digest.Pattern != "^[0-9a-f]{64}$" {
			t.Errorf("%s = %#v, want 64 lowercase hex digest pattern", name, digest)
		}
	}
}

func TestCRDSchemaPruningPreservesStatusState(t *testing.T) {
	installationCRD, _ := loadCRD(t, "kubeovninstallations.operator.kubeovn.io.yaml")
	memberCRD, _ := loadCRD(t, "ovncentralmembers.operator.kubeovn.io.yaml")
	for _, tc := range []struct {
		name   string
		crd    *apiextensionsv1.CustomResourceDefinition
		object map[string]any
	}{
		{
			name: "installation",
			crd:  installationCRD,
			object: func() map[string]any {
				obj := testInstallation()
				obj.Status.Reconciliation = testReconciliationStatus()
				return encodeTypedObject(t, obj)
			}(),
		},
		{
			name: "member",
			crd:  memberCRD,
			object: func() map[string]any {
				return encodeTypedObject(t, testMemberWithCheckpoint())
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := tc.crd.Spec.Versions[0].Schema.OpenAPIV3Schema
			internal := &apiextensions.JSONSchemaProps{}
			if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(raw, internal, nil); err != nil {
				t.Fatalf("convert schema: %v", err)
			}
			structural, err := schema.NewStructural(internal)
			if err != nil {
				t.Fatalf("build structural schema: %v", err)
			}
			expected := runtime.DeepCopyJSON(tc.object)
			pruning.Prune(tc.object, structural, true)
			if !equality.Semantic.DeepEqual(tc.object, expected) {
				t.Fatalf("CRD schema pruned status state:\n got=%#v\nwant=%#v", tc.object, expected)
			}
		})
	}
}

func structuralSchemaFor(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) *schema.Structural {
	t.Helper()
	raw := crd.Spec.Versions[0].Schema.OpenAPIV3Schema
	internal := &apiextensions.JSONSchemaProps{}
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(raw, internal, nil); err != nil {
		t.Fatalf("convert schema: %v", err)
	}
	structural, err := schema.NewStructural(internal)
	if err != nil {
		t.Fatalf("build structural schema: %v", err)
	}
	return structural
}

func testStructuredAdoptionPlanEmptyValues() map[string]any {
	return map[string]any{
		"schemaVersion":     int64(0),
		"installationUID":   "",
		"releaseName":       "",
		"releaseNamespace":  "",
		"helmRevision":      int64(0),
		"sourceHash":        "",
		"configHash":        "",
		"sourceVersion":     "",
		"targetVersion":     "",
		"versionChanged":    false,
		"sourceImageDigest": "",
		"targetImageDigest": "",
		"sourceImages":      map[string]any{},
		"targetImages":      map[string]any{},
		"imageChanges": []any{map[string]any{
			"component": "", "source": "", "target": "",
		}},
		"bindings": []any{map[string]any{
			"member": "", "node": "", "address": "", "storagePath": "",
			"northboundCID": "", "northboundSID": "", "southboundCID": "", "southboundSID": "",
		}},
		"resources": []any{map[string]any{
			"action": "", "apiVersion": "", "kind": "", "namespace": "", "name": "", "uid": "",
			"sourceRelease":   map[string]any{"name": "", "namespace": ""},
			"controllerOwner": map[string]any{"apiVersion": "", "kind": "", "name": ""},
			"managedWorkload": false,
			"selector":        map[string]any{},
			"podLabels":       map[string]any{},
			"changes":         []any{map[string]any{"path": "", "source": "", "target": ""}},
			"desired":         map[string]any{},
		}},
		"memberServices": []any{map[string]any{
			"member": "", "namespace": "", "name": "", "clusterIP": "", "uid": "", "type": "",
			"selector": map[string]any{}, "ports": "",
		}},
		"create":       []any{},
		"config":       map[string]any{},
		"driftSummary": "",
		"restartPolicy": map[string]any{
			"sharedReplicas": int64(0), "dedicatedReplicas": int64(0),
			"restartMode": "", "sequence": "", "retainSharedRelease": false,
		},
	}
}

func testEmptyReplacementMove() map[string]any {
	return map[string]any{
		"slot": "",
		"replacement": map[string]any{
			"memberUid":        "",
			"sourceNode":       "",
			"targetNode":       "",
			"targetNodeUid":    "",
			"targetGeneration": int64(0),
			"stage":            "",
			"northbound": map[string]any{
				"phase": "", "oldServerID": "", "newServerID": "",
			},
			"southbound": map[string]any{
				"phase": "", "oldServerID": "", "newServerID": "",
			},
		},
		"targetAddress":       "",
		"targetStorageId":     "",
		"targetStoragePath":   "",
		"joinNorthboundIndex": int64(0),
		"joinSouthboundIndex": int64(0),
		"retarget": map[string]any{
			"targetNode": "", "targetNodeUid": "", "targetAddress": "",
			"targetStorageId": "", "targetStoragePath": "", "targetGeneration": int64(0),
			"nbPhase": "", "sbPhase": "", "nbSid": "", "sbSid": "",
		},
		"retiredNorthboundSids": []any{},
		"retiredSouthboundSids": []any{},
		"recoveryRequired":      false,
		"recoveryMessage":       "",
	}
}

func TestNarrowedStatusSchemasPreserveEmptyValues(t *testing.T) {
	installationCRD, _ := loadCRD(t, "kubeovninstallations.operator.kubeovn.io.yaml")
	memberCRD, _ := loadCRD(t, "ovncentralmembers.operator.kubeovn.io.yaml")

	installation := map[string]any{
		"apiVersion": "operator.kubeovn.io/v1alpha1",
		"kind":       "KubeOVNInstallation",
		"metadata":   map[string]any{"name": "cluster"},
		"status": map[string]any{
			"reconciliation": map[string]any{
				"installationUID": "installation-uid",
				"namespace":       "kube-ovn",
				"bootstrap": map[string]any{
					"phase": "", "startedCentral0": false, "startedCentral1": false, "startedCentral2": false,
				},
				"progress": map[string]any{
					"central-migration": map[string]any{
						"signature": "", "elapsedNanos": int64(0), "active": false,
						"lastActiveTime": "", "lastProgressTime": "",
					},
					"rollout:Deployment/ovn-central1": map[string]any{
						"signature": "sig", "elapsedNanos": int64(5), "active": true,
						"lastActiveTime": "2025-01-01T00:00:00Z", "lastProgressTime": "2025-01-01T00:00:01Z",
					},
				},
				"overrides": map[string]any{
					"worker-01.example.org": map[string]any{
						"uid": "", "value": "", "pendingUID": "", "pendingValue": "",
					},
				},
				"upgrade": map[string]any{
					"releaseConfig": map[string]any{
						"central":   map[string]any{"replicas": int64(3)},
						"emptyText": "", "emptyList": []any{}, "emptyObject": map[string]any{},
					},
					"versionPin": map[string]any{"node-a": "", "node-b": "false"},
					"completed": map[string]any{
						"attemptId": "", "releaseProfileId": "", "fromVersion": "", "toVersion": "",
						"sourceImageDigest": "", "targetImageDigest": "", "phase": "",
						"checkpoint": map[string]any{
							"stage": "", "step": "", "state": "", "target": "", "observation": "",
						},
						"observedGeneration": int64(0), "startedTime": "", "completedTime": "",
						"reason": "", "message": "",
					},
				},
				"adoption": map[string]any{
					"dynamicSibling": map[string]any{"keep": true},
					"plan":           testStructuredAdoptionPlanEmptyValues(),
				},
			},
		},
	}
	expected := runtime.DeepCopyJSON(installation)
	pruning.Prune(installation, structuralSchemaFor(t, installationCRD), true)
	if !equality.Semantic.DeepEqual(installation, expected) {
		t.Fatalf("empty values or supported keys were pruned from Installation status:\n got=%#v\nwant=%#v", installation, expected)
	}

	member := map[string]any{
		"apiVersion": "operator.kubeovn.io/v1alpha1",
		"kind":       "OVNCentralMember",
		"metadata":   map[string]any{"name": "central-0"},
		"status": map[string]any{
			"replacementCheckpoint": map[string]any{
				"current":  map[string]any{"digest": "", "move": testEmptyReplacementMove()},
				"previous": map[string]any{"digest": "", "move": testEmptyReplacementMove()},
			},
		},
	}
	expected = runtime.DeepCopyJSON(member)
	pruning.Prune(member, structuralSchemaFor(t, memberCRD), true)
	if !equality.Semantic.DeepEqual(member, expected) {
		t.Fatalf("empty values or supported keys were pruned from Member status:\n got=%#v\nwant=%#v", member, expected)
	}
}

func TestNarrowedStatusTypedRoundTripPreservesKeys(t *testing.T) {
	rawInstallation := map[string]any{
		"installationUID": "installation-uid",
		"namespace":       "kube-ovn",
		"bootstrap": map[string]any{
			"phase": "", "startedCentral0": false, "startedCentral1": false, "startedCentral2": false,
		},
		"progress": map[string]any{
			"worker-01": map[string]any{
				"signature": "", "elapsedNanos": int64(0), "active": false,
				"lastActiveTime": "", "lastProgressTime": "",
			},
		},
		"overrides": map[string]any{
			"worker-01": map[string]any{"uid": "", "value": "", "pendingUID": "", "pendingValue": ""},
		},
		"upgrade": map[string]any{
			"releaseConfig": map[string]any{},
			"versionPin":    map[string]any{"node-a": ""},
			"completed": map[string]any{
				"attemptId": "", "releaseProfileId": "", "fromVersion": "", "toVersion": "",
				"sourceImageDigest": "", "targetImageDigest": "", "phase": "",
				"checkpoint": map[string]any{
					"stage": "", "step": "", "state": "", "target": "", "observation": "",
				},
				"observedGeneration": int64(0), "reason": "", "message": "",
			},
		},
		"adoption": map[string]any{
			"dynamicSibling": map[string]any{"keep": true},
			"plan":           testStructuredAdoptionPlanEmptyValues(),
		},
	}
	encoded, err := json.Marshal(rawInstallation)
	if err != nil {
		t.Fatal(err)
	}
	var status ReconciliationStatus
	if err := json.Unmarshal(encoded, &status); err != nil {
		t.Fatalf("unmarshal reconciliation status: %v", err)
	}
	roundTrip := encodeTypedObject(t, &status)
	if !equality.Semantic.DeepEqual(roundTrip, rawInstallation) {
		t.Fatalf("typed reconciliation round trip changed keys or empty values:\n got=%#v\nwant=%#v", roundTrip, rawInstallation)
	}

	rawCheckpoint := map[string]any{
		"current":  map[string]any{"digest": "", "move": testEmptyReplacementMove()},
		"previous": map[string]any{"digest": "", "move": testEmptyReplacementMove()},
	}
	encoded, err = json.Marshal(rawCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint ReplacementCheckpoint
	if err := json.Unmarshal(encoded, &checkpoint); err != nil {
		t.Fatalf("unmarshal replacement checkpoint: %v", err)
	}
	if got := encodeTypedObject(t, &checkpoint); !equality.Semantic.DeepEqual(got, rawCheckpoint) {
		t.Fatalf("typed checkpoint round trip changed keys or empty values:\n got=%#v\nwant=%#v", got, rawCheckpoint)
	}
}

func TestNarrowedStatusSchemasPruneUnknownFields(t *testing.T) {
	installationCRD, _ := loadCRD(t, "kubeovninstallations.operator.kubeovn.io.yaml")
	memberCRD, _ := loadCRD(t, "ovncentralmembers.operator.kubeovn.io.yaml")

	installation := map[string]any{
		"apiVersion": "operator.kubeovn.io/v1alpha1",
		"kind":       "KubeOVNInstallation",
		"metadata":   map[string]any{"name": "cluster"},
		"status": map[string]any{
			"reconciliation": map[string]any{
				"installationUID": "installation-uid",
				"namespace":       "kube-ovn",
				"inputs":          map[string]any{"dynamicKey": "keep"},
				"applied": map[string]any{
					"config": map[string]any{"dynamicKey": "keep"},
				},
				"bootstrap": map[string]any{"phase": "Completed", "unknown": true},
				"progress": map[string]any{
					"central-migration": map[string]any{"signature": "sig", "unknown": true},
				},
				"overrides": map[string]any{
					"node-a": map[string]any{"uid": "node-a-uid", "value": "eth1", "unknown": true},
				},
				"upgrade": map[string]any{
					"releaseConfig": map[string]any{"dynamicKey": "keep"},
					"versionPin":    map[string]any{"node-a": ""},
					"unknown":       true,
				},
				"adoption": map[string]any{
					"dynamicSibling": map[string]any{"keep": true},
					"plan": map[string]any{
						"schemaVersion": int64(1),
						"unknownPlan":   true,
						"config":        map[string]any{"dynamicKey": "keep"},
						"resources": []any{map[string]any{
							"action":  "update",
							"unknown": true,
							"desired": map[string]any{"dynamicKey": "keep"},
							"changes": []any{map[string]any{
								"path":   "spec.replicas",
								"source": map[string]any{"dynamicKey": "keep"},
								"target": int64(3),
							}},
						}},
					},
				},
				"lastAdoption": map[string]any{
					"plan": map[string]any{"schemaVersion": int64(1), "unknownPlan": true},
				},
			},
		},
	}
	pruning.Prune(installation, structuralSchemaFor(t, installationCRD), true)
	reconciliation := installation["status"].(map[string]any)["reconciliation"].(map[string]any)
	if _, exists := reconciliation["bootstrap"].(map[string]any)["unknown"]; exists {
		t.Fatal("bootstrap unknown key was not pruned")
	}
	if reconciliation["bootstrap"].(map[string]any)["phase"] != "Completed" {
		t.Fatal("bootstrap known key was pruned")
	}
	if _, exists := reconciliation["progress"].(map[string]any)["central-migration"].(map[string]any)["unknown"]; exists {
		t.Fatal("progress unknown value key was not pruned")
	}
	if _, exists := reconciliation["overrides"].(map[string]any)["node-a"].(map[string]any)["unknown"]; exists {
		t.Fatal("override unknown key was not pruned")
	}
	upgrade := reconciliation["upgrade"].(map[string]any)
	if _, exists := upgrade["unknown"]; exists {
		t.Fatal("upgrade unknown key was not pruned")
	}
	if upgrade["releaseConfig"].(map[string]any)["dynamicKey"] != "keep" {
		t.Fatal("upgrade.releaseConfig dynamic value was pruned")
	}
	if reconciliation["inputs"].(map[string]any)["dynamicKey"] != "keep" {
		t.Fatal("inputs dynamic value was pruned")
	}
	appliedConfig := reconciliation["applied"].(map[string]any)["config"].(map[string]any)
	if appliedConfig["dynamicKey"] != "keep" {
		t.Fatal("applied.config dynamic value was pruned")
	}
	adoption := reconciliation["adoption"].(map[string]any)
	if adoption["dynamicSibling"].(map[string]any)["keep"] != true {
		t.Fatal("adoption dynamic sibling was pruned")
	}
	plan := adoption["plan"].(map[string]any)
	if _, exists := plan["unknownPlan"]; exists {
		t.Fatal("adoption.plan unknown key was not pruned")
	}
	if plan["config"].(map[string]any)["dynamicKey"] != "keep" {
		t.Fatal("adoption.plan.config dynamic value was pruned")
	}
	resource := plan["resources"].([]any)[0].(map[string]any)
	if _, exists := resource["unknown"]; exists {
		t.Fatal("adoption.plan resource unknown key was not pruned")
	}
	if resource["desired"].(map[string]any)["dynamicKey"] != "keep" {
		t.Fatal("adoption.plan resource desired dynamic value was pruned")
	}
	change := resource["changes"].([]any)[0].(map[string]any)
	if change["source"].(map[string]any)["dynamicKey"] != "keep" {
		t.Fatal("adoption.plan change source dynamic value was pruned")
	}
	lastPlan := reconciliation["lastAdoption"].(map[string]any)["plan"].(map[string]any)
	if _, exists := lastPlan["unknownPlan"]; exists {
		t.Fatal("lastAdoption.plan unknown key was not pruned")
	}

	member := map[string]any{
		"apiVersion": "operator.kubeovn.io/v1alpha1",
		"kind":       "OVNCentralMember",
		"metadata":   map[string]any{"name": "central-0"},
		"status": map[string]any{
			"replacementCheckpoint": map[string]any{
				"current": map[string]any{
					"digest": "digest",
					"move": map[string]any{
						"slot":    "central-0",
						"unknown": true,
						"replacement": map[string]any{
							"sourceNode": "node-a",
							"unknown":    true,
							"northbound": map[string]any{
								"phase":   "Pending",
								"unknown": true,
							},
						},
						"retarget": map[string]any{"targetNode": "node-c", "unknown": true},
					},
				},
			},
		},
	}
	pruning.Prune(member, structuralSchemaFor(t, memberCRD), true)
	move := member["status"].(map[string]any)["replacementCheckpoint"].(map[string]any)["current"].(map[string]any)["move"].(map[string]any)
	if move["slot"] != "central-0" {
		t.Fatal("move.slot was pruned")
	}
	for _, key := range []string{"unknown"} {
		if _, exists := move[key]; exists {
			t.Fatalf("move.%s was not pruned", key)
		}
	}
	if _, exists := move["replacement"].(map[string]any)["unknown"]; exists {
		t.Fatal("move.replacement unknown key was not pruned")
	}
	if move["replacement"].(map[string]any)["sourceNode"] != "node-a" {
		t.Fatal("move.replacement.sourceNode was pruned")
	}
	if _, exists := move["replacement"].(map[string]any)["northbound"].(map[string]any)["unknown"]; exists {
		t.Fatal("move raft unknown key was not pruned")
	}
	if _, exists := move["retarget"].(map[string]any)["unknown"]; exists {
		t.Fatal("move.retarget unknown key was not pruned")
	}
	if move["retarget"].(map[string]any)["targetNode"] != "node-c" {
		t.Fatal("move.retarget.targetNode was pruned")
	}
}

func encodeTypedObject(t *testing.T, value any) map[string]any {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}
