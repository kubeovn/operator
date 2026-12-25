package v1alpha1

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kjson "k8s.io/apimachinery/pkg/runtime/serializer/json"
	"k8s.io/apimachinery/pkg/types"
)

func testInstallationStatus() KubeOVNInstallationStatus {
	now := metav1.NewTime(time.Unix(1766400000, 0).UTC())
	return KubeOVNInstallationStatus{
		ObservedGeneration:      ptr(int64(2)),
		OperatorVersion:         ptr("1.0.0"),
		DesiredVersion:          ptr("1.16.0"),
		DesiredTemplateRevision: ptr("rev-2"),
		CurrentVersion:          ptr("1.15.0"),
		AppliedRevision:         ptr(int64(1)),
		TemplateRevision:        ptr("rev-1"),
		ImageDigest:             ptr("sha256:" + strings.Repeat("a", 64)),
		Bootstrap: &BootstrapStatus{
			AttemptID:           ptr("attempt-1"),
			ReleaseProfileID:    ptr("profile-1"),
			InputHash:           ptr(strings.Repeat("b", 64)),
			Phase:               ptr(BootstrapPhaseApplying),
			OperandWriteStarted: ptr(false),
			LastCheckpoint:      ptr("PlacementRecorded"),
			Reason:              ptr("Applying"),
			Message:             ptr("waiting for components"),
		},
		AppliedConfigHash: ptr(strings.Repeat("c", 64)),
		Adoption: &AdoptionStatus{
			ConfigImport: &AdoptionConfigImportStatus{
				Phase:        AdoptionConfigImportPhaseSucceeded,
				HelmRevision: ptr(int64(7)),
				SourceHash:   ptr(strings.Repeat("d", 64)),
				ConfigHash:   ptr(strings.Repeat("e", 64)),
			},
			Phase:                ptr(AdoptionPhaseApplyingComponents),
			PlanRef:              &AdoptionPlanReference{Namespace: "kube-system", Name: "adoption-plan", UID: types.UID("plan-uid")},
			TargetVersion:        ptr("1.16.0"),
			SourceImageDigest:    ptr("sha256:" + strings.Repeat("1", 64)),
			TargetImageDigest:    ptr("sha256:" + strings.Repeat("2", 64)),
			ObservedGeneration:   ptr(int64(2)),
			Reason:               ptr("Ready"),
			LastCheckpoint:       ptr(AdoptionCheckpointComponentsReady),
			SharedReplicasTarget: ptr(int32(0)),
			CurrentMember:        ptr("central-0"),
			CompletedMembers:     []string{"central-0"},
			DetectedVersion:      ptr("1.15.0"),
			DriftSummary:         ptr("none"),
			Message:              ptr("migrating central"),
		},
		Central: &CentralStatus{
			Replicas:                 ptr(int32(3)),
			Mode:                     ptr(CentralStatusModeCluster),
			Layout:                   ptr(CentralLayoutPerMember),
			TopologyRevision:         ptr(int64(1)),
			NodeIPs:                  []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"},
			NorthboundLeader:         ptr("ovn-central1-0"),
			SouthboundLeader:         ptr("ovn-central1-0"),
			NorthboundHealthyMembers: ptr(int32(3)),
			SouthboundHealthyMembers: ptr(int32(0)),
		},
		TLS: &TLSStatus{EffectiveEnabled: ptr(false), NotAfterTime: &now, LastRotationTime: &now},
		Upgrade: &UpgradeStatus{
			AttemptID:          ptr("upgrade-1"),
			ReleaseProfileID:   ptr("profile-2"),
			FromVersion:        ptr("1.15.0"),
			ToVersion:          ptr("1.16.0"),
			SourceImageDigest:  ptr("sha256:" + strings.Repeat("3", 64)),
			TargetImageDigest:  ptr("sha256:" + strings.Repeat("4", 64)),
			Phase:              ptr(UpgradePhaseApplyingComponents),
			Checkpoint:         &UpgradeCheckpoint{Stage: UpgradeStageApplyingComponents, Step: "controller", State: UpgradeCheckpointStatePending, Target: ptr("kube-ovn-controller"), Observation: ptr("observed")},
			ObservedGeneration: ptr(int64(2)),
			StartedTime:        &now,
			CompletedTime:      &now,
			Reason:             ptr("Progressing"),
			Message:            ptr("rolling out controller"),
		},
		Components: []ComponentStatus{{
			Name:              "ovs-ovn",
			Kind:              WorkloadKindDaemonSet,
			Desired:           3,
			Updated:           3,
			Ready:             0,
			ManualUpdateNodes: []string{},
			LastProgressTime:  &now,
			Hung:              ptr(false),
		}},
		Conditions: []metav1.Condition{{
			Type:               "Available",
			Status:             metav1.ConditionFalse,
			ObservedGeneration: 2,
			LastTransitionTime: now,
			Reason:             "ComponentsNotReady",
			Message:            "ovs-ovn is not ready",
		}},
		Uninstall: &UninstallStatus{
			Phase:             ptr(UninstallPhasePending),
			Reason:            ptr("Deleting"),
			Message:           ptr("cleanup pending"),
			BlockingResources: nil,
		},
	}
}

func testInstallation() *KubeOVNInstallation {
	now := metav1.NewTime(time.Unix(1766400000, 0).UTC())
	return &KubeOVNInstallation{
		TypeMeta: metav1.TypeMeta{APIVersion: SchemeGroupVersion.String(), Kind: "KubeOVNInstallation"},
		ObjectMeta: metav1.ObjectMeta{
			Name:              InstallationName,
			UID:               types.UID("installation-uid"),
			Generation:        2,
			CreationTimestamp: now,
			Labels:            map[string]string{"environment": "test"},
		},
		Spec: KubeOVNInstallationSpec{
			ManagementState:               ptr(ManagementStateManaged),
			RolloutProgressTimeoutSeconds: ptr(int32(0)),
			Adoption:                      &AdoptionSpec{Mode: ptr(AdoptionModeDisabled)},
			Config:                        fullConfig(),
			Upgrade:                       &UpgradeSpec{Paused: ptr(false)},
		},
		Status: testInstallationStatus(),
	}
}

func testMember() *OVNCentralMember {
	now := metav1.NewTime(time.Unix(1766400100, 0).UTC())
	return &OVNCentralMember{
		TypeMeta: metav1.TypeMeta{APIVersion: SchemeGroupVersion.String(), Kind: "OVNCentralMember"},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "central-0",
			UID:               types.UID("member-uid"),
			Generation:        4,
			CreationTimestamp: now,
		},
		Spec: OVNCentralMemberSpec{
			InstallationRef: InstallationReference{Name: InstallationName, UID: types.UID("installation-uid")},
			NodeName:        "node-a",
		},
		Status: OVNCentralMemberStatus{
			ObservedGeneration: ptr(int64(4)),
			Phase:              ptr(MemberPhaseReplacing),
			CurrentNode:        ptr("node-a"),
			CurrentNodeUID:     ptr(types.UID("node-a-uid")),
			Address:            ptr("10.0.0.11"),
			Storage:            &MemberStorageStatus{Type: MemberStorageTypeHostPath, Path: "/var/lib/ovn"},
			TopologyRevision:   ptr(int64(2)),
			Replacement: &ReplacementStatus{
				SourceNode:       "node-a",
				TargetNode:       "node-b",
				TargetNodeUID:    ptr(types.UID("node-b-uid")),
				TargetGeneration: 4,
				Stage:            ReplacementStageJoiningNewMember,
				Northbound: ReplacementDatabaseStatus{
					Phase:       ReplacementDatabasePhaseCatchingUp,
					OldServerID: ptr("old-nb-sid"),
					NewServerID: ptr("new-nb-sid"),
				},
				Southbound: ReplacementDatabaseStatus{
					Phase:       ReplacementDatabasePhasePending,
					OldServerID: ptr("old-sb-sid"),
					NewServerID: ptr("new-sb-sid"),
				},
			},
			WorkloadRef: &WorkloadReference{Name: "ovn-central1", UID: types.UID("deployment-uid")},
			Northbound: &DatabaseStatus{
				ClusterID: "nb-cluster-id",
				ServerID:  "nb-server-id",
				Role:      DatabaseRoleFollower,
				Connected: false,
			},
			Southbound: &DatabaseStatus{
				ClusterID: "sb-cluster-id",
				ServerID:  "sb-server-id",
				Role:      DatabaseRoleLeader,
				Connected: true,
			},
			Conditions: []metav1.Condition{{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				ObservedGeneration: 4,
				LastTransitionTime: now,
				Reason:             "Replacing",
				Message:            "member is catching up",
			}},
		},
	}
}

func marshalMap(t *testing.T, value any) map[string]any {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %T: %v", value, err)
	}
	if bytes.Contains(data, []byte(":null")) {
		t.Fatalf("marshaled %T contains null fields: %s", value, data)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal %T: %v", value, err)
	}
	return raw
}

func TestKubeOVNInstallationJSONRoundTrip(t *testing.T) {
	original := testInstallation()
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal installation: %v", err)
	}
	if bytes.Contains(data, []byte(":null")) {
		t.Fatalf("installation JSON contains null fields: %s", data)
	}

	raw := marshalMap(t, original)
	spec := raw["spec"].(map[string]any)
	if value, ok := spec["rolloutProgressTimeoutSeconds"].(float64); !ok || value != 0 {
		t.Fatalf("explicit zero rolloutProgressTimeoutSeconds was lost: %#v", spec["rolloutProgressTimeoutSeconds"])
	}
	upgrade := spec["upgrade"].(map[string]any)
	if paused, ok := upgrade["paused"].(bool); !ok || paused {
		t.Fatalf("explicit false upgrade.paused was lost: %#v", upgrade["paused"])
	}
	status := raw["status"].(map[string]any)
	tls := status["tls"].(map[string]any)
	if enabled, ok := tls["effectiveEnabled"].(bool); !ok || enabled {
		t.Fatalf("explicit false tls.effectiveEnabled was lost: %#v", tls["effectiveEnabled"])
	}
	component := status["components"].([]any)[0].(map[string]any)
	if nodes, ok := component["manualUpdateNodes"].([]any); !ok || len(nodes) != 0 {
		t.Fatalf("explicit empty manualUpdateNodes was lost: %#v", component["manualUpdateNodes"])
	}

	var decoded KubeOVNInstallation
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal installation: %v", err)
	}
	if !equality.Semantic.DeepEqual(original, &decoded) {
		t.Fatalf("installation changed across JSON round trip\nwant spec=%#v\n got spec=%#v", original.Spec, decoded.Spec)
	}
	if decoded.Status.Components[0].ManualUpdateNodes == nil || len(decoded.Status.Components[0].ManualUpdateNodes) != 0 {
		t.Fatal("explicit empty list decoded as nil")
	}
	if decoded.Status.Uninstall.BlockingResources != nil {
		t.Fatal("omitted nil list decoded as a non-nil list")
	}
}

func TestOVNCentralMemberJSONRoundTrip(t *testing.T) {
	original := testMember()
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal member: %v", err)
	}
	if bytes.Contains(data, []byte(":null")) {
		t.Fatalf("member JSON contains null fields: %s", data)
	}

	raw := marshalMap(t, original)
	status := raw["status"].(map[string]any)
	northbound := status["northbound"].(map[string]any)
	if connected, ok := northbound["connected"].(bool); !ok || connected {
		t.Fatalf("required false connected was lost: %#v", northbound["connected"])
	}
	replacement := status["replacement"].(map[string]any)
	if uid, ok := replacement["targetNodeUid"]; !ok || uid != "node-b-uid" {
		t.Fatalf("targetNodeUid was lost: %#v", uid)
	}

	var decoded OVNCentralMember
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal member: %v", err)
	}
	if !equality.Semantic.DeepEqual(original, &decoded) {
		t.Fatalf("member changed across JSON round trip\nwant spec=%#v\n got spec=%#v", original.Spec, decoded.Spec)
	}
}

func TestNilAndEmptyListsRemainDistinct(t *testing.T) {
	type listCase struct {
		name      string
		empty     any
		nilValue  any
		key       string
		unmarshal func([]byte) bool
	}
	cases := []listCase{
		{
			name:     "image pull secrets",
			empty:    ImageConfig{PullSecrets: []string{}},
			nilValue: ImageConfig{},
			key:      "pullSecrets",
			unmarshal: func(data []byte) bool {
				var value ImageConfig
				return json.Unmarshal(data, &value) == nil && value.PullSecrets != nil && len(value.PullSecrets) == 0
			},
		},
		{
			name:     "installation status lists",
			empty:    KubeOVNInstallationStatus{Components: []ComponentStatus{}, Conditions: []metav1.Condition{}},
			nilValue: KubeOVNInstallationStatus{},
			key:      "conditions",
			unmarshal: func(data []byte) bool {
				var value KubeOVNInstallationStatus
				return json.Unmarshal(data, &value) == nil && value.Components != nil && value.Conditions != nil
			},
		},
		{
			name:     "member conditions",
			empty:    OVNCentralMemberStatus{Conditions: []metav1.Condition{}},
			nilValue: OVNCentralMemberStatus{},
			key:      "conditions",
			unmarshal: func(data []byte) bool {
				var value OVNCentralMemberStatus
				return json.Unmarshal(data, &value) == nil && value.Conditions != nil
			},
		},
		{
			name:     "installation list items",
			empty:    KubeOVNInstallationList{Items: []KubeOVNInstallation{}},
			nilValue: KubeOVNInstallationList{},
			key:      "items",
			unmarshal: func(data []byte) bool {
				var value KubeOVNInstallationList
				return json.Unmarshal(data, &value) == nil && value.Items != nil && len(value.Items) == 0
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := marshalMap(t, tc.empty)
			if _, exists := raw[tc.key]; !exists {
				t.Fatalf("explicit empty %q was omitted", tc.key)
			}
			data, _ := json.Marshal(tc.empty)
			if !tc.unmarshal(data) {
				t.Fatalf("empty %q did not decode as a non-nil empty list", tc.key)
			}

			nilRaw := marshalMap(t, tc.nilValue)
			if _, exists := nilRaw[tc.key]; exists {
				t.Fatalf("nil %q must be omitted, got %#v", tc.key, nilRaw[tc.key])
			}
		})
	}
}

func TestZeroValueJSONContainsNoNulls(t *testing.T) {
	for _, value := range []any{
		KubeOVNInstallation{},
		&KubeOVNInstallation{},
		KubeOVNInstallationSpec{},
		KubeOVNInstallationStatus{},
		KubeOVNInstallationList{},
		OVNCentralMember{},
		&OVNCentralMember{},
		OVNCentralMemberStatus{},
		OVNCentralMemberList{},
		Config{},
	} {
		_ = marshalMap(t, value)
	}
}

func TestOptionalScalarPresence(t *testing.T) {
	raw := marshalMap(t, &KubeOVNInstallationSpec{
		RolloutProgressTimeoutSeconds: ptr(int32(0)),
		Upgrade:                       &UpgradeSpec{Paused: ptr(false)},
	})
	if value, ok := raw["rolloutProgressTimeoutSeconds"].(float64); !ok || value != 0 {
		t.Fatalf("rolloutProgressTimeoutSeconds = %#v, want explicit 0", raw["rolloutProgressTimeoutSeconds"])
	}
	upgrade := raw["upgrade"].(map[string]any)
	if paused, ok := upgrade["paused"].(bool); !ok || paused {
		t.Fatalf("upgrade.paused = %#v, want explicit false", upgrade["paused"])
	}
	if _, exists := raw["adoption"]; exists {
		t.Fatalf("nil adoption was serialized: %#v", raw["adoption"])
	}

	status := marshalMap(t, &KubeOVNInstallationStatus{ObservedGeneration: ptr(int64(0))})
	if value, ok := status["observedGeneration"].(float64); !ok || value != 0 {
		t.Fatalf("observedGeneration = %#v, want explicit 0", status["observedGeneration"])
	}

	component := marshalMap(t, &ComponentStatus{Name: "controller", Kind: WorkloadKindDeployment})
	for _, field := range []string{"desired", "updated", "ready"} {
		if value, ok := component[field].(float64); !ok || value != 0 {
			t.Fatalf("%s = %#v, want required 0", field, component[field])
		}
	}
}

func TestDeepCopyIsolation(t *testing.T) {
	original := testInstallation()
	copied := original.DeepCopy()
	if !equality.Semantic.DeepEqual(original, copied) {
		t.Fatal("DeepCopy differs from original")
	}
	if copied.Status.Components[0].ManualUpdateNodes == nil || len(copied.Status.Components[0].ManualUpdateNodes) != 0 {
		t.Fatal("DeepCopy collapsed an explicit empty list into nil")
	}
	if copied.Status.Uninstall.BlockingResources != nil {
		t.Fatal("DeepCopy turned a nil list into a non-nil list")
	}

	*original.Spec.Upgrade.Paused = true
	original.Spec.Config.Global.NodeSelector["zone"] = "changed"
	*original.Spec.Config.Image.Repositories.KubeOVN = "changed"
	*original.Spec.Config.Controller.Resources.Requests.CPU = resource.MustParse("1")
	original.Spec.Config.Controller.Tolerations[0].Key = "changed"
	original.Spec.Config.Controller.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values[0] = "changed"
	original.Status.Central.NodeIPs[0] = "changed"
	original.Status.Conditions[0].Message = "changed"

	if *copied.Spec.Upgrade.Paused {
		t.Fatal("copy shares upgrade.paused pointer")
	}
	if _, exists := copied.Spec.Config.Global.NodeSelector["zone"]; exists {
		t.Fatal("copy shares nodeSelector map")
	}
	if *copied.Spec.Config.Image.Repositories.KubeOVN != "kube-ovn" {
		t.Fatal("copy shares repository string pointer")
	}
	if copied.Spec.Config.Controller.Resources.Requests.CPU.String() != "250m" {
		t.Fatal("copy shares resource requests map")
	}
	if copied.Spec.Config.Controller.Tolerations[0].Key != "control-plane" {
		t.Fatal("copy shares tolerations slice")
	}
	if copied.Spec.Config.Controller.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values[0] != "zone-a" {
		t.Fatal("copy shares affinity graph")
	}
	if copied.Status.Central.NodeIPs[0] != "10.0.0.1" {
		t.Fatal("copy shares status slice")
	}
	if copied.Status.Conditions[0].Message != "ovs-ovn is not ready" {
		t.Fatal("copy shares conditions slice")
	}

	objectCopy, ok := original.DeepCopyObject().(*KubeOVNInstallation)
	if !ok || objectCopy == original {
		t.Fatal("DeepCopyObject did not return a distinct KubeOVNInstallation")
	}
	if !equality.Semantic.DeepEqual(original, objectCopy) {
		t.Fatal("DeepCopyObject content differs from original")
	}

	member := testMember()
	memberCopy := member.DeepCopy()
	*member.Status.CurrentNode = "changed"
	*member.Status.Replacement.TargetNodeUID = types.UID("changed")
	member.Status.Northbound.ServerID = "changed"
	member.Status.Conditions[0].Message = "changed"
	if *memberCopy.Status.CurrentNode != "node-a" || *memberCopy.Status.Replacement.TargetNodeUID != "node-b-uid" {
		t.Fatal("member DeepCopy shares scalar pointers")
	}
	if memberCopy.Status.Northbound.ServerID != "nb-server-id" || memberCopy.Status.Conditions[0].Message != "member is catching up" {
		t.Fatal("member DeepCopy shares nested status")
	}
}

func TestSchemeRegistrationAndRuntimeDecode(t *testing.T) {
	if GroupVersion != SchemeGroupVersion {
		t.Fatalf("GroupVersion = %v, want %v", GroupVersion, SchemeGroupVersion)
	}
	if got := Kind("KubeOVNInstallation"); got != SchemeGroupVersion.WithKind("KubeOVNInstallation").GroupKind() {
		t.Fatalf("Kind returned %v", got)
	}
	if got := Resource("ovncentralmembers"); got != SchemeGroupVersion.WithResource("ovncentralmembers").GroupResource() {
		t.Fatalf("Resource returned %v", got)
	}

	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	objects := []struct {
		kind string
		obj  runtime.Object
	}{
		{kind: "KubeOVNInstallation", obj: &KubeOVNInstallation{}},
		{kind: "KubeOVNInstallationList", obj: &KubeOVNInstallationList{}},
		{kind: "OVNCentralMember", obj: &OVNCentralMember{}},
		{kind: "OVNCentralMemberList", obj: &OVNCentralMemberList{}},
	}
	for _, tc := range objects {
		expected := SchemeGroupVersion.WithKind(tc.kind)
		kinds, _, err := scheme.ObjectKinds(tc.obj)
		if err != nil {
			t.Fatalf("ObjectKinds(%s): %v", tc.kind, err)
		}
		if len(kinds) != 1 || kinds[0] != expected {
			t.Fatalf("ObjectKinds(%s) = %v, want [%v]", tc.kind, kinds, expected)
		}
		fresh, err := scheme.New(expected)
		if err != nil {
			t.Fatalf("Scheme.New(%s): %v", tc.kind, err)
		}
		if reflect.TypeOf(fresh) != reflect.TypeOf(tc.obj) {
			t.Fatalf("Scheme.New(%s) returned %T", tc.kind, fresh)
		}
	}

	serializer := kjson.NewSerializerWithOptions(kjson.DefaultMetaFactory, scheme, scheme, kjson.SerializerOptions{})
	for _, original := range []runtime.Object{testInstallation(), testMember()} {
		data, err := json.Marshal(original)
		if err != nil {
			t.Fatalf("marshal %T: %v", original, err)
		}
		decoded, gvk, err := serializer.Decode(data, nil, nil)
		if err != nil {
			t.Fatalf("runtime decode %T: %v", original, err)
		}
		if gvk == nil || *gvk != original.GetObjectKind().GroupVersionKind() {
			t.Fatalf("decoded GVK = %v, want %v", gvk, original.GetObjectKind().GroupVersionKind())
		}
		if !equality.Semantic.DeepEqual(original, decoded) {
			t.Fatalf("runtime round trip changed %T", original)
		}
	}
}
