package adoption

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestPrepareRejectsHelmSourceDriftBeforeTakeover(t *testing.T) {
	for _, tc := range []struct {
		name       string
		want       string
		mutateLive func(*testing.T, *adoptionFixture)
		mutate     func(*testing.T, *helmimport.Source)
		failImport bool
	}{
		{
			name: "release revision and evidence hash",
			want: "revision changed",
			mutate: func(_ *testing.T, source *helmimport.Source) {
				source.Revision++
				source.Hash = strings.Repeat("e", 64)
			},
		},
		{
			name: "source settings",
			want: "settings changed",
			mutate: func(t *testing.T, source *helmimport.Source) {
				t.Helper()
				central, ok := source.Config["central"].(map[string]any)
				if !ok {
					t.Fatalf("source fixture central config = %#v", source.Config["central"])
				}
				central["databaseInactivityProbeIntervalMs"] = int64(240000)
			},
		},
		{
			name: "resource inventory",
			want: "resource inventory changed",
			mutate: func(_ *testing.T, source *helmimport.Source) {
				delete(source.Resources, model.Key("Service", testNamespace, model.CentralName(0)))
			},
		},
		{
			name: "central placement",
			want: "central placement",
			mutate: func(_ *testing.T, source *helmimport.Source) {
				source.Bindings[1].Node = "node-moved"
			},
		},
		{
			name: "source host path",
			want: "central placement",
			mutate: func(_ *testing.T, source *helmimport.Source) {
				source.Bindings[1].StoragePath = "/var/lib/other-ovn"
			},
		},
		{
			name: "Helm ownership",
			want: "no longer owned exclusively",
			mutateLive: func(t *testing.T, f *adoptionFixture) {
				t.Helper()
				configMap := &corev1.ConfigMap{}
				key := client.ObjectKeyFromObject(f.configMap)
				if err := f.client.Get(t.Context(), key, configMap); err != nil {
					t.Fatal(err)
				}
				configMap.Annotations[helmReleaseNameAnnotation] = "new-writer"
				if err := f.client.Update(t.Context(), configMap); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:       "Helm storage read failure",
			want:       "recheck Helm release",
			failImport: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAdoptionFixture(t, 3)
			stubAdoptionFunctions(t)
			source := f.helmSource()
			failImport := false
			importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
				if failImport {
					return nil, errors.New("helm storage unavailable")
				}
				return source, nil
			}
			f.pass.Paused = true
			if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
				t.Fatalf("initial paused Prepare() = %#v, %v", res, err)
			}
			sourceHash := adoptString(f.pass, "sourceHash")
			configHash := mapString(nestedMap(adoptionState(f.pass), adoptionConfigImport), "configHash")
			if sourceHash == "" || configHash == "" {
				t.Fatal("initial paused Prepare did not persist source and configuration hashes")
			}
			if tc.mutateLive != nil {
				tc.mutateLive(t, f)
			}
			if tc.mutate != nil {
				tc.mutate(t, source)
			}
			failImport = tc.failImport
			f.pass.Paused = false

			res, err := Prepare(t.Context(), f.pass)
			if err != nil {
				t.Fatalf("resumed Prepare() error = %v", err)
			}
			if res.Done || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, tc.want) {
				t.Fatalf("resumed Prepare() = %#v, want RecoveryRequired containing %q", res, tc.want)
			}
			if got := adoptString(f.pass, "phase"); got != phaseRecoveryRequired {
				t.Fatalf("phase = %q, want %q", got, phaseRecoveryRequired)
			}
			if got := adoptString(f.pass, "sourceHash"); got != sourceHash {
				t.Fatalf("sourceHash changed from %q to %q", sourceHash, got)
			}
			if got := mapString(nestedMap(adoptionState(f.pass), adoptionConfigImport), "configHash"); got != configHash {
				t.Fatalf("import configHash changed from %q to %q", configHash, got)
			}
			if transferStarted(f.pass) || mapBool(adoptionState(f.pass), adoptionNetworkWriteStarted) {
				t.Fatal("source drift marked transfer as started")
			}
			if f.sharedReplicas() != 3 {
				t.Fatalf("shared replicas = %d, want 3", f.sharedReplicas())
			}
			if got := dedicatedDeploymentCount(t, f.client); got != 0 {
				t.Fatalf("dedicated Deployments = %d, want 0", got)
			}
			if tc.name == "Helm ownership" {
				configMap := &corev1.ConfigMap{}
				if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), configMap); err != nil {
					t.Fatal(err)
				}
				if got := configMap.Annotations[helmReleaseNameAnnotation]; got != "new-writer" {
					t.Fatalf("source ownership was overwritten to %q", got)
				}
			}
		})
	}
}

func pausedAdoptionWithEditedTarget(t *testing.T) (*adoptionFixture, *helmimport.Source) {
	t.Helper()
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	source := f.helmSource()
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return source, nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("initial paused Prepare() = %#v, %v", res, err)
	}
	live := model.Installation()
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(live.Object, int64(5), "spec", "config", "controller", "workerNum"); err != nil {
		t.Fatal(err)
	}
	if err := f.client.Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatal(err)
	}
	liveConfig, found, err := unstructured.NestedMap(live.Object, "spec", "config")
	if err != nil || !found {
		t.Fatalf("read admin target config: found=%v err=%v", found, err)
	}
	f.pass.Installation = live.DeepCopy()
	f.pass.Config = deepCopyMap(liveConfig)
	return f, source
}

func TestFrozenPreviewKeepsEditedTargetSeparateFromImport(t *testing.T) {
	f, _ := pausedAdoptionWithEditedTarget(t)
	originalPlan := adoptString(f.pass, "planHash")
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("edited paused Prepare() = %#v, %v", res, err)
	}
	editedPlan := adoptString(f.pass, "planHash")
	if editedPlan == originalPlan {
		t.Fatal("the edited target did not change the preview")
	}
	f.pass.Paused = false
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("resume Prepare() = %#v, %v", res, err)
	}
	if res, err := Migrate(t.Context(), f.pass); err != nil || !transferStarted(f.pass) {
		t.Fatalf("start Migrate() = %#v, %v", res, err)
	}
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("Prepare() after transfer started = %#v, %v", res, err)
	}
	if adoptString(f.pass, "planHash") != editedPlan {
		t.Fatal("transfer did not retain the edited preview")
	}
	nestedMap(adoptionState(f.pass), adoptionImportedConfig)["namespace"] = "changed"
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "RecoveryRequired" {
		t.Fatalf("Prepare() with changed import = %#v, %v", res, err)
	}
}

func TestSourceDriftPreservesAdminTargetAndImportedConfiguration(t *testing.T) {
	f, source := pausedAdoptionWithEditedTarget(t)
	originalSourceHash := adoptString(f.pass, "sourceHash")
	originalConfigHash, err := canonicalHash(nestedMap(adoptionState(f.pass), adoptionImportedConfig))
	if err != nil {
		t.Fatal(err)
	}

	source.Revision++
	source.Hash = strings.Repeat("f", 64)
	f.pass.Paused = false
	res, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if res.Done || res.Reason != "RecoveryRequired" {
		t.Fatalf("Prepare() = %#v, want source drift RecoveryRequired", res)
	}

	current := model.Installation()
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, current); err != nil {
		t.Fatal(err)
	}
	workerNum, found, err := unstructured.NestedFieldNoCopy(current.Object, "spec", "config", "controller", "workerNum")
	if err != nil || !found {
		t.Fatalf("admin target workerNum: found=%v err=%v", found, err)
	}
	if got, ok := workerNum.(int64); !ok || got != 5 {
		t.Fatalf("admin target workerNum = %#v, want 5", workerNum)
	}
	if got := mapInt64Value(f.pass.Config["controller"].(map[string]any), "workerNum"); got != 5 {
		t.Fatalf("resolved admin target workerNum = %d, want 5", got)
	}
	importedHash, err := canonicalHash(nestedMap(adoptionState(f.pass), adoptionImportedConfig))
	if err != nil {
		t.Fatal(err)
	}
	if importedHash != originalConfigHash {
		t.Fatalf("imported config changed from %s to %s", originalConfigHash, importedHash)
	}
	if got := adoptString(f.pass, "sourceHash"); got != originalSourceHash {
		t.Fatalf("sourceHash changed from %q to %q", originalSourceHash, got)
	}
}

func TestEquivalentSourcePodReplacementPassesSourceRecheck(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		source := f.helmSource()
		clearSourceBindingIdentities(source)
		return source, nil
	}
	f.pass.Paused = true
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
		t.Fatalf("initial paused Prepare() = %#v, %v", res, err)
	}
	sourceHash := adoptString(f.pass, "sourceHash")
	replaceSourcePod(t, f, 1, types.UID("equivalent-source-pod-central-1"))
	f.pass.Paused = false

	res, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if !res.Done {
		t.Fatalf("Prepare() = %#v, want equivalent Pod replacement accepted", res)
	}
	if got := adoptString(f.pass, "sourceHash"); got != sourceHash {
		t.Fatalf("sourceHash changed from %q to %q", sourceHash, got)
	}
	if transferStarted(f.pass) || mapBool(adoptionState(f.pass), adoptionNetworkWriteStarted) {
		t.Fatal("source recheck wrote network state")
	}
}

func TestPrepareRejectsLiveSourceDatabaseIdentityDrift(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   string
		mutate func(*model.Observation)
	}{
		{
			name: "northbound cluster ID",
			want: "northbound cluster ID",
			mutate: func(observation *model.Observation) {
				observation.NB.CID = "changed-nb-cid"
			},
		},
		{
			name: "northbound server ID",
			want: "northbound server ID",
			mutate: func(observation *model.Observation) {
				observation.NB.SID = "changed-nb-sid"
			},
		},
		{
			name: "southbound cluster ID",
			want: "southbound cluster ID",
			mutate: func(observation *model.Observation) {
				observation.SB.CID = "changed-sb-cid"
			},
		},
		{
			name: "southbound server ID",
			want: "southbound server ID",
			mutate: func(observation *model.Observation) {
				observation.SB.SID = "changed-sb-sid"
			},
		},
		{
			name: "changed storage path",
			want: "storage path",
			mutate: func(observation *model.Observation) {
				observation.StoragePath = "/var/lib/other-ovn"
			},
		},
		{
			name: "missing storage path",
			want: "storage path",
			mutate: func(observation *model.Observation) {
				observation.StoragePath = ""
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAdoptionFixture(t, 3)
			stubAdoptionFunctions(t)
			importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
				source := f.helmSource()
				clearSourceBindingIdentities(source)
				return source, nil
			}
			f.pass.Paused = true
			if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "UpgradePaused" {
				t.Fatalf("initial paused Prepare() = %#v, %v", res, err)
			}
			originalSourceHash := adoptString(f.pass, "sourceHash")
			originalStateBindings := cloneBindings(f.pass.State.Bindings)
			originalInputBindings := cloneBindings(f.pass.Bindings)
			f.observeHook = func(slot int, observation *model.Observation) {
				if slot == 1 {
					tc.mutate(observation)
				}
			}
			f.pass.Paused = false

			res, err := Prepare(t.Context(), f.pass)
			if err != nil {
				t.Fatalf("resumed Prepare() error = %v", err)
			}
			if res.Done || res.Reason != "RecoveryRequired" ||
				!strings.Contains(strings.ToLower(res.Message), strings.ToLower(tc.want)) {
				t.Fatalf("resumed Prepare() = %#v, want RecoveryRequired containing %q", res, tc.want)
			}
			if got := adoptString(f.pass, "phase"); got != phaseRecoveryRequired {
				t.Fatalf("phase = %q, want %q", got, phaseRecoveryRequired)
			}
			if got := adoptString(f.pass, "sourceHash"); got != originalSourceHash {
				t.Fatalf("sourceHash changed from %q to %q", originalSourceHash, got)
			}
			if !reflect.DeepEqual(f.pass.State.Bindings, originalStateBindings) {
				t.Fatalf("durable bindings changed from %#v to %#v", originalStateBindings, f.pass.State.Bindings)
			}
			if !reflect.DeepEqual(f.pass.Bindings, originalInputBindings) {
				t.Fatalf("input bindings changed from %#v to %#v", originalInputBindings, f.pass.Bindings)
			}
			if transferStarted(f.pass) || mapBool(adoptionState(f.pass), adoptionNetworkWriteStarted) {
				t.Fatal("live identity drift marked transfer as started")
			}
			if f.sharedReplicas() != 3 || dedicatedDeploymentCount(t, f.client) != 0 {
				t.Fatal("live identity drift changed Central workloads")
			}
		})
	}
}

func clearSourceBindingIdentities(source *helmimport.Source) {
	for i := range source.Bindings {
		binding := &source.Bindings[i]
		binding.NBCID = ""
		binding.NBSID = ""
		binding.SBCID = ""
		binding.SBSID = ""
	}
}

func TestPrepareRechecksHelmAfterPinUntilTransferStarts(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	source := f.helmSource()
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return source, nil
	}
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("Prepare() = %#v, %v", res, err)
	}
	adoptionState(f.pass)[adoptionNetworkWriteStarted] = true
	source.Revision++
	if res, err := Prepare(t.Context(), f.pass); err != nil || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, "revision changed") {
		t.Fatalf("Prepare() with an updated Helm revision after version pinning = %#v, %v", res, err)
	}
	source.Revision--
	if res, err := Prepare(t.Context(), f.pass); err != nil || !res.Done {
		t.Fatalf("Prepare() after restoring Helm revision = %#v, %v", res, err)
	}
	markTransferStarted(f.pass)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return nil, errors.New("Helm must not be read after handover starts")
	}
	res, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() after network write error = %v", err)
	}
	if !res.Done {
		t.Fatalf("Prepare() after network write = %#v, want Done", res)
	}
}

func TestMetadataHandoverRequiresVerifiedOwnership(t *testing.T) {
	key := model.Key("ConfigMap", testNamespace, "ovn-config")
	for _, tc := range []struct {
		name      string
		wantError string
		mutate    func(*testing.T, *adoptionFixture, *corev1.ConfigMap)
		state     func(*model.Pass)
		wantNil   bool
	}{
		{
			name:   "original Helm ownership",
			mutate: func(*testing.T, *adoptionFixture, *corev1.ConfigMap) {},
		},
		{
			name:      "foreign release annotation",
			wantError: "ownership changed",
			mutate: func(_ *testing.T, _ *adoptionFixture, configMap *corev1.ConfigMap) {
				configMap.Annotations[helmReleaseNameAnnotation] = "new-writer"
			},
		},
		{
			name:      "foreign controller owner",
			wantError: "unexpected controller owner",
			mutate: func(_ *testing.T, _ *adoptionFixture, configMap *corev1.ConfigMap) {
				controller := true
				configMap.OwnerReferences = []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "Deployment",
					Name:       "foreign-controller",
					UID:        "foreign-controller-uid",
					Controller: &controller,
				}}
			},
		},
		{
			name:      "operator ownership without transfer record",
			wantError: "without a recorded transfer",
			mutate: func(_ *testing.T, _ *adoptionFixture, configMap *corev1.ConfigMap) {
				delete(configMap.Annotations, helmReleaseNameAnnotation)
				delete(configMap.Annotations, helmReleaseNamespaceAnnotation)
				configMap.Labels[managedByLabel] = adoptionManagedBy
			},
		},
		{
			name:   "pending patch already applied",
			mutate: operatorOwnedConfigMap,
			state: func(p *model.Pass) {
				adoptionState(p)[adoptionPendingMetadataObject] = key
			},
			wantNil: true,
		},
		{
			name:   "recorded metadata transfer completed",
			mutate: operatorOwnedConfigMap,
			state: func(p *model.Pass) {
				adoptionState(p)[adoptionMetadataTransferred] = []any{key}
			},
			wantNil: true,
		},
		{
			name:      "completed transfer reverted to Helm",
			wantError: "restored after transfer",
			mutate:    func(*testing.T, *adoptionFixture, *corev1.ConfigMap) {},
			state: func(p *model.Pass) {
				adoptionState(p)[adoptionMetadataTransferred] = []any{key}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAdoptionFixture(t, 3)
			stubAdoptionFunctions(t)
			f.installJournal(checkpointApplyPending)
			configMap := &corev1.ConfigMap{}
			if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), configMap); err != nil {
				t.Fatal(err)
			}
			tc.mutate(t, f, configMap)
			if err := f.client.Update(t.Context(), configMap); err != nil {
				t.Fatal(err)
			}
			if tc.state != nil {
				tc.state(f.pass)
			}
			updated, _, err := metadataPatchNeeded(t.Context(), f.pass, key)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("metadataPatchNeeded() error = %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("metadataPatchNeeded() error = %v", err)
			}
			if tc.wantNil != (updated == nil) {
				t.Fatalf("metadataPatchNeeded() updated = %#v, wantNil=%v", updated, tc.wantNil)
			}
		})
	}
}

func operatorOwnedConfigMap(_ *testing.T, _ *adoptionFixture, configMap *corev1.ConfigMap) {
	delete(configMap.Annotations, helmReleaseNameAnnotation)
	delete(configMap.Annotations, helmReleaseNamespaceAnnotation)
	configMap.Labels[managedByLabel] = adoptionManagedBy
}

func TestMigrateRejectsForeignOwnershipDuringMetadataHandover(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)
	adoptionState(f.pass)[adoptionTransferStarted] = true
	adoptionState(f.pass)[adoptionNetworkWriteStarted] = true
	configMap := &corev1.ConfigMap{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), configMap); err != nil {
		t.Fatal(err)
	}
	configMap.Annotations[helmReleaseNameAnnotation] = "new-writer"
	if err := f.client.Update(t.Context(), configMap); err != nil {
		t.Fatal(err)
	}

	res, err := Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if res.Done || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, "ownership changed") {
		t.Fatalf("Migrate() = %#v, want ownership RecoveryRequired", res)
	}
	got := &corev1.ConfigMap{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(f.configMap), got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[helmReleaseNameAnnotation] != "new-writer" {
		t.Fatalf("foreign ownership was overwritten: %#v", got.Annotations)
	}
	if dedicatedDeploymentCount(t, f.client) != 0 || f.sharedReplicas() != 3 {
		t.Fatalf("network changed during rejected metadata handover: dedicated=%d shared=%d",
			dedicatedDeploymentCount(t, f.client), f.sharedReplicas())
	}
}
