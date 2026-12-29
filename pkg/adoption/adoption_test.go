package adoption

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestSingleMemberAdoptionPreservesObservedModel(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		t.Run(fmt.Sprintf("standalone=%v", standalone), func(t *testing.T) {
			f := newAdoptionFixture(t, 1)
			bindings := f.helmSource().Bindings
			b := &bindings[0]
			b.StorageID, b.NBCID, b.SBCID, b.NBSID, b.SBSID = "", "", "", "", ""
			useStandalone := standalone
			f.observeHook = func(_ int, o *model.Observation) {
				if useStandalone {
					o.Standalone = true
					o.NB, o.SB = model.Database{Connected: true}, model.Database{Connected: true}
				}
			}
			observe := func() error {
				return observeImportedBindings(t.Context(), f.pass, f.shared.UID, testNamespace, bindings)
			}
			if err := observe(); err != nil {
				t.Fatal(err)
			}
			if b.Standalone != standalone || b.HasRaftIDs() == standalone || b.StorageID != f.bindings[0].StorageID {
				t.Fatalf("incorrect imported binding: %+v", b)
			}
			f.pass.State.Bindings = bindings
			if err := verifyMemberDatabase(f.pass.Observations[0], *b); err != nil {
				t.Fatal(err)
			}
			if result, err := verifyVoterGroups(f.pass); err != nil || !result.Done {
				t.Fatalf("valid source rejected: %+v, %v", result, err)
			}
			useStandalone = !standalone
			if err := observe(); err == nil {
				t.Fatal("accepted a change of database model after the source was verified")
			}
		})
	}
}

func TestPrepareImportsConfigurationAndPublishesVerifiedPreview(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	source := f.helmSource()
	for i := range source.Bindings {
		// These values must come from live database observation, not Helm values.
		source.Bindings[i].NBCID = ""
		source.Bindings[i].NBSID = ""
		source.Bindings[i].SBCID = ""
		source.Bindings[i].SBSID = ""
		source.Bindings[i].StorageID = ""
	}
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return source, nil
	}

	result, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("Prepare() result = %#v, want Done=true Changed=true", result)
	}
	if f.pass.Namespace != testNamespace {
		t.Fatalf("pass namespace = %q, want %q", f.pass.Namespace, testNamespace)
	}

	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(model.Installation().GroupVersionKind())
	if err := f.client.Get(t.Context(), client.ObjectKey{Name: model.Name}, live); err != nil {
		t.Fatalf("get Installation: %v", err)
	}
	liveConfig, found, err := unstructured.NestedMap(live.Object, "spec", "config")
	if err != nil || !found {
		t.Fatalf("spec.config found=%v err=%v", found, err)
	}
	resolved, err := resolveConfig(deepCopyMap(liveConfig))
	if err != nil {
		t.Fatalf("resolve imported config: %v", err)
	}
	wantHash, err := canonicalHash(f.resolved)
	if err != nil {
		t.Fatal(err)
	}
	gotHash, err := canonicalHash(resolved)
	if err != nil {
		t.Fatal(err)
	}
	if gotHash != wantHash {
		t.Fatalf("spec.config hash = %s, want %s", gotHash, wantHash)
	}

	adoptionStatus := mapOf(f.pass.Status["adoption"])
	if adoptionStatus == nil {
		t.Fatalf("adoption status is missing: %#v", f.pass.Status)
	}
	configImport := nestedMap(adoptionStatus, adoptionConfigImport)
	if mapString(configImport, "phase") != "Succeeded" {
		t.Fatalf("configImport phase = %q, want Succeeded", mapString(configImport, "phase"))
	}
	if mapInt64Value(adoptionStatus, "observedGeneration") != f.installation.GetGeneration() {
		t.Fatalf("observedGeneration = %d, want %d", mapInt64Value(adoptionStatus, "observedGeneration"), f.installation.GetGeneration())
	}

	if len(f.pass.State.Bindings) != len(f.bindings) {
		t.Fatalf("bindings = %d, want %d", len(f.pass.State.Bindings), len(f.bindings))
	}
	for i, got := range f.pass.State.Bindings {
		want := f.bindings[i]
		if got.NBCID != want.NBCID || got.NBSID != want.NBSID || got.SBCID != want.SBCID || got.SBSID != want.SBSID {
			t.Errorf("binding %d database identities = %#v, want %#v", i, got, want)
		}
		if got.StorageID != want.StorageID {
			t.Errorf("binding %d storage ID = %q, want %q", i, got.StorageID, want.StorageID)
		}
	}

	planMap := nestedMap(f.pass.State.Adoption, "plan")
	planHash := mapString(adoptionStatus, "planHash")
	if len(planMap) == 0 || planHash == "" {
		t.Fatalf("structured preview plan/hash = %#v/%q, want populated", planMap, planHash)
	}
	recomputed, err := canonicalHash(planMap)
	if err != nil {
		t.Fatalf("hash stored preview plan: %v", err)
	}
	if recomputed != planHash {
		t.Fatalf("status.adoption.planHash = %s, want canonical hash %s", planHash, recomputed)
	}
	if _, exists := adoptionStatus["plan"]; exists {
		t.Fatal("status.adoption duplicated the preview plan")
	}
	if _, exists := adoptionStatus["planRef"]; exists {
		t.Fatal("status.adoption exposed planRef")
	}
	if got, ok := planMap["helmRevision"].(int64); !ok || got != 5 {
		t.Fatalf("preview helmRevision = %#v, want int64(5)", planMap["helmRevision"])
	}
	plan, err := decodePreviewPlan(planMap)
	if err != nil {
		t.Fatalf("decode structured preview plan: %v", err)
	}
	for i, binding := range plan.Bindings {
		if binding.NBCID != f.bindings[i].NBCID || binding.NBSID != f.bindings[i].NBSID ||
			binding.SBCID != f.bindings[i].SBCID || binding.SBSID != f.bindings[i].SBSID {
			t.Errorf("preview binding %d database identities = %#v", i, binding)
		}
	}
	if len(plan.MemberServices) != len(f.bindings) {
		t.Fatalf("preview member services = %d, want %d", len(plan.MemberServices), len(f.bindings))
	}
	configMaps := &corev1.ConfigMapList{}
	if err := f.client.List(t.Context(), configMaps); err != nil {
		t.Fatalf("list ConfigMaps: %v", err)
	}
	if len(configMaps.Items) != 1 || configMaps.Items[0].Name != f.configMap.Name {
		t.Fatalf("preview created unexpected ConfigMaps: %#v", configMaps.Items)
	}
}

func TestPreparePausesBeforeNetworkWritesAndRevalidatesSourceOnResume(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	imports := 0
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		imports++
		return f.helmSource(), nil
	}
	f.pass.Paused = true

	result, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("paused Prepare() error = %v", err)
	}
	if result.Reason != "UpgradePaused" {
		t.Fatalf("Prepare() reason = %q, want UpgradePaused", result.Reason)
	}
	if imports != 2 {
		t.Fatalf("Helm import calls = %d, want initial import and post-write source recheck", imports)
	}
	if adoptString(f.pass, "phase") != phasePaused {
		t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phasePaused)
	}
	if transferStarted(f.pass) || mapBool(adoptionState(f.pass), adoptionNetworkWriteStarted) {
		t.Fatal("paused Prepare marked network transfer started")
	}
	if f.sharedReplicas() != 3 {
		t.Fatalf("shared replicas = %d, want 3", f.sharedReplicas())
	}
	if got := dedicatedDeploymentCount(t, f.client); got != 0 {
		t.Fatalf("dedicated Deployments = %d, want 0 while paused", got)
	}
	if len(nestedMap(f.pass.State.Adoption, adoptionPlan)) == 0 ||
		mapString(mapOf(f.pass.Status["adoption"]), adoptionPlanHash) == "" {
		t.Fatal("paused Prepare did not persist a preview")
	}

	f.pass.Paused = false
	result, err = Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("resumed Prepare() error = %v", err)
	}
	if !result.Done {
		t.Fatalf("resumed Prepare() result = %#v, want Done=true", result)
	}
	if imports != 3 {
		t.Fatalf("Helm import calls after resume = %d, want one source recheck on resume", imports)
	}

	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointComponentsReady
	}, 20)
	if f.sharedReplicas() != 3 {
		t.Fatalf("shared replicas before first reduction = %d, want 3", f.sharedReplicas())
	}
	if got := dedicatedDeploymentCount(t, f.client); got != 3 {
		t.Fatalf("dedicated Deployments = %d, want 3", got)
	}
}

func TestPrepareRefusesPreconfiguredSpecWithoutHelmImport(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	imports := 0
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		imports++
		return f.helmSource(), nil
	}
	f.installSpecConfig()

	result, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if result.Reason != "ConfigImportRequired" {
		t.Fatalf("Prepare() reason = %q, want ConfigImportRequired", result.Reason)
	}
	if imports != 0 {
		t.Fatalf("Helm import calls = %d, want 0", imports)
	}
	if adoptString(f.pass, "phase") != phaseImportFailed {
		t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phaseImportFailed)
	}
	if got := mapString(nestedMap(adoptionState(f.pass), adoptionConfigImport), "phase"); got != "Failed" {
		t.Fatalf("configImport phase = %q, want Failed", got)
	}
}

func TestPrepareKeepsPublishedPreviewFrozenAfterTransferStarts(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}

	if _, err := Prepare(t.Context(), f.pass); err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if _, err := Migrate(t.Context(), f.pass); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if !transferStarted(f.pass) {
		t.Fatal("Migrate did not record that transfer started")
	}
	planHash := adoptString(f.pass, "planHash")
	plan := deepCopyMap(nestedMap(f.pass.State.Adoption, adoptionPlan))
	if planHash == "" || len(plan) == 0 {
		t.Fatal("preview plan was not recorded")
	}

	// Recreate a member Service under this Installation and replace a source
	// Pod with an equivalent one. The published preview is pinned to the
	// verified pre-transfer snapshot and must keep the same identity.
	oldService := &corev1.Service{}
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: model.CentralName(0)}, oldService); err != nil {
		t.Fatalf("get member Service: %v", err)
	}
	if err := f.client.Delete(t.Context(), oldService); err != nil {
		t.Fatalf("delete member Service: %v", err)
	}
	recreated := oldService.DeepCopy()
	recreated.UID = "recreated-service-uid-0"
	recreated.ResourceVersion = ""
	recreated.Spec.ClusterIP = "10.96.0.250"
	recreated.OwnerReferences = []metav1.OwnerReference{model.Owner(f.pass.UID)}
	if err := f.client.Create(t.Context(), recreated); err != nil {
		t.Fatalf("recreate member Service: %v", err)
	}
	if res, err := verifyMemberServices(t.Context(), f.pass); err != nil {
		t.Fatalf("verifyMemberServices() error = %v", err)
	} else if !res.Done || !res.Changed {
		t.Fatalf("verifyMemberServices() = %#v, want Done=true Changed=true", res)
	}
	replaceSourcePod(t, f, 1, types.UID("replacement-source-pod-b"))
	if res, err := BindSourcePods(t.Context(), f.pass); err != nil {
		t.Fatalf("BindSourcePods() error = %v", err)
	} else if !res.Done {
		t.Fatalf("BindSourcePods() = %#v, want Done=true", res)
	}

	result, err := Prepare(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Prepare() after transfer error = %v", err)
	}
	if !result.Done {
		t.Fatalf("Prepare() after transfer result = %#v, want Done=true", result)
	}
	if got := adoptString(f.pass, "planHash"); got != planHash {
		t.Fatalf("plan hash changed from %s to %s", planHash, got)
	}
	if got := nestedMap(f.pass.State.Adoption, adoptionPlan); !reflect.DeepEqual(got, plan) {
		t.Fatalf("plan changed from %#v to %#v", plan, got)
	}
}

func TestPrepareStopsOnVerifiedSourceIdentityDrift(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	live := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: testNamespace, Name: f.configMap.Name}
	if err := f.client.Get(t.Context(), key, live); err != nil {
		t.Fatalf("get source ConfigMap: %v", err)
	}
	replacement := live.DeepCopy()
	if err := f.client.Delete(t.Context(), live); err != nil {
		t.Fatalf("delete source ConfigMap: %v", err)
	}
	replacement.UID = "replacement-configmap-uid"
	replacement.ResourceVersion = ""
	if err := f.client.Create(t.Context(), replacement); err != nil {
		t.Fatalf("recreate source ConfigMap: %v", err)
	}

	result, err := Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	if result.Reason != "RecoveryRequired" {
		t.Fatalf("Migrate() reason = %q (%s), want RecoveryRequired", result.Reason, result.Message)
	}
	if adoptString(f.pass, "phase") != phaseRecoveryRequired {
		t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phaseRecoveryRequired)
	}
}

func TestRetiredSharedDeploymentMayBeAbsent(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)

	for _, checkpoint := range []string{checkpointRetiringShared, checkpointFinalVerification, checkpointCommitted} {
		t.Run(checkpoint, func(t *testing.T) {
			f := newAdoptionFixture(t, 3)
			stubAdoptionFunctions(t)
			f.installJournal(checkpoint, 0, 1, 2)
			shared := &appsv1.Deployment{}
			if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: sharedDeploymentName}, shared); err != nil {
				t.Fatalf("get shared Deployment: %v", err)
			}
			if err := f.client.Delete(t.Context(), shared); err != nil {
				t.Fatalf("delete shared Deployment: %v", err)
			}
			if err := verifySourceUIDs(t.Context(), f.pass); err != nil {
				t.Fatalf("verifySourceUIDs() error = %v, want nil", err)
			}
			result, err := BindSourcePods(t.Context(), f.pass)
			if err != nil {
				t.Fatalf("BindSourcePods() error = %v", err)
			}
			if !result.Done {
				t.Fatalf("BindSourcePods() = %#v, want Done=true", result)
			}
			if checkpoint == checkpointCommitted {
				result, err = Migrate(t.Context(), f.pass)
				if err != nil {
					t.Fatalf("Migrate() error = %v", err)
				}
				if !result.Done {
					t.Fatalf("Migrate() = %#v, want Done=true", result)
				}
			}
		})
	}

	f.installJournal(checkpointApplyPending)
	shared := &appsv1.Deployment{}
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: sharedDeploymentName}, shared); err != nil {
		t.Fatalf("get shared Deployment: %v", err)
	}
	if err := f.client.Delete(t.Context(), shared); err != nil {
		t.Fatalf("delete shared Deployment: %v", err)
	}
	if err := verifySourceUIDs(t.Context(), f.pass); err == nil {
		t.Fatal("verifySourceUIDs() accepted a missing shared Deployment before retirement")
	}
}

func TestMigrateReducesSharedCentralOneReplicaPerRound(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	lastShared := f.sharedReplicas()
	var transitions []int32
	completedAtTransition := map[int32]int{}
	for step := 0; step < 60; step++ {
		f.settle()
		if res, err := BindSourcePods(t.Context(), f.pass); err != nil {
			t.Fatalf("step %d BindSourcePods() error = %v", step, err)
		} else if !res.Done {
			continue
		}
		if _, err := Migrate(t.Context(), f.pass); err != nil {
			t.Fatalf("step %d Migrate() error = %v", step, err)
		}
		now := f.sharedReplicas()
		if now >= 0 && now != lastShared {
			transitions = append(transitions, now)
			completedAtTransition[now] = len(completedMembers(f.pass))
			lastShared = now
		}
		checkpoint := currentCheckpoint(f.pass)
		if checkpoint == checkpointComponentsReady || checkpoint == checkpointVerifyingLayout {
			if scaleWriteStarted(f.pass) {
				t.Fatalf("step %d: scaleWriteStarted was not cleared at %s", step, checkpoint)
			}
		}
		if checkpoint == checkpointCommitted {
			break
		}
	}

	if !reflect.DeepEqual(transitions, []int32{2, 1, 0}) {
		t.Fatalf("shared replica transitions = %v, want [2 1 0]", transitions)
	}
	for target, completed := range completedAtTransition {
		want := 2 - int(target)
		if completed != want {
			t.Errorf("completed members before shared target became %d = %d, want %d", target, completed, want)
		}
	}
	if currentCheckpoint(f.pass) != checkpointCommitted {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointCommitted)
	}
	if f.sharedReplicas() != -1 {
		t.Fatalf("shared Deployment still exists with replicas %d", f.sharedReplicas())
	}
	if got := f.sourcePodsRemaining(); len(got) != 0 {
		t.Fatalf("source Pods remain: %v", got)
	}
	completed := completedMembers(f.pass)
	slices.Sort(completed)
	if want := []string{"central-0", "central-1", "central-2"}; !reflect.DeepEqual(completed, want) {
		t.Fatalf("completed members = %v, want %v", completed, want)
	}
	for slot := range 3 {
		if got := deploymentReplicaCount(f.dedicatedDeployment(slot)); got != 1 {
			t.Errorf("dedicated slot %d replicas = %d, want 1", slot, got)
		}
	}

	configMap := &corev1.ConfigMap{}
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: f.configMap.Name}, configMap); err != nil {
		t.Fatalf("get adopted ConfigMap: %v", err)
	}
	if _, ok := configMap.Annotations[helmReleaseNameAnnotation]; ok {
		t.Fatal("Helm release-name annotation was not removed during metadata transfer")
	}
	if _, ok := configMap.Annotations[helmReleaseNamespaceAnnotation]; ok {
		t.Fatal("Helm release-namespace annotation was not removed during metadata transfer")
	}
	if got := configMap.Labels[managedByLabel]; got != adoptionManagedBy {
		t.Fatalf("managed-by label = %q, want %q", got, adoptionManagedBy)
	}
}

func TestPauseHonorsCompletedAndPendingScaleRounds(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointComponentsReady
	}, 20)
	if f.sharedReplicas() != 3 {
		t.Fatalf("shared replicas at ComponentsReady = %d, want 3", f.sharedReplicas())
	}

	f.pass.Paused = true
	if res, err := runAdoptionStep(t, f); err != nil {
		t.Fatalf("paused step error = %v", err)
	} else if res.Reason != "UpgradePaused" {
		t.Fatalf("paused step reason = %q, want UpgradePaused", res.Reason)
	}
	if f.sharedReplicas() != 3 || scaleWriteStarted(f.pass) {
		t.Fatalf("paused round unexpectedly started scaling: replicas=%d scaleWriteStarted=%v", f.sharedReplicas(), scaleWriteStarted(f.pass))
	}
	if currentCheckpoint(f.pass) != checkpointComponentsReady || adoptString(f.pass, "phase") != phasePaused {
		t.Fatalf("paused state = checkpoint %q phase %q", currentCheckpoint(f.pass), adoptString(f.pass, "phase"))
	}

	f.pass.Paused = false
	if res, err := runAdoptionStep(t, f); err != nil {
		t.Fatalf("resume scale step error = %v", err)
	} else if res.Reason == "UpgradePaused" {
		t.Fatalf("resumed step still paused: %#v", res)
	}
	if f.sharedReplicas() != 2 {
		t.Fatalf("shared replicas after resumed scale = %d, want 2", f.sharedReplicas())
	}
	if currentCheckpoint(f.pass) != checkpointScalePending || !scaleWriteStarted(f.pass) {
		t.Fatalf("state after issued scale = checkpoint %q scaleWriteStarted=%v", currentCheckpoint(f.pass), scaleWriteStarted(f.pass))
	}

	// An issued scale round finishes to a verified safe checkpoint; the next
	// round must not be started while paused.
	f.pass.Paused = true
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointComponentsReady && adoptString(p, "phase") == phasePaused
	}, 20)
	if f.sharedReplicas() != 2 {
		t.Fatalf("shared replicas after pausing active round = %d, want 2", f.sharedReplicas())
	}
	if got := len(completedMembers(f.pass)); got != 1 {
		t.Fatalf("completed members after pausing active round = %d, want 1", got)
	}
	if scaleWriteStarted(f.pass) {
		t.Fatal("scaleWriteStarted remained set after active round reached safe checkpoint")
	}
}

func TestScalePendingRecoversHalfRoundWithoutDoubleReduction(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointScalePending)
	f.pass.Namespace = testNamespace
	adoptionState(f.pass)[adoptionSharedReplicasTarget] = int64(2)
	adoptionState(f.pass)[adoptionScaleWriteStarted] = true

	shared := &appsv1.Deployment{}
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: sharedDeploymentName}, shared); err != nil {
		t.Fatalf("get shared Deployment: %v", err)
	}
	shared.Spec.Replicas = int32Pointer(2)
	if err := f.client.Update(t.Context(), shared); err != nil {
		t.Fatalf("simulate issued shared scale: %v", err)
	}
	f.settle()
	if f.sharedReplicas() != 2 {
		t.Fatalf("shared replicas after simulated write = %d, want 2", f.sharedReplicas())
	}

	for range 3 {
		if _, err := Migrate(t.Context(), f.pass); err != nil {
			t.Fatalf("restore staged Deployments: %v", err)
		}
		if f.sharedReplicas() != 2 {
			t.Fatalf("shared replicas changed while restoring staged Deployments: %d", f.sharedReplicas())
		}
	}
	if _, err := Migrate(t.Context(), f.pass); err != nil {
		t.Fatalf("observe departure after recovery: %v", err)
	}
	if currentCheckpoint(f.pass) != checkpointDeparturePending {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointDeparturePending)
	}

	current := adoptString(f.pass, "currentMember")
	index := slotIndex(f.pass, current)
	if index < 0 {
		t.Fatalf("current member %q is invalid", current)
	}
	_ = f.client.Delete(t.Context(), f.dedicatedDeployment(index))
	f.writer.ensureCalls = nil
	if _, err := Migrate(t.Context(), f.pass); err != nil {
		t.Fatalf("recreate missing current Deployment: %v", err)
	}
	if f.sharedReplicas() != 2 {
		t.Fatalf("shared replicas changed while recreating current Deployment: %d", f.sharedReplicas())
	}
	if !slices.Contains(f.writer.ensureCalls, model.CentralName(index)) {
		t.Fatalf("Ensure calls = %v, want %s", f.writer.ensureCalls, model.CentralName(index))
	}

	for step := 0; step < 60; step++ {
		completedBefore := slices.Clone(completedMembers(f.pass))
		if _, err := runAdoptionStep(t, f); err != nil {
			t.Fatalf("step %d error = %v", step, err)
		}
		if f.sharedReplicas() >= 0 && f.sharedReplicas() < 2 {
			if !slices.Contains(completedBefore, current) && !slices.Contains(completedMembers(f.pass), current) {
				t.Fatalf("shared replicas reduced to %d before %s was verified", f.sharedReplicas(), current)
			}
		}
		if currentCheckpoint(f.pass) == checkpointCommitted {
			break
		}
	}
	if currentCheckpoint(f.pass) != checkpointCommitted {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointCommitted)
	}
}

func TestBindSourcePodsAcceptsEquivalentReplacementAndPreservesOriginalUID(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	original := f.sourcePods[1].UID
	replacementUID := types.UID("source-pod-replacement-central-1")
	replacement := replaceSourcePod(t, f, 1, replacementUID)
	if replacement.UID != replacementUID {
		t.Fatalf("replacement UID = %q, want %q", replacement.UID, replacementUID)
	}

	result, err := BindSourcePods(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("BindSourcePods() error = %v", err)
	}
	if !result.Done {
		t.Fatalf("BindSourcePods() = %#v, want Done=true", result)
	}
	if got := mapString(sourcePodUIDMap(f.pass), "central-1"); got != string(replacementUID) {
		t.Fatalf("current source Pod UID = %q, want %q", got, replacementUID)
	}
	if got := mapString(originalSourcePodUIDMap(f.pass), "central-1"); got != string(original) {
		t.Fatalf("original source Pod UID = %q, want %q", got, original)
	}

	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointCommitted
	}, 60)
	if currentCheckpoint(f.pass) != checkpointCommitted {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointCommitted)
	}
	if got := mapString(originalSourcePodUIDMap(f.pass), "central-1"); got != string(original) {
		t.Fatalf("original source Pod UID changed during migration: %q, want %q", got, original)
	}
}

func TestBindSourcePodsHonorsPauseBeforeFirstLabelWrite(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
	f.pass.Paused = true
	if result, err := Prepare(t.Context(), f.pass); err != nil {
		t.Fatalf("Prepare() error = %v", err)
	} else if result.Reason != "UpgradePaused" {
		t.Fatalf("Prepare() reason = %q, want UpgradePaused", result.Reason)
	}

	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: testNamespace, Name: f.sourcePods[0].Name}
	if err := f.client.Get(t.Context(), key, pod); err != nil {
		t.Fatalf("get source Pod: %v", err)
	}
	updated := pod.DeepCopy()
	delete(updated.Labels, model.SlotLabel)
	if err := f.client.Update(t.Context(), updated); err != nil {
		t.Fatalf("clear source Pod slot label: %v", err)
	}

	result, err := BindSourcePods(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("BindSourcePods() error = %v", err)
	}
	if result.Done || result.Reason != "UpgradePaused" {
		t.Fatalf("BindSourcePods() = %#v, want paused result", result)
	}
	if transferStarted(f.pass) || mapBool(adoptionState(f.pass), adoptionNetworkWriteStarted) {
		t.Fatal("paused BindSourcePods marked transfer as started")
	}
	live := &corev1.Pod{}
	if err := f.client.Get(t.Context(), key, live); err != nil {
		t.Fatalf("re-read source Pod: %v", err)
	}
	if got := live.Labels[model.SlotLabel]; got != "" {
		t.Fatalf("source Pod slot label = %q, want unchanged empty label", got)
	}
}

func TestBindSourcePodsRejectsReplacementIdentityMismatch(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)
	f.observeHook = func(slot int, observation *model.Observation) {
		if slot == 1 {
			observation.NB.CID = "foreign-nb-cluster"
		}
	}
	replaceSourcePod(t, f, 1, types.UID("foreign-source-pod"))

	result, err := BindSourcePods(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("BindSourcePods() error = %v", err)
	}
	if result.Reason != "RecoveryRequired" {
		t.Fatalf("BindSourcePods() = %#v, want RecoveryRequired", result)
	}
	if adoptString(f.pass, "phase") != phaseRecoveryRequired {
		t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phaseRecoveryRequired)
	}
}

func TestTargetChangeUpdatesDedicatedCentralSerially(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointVerifyingLayout
	}, 60)

	oldMarkers := make([]string, 3)
	for slot := range 3 {
		oldMarkers[slot] = f.dedicatedDeployment(slot).Spec.Template.Annotations["test.template"]
	}

	f.pass.Bundle.Version = "v1.16.9"
	result, err := Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("target change observation error = %v", err)
	}
	if result.Reason != "UpdatingTarget" {
		t.Fatalf("target change result = %#v, want UpdatingTarget", result)
	}
	for slot := range 3 {
		if got := f.dedicatedDeployment(slot).Spec.Template.Annotations["test.template"]; got != oldMarkers[slot] {
			t.Fatalf("slot %d template changed before reconciliation", slot)
		}
	}

	f.writer.ensureCalls = nil
	f.writer.changedEnsureCalls = nil
	result, err = Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("first serial template update error = %v", err)
	}
	if result.Reason != "UpdatingDedicatedCentral" {
		t.Fatalf("first serial update result = %#v", result)
	}
	if !reflect.DeepEqual(f.writer.changedEnsureCalls, []string{model.CentralName(0)}) {
		t.Fatalf("first serial update changed Ensure calls = %v, want [%s]", f.writer.changedEnsureCalls, model.CentralName(0))
	}
	newMarkers := make([]string, 3)
	for slot := range 3 {
		newMarkers[slot] = f.dedicatedDeployment(slot).Spec.Template.Annotations["test.template"]
	}
	if newMarkers[0] == oldMarkers[0] {
		t.Fatal("slot 0 template did not change")
	}
	if newMarkers[1] != oldMarkers[1] || newMarkers[2] != oldMarkers[2] {
		t.Fatalf("more than one slot was updated at once: old=%v new=%v", oldMarkers, newMarkers)
	}

	f.writer.ensureCalls = nil
	f.writer.changedEnsureCalls = nil
	result, err = Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("unsettled member check error = %v", err)
	}
	if result.Reason != "WaitingForDedicatedCentral" {
		t.Fatalf("unsettled member result = %#v, want WaitingForDedicatedCentral", result)
	}
	if len(f.writer.changedEnsureCalls) != 0 {
		t.Fatalf("next slot updated before prior member became healthy: %v", f.writer.changedEnsureCalls)
	}
	if got := f.dedicatedDeployment(1).Spec.Template.Annotations["test.template"]; got != oldMarkers[1] {
		t.Fatal("slot 1 changed before slot 0 was verified")
	}

	for slot := 1; slot < 3; slot++ {
		f.settle()
		f.writer.ensureCalls = nil
		f.writer.changedEnsureCalls = nil
		result, err = Migrate(t.Context(), f.pass)
		if err != nil {
			t.Fatalf("serial update for slot %d error = %v", slot, err)
		}
		if result.Reason != "UpdatingDedicatedCentral" {
			t.Fatalf("serial update for slot %d result = %#v", slot, result)
		}
		if !reflect.DeepEqual(f.writer.changedEnsureCalls, []string{model.CentralName(slot)}) {
			t.Fatalf("serial update for slot %d changed Ensure calls = %v", slot, f.writer.changedEnsureCalls)
		}
	}

	for slot := range 3 {
		if got := f.dedicatedDeployment(slot).Spec.Template.Annotations["test.template"]; got != newMarkers[0] {
			t.Errorf("slot %d template = %q, want target template %q", slot, got, newMarkers[0])
		}
	}
}

func TestMigrateCentralRoundsWithUnreadyManagedWorkloads(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	controller := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            "kube-ovn-controller",
			UID:             types.UID("controller-uid"),
			Generation:      1,
			Labels:          map[string]string{managedByLabel: adoptionManagedBy},
			OwnerReferences: []metav1.OwnerReference{model.Owner(f.pass.UID)},
		},
		Spec: appsv1.DeploymentSpec{Replicas: int32Pointer(1)},
	}
	if err := f.client.Create(t.Context(), controller); err != nil {
		t.Fatalf("create controller Deployment: %v", err)
	}
	controller.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1,
	}
	if err := f.client.Status().Update(t.Context(), controller); err != nil {
		t.Fatalf("set controller Deployment status: %v", err)
	}
	cni := &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            "kube-ovn-cni",
			UID:             types.UID("cni-uid"),
			Generation:      1,
			Labels:          map[string]string{managedByLabel: adoptionManagedBy},
			OwnerReferences: []metav1.OwnerReference{model.Owner(f.pass.UID)},
		},
	}
	if err := f.client.Create(t.Context(), cni); err != nil {
		t.Fatalf("create CNI DaemonSet: %v", err)
	}
	cni.Status = appsv1.DaemonSetStatus{
		ObservedGeneration: 1, DesiredNumberScheduled: 2, CurrentNumberScheduled: 2,
		UpdatedNumberScheduled: 2,
	}
	if err := f.client.Status().Update(t.Context(), cni); err != nil {
		t.Fatalf("set CNI DaemonSet status: %v", err)
	}
	f.pass.State.Inventory[model.Key("Deployment", testNamespace, controller.Name)] = model.Entry{
		APIVersion: "apps/v1", Kind: "Deployment", Namespace: testNamespace, Name: controller.Name, UID: controller.UID,
	}
	f.pass.State.Inventory[model.Key("DaemonSet", testNamespace, cni.Name)] = model.Entry{
		APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: testNamespace, Name: cni.Name, UID: cni.UID,
	}

	lastShared := f.sharedReplicas()
	var transitions []int32
	step := func() model.Result {
		t.Helper()
		f.settle()
		if bound, err := BindSourcePods(t.Context(), f.pass); err != nil {
			t.Fatalf("BindSourcePods() error = %v", err)
		} else if !bound.Done {
			t.Fatalf("BindSourcePods() = %#v, want Done=true", bound)
		}
		result, err := Migrate(t.Context(), f.pass)
		if err != nil {
			t.Fatalf("Migrate() error = %v", err)
		}
		if current := f.sharedReplicas(); current != lastShared {
			transitions = append(transitions, current)
			lastShared = current
		}
		return result
	}

	for stepCount := 0; currentCheckpoint(f.pass) != checkpointVerifyingLayout; stepCount++ {
		if stepCount == 80 {
			t.Fatalf("Central migration did not reach layout verification; checkpoint=%q phase=%q", currentCheckpoint(f.pass), adoptString(f.pass, "phase"))
		}
		step()
	}
	if !reflect.DeepEqual(transitions, []int32{2, 1, 0}) {
		t.Fatalf("shared replica transitions before layout verification = %v, want [2 1 0]", transitions)
	}
	completed := slices.Clone(completedMembers(f.pass))
	slices.Sort(completed)
	if !reflect.DeepEqual(completed, []string{"central-0", "central-1", "central-2"}) {
		t.Fatalf("completed members = %v, want all three members", completed)
	}
	if f.sharedReplicas() != 0 {
		t.Fatalf("shared replicas at layout verification = %d, want 0", f.sharedReplicas())
	}

	if result := step(); result.Done || result.Reason != "WaitingForComponents" {
		t.Fatalf("layout verification with unready managed workloads = %#v, want WaitingForComponents", result)
	}
	stalledTransitions := slices.Clone(transitions)
	for range 3 {
		if result := step(); result.Done || result.Reason != "WaitingForComponents" {
			t.Fatalf("stalled layout verification = %#v, want WaitingForComponents", result)
		}
	}
	if !reflect.DeepEqual(transitions, stalledTransitions) {
		t.Fatalf("stalled layout repeated Central reductions: transitions=%v want=%v", transitions, stalledTransitions)
	}
	if currentCheckpoint(f.pass) == checkpointCommitted || len(f.writer.deleteCalls) != 0 {
		t.Fatalf("unready workloads allowed retirement: checkpoint=%q deletes=%v", currentCheckpoint(f.pass), f.writer.deleteCalls)
	}
	if f.sharedReplicas() != 0 {
		t.Fatalf("shared replicas changed while waiting = %d, want 0", f.sharedReplicas())
	}

	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(controller), controller); err != nil {
		t.Fatalf("read controller Deployment: %v", err)
	}
	controller.Status.ReadyReplicas = 1
	controller.Status.AvailableReplicas = 1
	if err := f.client.Status().Update(t.Context(), controller); err != nil {
		t.Fatalf("mark controller Deployment ready: %v", err)
	}
	if result := step(); result.Reason != "WaitingForComponents" || f.sharedReplicas() != 0 {
		t.Fatalf("retirement must still wait for the CNI DaemonSet: %+v", result)
	}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(cni), cni); err != nil {
		t.Fatalf("read CNI DaemonSet: %v", err)
	}
	cni.Status.NumberReady = 2
	cni.Status.NumberAvailable = 2
	if err := f.client.Status().Update(t.Context(), cni); err != nil {
		t.Fatalf("mark CNI DaemonSet ready: %v", err)
	}

	for stepCount := 0; currentCheckpoint(f.pass) != checkpointCommitted; stepCount++ {
		if stepCount == 40 {
			t.Fatalf("adoption did not commit after workloads became ready; checkpoint=%q phase=%q", currentCheckpoint(f.pass), adoptString(f.pass, "phase"))
		}
		step()
	}
	if want := []int32{2, 1, 0, -1}; !reflect.DeepEqual(transitions, want) {
		t.Fatalf("shared replica transitions after recovery = %v, want %v", transitions, want)
	}
	completed = slices.Clone(completedMembers(f.pass))
	slices.Sort(completed)
	if !reflect.DeepEqual(completed, []string{"central-0", "central-1", "central-2"}) {
		t.Fatalf("completed members after recovery = %v, want all three members once", completed)
	}
	for slot := range 3 {
		if got := deploymentReplicaCount(f.dedicatedDeployment(slot)); got != 1 {
			t.Errorf("dedicated slot %d replicas after commit = %d, want 1", slot, got)
		}
	}
}

func TestVerifyNonCentralWorkloadsWaitsForRollout(t *testing.T) {
	f := newAdoptionFixture(t, 1)
	stubAdoptionFunctions(t)

	deployment := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace, Name: "kube-ovn-controller", Generation: 2,
		},
		Spec: appsv1.DeploymentSpec{Replicas: int32Pointer(1)},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1,
		},
	}
	if err := f.client.Create(t.Context(), deployment); err != nil {
		t.Fatalf("create controller Deployment: %v", err)
	}
	daemonSet := &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace, Name: "kube-ovn-cni", Generation: 2,
		},
		Status: appsv1.DaemonSetStatus{
			ObservedGeneration: 1, DesiredNumberScheduled: 2,
			UpdatedNumberScheduled: 1, NumberReady: 1, NumberAvailable: 1,
		},
	}
	if err := f.client.Create(t.Context(), daemonSet); err != nil {
		t.Fatalf("create CNI DaemonSet: %v", err)
	}
	f.pass.State.Inventory = map[string]model.Entry{
		model.Key("Deployment", testNamespace, deployment.Name): {
			Kind: "Deployment", Namespace: testNamespace, Name: deployment.Name,
		},
		model.Key("DaemonSet", testNamespace, daemonSet.Name): {
			Kind: "DaemonSet", Namespace: testNamespace, Name: daemonSet.Name,
		},
	}

	if result, err := verifyNonCentralWorkloads(t.Context(), f.pass); err != nil {
		t.Fatalf("verifyNonCentralWorkloads() error = %v", err)
	} else if result.Done || result.Reason != "WaitingForComponents" {
		t.Fatalf("verifyNonCentralWorkloads() = %#v, want WaitingForComponents", result)
	}

	liveDeployment := &appsv1.Deployment{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(deployment), liveDeployment); err != nil {
		t.Fatalf("read controller Deployment: %v", err)
	}
	liveDeployment.Status = appsv1.DeploymentStatus{
		ObservedGeneration: liveDeployment.Generation, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1,
	}
	if err := f.client.Status().Update(t.Context(), liveDeployment); err != nil {
		t.Fatalf("update controller Deployment status: %v", err)
	}
	liveDaemonSet := &appsv1.DaemonSet{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(daemonSet), liveDaemonSet); err != nil {
		t.Fatalf("read CNI DaemonSet: %v", err)
	}
	liveDaemonSet.Status = appsv1.DaemonSetStatus{
		ObservedGeneration: liveDaemonSet.Generation, DesiredNumberScheduled: 2,
		UpdatedNumberScheduled: 2, NumberReady: 2, NumberAvailable: 2,
	}
	if err := f.client.Status().Update(t.Context(), liveDaemonSet); err != nil {
		t.Fatalf("update CNI DaemonSet status: %v", err)
	}
	checked := &appsv1.DaemonSet{}
	if err := f.client.Get(t.Context(), client.ObjectKeyFromObject(daemonSet), checked); err != nil {
		t.Fatalf("read updated CNI DaemonSet: %v", err)
	}
	if !daemonSetReady(checked) {
		t.Fatalf("fixture CNI DaemonSet is not ready: generation=%d status=%#v", checked.Generation, checked.Status)
	}
	if result, err := verifyNonCentralWorkloads(t.Context(), f.pass); err != nil {
		t.Fatalf("verifyNonCentralWorkloads() after rollout error = %v", err)
	} else if !result.Done {
		t.Fatalf("verifyNonCentralWorkloads() after rollout = %#v, want Done=true", result)
	}
}

func TestFinalVerificationCommitsOnce(t *testing.T) {
	f := newAdoptionFixture(t, 1)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)

	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointFinalVerification
	}, 40)
	if currentCheckpoint(f.pass) != checkpointFinalVerification {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointFinalVerification)
	}

	f.settle()
	if res, err := BindSourcePods(t.Context(), f.pass); err != nil {
		t.Fatalf("BindSourcePods() error = %v", err)
	} else if !res.Done {
		t.Fatalf("BindSourcePods() = %#v, want Done=true", res)
	}
	result, err := Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("final Migrate() error = %v", err)
	}
	if !result.Done {
		t.Fatalf("final Migrate() result = %#v, want Done=true", result)
	}
	if currentCheckpoint(f.pass) != checkpointCommitted {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointCommitted)
	}
	if adoptString(f.pass, "phase") != phaseVerifying {
		t.Fatalf("phase = %q, want %q", adoptString(f.pass, "phase"), phaseVerifying)
	}
	if f.sharedReplicas() != -1 {
		t.Fatalf("shared Deployment replicas = %d, want deleted", f.sharedReplicas())
	}
	if got := deploymentReplicaCount(f.dedicatedDeployment(0)); got != 1 {
		t.Fatalf("dedicated Deployment replicas = %d, want 1", got)
	}
	if completed := completedMembers(f.pass); !reflect.DeepEqual(completed, []string{"central-0"}) {
		t.Fatalf("completed members = %v, want [central-0]", completed)
	}

	savesBefore := f.writer.saveCount
	ensuresBefore := slices.Clone(f.writer.ensureCalls)
	deletesBefore := slices.Clone(f.writer.deleteCalls)
	result, err = Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("idempotent Migrate() error = %v", err)
	}
	if !result.Done || result.Changed {
		t.Fatalf("idempotent Migrate() = %#v, want Done=true Changed=false", result)
	}
	if f.writer.saveCount != savesBefore {
		t.Fatalf("idempotent Migrate saved journal %d times", f.writer.saveCount-savesBefore)
	}
	if !reflect.DeepEqual(f.writer.ensureCalls, ensuresBefore) {
		t.Fatalf("idempotent Migrate called Ensure: before=%v after=%v", ensuresBefore, f.writer.ensureCalls)
	}
	if !reflect.DeepEqual(f.writer.deleteCalls, deletesBefore) {
		t.Fatalf("idempotent Migrate called Delete: before=%v after=%v", deletesBefore, f.writer.deleteCalls)
	}
}

func runAdoptionStep(t *testing.T, f *adoptionFixture) (model.Result, error) {
	t.Helper()
	f.settle()
	result, err := BindSourcePods(t.Context(), f.pass)
	if err != nil || !result.Done {
		return result, err
	}
	return Migrate(t.Context(), f.pass)
}

func dedicatedDeploymentCount(t *testing.T, c client.Client) int {
	t.Helper()
	list := &appsv1.DeploymentList{}
	if err := c.List(t.Context(), list, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list Deployments: %v", err)
	}
	count := 0
	for i := range list.Items {
		switch list.Items[i].Name {
		case model.CentralName(0), model.CentralName(1), model.CentralName(2):
			count++
		}
	}
	return count
}

func replaceSourcePod(t *testing.T, f *adoptionFixture, slot int, uid types.UID) *corev1.Pod {
	t.Helper()
	old := &corev1.Pod{}
	if err := f.client.Get(t.Context(), client.ObjectKey{Namespace: testNamespace, Name: f.sourcePods[slot].Name}, old); err != nil {
		t.Fatalf("get source Pod: %v", err)
	}
	if err := f.client.Delete(t.Context(), old); err != nil {
		t.Fatalf("delete source Pod: %v", err)
	}
	replacement := testPod(
		fmt.Sprintf("replacement-source-%d", slot),
		uid,
		f.bindings[slot],
		f.sharedRS.UID,
		f.sharedRS.Name,
		true,
	)
	replacement.ResourceVersion = ""
	replacement.Annotations = map[string]string{"ovn.kubernetes.io/source": "helm"}
	if err := f.client.Create(t.Context(), replacement); err != nil {
		t.Fatalf("create replacement source Pod: %v", err)
	}
	f.sourcePods[slot] = replacement
	f.refresh()
	return replacement
}

func TestDedicatedRestartAllowsEmptyBoundStorage(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointVerifyingMember)
	f.hostHook = func(b model.Binding) model.Host {
		return model.Host{StorageID: b.StorageID, Idle: true, Clean: true}
	}
	live, changed, err := ensureCentralDeployment(t.Context(), f.pass, 0, 1)
	if err != nil || !changed || live == nil || deploymentReplicaCount(live) != 1 || dedicatedDeploymentCount(t, f.client) != 1 {
		t.Fatalf("expected a dedicated Deployment on the original disk: changed=%v err=%v", changed, err)
	}
}

func TestDepartureWaitsForHostInspectionDuringOVSRollout(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointDeparturePending
	}, 20)
	ovs := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "ovs-ovn", Namespace: testNamespace, Generation: 2},
		Spec: appsv1.DaemonSetSpec{UpdateStrategy: appsv1.DaemonSetUpdateStrategy{
			Type: appsv1.RollingUpdateDaemonSetStrategyType,
		}},
	}
	if err := f.client.Create(t.Context(), ovs); err != nil {
		t.Fatal(err)
	}
	inspect := f.db.inspect
	f.db.inspect = func(context.Context, string, model.Binding) (model.Host, error) {
		return model.Host{}, errors.New("storage probe /proc/1/root does not exist")
	}
	slot := slotIndex(f.pass, adoptString(f.pass, "currentMember"))
	res, err := runAdoptionStep(t, f)
	if err != nil || res.Reason != "WaitingForHostInspection" || !strings.Contains(res.Message, "storage probe") || res.After <= 0 {
		t.Fatalf("temporary inspection failure: %+v, %v", res, err)
	}
	if currentCheckpoint(f.pass) != checkpointDeparturePending || f.sharedReplicas() != 2 || deploymentReplicaCount(f.dedicatedDeployment(slot)) != 0 {
		t.Fatal("inspection failure advanced the transfer")
	}
	ovs.Status = appsv1.DaemonSetStatus{
		ObservedGeneration: ovs.Generation, DesiredNumberScheduled: 3, UpdatedNumberScheduled: 3,
		NumberReady: 3, NumberAvailable: 3,
	}
	if err := f.client.Status().Update(t.Context(), ovs); err != nil {
		t.Fatal(err)
	}
	if res, err := runAdoptionStep(t, f); err != nil || res.Reason != "RecoveryRequired" {
		t.Fatalf("inspection still unavailable after rollout: %+v, %v", res, err)
	}
	ovs.Status.UpdatedNumberScheduled = 2
	if err := f.client.Status().Update(t.Context(), ovs); err != nil {
		t.Fatal(err)
	}
	f.db.inspect = inspect
	f.hostHook = func(model.Binding) model.Host { return model.Host{StorageID: "other", Idle: true} }
	if res, err := runAdoptionStep(t, f); err != nil || res.Reason != "RecoveryRequired" {
		t.Fatalf("disk mismatch during rollout: %+v, %v", res, err)
	}
	f.hostHook = nil
	if res, err := runAdoptionStep(t, f); err != nil || currentCheckpoint(f.pass) != checkpointStartPending {
		t.Fatalf("successful inspection did not resume the transfer: %+v, %v", res, err)
	}
}

func TestCompletedMemberReactivationChecksStorage(t *testing.T) {
	f := newAdoptionFixture(t, 3)
	stubAdoptionFunctions(t)
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, func(p *model.Pass) bool {
		return currentCheckpoint(p) == checkpointComponentsReady && len(completedMembers(p)) == 1
	}, 30)

	slot := slotIndex(f.pass, completedMembers(f.pass)[0])
	deployment := f.dedicatedDeployment(slot)
	deployment.Spec.Replicas = int32Pointer(0)
	if err := f.client.Update(t.Context(), deployment); err != nil {
		t.Fatal(err)
	}
	f.settle()
	f.writer.ensureCalls = nil
	for _, tc := range []struct {
		idle          bool
		differentDisk bool
		want          string
	}{
		{false, false, "WaitingForProcessExit"},
		{true, true, "RecoveryRequired"},
	} {
		f.hostHook = func(b model.Binding) model.Host {
			if tc.differentDisk {
				return model.Host{StorageID: "other", Idle: tc.idle}
			}
			return model.Host{StorageID: b.StorageID, Idle: tc.idle}
		}
		result, err := Migrate(t.Context(), f.pass)
		if err != nil || result.Reason != tc.want {
			t.Fatalf("wanted %s, got %+v, %v", tc.want, result, err)
		}
		if len(f.writer.ensureCalls) != 0 || deploymentReplicaCount(f.dedicatedDeployment(slot)) != 0 || f.sharedReplicas() != 2 {
			t.Fatalf("changed replica targets while blocked by %s", tc.want)
		}
	}
	f.hostHook = func(b model.Binding) model.Host {
		return model.Host{StorageID: b.StorageID, Idle: true, Clean: true}
	}
	if res, err := Migrate(t.Context(), f.pass); err != nil || deploymentReplicaCount(f.dedicatedDeployment(slot)) != 1 || f.sharedReplicas() != 2 {
		t.Fatalf("failed to restore the verified member before the next reduction: %+v, %v", res, err)
	}
}
