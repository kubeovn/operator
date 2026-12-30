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

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

func TestSingleMemberAdoptionPreservesObservedModel(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		t.Run(fmt.Sprintf("standalone=%v", standalone), func(t *testing.T) {
			f := newAdoptionFixture(t, 1)
			bindings := f.helmSource().Bindings
			b := &bindings[0]
			b.NBCID, b.SBCID, b.NBSID, b.SBSID = "", "", "", ""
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
			if b.Standalone != standalone || b.HasRaftIDs() == standalone || b.StoragePath != f.bindings[0].StoragePath {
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
	// Raft IDs come from the live databases. Helm supplies the host path.
	clearSourceBindingIdentities(source)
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
		if got.StoragePath != want.StoragePath {
			t.Errorf("binding %d storage path = %q, want %q", i, got.StoragePath, want.StoragePath)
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

	for _, checkpoint := range []string{checkpointRetiringShared, checkpointFinalVerification} {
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
	var verified bool
	for step := 0; step < 60; step++ {
		f.settle()
		if res, err := BindSourcePods(t.Context(), f.pass); err != nil {
			t.Fatalf("step %d BindSourcePods() error = %v", step, err)
		} else if !res.Done {
			continue
		}
		result, err := Migrate(t.Context(), f.pass)
		if err != nil {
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
		if result.Done {
			verified = true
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
	if !verified || currentCheckpoint(f.pass) != checkpointFinalVerification {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointFinalVerification)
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
		result, err := runAdoptionStep(t, f)
		if err != nil {
			t.Fatalf("step %d error = %v", step, err)
		}
		if f.sharedReplicas() >= 0 && f.sharedReplicas() < 2 {
			if !slices.Contains(completedBefore, current) && !slices.Contains(completedMembers(f.pass), current) {
				t.Fatalf("shared replicas reduced to %d before %s was verified", f.sharedReplicas(), current)
			}
		}
		if result.Done {
			return
		}
	}
	t.Fatalf("migration did not finish at checkpoint %q", currentCheckpoint(f.pass))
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

	observation := f.pass.Observations[1]
	observation.StoragePath = ""
	f.pass.Observations[1] = observation
	if result, err := BindSourcePods(t.Context(), f.pass); err != nil || result.Reason != "WaitingForSourceIdentity" {
		t.Fatalf("replacement without an observed storage path: result=%+v err=%v", result, err)
	}
	if got := mapString(sourcePodUIDMap(f.pass), "central-1"); got != string(original) {
		t.Fatalf("source Pod UID changed before verifying the storage path: got %q, want %q", got, original)
	}

	f.refresh()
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

	f.migrateUntil(t, nil, 60)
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

	oldImages := make([]string, 3)
	for slot := range 3 {
		oldImages[slot] = f.dedicatedDeployment(slot).Spec.Template.Spec.Containers[0].Image
	}

	f.pass.Bundle.Version = "v1.16.9"
	f.pass.Images["kubeovn"] = "registry.example/kube-ovn:" + f.pass.Bundle.Version
	result, err := Migrate(t.Context(), f.pass)
	if err != nil {
		t.Fatalf("target change observation error = %v", err)
	}
	if result.Reason != "UpdatingTarget" {
		t.Fatalf("target change result = %#v, want UpdatingTarget", result)
	}
	for slot := range 3 {
		if got := f.dedicatedDeployment(slot).Spec.Template.Spec.Containers[0].Image; got != oldImages[slot] {
			t.Fatalf("slot %d template changed before reconciliation", slot)
		}
	}

	for slot := range 3 {
		member := model.SlotName(slot)
		f.writer.changedEnsureCalls = nil
		result, err = Migrate(t.Context(), f.pass)
		if err != nil || !result.Changed || f.pass.State.ActiveSlot != member ||
			!slices.Equal(f.writer.changedEnsureCalls, []string{model.CentralName(slot)}) {
			t.Fatalf("start %s: %+v, %v, writes=%v", member, result, err, f.writer.changedEnsureCalls)
		}
		for other := range 3 {
			want := oldImages[other]
			if other <= slot {
				want = f.pass.Images["kubeovn"]
			}
			if got := f.dedicatedDeployment(other).Spec.Template.Spec.Containers[0].Image; got != want {
				t.Fatalf("during %s update, slot %d image = %q, want %q", member, other, got, want)
			}
		}
		f.writer.changedEnsureCalls = nil
		result, err = Migrate(t.Context(), f.pass)
		if err != nil || result.Done || result.Changed || f.pass.State.ActiveSlot != member || len(f.writer.changedEnsureCalls) != 0 {
			t.Fatalf("advanced before %s rolled out: %+v, %v, writes=%v", member, result, err, f.writer.changedEnsureCalls)
		}
		f.settle()
		result, err = Migrate(t.Context(), f.pass)
		if err != nil || result.Done || f.pass.State.ActiveSlot != "" || len(f.writer.changedEnsureCalls) != 0 {
			t.Fatalf("verify %s: %+v, %v, writes=%v", member, result, err, f.writer.changedEnsureCalls)
		}
	}
}

func TestAdoptionCorrectsTransferredCentralBeforeNextReduction(t *testing.T) {
	for _, transferred := range []int{1, 2} {
		t.Run(fmt.Sprintf("transferred-%d", transferred), func(t *testing.T) {
			stubAdoptionFunctions(t)
			f := newAdoptionFixture(t, 3)
			p := f.pass
			f.installJournal(checkpointApplyPending)
			f.migrateUntil(t, func(p *model.Pass) bool {
				return currentCheckpoint(p) == checkpointComponentsReady && len(completedMembers(p)) == transferred
			}, 50)
			slot := slotIndex(p, completedMembers(p)[0])
			d := f.dedicatedDeployment(slot)
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UnavailableReplicas: 1}
			if err := f.client.Status().Update(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			delete(p.Pods, slot)
			delete(p.Observations, slot)
			for _, memory := range []string{"1Ti", "2Gi"} {
				nestedMap(f.resolved, "central")["resources"] = map[string]any{
					"requests": map[string]any{"memory": memory},
					"limits":   map[string]any{"memory": memory},
				}
				f.installSpecConfig()
				f.writer.changedEnsureCalls = nil
				res, err := Migrate(t.Context(), p)
				if err != nil || !res.Changed || !slices.Equal(f.writer.changedEnsureCalls, []string{d.Name}) {
					t.Fatalf("apply %s to %s: %+v, %v, writes=%v", memory, d.Name, res, err, f.writer.changedEnsureCalls)
				}
				if got := f.dedicatedDeployment(slot).Spec.Template.Spec.Containers[0].Resources.Requests.Memory().String(); got != memory {
					t.Fatalf("%s memory request = %s, want %s", d.Name, got, memory)
				}
			}
			res, err := Migrate(t.Context(), p)
			if err != nil || res.Changed || res.Done || currentCheckpoint(p) != checkpointComponentsReady ||
				int(f.sharedReplicas()) != 3-transferred {
				t.Fatalf("advanced before recovery: %+v, %v, shared=%d", res, err, f.sharedReplicas())
			}
			f.migrateUntil(t, nil, 50)
		})
	}
}

func TestAdoptionCorrectsUnreadyCentralBeforeOtherMembers(t *testing.T) {
	for _, checkpoint := range []string{checkpointVerifyingLayout, checkpointRetiringShared, checkpointFinalVerification} {
		t.Run(checkpoint, func(t *testing.T) {
			stubAdoptionFunctions(t)
			f := newAdoptionFixture(t, 3)
			p := f.pass
			f.installJournal(checkpointApplyPending)
			f.migrateUntil(t, func(p *model.Pass) bool { return currentCheckpoint(p) == checkpoint }, 60)

			// All templates need the new configuration. The second member is
			// unavailable, so restarting the first one would lose quorum.
			const slot = 1
			d := f.dedicatedDeployment(slot)
			d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1, UnavailableReplicas: 1}
			if err := f.client.Status().Update(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			delete(p.Pods, slot)
			delete(p.Observations, slot)
			p.AdoptionClients = model.Result{Reason: "ManualUpdateRequired", Message: "OVS rollout is pending"}
			deletes := len(f.writer.deleteCalls)
			for _, memory := range []string{"1Ti", "2Gi"} {
				nestedMap(f.resolved, "central")["resources"] = map[string]any{
					"requests": map[string]any{"memory": memory},
					"limits":   map[string]any{"memory": memory},
				}
				f.installSpecConfig()
				f.writer.changedEnsureCalls = nil
				res, err := Migrate(t.Context(), p)
				if err != nil || !res.Changed || p.State.ActiveSlot != model.SlotName(slot) ||
					!slices.Equal(f.writer.changedEnsureCalls, []string{d.Name}) {
					t.Fatalf("apply %s: %+v, %v, active=%q, writes=%v", memory, res, err, p.State.ActiveSlot, f.writer.changedEnsureCalls)
				}
				if got := f.dedicatedDeployment(slot).Spec.Template.Spec.Containers[0].Resources.Requests.Memory().String(); got != memory {
					t.Fatalf("%s memory request = %s, want %s", d.Name, got, memory)
				}
				if currentCheckpoint(p) != checkpoint || len(f.writer.deleteCalls) != deletes {
					t.Fatalf("advanced while %s was unavailable: %s, deletes=%v", d.Name, currentCheckpoint(p), f.writer.deleteCalls)
				}
			}
			if checkpoint != checkpointFinalVerification {
				// The client rollout may depend on the corrected Central. It must
				// still block source retirement after all three members recover.
				f.migrateUntil(t, func(p *model.Pass) bool {
					return p.State.ActiveSlot == "" && len(f.writer.changedEnsureCalls) == 3
				}, 12)
				res, err := Migrate(t.Context(), p)
				if err != nil || res != p.AdoptionClients || currentCheckpoint(p) != checkpoint || len(f.writer.deleteCalls) != 0 {
					t.Fatalf("client gate: %+v, %v, checkpoint=%s, deletes=%v", res, err, currentCheckpoint(p), f.writer.deleteCalls)
				}
				p.AdoptionClients = model.Result{Done: true}
			}
			f.migrateUntil(t, nil, 20)
			if p.State.ActiveSlot != "" || !slices.Equal(f.writer.deleteCalls, []string{sharedDeploymentName}) {
				t.Fatalf("unexpected final state: active=%q, deletes=%v", p.State.ActiveSlot, f.writer.deleteCalls)
			}
		})
	}
}

func TestRetirementResumesAfterSharedDeletionWithUnreadyCentral(t *testing.T) {
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 3)
	p := f.pass
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, func(p *model.Pass) bool { return currentCheckpoint(p) == checkpointRetiringShared }, 60)
	if res, err := Migrate(t.Context(), p); err != nil || res.Reason != "WaitingForSourceRetirement" || f.sharedReplicas() != -1 {
		t.Fatalf("expected outstanding ReplicaSet after deletion: %+v, %v", res, err)
	}
	f.settle()
	delete(p.Pods, 0)
	delete(p.Observations, 0)
	p.AdoptionClients = model.Result{Reason: "WaitingForWorkloads"}
	p.Images["kubeovn"] = "mirror.example/kube-ovn:" + p.Bundle.Version
	if res, err := Migrate(t.Context(), p); err != nil || currentCheckpoint(p) != checkpointFinalVerification {
		t.Fatalf("retirement blocked after source cleanup: %+v, %v", res, err)
	}
	f.writer.changedEnsureCalls = nil
	res, err := Migrate(t.Context(), p)
	if err != nil || !res.Changed || !slices.Equal(f.writer.changedEnsureCalls, []string{model.CentralName(0)}) || len(f.writer.deleteCalls) != 1 {
		t.Fatalf("resume correction: %+v, %v, writes=%v, deletes=%v", res, err, f.writer.changedEnsureCalls, f.writer.deleteCalls)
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
	if currentCheckpoint(f.pass) != checkpointVerifyingLayout || len(f.writer.deleteCalls) != 0 {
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

	for stepCount := 0; !step().Done; stepCount++ {
		if stepCount == 40 {
			t.Fatalf("adoption did not finish after workloads became ready; checkpoint=%q phase=%q", currentCheckpoint(f.pass), adoptString(f.pass, "phase"))
		}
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

func TestAdoptionWithNoMatchingPingerNodes(t *testing.T) {
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 3)
	p := f.pass
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, func(p *model.Pass) bool { return currentCheckpoint(p) == checkpointVerifyingLayout }, 60)
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: p.Namespace, Name: "kube-ovn-pinger", UID: "pinger", Generation: 1},
		Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{NodeSelector: map[string]string{"probe": "enabled"}},
		}},
		Status: appsv1.DaemonSetStatus{ObservedGeneration: 1},
	}
	if err := f.client.Create(t.Context(), ds); err != nil {
		t.Fatal(err)
	}
	p.State.Inventory[model.Key("DaemonSet", ds.Namespace, ds.Name)] = model.Entry{
		Kind: "DaemonSet", UID: ds.UID, Namespace: ds.Namespace, Name: ds.Name,
	}
	var err error
	p.AdoptionClients, err = health.Evaluate(t.Context(), p, []client.Object{ds})
	if err != nil || !p.AdoptionClients.Done {
		t.Fatalf("pinger health: %+v, %v", p.AdoptionClients, err)
	}
	f.migrateUntil(t, nil, 10)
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

func TestFinalVerificationReconcilesChangedTarget(t *testing.T) {
	for _, tc := range []struct{ name, version, registry string }{
		{"version change", "v1.18.0", "registry.example"},
		{"same version with a different registry", "v1.17.5", "mirror.example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubAdoptionFunctions(t)
			f := newAdoptionFixture(t, 3)
			p := f.pass
			f.bundle.Version = "v1.17.5"
			p.Bundle = f.bundle
			p.Images["kubeovn"] = "registry.example/kube-ovn:" + p.Bundle.Version
			f.installJournal(checkpointApplyPending)
			if err := publishPreview(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			planHash := adoptString(p, adoptionPlanHash)
			f.migrateUntil(t, nil, 60)

			// Restart after the source is gone but before the controller
			// publishes the applied snapshot. The target may have changed.
			p.State.Adoption = roundTripAdoption(t, p.State.Adoption)
			p.Status = map[string]any{}
			p.Bundle.Version = tc.version
			nestedMap(f.resolved, "image")["registry"] = tc.registry
			f.installSpecConfig()
			if result, err := Prepare(t.Context(), p); err != nil || !result.Done {
				t.Fatalf("resume after source retirement: %+v, %v", result, err)
			}
			images, err := release.Images(p.Bundle, p.Config)
			if err != nil {
				t.Fatal(err)
			}
			p.Images = images
			f.writer.changedEnsureCalls = nil
			for slot := range p.State.Bindings {
				member := model.SlotName(slot)
				res, err := Migrate(t.Context(), p)
				if err != nil || res.Done || !res.Changed || p.State.ActiveSlot != member {
					t.Fatalf("start %s: %+v, %v, active=%q", member, res, err, p.State.ActiveSlot)
				}
				// An observation of the previous healthy Pod is insufficient.
				if res, err = Migrate(t.Context(), p); err != nil || res.Done || res.Changed || p.State.ActiveSlot != member {
					t.Fatalf("advanced before %s rolled out: %+v, %v", member, res, err)
				}
				if got := f.writer.changedEnsureCalls; len(got) != slot+1 || got[slot] != model.CentralName(slot) {
					t.Fatalf("unexpected rollout order: %v", got)
				}
				f.settle()
				if res, err = Migrate(t.Context(), p); err != nil || res.Done || p.State.ActiveSlot != "" {
					t.Fatalf("verify %s: %+v, %v", member, res, err)
				}
				if got := p.Pods[slot].Spec.Containers[0].Image; got != tc.registry+"/kube-ovn:"+tc.version {
					t.Fatalf("%s image = %q", member, got)
				}
			}
			if res, err := Migrate(t.Context(), p); err != nil || !res.Done || currentCheckpoint(p) != checkpointFinalVerification {
				t.Fatalf("final verification: %+v, %v, checkpoint=%s", res, err, currentCheckpoint(p))
			}
			if len(f.writer.deleteCalls) != 1 || f.sharedReplicas() != -1 || adoptString(p, adoptionPlanHash) != planHash {
				t.Fatal("target update repeated source retirement or changed the frozen adoption plan")
			}
		})
	}
}

func TestFinalVerificationHoldsCentralRolloutWithUnexpectedVoter(t *testing.T) {
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 3)
	p := f.pass
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, nil, 60)

	// All three local SIDs match, but losing a voter can break a four-voter quorum.
	const extraSID = "a1000000-0000-4000-8000-000000000004"
	for _, observation := range p.Observations {
		observation.NB.Members[extraSID] = "192.0.2.99"
	}
	nestedMap(f.resolved, "central")["resources"] = map[string]any{
		"requests": map[string]any{"memory": "2Gi"}, "limits": map[string]any{"memory": "2Gi"},
	}
	f.installSpecConfig()
	f.writer.changedEnsureCalls = nil
	res, err := Migrate(t.Context(), p)
	if err != nil || res.Done || res.Changed || p.State.ActiveSlot != "" || len(f.writer.changedEnsureCalls) != 0 {
		t.Fatalf("started a rollout with an unexpected NB voter: %+v, %v, writes=%v", res, err, f.writer.changedEnsureCalls)
	}
	for _, observation := range p.Observations {
		delete(observation.NB.Members, extraSID)
	}
	res, err = Migrate(t.Context(), p)
	if err != nil || !res.Changed || p.State.ActiveSlot != model.SlotName(0) ||
		!slices.Equal(f.writer.changedEnsureCalls, []string{model.CentralName(0)}) {
		t.Fatalf("did not resume after NB membership converged: %+v, %v, writes=%v", res, err, f.writer.changedEnsureCalls)
	}
}

func TestFinalVerificationRepairsCentralStrategyDrift(t *testing.T) {
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 1)
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, nil, 40)
	ctx := t.Context()
	target := f.dedicatedDeployment(0)
	// The strategy change leaves the ReplicaSet and Pod template intact.
	rs := &appsv1.ReplicaSet{}
	if err := f.client.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Name + "-rs"}, rs); err != nil {
		t.Fatal(err)
	}
	rs.Spec.Template = target.Spec.Template
	if err := f.client.Update(ctx, rs); err != nil {
		t.Fatal(err)
	}
	live := target.DeepCopy()
	live.Spec.Strategy = appsv1.DeploymentStrategy{
		Type:          appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{},
	}
	if err := f.client.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	f.writer.changedEnsureCalls = nil
	f.migrateUntil(t, nil, 5)
	if !slices.Equal(f.writer.changedEnsureCalls, []string{target.Name}) || f.pass.State.ActiveSlot != "" {
		t.Fatalf("strategy did not converge: writes=%v, active=%q", f.writer.changedEnsureCalls, f.pass.State.ActiveSlot)
	}
	if res, err := health.Evaluate(ctx, f.pass, []client.Object{target}); err != nil || !res.Done {
		t.Fatalf("health after strategy repair: %+v, %v", res, err)
	}
}

func TestFinalVerificationBlocksRolloutOnRecreatedNode(t *testing.T) {
	stubAdoptionFunctions(t)
	f := newAdoptionFixture(t, 1)
	f.installJournal(checkpointApplyPending)
	f.migrateUntil(t, nil, 40)
	node := f.nodes[f.bindings[0].Node].DeepCopy()
	if err := f.client.Delete(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	node.UID, node.ResourceVersion = "replacement-node", ""
	if err := f.client.Create(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	f.pass.Images["kubeovn"] = "mirror.example/kube-ovn:" + f.pass.Bundle.Version
	f.writer.ensureCalls = nil
	res, err := Migrate(t.Context(), f.pass)
	if err != nil || res.Reason != "RecoveryRequired" || !strings.Contains(res.Message, "UID changed") || len(f.writer.ensureCalls) != 0 {
		t.Fatalf("rollout on replaced node: %+v, %v, writes=%v", res, err, f.writer.ensureCalls)
	}
}

func TestFinalVerificationWaitsForControllerCommit(t *testing.T) {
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
	if currentCheckpoint(f.pass) != checkpointFinalVerification {
		t.Fatalf("checkpoint = %q, want %q", currentCheckpoint(f.pass), checkpointFinalVerification)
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
	f.hostHook = func(model.Binding) model.Host {
		return model.Host{Idle: true, Clean: true}
	}
	live, changed, err := ensureCentralDeployment(t.Context(), f.pass, 0, 1)
	if err != nil || !changed || live == nil || deploymentReplicaCount(live) != 1 || dedicatedDeploymentCount(t, f.client) != 1 {
		t.Fatalf("expected a dedicated Deployment on the recorded storage path: changed=%v err=%v", changed, err)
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
	f.hostHook = func(model.Binding) model.Host { return model.Host{Idle: false} }
	if res, err := runAdoptionStep(t, f); err != nil || res.Reason != "WaitingForProcessExit" {
		t.Fatalf("old database process during rollout: %+v, %v", res, err)
	}
	f.hostHook = nil
	if res, err := runAdoptionStep(t, f); err != nil || currentCheckpoint(f.pass) != checkpointStartPending {
		t.Fatalf("successful inspection did not resume the transfer: %+v, %v", res, err)
	}
}

func TestCompletedMemberReactivationWaitsForProcessExit(t *testing.T) {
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
	f.hostHook = func(model.Binding) model.Host { return model.Host{Idle: false} }
	result, err := Migrate(t.Context(), f.pass)
	if err != nil || result.Reason != "WaitingForProcessExit" {
		t.Fatalf("wanted WaitingForProcessExit, got %+v, %v", result, err)
	}
	if len(f.writer.ensureCalls) != 0 || deploymentReplicaCount(f.dedicatedDeployment(slot)) != 0 || f.sharedReplicas() != 2 {
		t.Fatal("changed replica targets while waiting for the old process to exit")
	}
	f.hostHook = func(model.Binding) model.Host {
		return model.Host{Idle: true, Clean: true}
	}
	if res, err := Migrate(t.Context(), f.pass); err != nil || deploymentReplicaCount(f.dedicatedDeployment(slot)) != 1 || f.sharedReplicas() != 2 {
		t.Fatalf("failed to restore the verified member before the next reduction: %+v, %v", res, err)
	}
}
