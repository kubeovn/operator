package controller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func helmAdoptionFixture(t *testing.T) *Reconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := apiextv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("installation-a")
	install.SetGeneration(1)
	install.SetFinalizers([]string{model.Finalizer})
	install.Object["spec"] = map[string]any{"adoption": map[string]any{"mode": "Adopt", "releaseName": "network", "releaseNamespace": "store"}}
	var sequence int
	mapper := meta.NewDefaultRESTMapper(nil)
	c := fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithStatusSubresource(install, model.Member()).WithObjects(install).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			sequence++
			obj.SetUID(types.UID(fmt.Sprintf("uid-%d", sequence)))
			switch v := obj.(type) {
			case *apiextv1.CustomResourceDefinition:
				establishTestCRD(mapper, v)
			case *corev1.Service:
				if v.Spec.ClusterIP == "" {
					v.Spec.ClusterIP = fmt.Sprintf("10.96.1.%d", sequence)
				}
			case *appsv1.Deployment, *appsv1.DaemonSet:
				obj.SetGeneration(1)
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	r := New(c, contractBundle(), nil)
	r.db = &installedObservationDB{binding: model.Binding{
		Node: "node-a", Address: "192.0.2.10", StorageID: "source-disk", StoragePath: "/etc/origin/ovn",
		NBCID: "aaaaaaaa-0000-4000-8000-000000000000", NBSID: "00000000-0000-4000-8000-000000000001",
		SBCID: "bbbbbbbb-0000-4000-8000-000000000000", SBSID: "11111111-0000-4000-8000-000000000002",
	}}
	seedHelmAdoptionSource(t, r)

	return r
}

func TestAdoptionReducesCentralWhileClientsAreRollingOut(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	// Keep the release constant to isolate the rollout dependency from OVS version pinning.
	r.bundle.Version = "v1.16.21"
	r.bundle.MinimumAdoptVersion = r.bundle.Version
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	key := client.ObjectKey{Namespace: "kube-system", Name: "ovn-central"}
	var endpointsPublished bool
	for range 12 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		var shared appsv1.Deployment
		if err := r.client.Get(ctx, key, &shared); err != nil {
			t.Fatal(err)
		}
		if *shared.Spec.Replicas == 0 {
			var cni appsv1.DaemonSet
			if err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: "kube-ovn-cni"}, &cni); err != nil {
				t.Fatal(err)
			}
			if !endpointsPublished || cni.Status.NumberReady != 0 {
				t.Fatalf("unexpected reduction: member endpoints=%t, ready CNI Pods=%d", endpointsPublished, cni.Status.NumberReady)
			}
			return
		}
		if endpointsPublished {
			continue
		}
		var svc corev1.Service
		err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: model.CentralName(0)}, &svc)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		// Simulate EndpointSlice reconciliation for the slot Service only.
		var nb, sb discoveryv1.EndpointSlice
		for name, es := range map[string]*discoveryv1.EndpointSlice{"ovn-nb-slice": &nb, "ovn-sb-slice": &sb} {
			if err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name}, es); err != nil {
				t.Fatal(err)
			}
		}
		nb.ObjectMeta = metav1.ObjectMeta{
			Name: "member-slice", Namespace: key.Namespace,
			Labels:          map[string]string{discoveryv1.LabelServiceName: svc.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(&svc, corev1.SchemeGroupVersion.WithKind("Service"))},
		}
		nb.Ports = append(nb.Ports, sb.Ports...)
		if err := r.client.Create(ctx, &nb); err != nil {
			t.Fatal(err)
		}
		endpointsPublished = true
	}
	t.Fatal("ready Central did not start migration with an unready CNI DaemonSet")
}

func TestUnsupportedAdoptionSourceStopsBeforeTransfer(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	const sourceVersion = "v1.16.21"
	if r.bundle.MinimumAdoptVersion != "v1.16.23" {
		t.Fatalf("fixture minimum adoption version = %q", r.bundle.MinimumAdoptVersion)
	}
	before := snapshotAdoptionSources(t, r, "kube-system")
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}

	for attempt := range 2 {
		// The same release check must hold for immediate adoption and paused preview.
		if attempt == 1 {
			current := installationFor(t, r.client)
			section(section(current.Object, "spec"), "upgrade")["paused"] = true
			if err := r.client.Update(ctx, current); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("attempt %d: Reconcile() error = %v", attempt+1, err)
		}
		current := installationFor(t, r.client)
		status := current.Object["status"].(map[string]any)
		if phase := str(status, "adoption", "phase"); phase != "PreparingTarget" {
			t.Fatalf("attempt %d: adoption phase = %q, want PreparingTarget", attempt+1, phase)
		}
		if reason := str(status, "adoption", "reason"); reason != "UnsupportedReleaseProfile" {
			t.Fatalf("attempt %d: adoption reason = %q, want UnsupportedReleaseProfile", attempt+1, reason)
		}
		if phase := str(status, "adoption", "configImport", "phase"); phase != "Succeeded" {
			t.Fatalf("attempt %d: config import phase = %q, want Succeeded", attempt+1, phase)
		}
		message := str(status, "adoption", "message")
		for _, want := range []string{"unsupported release profile", `source.version="` + sourceVersion + `"`, `older than minimumAdoptVersion="v1.16.23"`} {
			if !strings.Contains(message, want) {
				t.Fatalf("attempt %d: diagnostic %q lacks %q", attempt+1, message, want)
			}
		}
		checkCondition(t, status, "Degraded", "True", "UnsupportedReleaseProfile")
		checkCondition(t, status, "Upgradeable", "False", "UnsupportedReleaseProfile")
		publicAdoption, ok := status["adoption"].(map[string]any)
		if !ok {
			t.Fatalf("attempt %d: missing adoption status: %#v", attempt+1, status["adoption"])
		}
		if _, exists := publicAdoption["plan"]; exists {
			t.Fatalf("attempt %d: public adoption status exposed internal plan: %#v", attempt+1, publicAdoption["plan"])
		}
		if _, exists := publicAdoption["planRef"]; exists {
			t.Fatalf("attempt %d: public adoption status exposed planRef: %#v", attempt+1, publicAdoption["planRef"])
		}
		assertPublicAdoptionWhitelist(t, publicAdoption)
		if str(status, "adoption", "lastCheckpoint") != "" || str(status, "adoption", "planHash") != "" {
			t.Fatalf("attempt %d: rejected source reached checkpoint %q or published planHash %q", attempt+1,
				str(status, "adoption", "lastCheckpoint"), str(status, "adoption", "planHash"))
		}

		passed := openPass(t, r, current)
		if passed.State.Release != nil || passed.State.ActiveSlot != "" || passed.State.Pending != nil || len(passed.State.Inventory) != 0 {
			t.Fatalf("attempt %d: rejected adoption prepared transfer state: release=%v active=%q pending=%+v inventory=%v",
				attempt+1, passed.State.Release, passed.State.ActiveSlot, passed.State.Pending, passed.State.Inventory)
		}
		for _, key := range []string{"transferStarted", "networkWriteStarted", "metadataTransferDone", "scaleWriteStarted"} {
			if passed.State.Adoption[key] == true {
				t.Fatalf("attempt %d: rejected adoption set %s", attempt+1, key)
			}
		}
		if _, exists := passed.State.Adoption["plan"]; exists {
			t.Fatalf("attempt %d: unsupported source stored an adoption plan", attempt+1)
		}
		if _, exists := passed.State.Adoption["planHash"]; exists {
			t.Fatalf("attempt %d: unsupported source stored planHash", attempt+1)
		}
		checkpointAdoption, _ := reconciliationFor(t, current)["adoption"].(map[string]any)
		if _, exists := checkpointAdoption["plan"]; exists {
			t.Fatalf("attempt %d: rejected source stored a plan in reconciliation", attempt+1)
		}
		if _, exists := checkpointAdoption["planHash"]; exists {
			t.Fatalf("attempt %d: rejected source stored planHash in reconciliation", attempt+1)
		}
		after := snapshotAdoptionSources(t, r, "kube-system")
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("attempt %d: rejected adoption changed source resources or Helm history", attempt+1)
		}
		assertNoJournalConfigMaps(t, r.client)
	}

	// Correcting the bundle profile admits the same recorded import on the next
	// pass. The pause keeps the assertion before version pinning and the first
	// network write while still proving that the corrected bundle can be driven.
	r.bundle.MinimumAdoptVersion = sourceVersion
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("corrected bundle Reconcile() error = %v", err)
	}
	corrected := installationFor(t, r.client)
	status := corrected.Object["status"].(map[string]any)
	if phase, reason := str(status, "adoption", "phase"), str(status, "adoption", "reason"); phase != "Paused" || reason != "UpgradePaused" {
		t.Fatalf("corrected bundle adoption phase/reason = %q/%q, want Paused/UpgradePaused", phase, reason)
	}
	planHash := str(status, "adoption", "planHash")
	if planHash == "" {
		t.Fatal("corrected bundle did not publish status.adoption.planHash")
	}
	publicAdoption, ok := status["adoption"].(map[string]any)
	if !ok {
		t.Fatalf("missing public adoption status: %#v", status["adoption"])
	}
	for _, key := range []string{"plan", "planRef"} {
		if _, exists := publicAdoption[key]; exists {
			t.Fatalf("public adoption status exposed %s: %#v", key, publicAdoption[key])
		}
	}
	assertPublicAdoptionWhitelist(t, publicAdoption)
	passed := openPass(t, r, corrected)
	passedAdoption := passed.State.Adoption
	plan, ok := passedAdoption["plan"].(map[string]any)
	if !ok || len(plan) == 0 {
		t.Fatalf("corrected pause did not persist structured adoption plan: %#v", passedAdoption["plan"])
	}
	if str(passedAdoption, "planHash") != planHash {
		t.Fatalf("state planHash = %q, want public %q", str(passedAdoption, "planHash"), planHash)
	}
	for key, want := range map[string]any{
		"schemaVersion":     int64(1),
		"installationUID":   string(corrected.GetUID()),
		"releaseName":       "network",
		"releaseNamespace":  "store",
		"helmRevision":      int64(7),
		"sourceVersion":     sourceVersion,
		"targetVersion":     r.bundle.Version,
		"targetImageDigest": r.bundle.Digests["kubeovn"],
	} {
		if got := plan[key]; !reflect.DeepEqual(got, want) {
			t.Fatalf("adoption plan %s = %#v, want %#v", key, got, want)
		}
	}
	for _, key := range []string{"sourceHash", "configHash"} {
		if value, _ := plan[key].(string); value == "" {
			t.Fatalf("adoption plan %s is empty: %#v", key, plan[key])
		}
	}
	checkpoint := reconciliationFor(t, corrected)
	checkpointAdoption, ok := checkpoint["adoption"].(map[string]any)
	if !ok || !reflect.DeepEqual(checkpointAdoption["plan"], plan) {
		t.Fatalf("reconciliation adoption plan = %#v, want %#v", checkpointAdoption["plan"], plan)
	}
	if checkpointAdoption["planHash"] != planHash {
		t.Fatalf("reconciliation planHash = %#v, want %q", checkpointAdoption["planHash"], planHash)
	}
	if lastAdoption, ok := checkpoint["lastAdoption"].(map[string]any); ok {
		if _, exists := lastAdoption["plan"]; exists {
			t.Fatalf("active preview duplicated into lastAdoption: %#v", lastAdoption)
		}
	}
	if got := countJSONKey(status, "plan"); got != 1 {
		t.Fatalf("structured plan appears %d times in status, want 1", got)
	}
	if got := countJSONKey(status, "planRef"); got != 0 {
		t.Fatalf("status contains %d planRef fields, want 0", got)
	}
	if passed.State.Release != nil || len(passed.State.Inventory) != 0 || passed.State.Adoption["transferStarted"] == true ||
		passed.State.Adoption["networkWriteStarted"] == true {
		t.Fatalf("paused corrected redrive crossed the transfer boundary: release=%v inventory=%v adoption=%v",
			passed.State.Release, passed.State.Inventory, passed.State.Adoption)
	}
	if after := snapshotAdoptionSources(t, r, "kube-system"); !reflect.DeepEqual(before, after) {
		t.Fatal("corrected paused preview changed source resources or Helm history")
	}
	assertNoJournalConfigMaps(t, r.client)

	// A preview frozen internally for an earlier supported target is withheld
	// publicly if the target later becomes unsupported before transfer starts.
	r.bundle.MinimumAdoptVersion = "v1.99.0"
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unsupported redrive Reconcile() error = %v", err)
	}
	withheld := installationFor(t, r.client)
	withheldStatus := withheld.Object["status"].(map[string]any)
	if phase, reason := str(withheldStatus, "adoption", "phase"), str(withheldStatus, "adoption", "reason"); phase != "PreparingTarget" || reason != "UnsupportedReleaseProfile" {
		t.Fatalf("withheld adoption phase/reason = %q/%q, want PreparingTarget/UnsupportedReleaseProfile", phase, reason)
	}
	if hash := str(withheldStatus, "adoption", "planHash"); hash != "" {
		t.Fatalf("unsupported pre-transfer target published planHash %q", hash)
	}
	withheldPublicAdoption, _ := withheldStatus["adoption"].(map[string]any)
	for _, key := range []string{"plan", "planRef"} {
		if _, exists := withheldPublicAdoption[key]; exists {
			t.Fatalf("withheld public adoption status exposed %s: %#v", key, withheldPublicAdoption[key])
		}
	}
	assertPublicAdoptionWhitelist(t, withheldPublicAdoption)
	withheldCheckpoint, ok := reconciliationFor(t, withheld)["adoption"].(map[string]any)
	if !ok || withheldCheckpoint["planHash"] != planHash || !reflect.DeepEqual(withheldCheckpoint["plan"], plan) {
		t.Fatalf("withheld checkpoint lost stored plan: %#v", withheldCheckpoint)
	}
	if got := countJSONKey(withheldStatus, "plan"); got != 1 {
		t.Fatalf("withheld status contains %d structured plans, want 1 stored once", got)
	}
	assertNoJournalConfigMaps(t, r.client)

	// Withdrawing the paused request removes the Installation without deleting
	// the Helm source or creating Operator state ConfigMaps.
	if err := r.client.Delete(ctx, withheld); err != nil {
		t.Fatalf("delete paused Installation: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("withdraw paused Installation: %v", err)
	}
	if err := r.client.Get(ctx, client.ObjectKey{Name: model.Name}, model.Installation()); !apierrors.IsNotFound(err) {
		t.Fatalf("paused Installation after withdrawal: %v", err)
	}
	if after := snapshotAdoptionSources(t, r, "kube-system"); !reflect.DeepEqual(before, after) {
		t.Fatal("withdrawal changed source resources or Helm history")
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestInvalidEditedTargetKeepsVerifiedImportAndRecomputesPreview(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	// The shared fixture source is v1.16.21 below the default minimum. Admit
	// it for this regression only; unsupported-version tests keep the default.
	r.bundle.MinimumAdoptVersion = "v1.16.21"
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	install := installationFor(t, r.client)
	section(section(install.Object, "spec"), "upgrade")["paused"] = true
	if err := r.client.Update(ctx, install); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial Reconcile() error = %v", err)
	}
	initial := installationFor(t, r.client)
	initialStatus := initial.Object["status"].(map[string]any)
	if phase, reason := str(initialStatus, "adoption", "phase"), str(initialStatus, "adoption", "reason"); phase != "Paused" || reason != "UpgradePaused" {
		t.Fatalf("initial adoption phase/reason = %q/%q", phase, reason)
	}
	originalHash := str(initialStatus, "adoption", "planHash")
	if originalHash == "" {
		t.Fatal("initial paused preview did not publish planHash")
	}
	originalImport := copyJSONMap(t, initialStatus["adoption"].(map[string]any)["configImport"].(map[string]any))
	initialAdoption := openPass(t, r, initial).State.Adoption
	initialPlan := initialAdoption["plan"].(map[string]any)
	originalSourceHash, originalPlanConfigHash := str(initialPlan, "sourceHash"), str(initialPlan, "configHash")
	originalEvidence := map[string]any{
		"configImport":   originalImport,
		"importedConfig": copyJSONMap(t, initialAdoption["importedConfig"].(map[string]any)),
		"sourceHash":     initialAdoption["sourceHash"],
		"configHash":     initialAdoption["configHash"],
		"helmRevision":   initialAdoption["helmRevision"],
	}
	evidence := func(adoption map[string]any) map[string]any {
		return map[string]any{
			"configImport":   adoption["configImport"],
			"importedConfig": adoption["importedConfig"],
			"sourceHash":     adoption["sourceHash"],
			"configHash":     adoption["configHash"],
			"helmRevision":   adoption["helmRevision"],
		}
	}
	beforeSources := snapshotAdoptionSources(t, r, "kube-system")
	editTarget := func(lease string) {
		t.Helper()
		live := installationFor(t, r.client)
		leader := map[string]any{"leaseDuration": lease, "renewDeadline": "15s", "retryPeriod": "2s"}
		if err := unstructured.SetNestedMap(live.Object, leader, "spec", "config", "controller", "leaderElection"); err != nil {
			t.Fatal(err)
		}
		live.SetGeneration(live.GetGeneration() + 1)
		if err := r.client.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}

	editTarget("10s")
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("invalid target Reconcile() error = %v", err)
	}
	invalid := installationFor(t, r.client)
	invalidStatus := invalid.Object["status"].(map[string]any)
	if phase, reason := str(invalidStatus, "adoption", "phase"), str(invalidStatus, "adoption", "reason"); phase != "Paused" || reason != "InvalidConfiguration" {
		t.Fatalf("invalid target adoption phase/reason = %q/%q", phase, reason)
	}
	if message := str(invalidStatus, "adoption", "message"); !strings.Contains(message, "leaseDuration must exceed renewDeadline") {
		t.Fatalf("invalid target message = %q", message)
	}
	if hash := str(invalidStatus, "adoption", "planHash"); hash != "" {
		t.Fatalf("invalid target exposed stale planHash %q", hash)
	}
	invalidPublic := invalidStatus["adoption"].(map[string]any)
	if got := copyJSONMap(t, invalidPublic["configImport"].(map[string]any)); !reflect.DeepEqual(got, originalImport) {
		t.Fatalf("invalid target changed configImport: %#v", got)
	}
	assertPublicAdoptionWhitelist(t, invalidPublic)
	checkCondition(t, invalidStatus, "Degraded", "True", "InvalidConfiguration")
	if got := countJSONKey(invalidStatus, "plan"); got != 0 {
		t.Fatalf("invalid status contains %d stale plans", got)
	}
	invalidCheckpointAdoption, ok := reconciliationFor(t, invalid)["adoption"].(map[string]any)
	if !ok {
		t.Fatalf("invalid checkpoint missing adoption state: %#v", reconciliationFor(t, invalid))
	}
	for _, key := range []string{"plan", "planHash"} {
		if _, exists := invalidCheckpointAdoption[key]; exists {
			t.Fatalf("invalid checkpoint retained stale %s", key)
		}
	}
	if got := evidence(openPass(t, r, invalid).State.Adoption); !reflect.DeepEqual(got, originalEvidence) {
		t.Fatalf("invalid target changed verified import evidence: %#v", got)
	}
	if lease, _, _ := unstructured.NestedString(invalid.Object, "spec", "config", "controller", "leaderElection", "leaseDuration"); lease != "10s" {
		t.Fatalf("invalid target config was rewritten to %q", lease)
	}
	if after := snapshotAdoptionSources(t, r, "kube-system"); !reflect.DeepEqual(beforeSources, after) {
		t.Fatal("invalid target changed source resources or Helm history")
	}

	editTarget("55s")
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("corrected target Reconcile() error = %v", err)
	}
	corrected := installationFor(t, r.client)
	correctedStatus := corrected.Object["status"].(map[string]any)
	if phase, reason := str(correctedStatus, "adoption", "phase"), str(correctedStatus, "adoption", "reason"); phase != "Paused" || reason != "UpgradePaused" {
		t.Fatalf("corrected adoption phase/reason = %q/%q", phase, reason)
	}
	newHash := str(correctedStatus, "adoption", "planHash")
	if newHash == "" || newHash == originalHash {
		t.Fatalf("corrected planHash = %q, want fresh hash (original %q)", newHash, originalHash)
	}
	correctedPublic := correctedStatus["adoption"].(map[string]any)
	if got := copyJSONMap(t, correctedPublic["configImport"].(map[string]any)); !reflect.DeepEqual(got, originalImport) {
		t.Fatalf("corrected target changed configImport: %#v", got)
	}
	assertPublicAdoptionWhitelist(t, correctedPublic)
	checkCondition(t, correctedStatus, "Degraded", "False", "")
	correctedAdoption, ok := reconciliationFor(t, corrected)["adoption"].(map[string]any)
	if !ok {
		t.Fatalf("corrected checkpoint missing adoption state: %#v", reconciliationFor(t, corrected))
	}
	plan, ok := correctedAdoption["plan"].(map[string]any)
	if !ok || len(plan) == 0 || correctedAdoption["planHash"] != newHash {
		t.Fatalf("corrected checkpoint plan/hash = %#v/%#v, want plan and %q", correctedAdoption["plan"], correctedAdoption["planHash"], newHash)
	}
	if str(plan, "installationUID") != string(corrected.GetUID()) || str(plan, "sourceHash") != originalSourceHash ||
		str(plan, "configHash") == originalPlanConfigHash || str(plan, "releaseName") != "network" || str(plan, "releaseNamespace") != "store" {
		t.Fatalf("corrected plan identity/evidence mismatch: %#v", plan)
	}
	if got := countJSONKey(correctedStatus, "plan"); got != 1 {
		t.Fatalf("corrected status contains %d plans, want 1", got)
	}
	correctedState := openPass(t, r, corrected).State.Adoption
	if str(correctedState, "planHash") != newHash || !reflect.DeepEqual(evidence(correctedState), originalEvidence) {
		t.Fatalf("corrected state lost import evidence or planHash: %#v", correctedState)
	}
	if got := copyJSONMap(t, correctedState["plan"].(map[string]any)); !reflect.DeepEqual(got, plan) {
		t.Fatalf("corrected state plan = %#v, want %#v", got, plan)
	}
	if after := snapshotAdoptionSources(t, r, "kube-system"); !reflect.DeepEqual(beforeSources, after) {
		t.Fatal("corrected target changed source resources or Helm history")
	}
	assertNoJournalConfigMaps(t, r.client)
}

type adoptionSourceState struct {
	Deployments []appsv1.Deployment
	Services    []corev1.Service
	Pods        []corev1.Pod
	ConfigMaps  []corev1.ConfigMap
	Helm        corev1.Secret
}

func snapshotAdoptionSources(t *testing.T, r *Reconciler, namespace string) adoptionSourceState {
	t.Helper()
	ctx := t.Context()
	var deployments appsv1.DeploymentList
	if err := r.client.List(ctx, &deployments, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var services corev1.ServiceList
	if err := r.client.List(ctx, &services, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := r.client.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var configMaps corev1.ConfigMapList
	if err := r.client.List(ctx, &configMaps, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var history corev1.Secret
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: "store", Name: "sh.helm.release.v1.network.v7"}, &history); err != nil {
		t.Fatal(err)
	}
	return adoptionSourceState{
		Deployments: deployments.Items,
		Services:    services.Items,
		Pods:        pods.Items,
		ConfigMaps:  configMaps.Items,
		Helm:        history,
	}
}

func seedHelmAdoptionSource(t *testing.T, r *Reconciler) {
	t.Helper()
	const (
		namespace   = "kube-system"
		storageNS   = "store"
		sourceImage = "mirror.example/acp/kube-ovn:v1.16.21"
		storagePath = "/etc/origin/ovn"
		address     = "192.0.2.10"
		digest      = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	ctx := t.Context()
	create := func(obj client.Object) {
		t.Helper()
		if err := r.client.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"kubernetes.io/hostname": "node-a"}},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: address}},
			NodeInfo:  corev1.NodeSystemInfo{Architecture: "amd64"},
		},
	}
	create(node)

	labels := map[string]string{"app": "ovn-central"}
	one := int32(1)
	podSpec := corev1.PodSpec{
		HostNetwork: true,
		Volumes: []corev1.Volume{{
			Name:         "host-config-ovn",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: storagePath}},
		}},
		Containers: []corev1.Container{{
			Name: "ovn-central", Image: sourceImage, ImagePullPolicy: corev1.PullIfNotPresent,
			Env:          []corev1.EnvVar{{Name: "NODE_IPS", Value: address}, {Name: "ENABLE_SSL", Value: "false"}},
			VolumeMounts: []corev1.VolumeMount{{Name: "host-config-ovn", MountPath: "/etc/ovn"}},
		}},
	}
	deployment := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central", Namespace: namespace, Generation: 1,
			Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			Annotations: map[string]string{"meta.helm.sh/release-name": "network", "meta.helm.sh/release-namespace": storageNS},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: podSpec},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
	}
	create(deployment)

	replicaSet := &appsv1.ReplicaSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central-rs", Namespace: namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(deployment, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		},
	}
	create(replicaSet)

	ready := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central-0", Namespace: namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(replicaSet, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))},
		},
		Spec: *podSpec.DeepCopy(),
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: address, PodIPs: []corev1.PodIP{{IP: address}},
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "ovn-central", ImageID: "docker-pullable://mirror.example/acp/kube-ovn@" + digest}},
		},
	}
	pod.Spec.NodeName = node.Name
	create(pod)

	manifestObjects := []client.Object{deployment}
	protocol := corev1.ProtocolTCP
	for _, svc := range []struct {
		name string
		ip   string
		port int32
	}{{"ovn-nb", "10.96.0.9", 6641}, {"ovn-sb", "10.96.0.10", 6642}} {
		service := &corev1.Service{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: metav1.ObjectMeta{
				Name: svc.name, Namespace: namespace,
				Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
				Annotations: map[string]string{"meta.helm.sh/release-name": "network", "meta.helm.sh/release-namespace": storageNS},
			},
			Spec: corev1.ServiceSpec{
				ClusterIP: svc.ip, Selector: labels,
				Ports: []corev1.ServicePort{{Name: svc.name, Port: svc.port, Protocol: corev1.ProtocolTCP}},
			},
		}
		create(service)
		endpointSlice := &discoveryv1.EndpointSlice{
			TypeMeta: metav1.TypeMeta{APIVersion: discoveryv1.SchemeGroupVersion.String(), Kind: "EndpointSlice"},
			ObjectMeta: metav1.ObjectMeta{
				Name: svc.name + "-slice", Namespace: namespace,
				Labels:          map[string]string{discoveryv1.LabelServiceName: svc.name},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service"))},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Ports:       []discoveryv1.EndpointPort{{Name: &svc.name, Port: &svc.port, Protocol: &protocol}},
			Endpoints: []discoveryv1.Endpoint{{
				Addresses: []string{address}, Conditions: discoveryv1.EndpointConditions{Ready: &ready},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: pod.Name, Namespace: namespace, UID: pod.UID},
			}},
		}
		create(endpointSlice)
		manifestObjects = append(manifestObjects, service)
	}

	release := map[string]any{
		"name": "network", "namespace": storageNS, "version": int64(7), "manifest": helmManifest(t, manifestObjects...),
		"info": map[string]any{"status": "deployed"},
		"chart": map[string]any{
			"metadata": map[string]any{"name": "cpaas-kube-ovn", "version": "v4.5.9", "appVersion": "v1.16.21"},
			"values": map[string]any{
				"namespace": namespace, "OVN_CENTRAL_MODE": "cluster", "MASTER_NODES": address,
				"networking": map[string]any{"NET_STACK": "ipv4"},
				"ipv4": map[string]any{
					"POD_CIDR": "10.24.0.0/16", "POD_GATEWAY": "10.24.0.1",
					"SVC_CIDR": "10.96.0.0/12", "JOIN_CIDR": "100.64.0.0/16",
				},
			},
		},
		"config": map[string]any{},
	}
	history := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sh.helm.release.v1.network.v7", Namespace: storageNS,
			Labels: map[string]string{"owner": "helm", "name": "network", "status": "deployed", "version": "7"},
		},
		Type: "helm.sh/release.v1",
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString([]byte(jsonText(t, release))))},
	}
	create(history)
}

func helmManifest(t *testing.T, objects ...client.Object) string {
	t.Helper()
	converter := runtime.DefaultUnstructuredConverter
	documents := make([]string, 0, len(objects))
	for _, object := range objects {
		raw, err := converter.ToUnstructured(object)
		if err != nil {
			t.Fatal(err)
		}
		switch object.(type) {
		case *appsv1.Deployment:
			raw["apiVersion"], raw["kind"] = "apps/v1", "Deployment"
		case *corev1.Service:
			raw["apiVersion"], raw["kind"] = "v1", "Service"
		default:
			t.Fatalf("unexpected manifest object %T", object)
		}
		delete(raw, "status")
		metadata, ok := raw["metadata"].(map[string]any)
		if !ok {
			t.Fatalf("manifest object %T has no metadata map", object)
		}
		for _, key := range []string{"uid", "resourceVersion", "generation", "creationTimestamp", "managedFields", "ownerReferences"} {
			delete(metadata, key)
		}
		documents = append(documents, jsonText(t, raw))
	}
	return strings.Join(documents, "\n---\n")
}

func jsonText(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
