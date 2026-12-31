package journal

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	statusTestNamespace      = "kube-system"
	statusTestOtherNamespace = "kube-ovn"
	statusTestUID            = types.UID("11111111-1111-1111-1111-111111111111")
	statusTestOtherUID       = types.UID("22222222-2222-2222-2222-222222222222")
)

func TestPackIsDeterministicAndPreservesInt64(t *testing.T) {
	first := map[string]any{
		"large": int64(9007199254740993),
		"nested": map[string]any{
			"z": int64(1),
			"a": int64(-2),
		},
	}
	second := map[string]any{
		"nested": map[string]any{
			"a": int64(-2),
			"z": int64(1),
		},
		"large": int64(9007199254740993),
	}

	firstData, err := Pack(first)
	if err != nil {
		t.Fatalf("Pack(first) error = %v", err)
	}
	secondData, err := Pack(second)
	if err != nil {
		t.Fatalf("Pack(second) error = %v", err)
	}
	if !bytes.Equal(firstData, secondData) {
		t.Fatalf("Pack() output is not deterministic:\nfirst  = %x\nsecond = %x", firstData, secondData)
	}

	decoded := map[string]any{}
	if err := Unpack(firstData, &decoded); err != nil {
		t.Fatalf("Unpack() error = %v", err)
	}
	large, ok := decoded["large"].(int64)
	if !ok || large != int64(9007199254740993) {
		t.Fatalf("decoded large value = %#v (%T), want int64(9007199254740993)", decoded["large"], decoded["large"])
	}
	nested, ok := decoded["nested"].(map[string]any)
	if !ok {
		t.Fatalf("decoded nested value = %#v (%T), want map[string]any", decoded["nested"], decoded["nested"])
	}
	if got, ok := nested["a"].(int64); !ok || got != -2 {
		t.Fatalf("decoded nested[a] = %#v (%T), want int64(-2)", nested["a"], nested["a"])
	}
}

func TestPackUnpackKubernetesObject(t *testing.T) {
	replicas := int32(3)
	deployment := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ovn-central1",
			Namespace: "kube-system",
			UID:       types.UID("deployment-uid"),
			Labels:    map[string]string{"app": "ovn-central"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ovn-central"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ovn-central"}},
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{"kubernetes.io/hostname": "node-a"},
					Containers: []corev1.Container{{
						Name:  "central",
						Image: "registry.example/ovn:1.16.0",
						Args:  []string{"--role=central"},
					}},
				},
			},
		},
	}
	packed, err := Pack(deployment)
	if err != nil {
		t.Fatalf("Pack(Deployment) error = %v", err)
	}
	var decoded appsv1.Deployment
	if err := Unpack(packed, &decoded); err != nil {
		t.Fatalf("Unpack(Deployment) error = %v", err)
	}
	if !reflect.DeepEqual(&decoded, deployment) {
		t.Fatalf("Deployment round trip mismatch:\ngot  = %#v\nwant = %#v", &decoded, deployment)
	}
}

func TestUnpackRejectsCorruptPayload(t *testing.T) {
	valid, err := Pack(map[string]any{"value": int64(1)})
	if err != nil {
		t.Fatalf("Pack() error = %v", err)
	}
	cases := []struct {
		name string
		data []byte
	}{
		{name: "empty", data: nil},
		{name: "not gzip", data: []byte("not gzip")},
		{name: "truncated gzip", data: valid[:len(valid)/2]},
		{name: "invalid json", data: gzipTestData(t, []byte("{"))},
		{name: "trailing json", data: gzipTestData(t, []byte(`{"value":1}{"value":2}`))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var decoded map[string]any
			if err := Unpack(tc.data, &decoded); err == nil {
				t.Fatalf("Unpack(%q) unexpectedly succeeded with %#v", tc.name, decoded)
			}
		})
	}
}

func TestStatusPersistenceRoundTripAndNoOp(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, map[string]any{
		"currentVersion": "v1.16.23",
		"conditions":     []any{map[string]any{"type": "Available", "status": "True"}},
	})
	installation.SetLabels(map[string]string{"example.com/keep": "label"})
	installation.SetFinalizers([]string{"example.com/finalizer"})
	client := newStatusClient(t, installation)
	live := statusTestLiveInstallation(t, client)

	pass := &model.Pass{
		Installation: live,
		Client:       client,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status: map[string]any{
			"currentVersion": "v1.16.23",
			"conditions":     []any{map[string]any{"type": "Available", "status": "True"}},
		},
	}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if store.Exists {
		t.Fatal("Open() on an empty Installation returned Exists=true")
	}
	if store.State == nil || pass.State != store.State {
		t.Fatal("Open() did not share State with the pass")
	}
	if store.Namespace != statusTestNamespace || pass.Namespace != statusTestNamespace {
		t.Fatalf("fresh namespace = %q, pass = %q; want %q", store.Namespace, pass.Namespace, statusTestNamespace)
	}
	if store.State.InstallationUID != statusTestUID {
		t.Fatalf("State.InstallationUID = %q, want %q", store.State.InstallationUID, statusTestUID)
	}
	if store.State.Inventory == nil || store.State.Source == nil || store.State.Bootstrap == nil ||
		store.State.Adoption == nil || store.State.Upgrade == nil || store.State.Move == nil ||
		store.State.Progress == nil || store.State.Overrides == nil {
		t.Fatalf("initial State maps are incomplete: %#v", store.State)
	}

	populateStatusTestState(t, store.State)
	beforeRV := live.GetResourceVersion()
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if !store.Exists {
		t.Fatal("Save() did not set Exists=true")
	}
	if pass.Installation.GetResourceVersion() == beforeRV {
		t.Fatalf("Save() left resourceVersion %q unchanged", beforeRV)
	}
	if pass.State != store.State {
		t.Fatal("Save() detached State from the pass")
	}

	persisted := statusTestLiveInstallation(t, client)
	if persisted.GetResourceVersion() != pass.Installation.GetResourceVersion() {
		t.Fatalf("pass resourceVersion = %q, live = %q", pass.Installation.GetResourceVersion(), persisted.GetResourceVersion())
	}
	if got := persisted.GetLabels()["example.com/keep"]; got != "label" {
		t.Fatalf("labels after Save() = %#v", persisted.GetLabels())
	}
	if got := persisted.GetFinalizers(); !reflect.DeepEqual(got, []string{"example.com/finalizer"}) {
		t.Fatalf("finalizers after Save() = %#v", got)
	}
	status, found, err := unstructured.NestedMap(persisted.Object, "status")
	if err != nil || !found {
		t.Fatalf("read status: found=%v err=%v", found, err)
	}
	if status["currentVersion"] != "v1.16.23" {
		t.Fatalf("unrelated public status lost: %#v", status)
	}
	reconciliation, ok := status["reconciliation"].(map[string]any)
	if !ok {
		t.Fatalf("status.reconciliation = %#v, want object", status["reconciliation"])
	}
	if reconciliation["installationUID"] != string(statusTestUID) || reconciliation["namespace"] != statusTestNamespace {
		t.Fatalf("checkpoint identity = %#v", reconciliation)
	}
	if _, ok := reconciliation["move"]; ok {
		t.Fatal("checkpoint persisted State.Move directly")
	}
	if _, ok := reconciliation["state"]; ok {
		t.Fatal("checkpoint contains a compressed whole-state blob")
	}

	bindings, ok := reconciliation["bindings"].([]any)
	if !ok || len(bindings) != 1 {
		t.Fatalf("reconciliation bindings = %#v", reconciliation["bindings"])
	}
	binding, ok := bindings[0].(map[string]any)
	if !ok {
		t.Fatalf("binding = %#v", bindings[0])
	}
	for key, want := range map[string]any{
		"node":        "node-a",
		"nodeUID":     "node-uid-a",
		"address":     "192.0.2.10",
		"storagePath": "/var/lib/openvswitch",
		"nbCID":       "nb-cid",
		"nbSID":       "nb-sid",
		"sbCID":       "sb-cid",
		"sbSID":       "sb-sid",
		"mode":        "seed",
	} {
		if binding[key] != want {
			t.Errorf("binding[%q] = %#v, want %#v", key, binding[key], want)
		}
	}
	if _, ok := binding["NodeUID"]; ok {
		t.Fatal("binding contains Go-style NodeUID field name")
	}
	startupIPs, ok := binding["startupIPs"].([]any)
	if !ok || len(startupIPs) != 2 || startupIPs[0] != "192.0.2.10" || startupIPs[1] != "192.0.2.11" {
		t.Fatalf("binding startupIPs = %#v", binding["startupIPs"])
	}

	inventory, ok := reconciliation["inventory"].(map[string]any)
	if !ok {
		t.Fatalf("reconciliation inventory = %#v", reconciliation["inventory"])
	}
	entry, ok := inventory["Deployment/kube-system/ovn-central1"].(map[string]any)
	if !ok {
		t.Fatalf("inventory entry = %#v", inventory)
	}
	if entry["apiVersion"] != "apps/v1" || entry["kind"] != "Deployment" || entry["uid"] != "deployment-uid" {
		t.Fatalf("inventory entry fields = %#v", entry)
	}
	managedText, ok := entry["managed"].(string)
	if !ok || managedText == "" {
		t.Fatalf("inventory managed = %#v, want base64 gzip", entry["managed"])
	}
	managed, err := base64.StdEncoding.DecodeString(managedText)
	if err != nil {
		t.Fatalf("decode managed base64: %v", err)
	}
	var managedValue map[string]any
	if err := Unpack(managed, &managedValue); err != nil {
		t.Fatalf("unpack managed: %v", err)
	}
	if got, ok := managedValue["replicas"].(int64); !ok || got != 3 {
		t.Fatalf("managed replicas = %#v (%T), want int64(3)", managedValue["replicas"], managedValue["replicas"])
	}
	secretEntry, ok := inventory["Secret/kube-system/kube-ovn-tls"].(map[string]any)
	if !ok {
		t.Fatalf("secret inventory entry missing: %#v", inventory)
	}
	if _, ok := secretEntry["managed"]; ok {
		t.Fatalf("secret inventory entry persisted managed data: %#v", secretEntry)
	}

	applied, ok := reconciliation["applied"].(map[string]any)
	if !ok {
		t.Fatalf("reconciliation applied = %#v", reconciliation["applied"])
	}
	for _, field := range []string{"config", "configHash", "revision", "topologyRevision", "bundle", "bindings"} {
		if _, ok := applied[field]; !ok {
			t.Errorf("applied missing %q: %#v", field, applied)
		}
	}
	for _, path := range [][]string{{"release", "upgradeFrom"}, {"applied", "bundle", "upgradeFrom"}} {
		if got, _, err := unstructured.NestedString(reconciliation, path...); err != nil || got != "v1.16.22" {
			t.Fatalf("checkpoint %v = %q, %v, want v1.16.22", path, got, err)
		}
	}
	pending, ok := reconciliation["pending"].(map[string]any)
	if !ok {
		t.Fatalf("reconciliation pending = %#v", reconciliation["pending"])
	}
	if pending["key"] != "Deployment/kube-system/ovn-central2" || pending["action"] != "update" ||
		pending["requestUID"] != string(statusTestUID) {
		t.Fatalf("pending checkpoint = %#v", pending)
	}
	cleanup, ok := reconciliation["cleanup"].(map[string]any)
	if !ok || cleanup["nextStage"] != int64(2) {
		t.Fatalf("cleanup checkpoint = %#v", reconciliation["cleanup"])
	}
	if reconciliation["activeSlot"] != "central-0" {
		t.Fatalf("activeSlot = %#v", reconciliation["activeSlot"])
	}
	if reconciliation["adopted"] != true || reconciliation["tlsInitialized"] != true {
		t.Fatalf("boolean state fields = adopted %#v tls %#v", reconciliation["adopted"], reconciliation["tlsInitialized"])
	}
	inputs, ok := reconciliation["inputs"].(map[string]any)
	if !ok {
		t.Fatalf("inputs = %#v", reconciliation["inputs"])
	}
	if large, ok := inputs["large"].(int64); !ok || large != 9007199254740993 {
		t.Fatalf("persisted large input = %#v (%T)", inputs["large"], inputs["large"])
	}
	if got := reconciliation["sharedTemplate"]; got != base64.StdEncoding.EncodeToString([]byte{4, 5, 6}) {
		t.Fatalf("sharedTemplate = %#v", got)
	}
	if source, ok := reconciliation["source"].(map[string]any); !ok || source["Deployment/kube-system/ovn-central1"] != "source-uid" {
		t.Fatalf("source = %#v", reconciliation["source"])
	}

	if pass.Status["currentVersion"] != "v1.16.23" {
		t.Fatal("Save() changed unrelated in-memory public status")
	}
	passCheckpoint, ok := pass.Status["reconciliation"].(map[string]any)
	if !ok {
		t.Fatalf("pass status reconciliation = %#v", pass.Status["reconciliation"])
	}
	passInputs := passCheckpoint["inputs"].(map[string]any)
	passInputs["large"] = int64(1)
	persistedAfterMutation := statusTestLiveInstallation(t, client)
	liveCheckpoint, _ := statusReconciliationMap(t, persistedAfterMutation)
	liveInputs := liveCheckpoint["inputs"].(map[string]any)
	if got, ok := liveInputs["large"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("p.Status aliases persisted status: large = %#v", liveInputs["large"])
	}
	passInstallationCheckpoint, _ := statusReconciliationMap(t, pass.Installation)
	if got := passInstallationCheckpoint["inputs"].(map[string]any)["large"]; got != int64(9007199254740993) {
		t.Fatalf("p.Status aliases p.Installation status: large = %#v", got)
	}

	beforeNoOp := pass.Installation.GetResourceVersion()
	if err := store.Save(ctx); err != nil {
		t.Fatalf("no-op Save() error = %v", err)
	}
	if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != beforeNoOp {
		t.Fatalf("no-op Save() changed resourceVersion from %q to %q", beforeNoOp, got)
	}

	restarted := &model.Pass{
		Installation: statusTestLiveInstallation(t, client),
		Client:       client,
		Namespace:    statusTestOtherNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{"public": "keep"},
	}
	reopened, err := Open(ctx, restarted)
	if err != nil {
		t.Fatalf("restart Open() error = %v", err)
	}
	if !reopened.Exists {
		t.Fatal("restart Open() returned Exists=false")
	}
	if restarted.Namespace != statusTestNamespace || reopened.Namespace != statusTestNamespace {
		t.Fatalf("restored namespace = %q, pass = %q; want %q", reopened.Namespace, restarted.Namespace, statusTestNamespace)
	}
	if restarted.State != reopened.State {
		t.Fatal("restart Open() did not share State with the pass")
	}
	if !reflect.DeepEqual(reopened.State, store.State) {
		t.Fatalf("reopened state mismatch:\ngot  = %#v\nwant = %#v", reopened.State, store.State)
	}
	if got, ok := reopened.State.Inputs["large"].(int64); !ok || got != 9007199254740993 {
		t.Fatalf("reopened large input = %#v (%T)", reopened.State.Inputs["large"], reopened.State.Inputs["large"])
	}
	if got, ok := reopened.State.Applied.Config["replicas"].(int64); !ok || got != 3 {
		t.Fatalf("reopened applied replicas = %#v (%T)", reopened.State.Applied.Config["replicas"], reopened.State.Applied.Config["replicas"])
	}
	if reopened.State.Cleanup == nil || reopened.State.Cleanup.NextStage != 2 {
		t.Fatalf("reopened cleanup = %#v", reopened.State.Cleanup)
	}
	if restarted.Status["reconciliation"] != nil {
		t.Fatal("Open() populated pass status before Save()")
	}

	beforeRestartNoOp := restarted.Installation.GetResourceVersion()
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("restart no-op Save() error = %v", err)
	}
	if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != beforeRestartNoOp {
		t.Fatalf("restart no-op Save() changed resourceVersion from %q to %q", beforeRestartNoOp, got)
	}

	reopened.State.Inputs["large"] = int64(9007199254740995)
	reopened.State.Cleanup.NextStage = 3
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("restart update Save() error = %v", err)
	}
	updated := statusTestLiveInstallation(t, client)
	if updated.GetResourceVersion() == beforeRestartNoOp {
		t.Fatal("state-changing restart Save() kept resourceVersion")
	}
	updatedCheckpoint, _ := statusReconciliationMap(t, updated)
	if got, ok := updatedCheckpoint["inputs"].(map[string]any)["large"].(int64); !ok || got != 9007199254740995 {
		t.Fatalf("updated large input = %#v", updatedCheckpoint["inputs"])
	}
	if got := updatedCheckpoint["cleanup"].(map[string]any)["nextStage"]; got != int64(3) {
		t.Fatalf("updated nextStage = %#v", got)
	}
	if updatedCheckpoint["moveRef"] != nil {
		t.Fatalf("unexpected moveRef = %#v", updatedCheckpoint["moveRef"])
	}
}

func TestFirstSaveHonorsPassNamespace(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, nil)
	client := newStatusClient(t, installation)
	live := statusTestLiveInstallation(t, client)
	pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestOtherNamespace, UID: statusTestUID, Status: map[string]any{}}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	pass.Namespace = "imported-namespace"
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if store.Namespace != "imported-namespace" || pass.Namespace != "imported-namespace" {
		t.Fatalf("namespace after first save = store %q pass %q", store.Namespace, pass.Namespace)
	}
	checkpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if checkpoint["namespace"] != "imported-namespace" {
		t.Fatalf("persisted namespace = %#v", checkpoint["namespace"])
	}

	restarted := &model.Pass{Installation: statusTestLiveInstallation(t, client), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	reopened, err := Open(ctx, restarted)
	if err != nil {
		t.Fatalf("restart Open() error = %v", err)
	}
	if reopened.Namespace != "imported-namespace" || restarted.Namespace != "imported-namespace" {
		t.Fatalf("restored namespace = store %q pass %q", reopened.Namespace, restarted.Namespace)
	}
	restarted.Namespace = "different-namespace"
	before := restarted.Installation.GetResourceVersion()
	if err := reopened.Save(ctx); err == nil {
		t.Fatal("Save() accepted a changed namespace after checkpoint creation")
	}
	if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != before {
		t.Fatalf("namespace mismatch changed resourceVersion from %q to %q", before, got)
	}
}

func TestDeletingInstallationDropsMoveRefWithoutMemberAccess(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, map[string]any{
		"reconciliation": map[string]any{
			"installationUID": string(statusTestUID),
			"namespace":       statusTestNamespace,
			"inputs":          map[string]any{"n": int64(1)},
			"moveRef": map[string]any{
				"name": "central-0", "uid": "removed-member-uid", "digest": "digest",
			},
		},
	})
	installation.SetFinalizers([]string{model.Finalizer})
	base := newStatusClient(t, installation)
	if err := base.Delete(ctx, statusTestLiveInstallation(t, base)); err != nil {
		t.Fatalf("mark Installation deleting: %v", err)
	}
	live := statusTestLiveInstallation(t, base)
	if live.GetDeletionTimestamp() == nil {
		t.Fatal("Installation has no deletion timestamp")
	}

	unexpected := errors.New("unexpected client call")
	guarded := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == model.Name {
				return c.Get(ctx, key, obj, opts...)
			}
			return unexpected
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return unexpected
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return unexpected
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return unexpected
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return unexpected
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return unexpected
		},
	})
	pass := &model.Pass{Installation: live, Client: guarded, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() on deleting Installation error = %v", err)
	}
	if !store.Exists || len(store.State.Move) != 0 {
		t.Fatalf("deleting Open() = exists %t move %#v", store.Exists, store.State.Move)
	}
	store.State.Inputs = map[string]any{"n": int64(2)}
	store.State.Move = map[string]any{"slot": "central-0"}
	before := live.GetResourceVersion()
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() on deleting Installation error = %v", err)
	}
	if store.previousMoveRef != nil {
		t.Fatalf("deleting Save() retained moveRef %#v", store.previousMoveRef)
	}
	if len(store.State.Move) != 0 {
		t.Fatalf("deleting Save() retained Move %#v", store.State.Move)
	}
	checkpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, base))
	if _, ok := checkpoint["moveRef"]; ok {
		t.Fatalf("deleting Save() kept moveRef in %#v", checkpoint)
	}
	if got := checkpoint["inputs"].(map[string]any)["n"]; got != int64(2) {
		t.Fatalf("deleting Save() inputs n = %#v", got)
	}
	if got := statusTestLiveInstallation(t, base).GetResourceVersion(); got == before {
		t.Fatalf("deleting Save() left resourceVersion %q unchanged", before)
	}
}

func TestMoveReferenceUsesMemberCheckpoint(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, nil)
	member := model.Member()
	member.SetName(model.SlotName(0))
	member.SetUID("member-uid-0")
	member.SetGeneration(1)
	member.Object["spec"] = map[string]any{
		"installationRef": map[string]any{"name": model.Name, "uid": string(statusTestUID)},
		"nodeName":        "node-a",
	}
	c := newStatusClient(t, installation, member)
	pass := &model.Pass{
		Installation: statusTestLiveInstallation(t, c),
		Client:       c,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
		Members:      map[string]*unstructured.Unstructured{},
	}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.State.Move = map[string]any{
		"slot": "central-0",
		"replacement": map[string]any{
			"memberUid":        "member-uid-0",
			"sourceNode":       "node-a",
			"targetNode":       "node-b",
			"targetGeneration": int64(1),
			"stage":            "Preparing",
			"northbound":       map[string]any{"phase": "Pending"},
			"southbound":       map[string]any{"phase": "Pending"},
		},
	}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	checkpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, c))
	ref, ok := checkpoint["moveRef"].(map[string]any)
	if !ok {
		t.Fatalf("checkpoint moveRef = %#v, want object", checkpoint["moveRef"])
	}
	if ref["name"] != model.SlotName(0) || ref["uid"] != "member-uid-0" || ref["digest"] == "" {
		t.Fatalf("checkpoint moveRef = %#v", ref)
	}
	if _, ok := ref["move"]; ok {
		t.Fatal("moveRef persisted move content directly")
	}
	if _, ok := checkpoint["move"]; ok {
		t.Fatal("Installation checkpoint persisted Move directly")
	}
	liveMember := model.Member()
	if err := c.Get(ctx, client.ObjectKey{Name: model.SlotName(0)}, liveMember); err != nil {
		t.Fatalf("get OVNCentralMember error = %v", err)
	}
	memberStatus, found, err := unstructured.NestedMap(liveMember.Object, "status")
	if err != nil || !found {
		t.Fatalf("read OVNCentralMember status: found=%v err=%v", found, err)
	}
	memberCheckpoint, ok := memberStatus["replacementCheckpoint"].(map[string]any)
	if !ok {
		t.Fatalf("member replacementCheckpoint = %#v", memberStatus["replacementCheckpoint"])
	}
	current, ok := memberCheckpoint["current"].(map[string]any)
	if !ok || current["digest"] != ref["digest"] {
		t.Fatalf("member checkpoint current = %#v, want digest %#v", memberCheckpoint["current"], ref["digest"])
	}

	restarted := &model.Pass{
		Installation: statusTestLiveInstallation(t, c),
		Client:       c,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
		Members:      map[string]*unstructured.Unstructured{},
	}
	reopened, err := Open(ctx, restarted)
	if err != nil {
		t.Fatalf("restart Open() error = %v", err)
	}
	if reopened.State.Move["slot"] != model.SlotName(0) {
		t.Fatalf("reopened Move = %#v", reopened.State.Move)
	}
	if len(reopened.State.Move) == 0 {
		t.Fatal("restart Open() lost Move from Member checkpoint")
	}

	reopened.State.Move = map[string]any{}
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("Save() after clearing Move error = %v", err)
	}
	cleared, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, c))
	if cleared["moveRef"] != nil {
		t.Fatalf("cleared Move left moveRef = %#v", cleared["moveRef"])
	}
	if err := c.Delete(ctx, liveMember); err != nil {
		t.Fatalf("delete OVNCentralMember error = %v", err)
	}
	orphanPass := &model.Pass{
		Installation: statusTestLiveInstallation(t, c),
		Client:       c,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
		Members:      map[string]*unstructured.Unstructured{},
	}
	orphanStore, err := Open(ctx, orphanPass)
	if err != nil {
		t.Fatalf("Open() after member removal error = %v", err)
	}
	if len(orphanStore.State.Move) != 0 {
		t.Fatalf("orphan checkpoint restored Move = %#v", orphanStore.State.Move)
	}
}

func TestSaveConflictAndStaleIdentity(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, nil)
	client := newStatusClient(t, installation)
	baseline := statusTestLiveInstallation(t, client)

	seed := &model.Pass{Installation: baseline.DeepCopy(), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	seedStore, err := Open(ctx, seed)
	if err != nil {
		t.Fatalf("seed Open() error = %v", err)
	}
	seedStore.State.Inputs = map[string]any{"writer": "seed"}
	if err := seedStore.Save(ctx); err != nil {
		t.Fatalf("seed Save() error = %v", err)
	}

	leftPass := &model.Pass{Installation: statusTestLiveInstallation(t, client), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	rightPass := &model.Pass{Installation: statusTestLiveInstallation(t, client), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	rightPass.Installation = rightPass.Installation.DeepCopy()
	leftStore, err := Open(ctx, leftPass)
	if err != nil {
		t.Fatalf("left Open() error = %v", err)
	}
	rightStore, err := Open(ctx, rightPass)
	if err != nil {
		t.Fatalf("right Open() error = %v", err)
	}
	leftStore.State.Inputs = map[string]any{"writer": "left"}
	rightStore.State.Inputs = map[string]any{"writer": "right"}
	if err := leftStore.Save(ctx); err != nil {
		t.Fatalf("left Save() error = %v", err)
	}
	rightRV := rightPass.Installation.GetResourceVersion()
	rightStatusBefore, _ := statusReconciliationMap(t, rightPass.Installation)
	err = rightStore.Save(ctx)
	if !apierrors.IsConflict(err) {
		t.Fatalf("right Save() error = %v, want Conflict", err)
	}
	if rightPass.Installation.GetResourceVersion() != rightRV {
		t.Fatalf("failed Save() mutated Installation resourceVersion %q -> %q", rightRV, rightPass.Installation.GetResourceVersion())
	}
	rightStatusAfter, _ := statusReconciliationMap(t, rightPass.Installation)
	if !reflect.DeepEqual(rightStatusBefore, rightStatusAfter) {
		t.Fatal("failed Save() mutated Installation status")
	}
	if _, ok := rightPass.Status["reconciliation"]; ok {
		t.Fatal("failed Save() populated pass status reconciliation")
	}
	if !rightStore.Exists {
		t.Fatal("failed Save() changed Exists on an existing store")
	}
	current, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if current["inputs"].(map[string]any)["writer"] != "left" {
		t.Fatalf("stored writer after conflict = %#v, want left", current["inputs"])
	}
	if leftPass.Installation.GetResourceVersion() == rightRV {
		t.Fatal("left Save() did not advance resourceVersion")
	}

	t.Run("fresh create race", func(t *testing.T) {
		fresh := statusTestInstallation(statusTestOtherUID, nil)
		freshClient := newStatusClient(t, fresh)
		first := &model.Pass{Installation: statusTestLiveInstallation(t, freshClient), Client: freshClient, Namespace: statusTestNamespace, UID: statusTestOtherUID, Status: map[string]any{}}
		second := &model.Pass{Installation: statusTestLiveInstallation(t, freshClient), Client: freshClient, Namespace: statusTestNamespace, UID: statusTestOtherUID, Status: map[string]any{}}
		firstStore, err := Open(ctx, first)
		if err != nil {
			t.Fatalf("first Open() error = %v", err)
		}
		secondStore, err := Open(ctx, second)
		if err != nil {
			t.Fatalf("second Open() error = %v", err)
		}
		firstStore.State.Inputs = map[string]any{"writer": "first"}
		secondStore.State.Inputs = map[string]any{"writer": "second"}
		if err := firstStore.Save(ctx); err != nil {
			t.Fatalf("first Save() error = %v", err)
		}
		if err := secondStore.Save(ctx); !apierrors.IsConflict(err) {
			t.Fatalf("second Save() error = %v, want Conflict", err)
		}
		if secondStore.Exists {
			t.Fatal("failed create race set Exists=true")
		}
		checkpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, freshClient))
		if checkpoint["inputs"].(map[string]any)["writer"] != "first" {
			t.Fatalf("stored writer after create race = %#v", checkpoint["inputs"])
		}
	})

	t.Run("stale installation UID", func(t *testing.T) {
		fresh := statusTestInstallation(statusTestOtherUID, nil)
		freshClient := newStatusClient(t, fresh)
		pass := &model.Pass{Installation: statusTestLiveInstallation(t, freshClient), Client: freshClient, Namespace: statusTestNamespace, UID: statusTestOtherUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		store.State.Inputs = map[string]any{"writer": "stale"}
		pass.Installation.SetUID(statusTestUID)
		before := statusTestLiveInstallation(t, freshClient).GetResourceVersion()
		if err := store.Save(ctx); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Save() error = %v, want ErrUIDMismatch", err)
		}
		if got := statusTestLiveInstallation(t, freshClient).GetResourceVersion(); got != before {
			t.Fatalf("stale UID Save() changed resourceVersion %q -> %q", before, got)
		}
	})

	t.Run("replacement installation UID", func(t *testing.T) {
		old := statusTestInstallation(statusTestUID, nil)
		oldClient := newStatusClient(t, old)
		pass := &model.Pass{Installation: statusTestLiveInstallation(t, oldClient), Client: oldClient, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		store.State.Inputs = map[string]any{"writer": "old"}
		if err := oldClient.Delete(ctx, statusTestLiveInstallation(t, oldClient)); err != nil {
			t.Fatalf("delete original Installation: %v", err)
		}
		replacement := statusTestInstallation(statusTestOtherUID, nil)
		if err := oldClient.Create(ctx, replacement); err != nil {
			t.Fatalf("create replacement Installation: %v", err)
		}
		if err := store.Save(ctx); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Save() error = %v, want ErrUIDMismatch", err)
		}
		current := statusTestLiveInstallation(t, oldClient)
		if current.GetUID() != statusTestOtherUID {
			t.Fatalf("replacement UID = %q, want %q", current.GetUID(), statusTestOtherUID)
		}
		if _, found, _ := unstructured.NestedFieldNoCopy(current.Object, "status", "reconciliation"); found {
			t.Fatalf("stale Save() wrote replacement status: %#v", current.Object["status"])
		}
	})

	t.Run("changed state UID", func(t *testing.T) {
		fresh := statusTestInstallation(statusTestOtherUID, nil)
		freshClient := newStatusClient(t, fresh)
		pass := &model.Pass{Installation: statusTestLiveInstallation(t, freshClient), Client: freshClient, Namespace: statusTestNamespace, UID: statusTestOtherUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		store.State.InstallationUID = statusTestUID
		before := statusTestLiveInstallation(t, freshClient).GetResourceVersion()
		if err := store.Save(ctx); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Save() error = %v, want ErrUIDMismatch", err)
		}
		if got := statusTestLiveInstallation(t, freshClient).GetResourceVersion(); got != before {
			t.Fatalf("changed state UID Save() changed resourceVersion %q -> %q", before, got)
		}
	})
}

func TestOpenRejectsMalformedAndForeignCheckpoints(t *testing.T) {
	ctx := t.Context()
	valid := statusTestInstallation(statusTestUID, nil)
	validClient := newStatusClient(t, valid)
	seedPass := &model.Pass{Installation: statusTestLiveInstallation(t, validClient), Client: validClient, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
	seedStore, err := Open(ctx, seedPass)
	if err != nil {
		t.Fatalf("seed Open() error = %v", err)
	}
	seedStore.State.Inputs = map[string]any{"n": int64(1)}
	if err := seedStore.Save(ctx); err != nil {
		t.Fatalf("seed Save() error = %v", err)
	}
	seedCheckpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, validClient))

	mutated := func(t *testing.T, mutate func(map[string]any)) *unstructured.Unstructured {
		t.Helper()
		checkpoint := cloneJSONMap(seedCheckpoint)
		mutate(checkpoint)
		installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": checkpoint})
		client := newStatusClient(t, installation)
		return statusTestLiveInstallation(t, client)
	}

	cases := []struct {
		name string
		want error
		run  func(t *testing.T) *unstructured.Unstructured
	}{
		{
			name: "reconciliation is not an object",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": []any{}})
				client := newStatusClient(t, installation)
				return statusTestLiveInstallation(t, client)
			},
		},
		{
			name: "missing installationUID",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { delete(checkpoint, "installationUID") })
			},
		},
		{
			name: "empty installationUID",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["installationUID"] = "" })
			},
		},
		{
			name: "non-string installationUID",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["installationUID"] = int64(7) })
			},
		},
		{
			name: "unknown checkpoint field",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["unexpected"] = true })
			},
		},
		{
			name: "wrong field casing",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["Namespace"] = checkpoint["namespace"]
					delete(checkpoint, "namespace")
				})
			},
		},
		{
			name: "malformed applied",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["applied"] = "bad" })
			},
		},
		{
			name: "malformed bindings",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["bindings"] = "bad" })
			},
		},
		{
			name: "malformed inventory",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["inventory"] = []any{} })
			},
		},
		{
			name: "malformed pending",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["pending"] = "bad" })
			},
		},
		{
			name: "malformed cleanup",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["cleanup"] = "bad" })
			},
		},
		{
			name: "malformed moveRef",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) { checkpoint["moveRef"] = "bad" })
			},
		},
		{
			name: "incomplete moveRef",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["moveRef"] = map[string]any{"name": model.SlotName(0), "uid": "member-uid"}
				})
			},
		},
		{
			name: "unknown moveRef field",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["moveRef"] = map[string]any{
						"name": model.SlotName(0), "uid": "member-uid", "digest": "digest", "extra": "value",
					}
				})
			},
		},
		{
			name: "move persisted directly",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["move"] = map[string]any{"slot": model.SlotName(0)}
				})
			},
		},
		{
			name: "non-boolean adoptionPending",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["adoptionPending"] = "true"
				})
			},
		},
		{
			name: "malformed source value",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["source"] = map[string]any{"Deployment/kube-system/ovn-central1": true}
				})
			},
		},
		{
			name: "secret inventory managed data",
			want: ErrInvalidRecord,
			run: func(t *testing.T) *unstructured.Unstructured {
				return mutated(t, func(checkpoint map[string]any) {
					checkpoint["inventory"] = map[string]any{
						"Secret/kube-system/kube-ovn-tls": map[string]any{
							"kind": "Secret", "namespace": "kube-system", "name": "kube-ovn-tls",
							"managed": base64.StdEncoding.EncodeToString([]byte("secret")),
						},
					}
				})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			installation := tc.run(t)
			pass := &model.Pass{Installation: installation, Client: newStatusClient(t), Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
			store, err := Open(ctx, pass)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Open() = %#v, %v; want %v", store, err, tc.want)
			}
			if store != nil {
				t.Fatalf("Open() returned store %#v on error", store)
			}
			if pass.State != nil {
				t.Fatalf("failed Open() attached partial State: %#v", pass.State)
			}
		})
	}

	t.Run("reconciliation value is not an object", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": "bad"})
		client := newStatusClient(t, installation)
		live := statusTestLiveInstallation(t, client)
		pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		if _, err := Open(ctx, pass); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("Open() error = %v, want ErrInvalidRecord", err)
		}
	})

	t.Run("foreign UID", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": seedCheckpoint})
		client := newStatusClient(t, installation)
		live := statusTestLiveInstallation(t, client)
		pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestNamespace, UID: statusTestOtherUID, Status: map[string]any{}}
		if _, err := Open(ctx, pass); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Open() error = %v, want ErrUIDMismatch", err)
		}
	})

	t.Run("checkpoint belongs to another installation", func(t *testing.T) {
		other := cloneJSONMap(seedCheckpoint)
		other["installationUID"] = string(statusTestOtherUID)
		installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": other})
		client := newStatusClient(t, installation)
		live := statusTestLiveInstallation(t, client)
		pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		if _, err := Open(ctx, pass); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Open() error = %v, want ErrUIDMismatch", err)
		}
	})

	t.Run("status is not an object", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, nil)
		installation.Object["status"] = "bad"
		client := newStatusClient(t, installation)
		live := statusTestLiveInstallation(t, client)
		pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		if _, err := Open(ctx, pass); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("Open() error = %v, want ErrInvalidRecord", err)
		}
	})

	t.Run("missing reconciliation is fresh", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, map[string]any{"currentVersion": "v1.16.23"})
		client := newStatusClient(t, installation)
		live := statusTestLiveInstallation(t, client)
		pass := &model.Pass{Installation: live, Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		if store.Exists {
			t.Fatal("missing reconciliation was treated as an existing checkpoint")
		}
	})
}

func TestSaveDoesNotRewriteAndPreservesOriginalErrors(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, map[string]any{"public": "keep"})
	base := newStatusClient(t, installation)
	live := statusTestLiveInstallation(t, base)

	unexpected := errors.New("unexpected client call")
	guarded := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == model.Name {
				return c.Get(ctx, key, obj, opts...)
			}
			return unexpected
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return unexpected
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			return unexpected
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return unexpected
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return unexpected
		},
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return unexpected
		},
	})
	pass := &model.Pass{Installation: live, Client: guarded, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{"public": "keep"}}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.State.Inputs = map[string]any{"n": int64(1)}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	updateErr := errors.New("status update rejected")
	failing := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return updateErr
		},
	})
	live = statusTestLiveInstallation(t, base)
	failPass := &model.Pass{Installation: live, Client: failing, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{"public": "keep"}}
	failStore, err := Open(ctx, failPass)
	if err != nil {
		t.Fatalf("failing Open() error = %v", err)
	}
	beforeObject := failPass.Installation.DeepCopy()
	beforeStatus := cloneJSONMap(failPass.Status)
	failStore.State.Inputs = map[string]any{"n": int64(2)}
	if err := failStore.Save(ctx); !errors.Is(err, updateErr) {
		t.Fatalf("Save() error = %v, want original update error", err)
	}
	if !reflect.DeepEqual(failPass.Installation.Object, beforeObject.Object) {
		t.Fatal("failed Save() mutated p.Installation")
	}
	if !reflect.DeepEqual(failPass.Status, beforeStatus) {
		t.Fatal("failed Save() mutated p.Status")
	}

	t.Run("validate inputs", func(t *testing.T) {
		if _, err := Open(ctx, nil); err == nil {
			t.Fatal("Open() with nil pass succeeded")
		}
		basePass := &model.Pass{Installation: statusTestInstallation(statusTestUID, nil), Client: base, Namespace: statusTestNamespace, UID: statusTestUID}
		noClient := *basePass
		noClient.Client = nil
		if _, err := Open(ctx, &noClient); err == nil {
			t.Fatal("Open() with nil client succeeded")
		}
		noInstallation := *basePass
		noInstallation.Installation = nil
		if _, err := Open(ctx, &noInstallation); err == nil {
			t.Fatal("Open() with nil Installation succeeded")
		}
		noUID := *basePass
		noUID.Installation = statusTestInstallation("", nil)
		if _, err := Open(ctx, &noUID); err == nil {
			t.Fatal("Open() with empty UID succeeded")
		}
		noNamespace := *basePass
		noNamespace.Namespace = ""
		if _, err := Open(ctx, &noNamespace); err == nil {
			t.Fatal("Open() with empty namespace on a fresh Installation succeeded")
		}
		mismatchPass := *basePass
		mismatchPass.UID = statusTestOtherUID
		if _, err := Open(ctx, &mismatchPass); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Open() with mismatched pass UID error = %v, want ErrUIDMismatch", err)
		}
		var zero Store
		if err := zero.Save(ctx); err == nil {
			t.Fatal("zero Store.Save() succeeded")
		}
		openClient := newStatusClient(t, statusTestInstallation(statusTestUID, nil))
		openPass := &model.Pass{Installation: statusTestLiveInstallation(t, openClient), Client: openClient, Namespace: statusTestNamespace, UID: statusTestUID}
		openStore, err := Open(ctx, openPass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := openStore.Save(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("Save(canceled) error = %v, want context.Canceled", err)
		}
		openStore.State = nil
		openPass.State = nil
		if err := openStore.Save(ctx); err == nil {
			t.Fatal("Save() with nil state succeeded")
		}
	})

	t.Run("rejects secret managed data", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, nil)
		client := newStatusClient(t, installation)
		pass := &model.Pass{Installation: statusTestLiveInstallation(t, client), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		store.State.Inventory["Secret/kube-system/kube-ovn-tls"] = model.Entry{
			Kind: "Secret", Namespace: "kube-system", Name: "kube-ovn-tls", Managed: []byte("secret"),
		}
		before := pass.Installation.GetResourceVersion()
		if err := store.Save(ctx); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("Save() error = %v, want ErrInvalidRecord", err)
		}
		if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != before {
			t.Fatalf("rejected Save() changed resourceVersion %q -> %q", before, got)
		}
	})

	t.Run("checkpoint with explicit zero values is a no-op", func(t *testing.T) {
		installation := statusTestInstallation(statusTestUID, map[string]any{
			"reconciliation": map[string]any{
				"installationUID": string(statusTestUID),
				"namespace":       statusTestNamespace,
				"adopted":         false,
				"activeSlot":      "",
				"inputs":          map[string]any{},
				"bindings":        []any{},
				"inventory":       map[string]any{},
				"adoption":        map[string]any{},
				"source":          map[string]any{},
				"sharedTemplate":  "",
				"applied":         map[string]any{"bindings": []any{}},
				"pending":         map[string]any{"key": "Deployment/kube-system/example", "action": "create", "entry": map[string]any{}},
			},
		})
		client := newStatusClient(t, installation)
		pass := &model.Pass{Installation: statusTestLiveInstallation(t, client), Client: client, Namespace: statusTestNamespace, UID: statusTestUID, Status: map[string]any{}}
		store, err := Open(ctx, pass)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		if !store.Exists {
			t.Fatal("explicit checkpoint returned Exists=false")
		}
		if store.State.Inputs == nil || store.State.Inventory == nil || store.State.Adoption == nil ||
			store.State.Source == nil || store.State.Pending == nil || store.State.Applied == nil ||
			store.State.Bindings == nil || !reflect.DeepEqual(store.State.Pending.Entry, model.Entry{}) {
			t.Fatalf("empty checkpoint fields decoded inconsistently: %#v", store.State)
		}
		before := pass.Installation.GetResourceVersion()
		if err := store.Save(ctx); err != nil {
			t.Fatalf("Save() error = %v", err)
		}
		if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != before {
			t.Fatalf("no-op Save() rewrote semantically equal checkpoint: %q -> %q", before, got)
		}
	})
}

func TestStatusCheckpointOmitsNullAndNormalizesUTC(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, nil)
	client := newStatusClient(t, installation)
	pass := &model.Pass{
		Installation: statusTestLiveInstallation(t, client),
		Client:       client,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
	}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	original := time.Date(2026, time.February, 3, 4, 5, 6, 123000000, time.FixedZone("EAT", 3*60*60))
	store.State.Applied = &model.Snapshot{CompletedAt: original}
	store.State.Pending = &model.Intent{Key: "Deployment/kube-system/example", Action: "create"}
	store.State.Inputs = map[string]any{}
	store.State.SharedTemplate = []byte{}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	reconciliation, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	raw, err := json.Marshal(reconciliation)
	if err != nil {
		t.Fatalf("marshal checkpoint: %v", err)
	}
	if strings.Contains(string(raw), ":null") {
		t.Fatalf("checkpoint contains null fields: %s", raw)
	}
	if _, exists := reconciliation["inputs"]; exists {
		t.Fatalf("empty inputs was not omitted: %s", raw)
	}
	if _, exists := reconciliation["sharedTemplate"]; exists {
		t.Fatalf("empty sharedTemplate was not omitted: %s", raw)
	}
	pending := reconciliation["pending"].(map[string]any)
	if _, exists := pending["entry"]; exists {
		t.Fatalf("zero pending entry was not omitted: %s", raw)
	}
	applied := reconciliation["applied"].(map[string]any)
	completedAt, ok := applied["completedAt"].(string)
	if !ok || !strings.HasSuffix(completedAt, "Z") {
		t.Fatalf("applied.completedAt = %#v, want UTC timestamp", applied["completedAt"])
	}
	parsed, err := time.Parse(time.RFC3339Nano, completedAt)
	if err != nil || !parsed.Equal(original) {
		t.Fatalf("applied.completedAt = %q, want instant %s", completedAt, original.Format(time.RFC3339Nano))
	}

	restarted := &model.Pass{
		Installation: statusTestLiveInstallation(t, client),
		Client:       client,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
	}
	reopened, err := Open(ctx, restarted)
	if err != nil {
		t.Fatalf("restart Open() error = %v", err)
	}
	if reopened.State.Applied == nil || !reopened.State.Applied.CompletedAt.Equal(original) {
		t.Fatalf("restored completedAt = %#v, want %s", reopened.State.Applied, original)
	}
	before := restarted.Installation.GetResourceVersion()
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("restart no-op Save() error = %v", err)
	}
	if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != before {
		t.Fatalf("restart no-op Save() changed resourceVersion %q -> %q", before, got)
	}
}

func TestAdoptionPredicatesMatchWorkflowCheckpoints(t *testing.T) {
	cases := []struct {
		name      string
		adoption  map[string]any
		round     bool
		unsettled bool
	}{
		{name: "nil"},
		{name: "empty", adoption: map[string]any{}},
		{
			name:     "pre-scale plan",
			adoption: map[string]any{"lastCheckpoint": "ScalePending", "sharedReplicasTarget": int64(2)},
		},
		{
			name:      "issued scale",
			adoption:  map[string]any{"lastCheckpoint": "ScalePending", "scaleWriteStarted": true, "sharedReplicasTarget": int64(2)},
			round:     true,
			unsettled: true,
		},
		{
			name:      "scale wrong write type",
			adoption:  map[string]any{"lastCheckpoint": "ScalePending", "scaleWriteStarted": "true"},
			round:     false,
			unsettled: false,
		},
		{
			name:      "departure pending",
			adoption:  map[string]any{"lastCheckpoint": "DeparturePending"},
			round:     true,
			unsettled: true,
		},
		{
			name:      "start pending",
			adoption:  map[string]any{"lastCheckpoint": "StartPending"},
			round:     true,
			unsettled: true,
		},
		{
			name:      "verifying member",
			adoption:  map[string]any{"lastCheckpoint": "VerifyingMember"},
			round:     true,
			unsettled: true,
		},
		{
			name:      "pending metadata",
			adoption:  map[string]any{"lastCheckpoint": "ComponentsReady", "pendingMetadataObject": "Deployment/kube-ovn/example"},
			round:     false,
			unsettled: true,
		},
		{
			name:      "pending pod patch",
			adoption:  map[string]any{"lastCheckpoint": "ComponentsReady", "pendingPodPatch": model.SlotName(0)},
			round:     false,
			unsettled: true,
		},
		{
			name:      "empty pending markers",
			adoption:  map[string]any{"lastCheckpoint": "ComponentsReady", "pendingMetadataObject": "", "pendingPodPatch": ""},
			round:     false,
			unsettled: false,
		},
		{
			name:      "wrong pending marker type",
			adoption:  map[string]any{"lastCheckpoint": "ComponentsReady", "pendingMetadataObject": int64(1)},
			round:     false,
			unsettled: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := model.AdoptionRoundInFlight(tc.adoption); got != tc.round {
				t.Fatalf("AdoptionRoundInFlight(%#v) = %t, want %t", tc.adoption, got, tc.round)
			}
			if got := model.AdoptionUnsettled(tc.adoption); got != tc.unsettled {
				t.Fatalf("AdoptionUnsettled(%#v) = %t, want %t", tc.adoption, got, tc.unsettled)
			}
		})
	}
}

func TestStatusCheckpointDerivesAdoptionPending(t *testing.T) {
	ctx := t.Context()
	installation := statusTestInstallation(statusTestUID, nil)
	client := newStatusClient(t, installation)
	pass := &model.Pass{
		Installation: statusTestLiveInstallation(t, client),
		Client:       client,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
	}
	store, err := Open(ctx, pass)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// A pre-scale plan has no issued scale write and must not publish the marker.
	store.State.Adoption = map[string]any{
		"lastCheckpoint": "ScalePending", "sharedReplicasTarget": int64(2),
	}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("pre-scale Save() error = %v", err)
	}
	checkpoint, _ := statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if _, exists := checkpoint["adoptionPending"]; exists {
		t.Fatalf("pre-scale plan published adoptionPending: %#v", checkpoint)
	}

	// Issuing the shared scale write publishes the derived marker.
	store.State.Adoption["scaleWriteStarted"] = true
	if err := store.Save(ctx); err != nil {
		t.Fatalf("issued-scale Save() error = %v", err)
	}
	checkpoint, _ = statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if got, ok := checkpoint["adoptionPending"].(bool); !ok || !got {
		t.Fatalf("issued scale adoptionPending = %#v, want true", checkpoint["adoptionPending"])
	}

	restarted := &model.Pass{
		Installation: statusTestLiveInstallation(t, client),
		Client:       client,
		Namespace:    statusTestNamespace,
		UID:          statusTestUID,
		Status:       map[string]any{},
	}
	reopened, err := Open(ctx, restarted)
	if err != nil {
		t.Fatalf("restart Open() error = %v", err)
	}
	if reopened.State.Adoption["scaleWriteStarted"] != true {
		t.Fatalf("restart did not preserve unsettled adoption state: %#v", reopened.State.Adoption)
	}
	rawState, err := json.Marshal(reopened.State)
	if err != nil {
		t.Fatalf("marshal State: %v", err)
	}
	if strings.Contains(string(rawState), "adoptionPending") {
		t.Fatalf("derived marker entered model.State JSON: %s", rawState)
	}
	before := restarted.Installation.GetResourceVersion()
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("idempotent Save() error = %v", err)
	}
	if got := statusTestLiveInstallation(t, client).GetResourceVersion(); got != before {
		t.Fatalf("idempotent Save() changed resourceVersion %q -> %q", before, got)
	}
	checkpoint, _ = statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if checkpoint["adoptionPending"] != true {
		t.Fatalf("idempotent Save() lost adoptionPending: %#v", checkpoint)
	}

	// Pending metadata and Pod mutations also keep adoption unsettled.
	for _, tc := range []struct {
		name     string
		adoption map[string]any
	}{
		{name: "pending metadata", adoption: map[string]any{"lastCheckpoint": "ComponentsReady", "pendingMetadataObject": "Deployment/kube-ovn/example"}},
		{name: "pending pod patch", adoption: map[string]any{"lastCheckpoint": "ComponentsReady", "pendingPodPatch": model.SlotName(0)}},
	} {
		reopened.State.Adoption = tc.adoption
		if err := reopened.Save(ctx); err != nil {
			t.Fatalf("%s Save() error = %v", tc.name, err)
		}
		checkpoint, _ = statusReconciliationMap(t, statusTestLiveInstallation(t, client))
		if checkpoint["adoptionPending"] != true {
			t.Fatalf("%s adoptionPending = %#v, want true", tc.name, checkpoint["adoptionPending"])
		}
	}

	// Reaching a verified safe checkpoint clears the derived marker.
	reopened.State.Adoption = map[string]any{"lastCheckpoint": "ComponentsReady", "sharedReplicasTarget": int64(2)}
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("safe checkpoint Save() error = %v", err)
	}
	checkpoint, _ = statusReconciliationMap(t, statusTestLiveInstallation(t, client))
	if _, exists := checkpoint["adoptionPending"]; exists {
		t.Fatalf("safe checkpoint kept adoptionPending: %#v", checkpoint)
	}
}

func TestPersistedAdoptionPendingIsNeverTrusted(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name       string
		adoption   map[string]any
		marker     any
		wantMarker bool
	}{
		{
			name:     "settled state clears stale marker",
			adoption: map[string]any{"lastCheckpoint": "ComponentsReady"},
			marker:   true,
		},
		{
			name:       "unsettled state emits missing marker",
			adoption:   map[string]any{"lastCheckpoint": "ScalePending", "scaleWriteStarted": true, "sharedReplicasTarget": int64(2)},
			wantMarker: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciliation := map[string]any{
				"installationUID": string(statusTestUID),
				"namespace":       statusTestNamespace,
				"adoption":        tc.adoption,
			}
			if tc.marker != nil {
				reconciliation["adoptionPending"] = tc.marker
			}
			installation := statusTestInstallation(statusTestUID, map[string]any{"reconciliation": reconciliation})
			c := newStatusClient(t, installation)
			pass := &model.Pass{
				Installation: statusTestLiveInstallation(t, c),
				Client:       c,
				Namespace:    statusTestNamespace,
				UID:          statusTestUID,
				Status:       map[string]any{},
			}
			store, err := Open(ctx, pass)
			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}
			before := pass.Installation.GetResourceVersion()
			if err := store.Save(ctx); err != nil {
				t.Fatalf("Save() error = %v", err)
			}
			live := statusTestLiveInstallation(t, c)
			if live.GetResourceVersion() == before {
				t.Fatal("Save() did not repair persisted adoptionPending from workflow state")
			}
			checkpoint, _ := statusReconciliationMap(t, live)
			if tc.wantMarker {
				if checkpoint["adoptionPending"] != true {
					t.Fatalf("adoptionPending = %#v, want true", checkpoint["adoptionPending"])
				}
			} else if _, exists := checkpoint["adoptionPending"]; exists {
				t.Fatalf("adoptionPending was not cleared: %#v", checkpoint)
			}
			before = live.GetResourceVersion()
			if err := store.Save(ctx); err != nil {
				t.Fatalf("idempotent Save() error = %v", err)
			}
			if got := statusTestLiveInstallation(t, c).GetResourceVersion(); got != before {
				t.Fatalf("idempotent Save() changed resourceVersion %q -> %q", before, got)
			}
		})
	}
}

func populateStatusTestState(t *testing.T, state *model.State) {
	t.Helper()
	state.Inputs = map[string]any{
		"large":      int64(9007199254740993),
		"replicas":   int64(3),
		"namespaces": []any{"kube-system"},
		"networking": map[string]any{"mtu": int64(1400)},
	}
	state.Release = &model.Bundle{
		OperatorVersion:     "1.0.0",
		Version:             "1.16.23",
		Architectures:       []string{"amd64", "arm64"},
		UpgradeFrom:         "v1.16.22",
		MinimumAdoptVersion: "v1.16.23",
	}
	state.LastAdoption = map[string]any{
		"targetVersion":    "1.16.23",
		"completedMembers": []any{"central-0", "central-1"},
	}
	binding := model.Binding{
		Node:        "node-a",
		NodeUID:     types.UID("node-uid-a"),
		Address:     "192.0.2.10",
		StoragePath: "/var/lib/openvswitch",
		NBCID:       "nb-cid",
		NBSID:       "nb-sid",
		SBCID:       "sb-cid",
		SBSID:       "sb-sid",
		StartupIPs:  []string{"192.0.2.10", "192.0.2.11"},
		Mode:        "seed",
	}
	state.Bindings = []model.Binding{binding}
	state.Applied = &model.Snapshot{
		Revision:         7,
		TopologyRevision: 2,
		Config:           map[string]any{"replicas": int64(3)},
		ConfigHash:       "config-hash",
		Bundle:           *state.Release,
		Bindings:         []model.Binding{binding},
		CompletedAt:      time.Date(2026, time.January, 2, 3, 4, 5, 123000000, time.UTC),
		Generation:       42,
	}
	managed, err := Pack(map[string]any{"replicas": int64(3), "image": "registry.example/ovn:1.16.23"})
	if err != nil {
		t.Fatalf("Pack(managed) error = %v", err)
	}
	state.Inventory = map[string]model.Entry{
		"Deployment/kube-system/ovn-central1": {
			APIVersion: "apps/v1",
			Kind:       "Deployment",
			Namespace:  "kube-system",
			Name:       "ovn-central1",
			UID:        types.UID("deployment-uid"),
			Managed:    managed,
			Retain:     true,
		},
		"Secret/kube-system/kube-ovn-tls": {
			APIVersion: "v1",
			Kind:       "Secret",
			Namespace:  "kube-system",
			Name:       "kube-ovn-tls",
			UID:        types.UID("secret-uid"),
		},
	}
	state.Pending = &model.Intent{
		Entry: model.Entry{
			APIVersion: "apps/v1", Kind: "Deployment", Namespace: "kube-system", Name: "ovn-central2",
		},
		Key:             "Deployment/kube-system/ovn-central2",
		Action:          "update",
		Hash:            "hash",
		UID:             types.UID("deployment-uid-2"),
		RequestUID:      statusTestUID,
		ResourceVersion: "77",
		Generation:      43,
	}
	state.Cleanup = &model.CleanupPlan{
		Entries: []model.Entry{{
			APIVersion: "v1", Kind: "Service", Namespace: "kube-system", Name: "ovn-central1", UID: types.UID("service-uid"),
		}},
		WorkloadOwners: []model.WorkloadOwner{{
			Namespace: "kube-system", ParentUID: types.UID("deployment-uid"), UID: types.UID("replicaset-uid"),
		}},
		NextStage: 2,
	}
	state.ActiveSlot = "central-0"
	state.Bootstrap["phase"] = "Applying"
	state.Bootstrap["count"] = int64(2)
	state.Adoption["lastCheckpoint"] = "PlacementRecorded"
	state.Upgrade["attemptId"] = "attempt-1"
	state.Progress["observed"] = int64(5)
	state.Overrides["node-a"] = "192.0.2.20"
	state.Source["Deployment/kube-system/ovn-central1"] = types.UID("source-uid")
	state.SharedTemplate = []byte{4, 5, 6}
	state.Adopted = true
	state.TLSInitialized = true
}

func statusTestInstallation(uid types.UID, status map[string]any) *unstructured.Unstructured {
	installation := model.Installation()
	installation.SetName(model.Name)
	installation.SetUID(uid)
	installation.SetGeneration(1)
	installation.Object["spec"] = map[string]any{
		"managementState": "Managed",
		"config":          map[string]any{"namespace": statusTestNamespace},
	}
	if status != nil {
		installation.Object["status"] = status
	}
	return installation
}

func newStatusClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add Kubernetes scheme: %v", err)
	}
	builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...)
	for _, object := range objects {
		if object.GetObjectKind().GroupVersionKind().Group == model.Group {
			builder = builder.WithStatusSubresource(object)
		}
	}
	return builder.Build()
}

func statusTestLiveInstallation(t *testing.T, c client.Client) *unstructured.Unstructured {
	t.Helper()
	installation := model.Installation()
	if err := c.Get(t.Context(), client.ObjectKey{Name: model.Name}, installation); err != nil {
		t.Fatalf("get Installation error = %v", err)
	}
	return installation
}

func statusReconciliationMap(t *testing.T, installation *unstructured.Unstructured) (map[string]any, bool) {
	t.Helper()
	status, found, err := unstructured.NestedMap(installation.Object, "status")
	if err != nil || !found {
		t.Fatalf("read Installation status: found=%v err=%v", found, err)
	}
	checkpoint, ok := status["reconciliation"].(map[string]any)
	if !ok {
		t.Fatalf("Installation status.reconciliation = %#v, want object", status["reconciliation"])
	}
	return checkpoint, true
}

func gzipTestData(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	if _, err := writer.Write(raw); err != nil {
		t.Fatalf("gzip write error = %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("gzip close error = %v", err)
	}
	return buf.Bytes()
}
