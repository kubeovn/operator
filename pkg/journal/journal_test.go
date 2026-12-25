package journal

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	testNamespace = "kube-system"
	testUID       = types.UID("11111111-1111-1111-1111-111111111111")
	otherUID      = types.UID("22222222-2222-2222-2222-222222222222")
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

func TestPackUnpackModelState(t *testing.T) {
	state := populatedModelState()
	packed, err := Pack(state)
	if err != nil {
		t.Fatalf("Pack(state) error = %v", err)
	}
	var decoded model.State
	if err := Unpack(packed, &decoded); err != nil {
		t.Fatalf("Unpack(state) error = %v", err)
	}
	if !reflect.DeepEqual(&decoded, state) {
		t.Fatalf("state round trip mismatch:\ngot  = %#v\nwant = %#v", &decoded, state)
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

func TestStoreCreateReopenAndNoOp(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t)

	store, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if store.Exists {
		t.Fatal("Open() on an empty cluster returned Exists=true")
	}
	if store.State == nil || store.State.InstallationUID != testUID {
		t.Fatalf("initial State = %#v, want InstallationUID %q", store.State, testUID)
	}
	if store.State.Inventory == nil || store.State.Source == nil || store.State.Bootstrap == nil || store.State.Adoption == nil ||
		store.State.Upgrade == nil || store.State.Move == nil || store.State.Progress == nil || store.State.Overrides == nil {
		t.Fatalf("initial State maps are incomplete: %#v", store.State)
	}

	store.State.Inputs = map[string]any{"replicas": int64(3)}
	store.State.Bootstrap["phase"] = "Applying"
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() create error = %v", err)
	}
	if !store.Exists {
		t.Fatal("Save() create did not set Exists=true")
	}

	record := getRecord(ctx, t, c)
	if got := record.Labels[InstallationUIDLabel]; got != string(testUID) {
		t.Fatalf("record UID label = %q, want %q", got, testUID)
	}
	if len(record.Data) != 1 {
		t.Fatalf("record data keys = %#v, want only %q", record.Data, StateKey)
	}
	verifyRecordState(t, record, testUID, func(state *model.State) {
		replicas, ok := state.Inputs["replicas"].(int64)
		if !ok || replicas != 3 {
			t.Fatalf("stored replicas = %#v (%T), want int64(3)", state.Inputs["replicas"], state.Inputs["replicas"])
		}
		if got := state.Bootstrap["phase"]; got != "Applying" {
			t.Fatalf("stored bootstrap phase = %#v, want Applying", got)
		}
	})

	reopened, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() after create error = %v", err)
	}
	if !reopened.Exists {
		t.Fatal("Open() after create returned Exists=false")
	}
	if !reflect.DeepEqual(reopened.State, store.State) {
		t.Fatalf("reopened state = %#v, want %#v", reopened.State, store.State)
	}

	before := getRecord(ctx, t, c)
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("Save() no-op error = %v", err)
	}
	after := getRecord(ctx, t, c)
	if before.ResourceVersion != after.ResourceVersion {
		t.Fatalf("no-op Save() changed resourceVersion from %q to %q", before.ResourceVersion, after.ResourceVersion)
	}

	reopened.State.Inputs["replicas"] = int64(4)
	if err := reopened.Save(ctx); err != nil {
		t.Fatalf("Save() update error = %v", err)
	}
	after = getRecord(ctx, t, c)
	if after.ResourceVersion == before.ResourceVersion {
		t.Fatalf("state-changing Save() kept resourceVersion %q", after.ResourceVersion)
	}
	verifyRecordState(t, after, testUID, func(state *model.State) {
		if got, ok := state.Inputs["replicas"].(int64); !ok || got != 4 {
			t.Fatalf("updated replicas = %#v (%T), want int64(4)", state.Inputs["replicas"], state.Inputs["replicas"])
		}
	})
}

func TestStoreNoOpIgnoresCompressionEncoding(t *testing.T) {
	ctx := context.Background()
	state := model.NewState(testUID)
	state.Inputs = map[string]any{"replicas": int64(3)}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	if err != nil {
		t.Fatalf("gzip.NewWriterLevel() error = %v", err)
	}
	if _, err := writer.Write(raw); err != nil {
		t.Fatalf("gzip write error = %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("gzip close error = %v", err)
	}
	record := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      model.RecordName,
			Labels:    map[string]string{InstallationUIDLabel: string(testUID)},
		},
		Data: map[string]string{StateKey: base64.StdEncoding.EncodeToString(compressed.Bytes())},
	}
	c := newFakeClient(t, record)
	store, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	before := getRecord(ctx, t, c).ResourceVersion
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	after := getRecord(ctx, t, c).ResourceVersion
	if before != after {
		t.Fatalf("matching state with different compression triggered a write: %q -> %q", before, after)
	}
}

func TestStorePreservesUnrelatedConfigMapFields(t *testing.T) {
	ctx := context.Background()
	initial := model.NewState(testUID)
	initial.Inputs = map[string]any{"replicas": int64(1)}
	record := validRecord(t, testNamespace, testUID, initial)
	record.Labels["example.com/keep"] = "label"
	record.Annotations = map[string]string{"example.com/keep": "annotation"}
	record.Data["unrelated"] = "keep"
	record.BinaryData = map[string][]byte{"binary": []byte("keep")}
	record.Finalizers = []string{"example.com/finalizer"}
	c := newFakeClient(t, record)

	store, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.State.Inputs["replicas"] = int64(2)
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	got := getRecord(ctx, t, c)
	if got.Labels["example.com/keep"] != "label" || got.Labels[InstallationUIDLabel] != string(testUID) {
		t.Fatalf("labels after Save() = %#v", got.Labels)
	}
	if got.Annotations["example.com/keep"] != "annotation" {
		t.Fatalf("annotations after Save() = %#v", got.Annotations)
	}
	if got.Data["unrelated"] != "keep" {
		t.Fatalf("unrelated data after Save() = %#v", got.Data)
	}
	if !bytes.Equal(got.BinaryData["binary"], []byte("keep")) {
		t.Fatalf("binaryData after Save() = %#v", got.BinaryData)
	}
	if !reflect.DeepEqual(got.Finalizers, []string{"example.com/finalizer"}) {
		t.Fatalf("finalizers after Save() = %#v", got.Finalizers)
	}
	verifyRecordState(t, got, testUID, func(state *model.State) {
		if got, ok := state.Inputs["replicas"].(int64); !ok || got != 2 {
			t.Fatalf("stored replicas = %#v (%T), want int64(2)", state.Inputs["replicas"], state.Inputs["replicas"])
		}
	})
}

func TestStoreCreateRaceAndOptimisticConcurrency(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t)

	first, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open(first) error = %v", err)
	}
	second, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open(second) error = %v", err)
	}
	first.State.Inputs = map[string]any{"writer": "first"}
	second.State.Inputs = map[string]any{"writer": "second"}

	if err := first.Save(ctx); err != nil {
		t.Fatalf("first Save() error = %v", err)
	}
	err = second.Save(ctx)
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("second Save() error = %v, want AlreadyExists", err)
	}
	current, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() after create race error = %v", err)
	}
	if got := current.State.Inputs["writer"]; got != "first" {
		t.Fatalf("stored writer after create race = %#v, want first", got)
	}

	left, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open(left) error = %v", err)
	}
	right, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open(right) error = %v", err)
	}
	left.State.Inputs["writer"] = "left"
	if err := left.Save(ctx); err != nil {
		t.Fatalf("left Save() error = %v", err)
	}
	right.State.Inputs["writer"] = "right"
	err = right.Save(ctx)
	if !apierrors.IsConflict(err) {
		t.Fatalf("right Save() error = %v, want Conflict", err)
	}

	current, err = Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() after conflict error = %v", err)
	}
	if got := current.State.Inputs["writer"]; got != "left" {
		t.Fatalf("stored writer after conflict = %#v, want left", got)
	}
	current.State.Inputs["writer"] = "reopened"
	if err := current.Save(ctx); err != nil {
		t.Fatalf("reopened Save() error = %v", err)
	}
}

func TestOpenRejectsInvalidRecords(t *testing.T) {
	ctx := context.Background()
	validState := model.NewState(testUID)
	cases := []struct {
		name   string
		mutate func(record *corev1.ConfigMap)
	}{
		{
			name: "missing label",
			mutate: func(record *corev1.ConfigMap) {
				record.Labels = nil
			},
		},
		{
			name: "missing state data",
			mutate: func(record *corev1.ConfigMap) {
				delete(record.Data, StateKey)
			},
		},
		{
			name: "invalid base64",
			mutate: func(record *corev1.ConfigMap) {
				record.Data[StateKey] = "not-base64!"
			},
		},
		{
			name: "invalid gzip",
			mutate: func(record *corev1.ConfigMap) {
				record.Data[StateKey] = base64.StdEncoding.EncodeToString([]byte("not gzip"))
			},
		},
		{
			name: "invalid json",
			mutate: func(record *corev1.ConfigMap) {
				record.Data[StateKey] = base64.StdEncoding.EncodeToString(gzipTestData(t, []byte("{")))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := validRecord(t, testNamespace, testUID, validState)
			tc.mutate(record)
			c := newFakeClient(t, record)
			if store, err := Open(ctx, c, testNamespace, testUID); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("Open() = %#v, %v; want ErrInvalidRecord", store, err)
			}
		})
	}
}

func TestOpenRejectsUIDConflicts(t *testing.T) {
	ctx := context.Background()
	validState := model.NewState(testUID)
	wrongState := model.NewState(otherUID)
	emptyUIDState := model.NewState(testUID)
	emptyUIDState.InstallationUID = ""

	cases := []struct {
		name   string
		mutate func(record *corev1.ConfigMap)
	}{
		{
			name: "label belongs to another installation",
			mutate: func(record *corev1.ConfigMap) {
				record.Labels[InstallationUIDLabel] = string(otherUID)
			},
		},
		{
			name: "state belongs to another installation",
			mutate: func(record *corev1.ConfigMap) {
				replaceRecordState(t, record, wrongState)
			},
		},
		{
			name: "state has empty installation UID",
			mutate: func(record *corev1.ConfigMap) {
				replaceRecordState(t, record, emptyUIDState)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			record := validRecord(t, testNamespace, testUID, validState)
			tc.mutate(record)
			c := newFakeClient(t, record)
			if store, err := Open(ctx, c, testNamespace, testUID); !errors.Is(err, ErrUIDMismatch) {
				t.Fatalf("Open() = %#v, %v; want ErrUIDMismatch", store, err)
			}
		})
	}

	t.Run("existing record opened with wrong UID", func(t *testing.T) {
		record := validRecord(t, testNamespace, testUID, validState)
		c := newFakeClient(t, record)
		if _, err := Open(ctx, c, testNamespace, otherUID); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Open() error = %v, want ErrUIDMismatch", err)
		}
	})

	t.Run("state UID changed before save", func(t *testing.T) {
		record := validRecord(t, testNamespace, testUID, validState)
		c := newFakeClient(t, record)
		store, err := Open(ctx, c, testNamespace, testUID)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		before := getRecord(ctx, t, c).ResourceVersion
		store.State.InstallationUID = otherUID
		if err := store.Save(ctx); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Save() error = %v, want ErrUIDMismatch", err)
		}
		after := getRecord(ctx, t, c).ResourceVersion
		if before != after {
			t.Fatalf("failed Save() changed resourceVersion from %q to %q", before, after)
		}
	})
}

func TestFindDiscoversNamespaceAndRejectsDuplicates(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t)
	namespace, err := Find(ctx, c, testUID)
	if err != nil || namespace != "" {
		t.Fatalf("Find() on empty cluster = %q, %v; want empty, nil", namespace, err)
	}

	targetState := model.NewState(testUID)
	target := validRecord(t, "kube-system", testUID, targetState)
	otherState := model.NewState(otherUID)
	other := validRecord(t, "default", otherUID, otherState)
	preview := target.DeepCopy()
	preview.Name = "kube-ovn-operator-adoption-preview"
	c = newFakeClient(t, target, other, preview)

	namespace, err = Find(ctx, c, testUID)
	if err != nil {
		t.Fatalf("Find() error = %v", err)
	}
	if namespace != "kube-system" {
		t.Fatalf("Find() namespace = %q, want kube-system", namespace)
	}

	duplicate := validRecord(t, "other-namespace", testUID, targetState)
	c = newFakeClient(t, target, other, duplicate)
	namespace, err = Find(ctx, c, testUID)
	if !errors.Is(err, ErrMultipleRecords) {
		t.Fatalf("Find() duplicate error = %v, want ErrMultipleRecords", err)
	}
	if namespace != "" {
		t.Fatalf("Find() duplicate namespace = %q, want empty", namespace)
	}
}

func TestJournalNeverReadsSecretAsRecord(t *testing.T) {
	ctx := context.Background()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      model.RecordName,
			Labels:    map[string]string{InstallationUIDLabel: string(testUID)},
		},
		Data: map[string][]byte{"token": []byte("do-not-copy")},
	}
	c := newFakeClient(t, secret)

	namespace, err := Find(ctx, c, testUID)
	if err != nil || namespace != "" {
		t.Fatalf("Find() with labeled Secret = %q, %v; want empty, nil", namespace, err)
	}
	store, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() with labeled Secret error = %v", err)
	}
	if store.Exists {
		t.Fatal("Open() treated a Secret as a journal")
	}
	store.State.Inputs = map[string]any{"replicas": int64(3)}
	if err := store.Save(ctx); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	record := getRecord(ctx, t, c)
	if _, ok := record.Data["token"]; ok {
		t.Fatal("journal copied secret data into the ConfigMap")
	}
	var storedSecret corev1.Secret
	if err := c.Get(ctx, client.ObjectKeyFromObject(secret), &storedSecret); err != nil {
		t.Fatalf("read original Secret error = %v", err)
	}
	if string(storedSecret.Data["token"]) != "do-not-copy" {
		t.Fatalf("original Secret data = %q, want unchanged", storedSecret.Data["token"])
	}
}

func TestOpenAndFindValidateInputs(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t)

	if _, err := Open(ctx, nil, testNamespace, testUID); err == nil {
		t.Fatal("Open() with nil client succeeded")
	}
	if _, err := Open(ctx, c, "", testUID); err == nil {
		t.Fatal("Open() with empty namespace succeeded")
	}
	if _, err := Open(ctx, c, testNamespace, ""); err == nil {
		t.Fatal("Open() with empty UID succeeded")
	}
	if _, err := Find(ctx, nil, testUID); err == nil {
		t.Fatal("Find() with nil client succeeded")
	}
	if _, err := Find(ctx, c, ""); err == nil {
		t.Fatal("Find() with empty UID succeeded")
	}
	var zero Store
	if err := zero.Save(ctx); err == nil {
		t.Fatal("zero Store.Save() succeeded")
	}

	store, err := Open(ctx, c, testNamespace, testUID)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Save(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Save(canceled) error = %v, want context.Canceled", err)
	}
}

func populatedModelState() *model.State {
	state := model.NewState(testUID)
	state.Inputs = map[string]any{
		"replicas":   int64(3),
		"namespaces": []any{"kube-system"},
		"networking": map[string]any{"mtu": int64(1400)},
	}
	state.Release = &model.Bundle{
		OperatorVersion:  "1.0.0",
		Version:          "1.16.0",
		TemplateRevision: "rev-1",
		Digests:          map[string]string{"kubeovn": "sha256:abc"},
		Architectures:    []string{"amd64", "arm64"},
	}
	state.LastAdoption = map[string]any{
		"targetVersion":    "1.16.0",
		"completedMembers": []any{"central-0", "central-1"},
	}
	state.Bindings = []model.Binding{{
		Node:       "node-a",
		NodeUID:    types.UID("node-uid-a"),
		Address:    "10.0.0.10",
		StorageID:  "storage-a",
		StartupIPs: []string{"10.0.0.10", "10.0.0.11", "10.0.0.12"},
		Mode:       "seed",
	}}
	state.Applied = &model.Snapshot{
		Revision:         7,
		TopologyRevision: 2,
		Config:           map[string]any{"replicas": int64(3)},
		ConfigHash:       "config-hash",
		Bundle:           *state.Release,
		Bindings:         append([]model.Binding(nil), state.Bindings...),
		CompletedAt:      time.Date(2026, time.January, 2, 3, 4, 5, 123000000, time.UTC),
		Generation:       42,
	}
	state.Inventory = map[string]model.Entry{
		"Deployment/kube-system/ovn-central1": {
			APIVersion: "apps/v1",
			Kind:       "Deployment",
			Namespace:  "kube-system",
			Name:       "ovn-central1",
			UID:        types.UID("deployment-uid"),
			Managed:    []byte{0, 1, 2, 3},
		},
	}
	state.Pending = &model.Intent{
		Key:        "Deployment/kube-system/ovn-central2",
		Action:     "update",
		Hash:       "hash",
		UID:        types.UID("deployment-uid-2"),
		RequestUID: testUID,
		Generation: 43,
	}
	state.ActiveSlot = "central-0"
	state.Bootstrap["phase"] = "Applying"
	state.Adoption["lastCheckpoint"] = "PlacementRecorded"
	state.Upgrade["attemptId"] = "attempt-1"
	state.Move["slot"] = "central-1"
	state.Progress["observed"] = int64(5)
	state.Overrides["node-a"] = "10.0.0.20"
	state.Source["Deployment/kube-system/ovn-central1"] = types.UID("source-uid")
	state.SharedTemplate = []byte{4, 5, 6}
	state.Adopted = true
	state.TLSInitialized = true
	return state
}

func newFakeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1 scheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func validRecord(t *testing.T, namespace string, uid types.UID, state *model.State) *corev1.ConfigMap {
	t.Helper()
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      model.RecordName,
			Labels:    map[string]string{InstallationUIDLabel: string(uid)},
		},
		Data: map[string]string{StateKey: encodeTestState(t, state)},
	}
}

func replaceRecordState(t *testing.T, record *corev1.ConfigMap, state *model.State) {
	t.Helper()
	record.Data[StateKey] = encodeTestState(t, state)
}

func encodeTestState(t *testing.T, state *model.State) string {
	t.Helper()
	packed, err := Pack(state)
	if err != nil {
		t.Fatalf("Pack() error = %v", err)
	}
	return base64.StdEncoding.EncodeToString(packed)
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

func getRecord(ctx context.Context, t *testing.T, c client.Client) *corev1.ConfigMap {
	t.Helper()
	record := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: testNamespace, Name: model.RecordName}
	if err := c.Get(ctx, key, record); err != nil {
		t.Fatalf("get journal record error = %v", err)
	}
	return record
}

func verifyRecordState(t *testing.T, record *corev1.ConfigMap, uid types.UID, check func(*model.State)) {
	t.Helper()
	compressed, err := base64.StdEncoding.DecodeString(record.Data[StateKey])
	if err != nil {
		t.Fatalf("base64 decode journal state error = %v", err)
	}
	var state model.State
	if err := Unpack(compressed, &state); err != nil {
		t.Fatalf("Unpack journal state error = %v", err)
	}
	if state.InstallationUID != uid {
		t.Fatalf("stored InstallationUID = %q, want %q", state.InstallationUID, uid)
	}
	check(&state)
}
