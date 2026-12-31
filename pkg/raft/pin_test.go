package raft

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type pinEventLog struct {
	entries []string
}

func (l *pinEventLog) add(entry string) { l.entries = append(l.entries, entry) }

func (l *pinEventLog) firstIndex(prefix string) int {
	for i, entry := range l.entries {
		if strings.HasPrefix(entry, prefix) {
			return i
		}
	}
	return -1
}

type databaseOnlyStub struct{}

func (databaseOnlyStub) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, nil
}

func (databaseOnlyStub) Inspect(context.Context, string, model.Binding) (model.Host, error) {
	return model.Host{}, nil
}

func (databaseOnlyStub) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return nil
}

type pinWriterStub struct {
	log         *pinEventLog
	saves       int
	checks      int
	err         error
	checkErr    error
	failCheckAt int
}

func (w *pinWriterStub) Ensure(context.Context, ctrlclient.Object) (bool, error) { return false, nil }

func (w *pinWriterStub) Delete(context.Context, model.Entry) (bool, error) { return false, nil }
func (w *pinWriterStub) Check(context.Context) error {
	w.checks++
	if w.log != nil {
		w.log.add("check")
	}
	if w.checkErr != nil && (w.failCheckAt == 0 || w.checks == w.failCheckAt) {
		return w.checkErr
	}
	return nil
}

func (w *pinWriterStub) Save(context.Context) error {
	w.saves++
	if w.log != nil {
		w.log.add("save")
	}
	return w.err
}

type pinWriteCall struct {
	node  string
	value string
}

type pinBackendStub struct {
	log             *pinEventLog
	targets         []ovsTarget
	values          map[string]string
	listErr         error
	readErr         error
	verifyReadErr   error
	writeErr        error
	simulateNoWrite bool
	lists           int
	reads           int
	writes          int
	writeCalls      []pinWriteCall
}

func (b *pinBackendStub) listOVSTargets(context.Context, string) ([]ovsTarget, error) {
	b.lists++
	if b.log != nil {
		b.log.add("list")
	}
	if b.listErr != nil {
		return nil, b.listErr
	}
	return slices.Clone(b.targets), nil
}

func (b *pinBackendStub) readVersionPin(_ context.Context, target ovsTarget) (string, error) {
	b.reads++
	if b.log != nil {
		b.log.add("read:" + target.node)
	}
	if b.readErr != nil {
		return "", b.readErr
	}
	if b.writes > 0 && b.verifyReadErr != nil {
		return "", b.verifyReadErr
	}
	return b.values[target.pod.Name], nil
}

func (b *pinBackendStub) writeVersionPin(_ context.Context, target ovsTarget, value string) error {
	b.writes++
	b.writeCalls = append(b.writeCalls, pinWriteCall{node: target.node, value: value})
	if b.log != nil {
		b.log.add("write:" + target.node + ":" + value)
	}
	if b.writeErr != nil {
		return b.writeErr
	}
	if !b.simulateNoWrite {
		if b.values == nil {
			b.values = map[string]string{}
		}
		b.values[target.pod.Name] = value
	}
	return nil
}

func (b *pinBackendStub) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, nil
}

func (b *pinBackendStub) Inspect(context.Context, string, model.Binding) (model.Host, error) {
	return model.Host{}, nil
}

func (b *pinBackendStub) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return nil
}

type pinClientBackend struct {
	databaseOnlyStub
	client ctrlclient.Client
	values map[string]string
	writes []ovsTarget
}

func (b *pinClientBackend) listOVSTargets(ctx context.Context, namespace string) ([]ovsTarget, error) {
	return (&databaseClient{client: b.client}).listOVSTargets(ctx, namespace)
}

func (b *pinClientBackend) readVersionPin(_ context.Context, target ovsTarget) (string, error) {
	return b.values[target.pod.Name], nil
}

func (b *pinClientBackend) writeVersionPin(_ context.Context, target ovsTarget, value string) error {
	b.writes = append(b.writes, target)
	if b.values == nil {
		b.values = map[string]string{}
	}
	b.values[target.pod.Name] = value
	return nil
}

func pinTarget(node string) ovsTarget {
	return pinNamedTarget("ovs-"+node, node)
}

func pinNamedTarget(name, node string) ovsTarget {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name},
		Spec:       corev1.PodSpec{NodeName: node},
	}
	return ovsTarget{pod: pod, container: "openvswitch", node: node}
}

func pinTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func pinDaemonSet(name string, uid types.UID, desired int32) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name, UID: uid},
		Status:     appsv1.DaemonSetStatus{DesiredNumberScheduled: desired},
	}
}

func pinOwnedPod(name, node, daemonSet string, uid types.UID, labels map[string]string) *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      name,
			Labels:    labels,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: appsv1.SchemeGroupVersion.String(),
				Kind:       "DaemonSet",
				Name:       daemonSet,
				UID:        uid,
				Controller: &controller,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   node,
			Containers: []corev1.Container{{Name: "openvswitch"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
			{Name: "openvswitch", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		}},
	}
}

func newPinPass(backend model.DatabaseClient, writer model.Writer) *model.Pass {
	state := model.NewState("installation-uid")
	state.Applied = &model.Snapshot{
		ConfigHash: "config-old",
		Bundle: model.Bundle{
			OperatorVersion: "1.0.0",
			Version:         "1.16.0",
		},
	}
	return &model.Pass{
		RenderInput: model.RenderInput{
			Namespace: testNamespace,
			UID:       "installation-uid",
			Bundle: model.Bundle{
				OperatorVersion: "1.0.0",
				Version:         "1.17.0",
			},
		},
		Writer: writer,
		DB:     backend,
		State:  state,
	}
}

func TestRequiresVersionPinOnlyForComponentVersion(t *testing.T) {
	applied := &model.Snapshot{Bundle: model.Bundle{OperatorVersion: "v0.1.0", Version: "v1.17.5"}}
	for _, tc := range []struct {
		name     string
		applied  *model.Snapshot
		desired  model.Bundle
		expected bool
	}{
		{name: "first adoption", desired: applied.Bundle, expected: true},
		{name: "identical", applied: applied, desired: applied.Bundle},
		{name: "tag suffix only", applied: applied, desired: model.Bundle{Version: "v1.17.5-rc.1"}},
		{name: "operator only", applied: applied, desired: model.Bundle{OperatorVersion: "v0.2.0", Version: "v1.17.5"}},
		{name: "compatibility only", applied: applied, desired: model.Bundle{
			OperatorVersion: "v0.1.0", Version: "v1.17.5", Architectures: []string{"amd64", "arm64"},
			MinimumAdoptVersion: "v1.16.23", UpgradeFrom: "v1.17.4",
		}},
		{name: "component version", applied: applied, desired: model.Bundle{OperatorVersion: "v0.1.0", Version: "v1.18.0"}, expected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &model.Pass{RenderInput: model.RenderInput{Bundle: tc.desired}, State: model.NewState("uid")}
			p.State.Applied = tc.applied
			if got := requiresVersionPin(p); got != tc.expected {
				t.Fatalf("requiresVersionPin() = %t, want %t", got, tc.expected)
			}
		})
	}
}

func TestPinSkipsConfigurationOnlyChange(t *testing.T) {
	backend := &pinBackendStub{}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)
	p.Bundle = p.State.Applied.Bundle
	p.State.Applied.ConfigHash = "changed"

	result, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if !result.Done || result.Changed || backend.lists != 0 || writer.saves != 0 {
		t.Fatalf("configuration-only Pin() = %+v lists=%d saves=%d", result, backend.lists, writer.saves)
	}
}

func TestListOVSTargetsFiltersByCurrentControllerUID(t *testing.T) {
	terminating := pinOwnedPod("ovs-terminating", "node-b", "ovs-ovn", "uid-ovs", nil)
	deletion := metav1.Now()
	terminating.DeletionTimestamp = &deletion
	terminating.Finalizers = []string{"test"}
	unready := pinOwnedPod("ovs-starting", "node-g", "ovs-ovn", "uid-ovs", nil)
	unready.Status.ContainerStatuses[0].Ready = false
	sidecar := pinOwnedPod("sidecar-only", "node-b", "ovs-ovn", "uid-ovs", nil)
	sidecar.Status.ContainerStatuses[0].Name = "metrics"
	pending := pinOwnedPod("ovs-pending", "node-f", "ovs-ovn", "uid-ovs", nil)
	pending.Status.Phase = corev1.PodPending
	ovsLabels := map[string]string{"app.kubernetes.io/name": "kube-ovn-ovs", "app": "ovs"}
	client := fake.NewClientBuilder().WithScheme(pinTestScheme(t)).WithObjects(
		pinDaemonSet("ovs-ovn", "uid-ovs", 2),
		pinDaemonSet("ovs-ovn-dpdk", "uid-dpdk", 1),
		pinDaemonSet("unrelated", "uid-unrelated", 5),
		pinOwnedPod("ovs-a", "node-a", "ovs-ovn", "uid-ovs", nil),
		terminating, pending, sidecar, unready,
		pinOwnedPod("unscheduled", "", "ovs-ovn", "uid-ovs", nil),
		pinOwnedPod("wrong-name", "node-d", "ovs-ovn", "uid-dpdk", nil),
		pinOwnedPod("ovs-old-uid", "node-c", "ovs-ovn", "uid-old", ovsLabels),
		pinOwnedPod("ovs-unrelated", "node-e", "unrelated", "uid-unrelated", ovsLabels),
		pinOwnedPod("dpdk-d", "node-d", "ovs-ovn-dpdk", "uid-dpdk", nil),
	).Build()

	targets, err := (&databaseClient{client: client}).listOVSTargets(t.Context(), testNamespace)
	if err != nil {
		t.Fatalf("listOVSTargets() error = %v", err)
	}
	if len(targets) != 2 || targets[0].pod.Name != "ovs-a" || targets[0].node != "node-a" ||
		targets[1].pod.Name != "dpdk-d" || targets[1].node != "node-d" {
		t.Fatalf("expected only ready OVS and DPDK containers, got %+v", targets)
	}
}

func TestPinEnableOnlyChecksReadyInstances(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(pinTestScheme(t)).WithObjects(
		pinDaemonSet("ovs-ovn", "uid-ovs", 3),
		pinDaemonSet("ovs-ovn-dpdk", "uid-dpdk", 2),
		pinOwnedPod("ovs-a-1", "node-a", "ovs-ovn", "uid-ovs", nil),
		pinOwnedPod("ovs-a-2", "node-a", "ovs-ovn", "uid-ovs", nil),
		pinOwnedPod("dpdk-b", "node-b", "ovs-ovn-dpdk", "uid-dpdk", nil),
	).Build()
	backend := &pinClientBackend{client: c, values: map[string]string{"ovs-a-1": "true"}}
	p := newPinPass(backend, &pinWriterStub{})
	result, err := Pin(t.Context(), p, true)
	if err != nil || !result.Done || !result.Changed || len(backend.writes) != 2 ||
		backend.values["ovs-a-2"] != "true" || backend.values["dpdk-b"] != "true" {
		t.Fatalf("Pin() result=%+v err=%v values=%v", result, err, backend.values)
	}
}

func TestPinEnableWithoutReadyTargetsAllowsReconciliation(t *testing.T) {
	backend := &pinBackendStub{}
	p := newPinPass(backend, &pinWriterStub{})
	result, err := Pin(t.Context(), p, true)
	if err != nil || !result.Done || result.Changed || backend.reads != 0 || backend.writes != 0 {
		t.Fatalf("Pin() result=%+v err=%v reads=%d writes=%d", result, err, backend.reads, backend.writes)
	}
}

func TestPinEnableChecksWriterBeforeOVSWrites(t *testing.T) {
	sentinel := errors.New("dispatch blocked")

	t.Run("Check blocks the journal before mutation", func(t *testing.T) {
		backend := &pinBackendStub{
			targets: []ovsTarget{pinTarget("node-a")},
			values:  map[string]string{"ovs-node-a": "false"},
		}
		writer := &pinWriterStub{checkErr: sentinel, failCheckAt: 1}
		p := newPinPass(backend, writer)

		_, err := Pin(t.Context(), p, true)
		if !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want writer check failure", err)
		}
		if writer.checks != 1 || writer.saves != 0 || backend.writes != 0 {
			t.Fatalf("checks=%d saves=%d writes=%d", writer.checks, writer.saves, backend.writes)
		}
		if _, exists := p.State.Upgrade[versionPinStateKey]; exists {
			t.Fatalf("journal state written after failed Check: %#v", p.State.Upgrade)
		}
	})

	t.Run("later Check retains journal and skips remaining writes", func(t *testing.T) {
		log := &pinEventLog{}
		backend := &pinBackendStub{
			log:     log,
			targets: []ovsTarget{pinTarget("node-a"), pinTarget("node-b")},
			values:  map[string]string{"ovs-node-a": "", "ovs-node-b": "false"},
		}
		writer := &pinWriterStub{log: log, checkErr: sentinel, failCheckAt: 3}
		p := newPinPass(backend, writer)

		_, err := Pin(t.Context(), p, true)
		if !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want writer check failure", err)
		}
		if writer.checks != 3 || writer.saves != 1 || backend.writes != 1 {
			t.Fatalf("checks=%d saves=%d writes=%d", writer.checks, writer.saves, backend.writes)
		}
		if backend.values["ovs-node-a"] != "true" || backend.values["ovs-node-b"] != "false" {
			t.Fatalf("pin values = %#v", backend.values)
		}
		raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
		if len(raw) != 2 || raw["node-a"] != "" || raw["node-b"] != "false" {
			t.Fatalf("journal ownership after interrupted writes = %#v", raw)
		}
		if saveIndex, earlierCheck := log.firstIndex("save"), log.firstIndex("check"); saveIndex < 0 || earlierCheck < 0 || earlierCheck > saveIndex {
			t.Fatalf("event order = %v, want Check before journal save", log.entries)
		}
	})
}

func TestPinEnablePersistsOwnershipBeforeFirstWrite(t *testing.T) {
	log := &pinEventLog{}
	backend := &pinBackendStub{
		log:     log,
		targets: []ovsTarget{pinTarget("node-a"), pinTarget("node-b")},
		values:  map[string]string{"ovs-node-a": "", "ovs-node-b": "false"},
	}
	writer := &pinWriterStub{log: log}
	p := newPinPass(backend, writer)

	result, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("Pin() result = %+v, want Done+Changed", result)
	}
	if backend.values["ovs-node-a"] != "true" || backend.values["ovs-node-b"] != "true" {
		t.Fatalf("pin values = %#v", backend.values)
	}
	saveIndex := log.firstIndex("save")
	writeIndex := log.firstIndex("write:")
	if saveIndex < 0 || writeIndex < 0 || saveIndex > writeIndex {
		t.Fatalf("event order = %v, want save before first write", log.entries)
	}
	if writer.saves != 1 || backend.writes != 2 {
		t.Fatalf("saves=%d writes=%d, want 1/2", writer.saves, backend.writes)
	}
	raw, ok := p.State.Upgrade[versionPinStateKey].(map[string]any)
	if !ok || len(raw) != 2 || raw["node-a"] != "" || raw["node-b"] != "false" {
		t.Fatalf("recorded versionPin state = %#v", p.State.Upgrade[versionPinStateKey])
	}

	again, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("second Pin() error = %v", err)
	}
	if !again.Done || again.Changed || writer.saves != 1 || backend.writes != 2 {
		t.Fatalf("idempotent Pin() = %+v saves=%d writes=%d", again, writer.saves, backend.writes)
	}
}

func TestPinEnableReusesAdministratorProtection(t *testing.T) {
	backend := &pinBackendStub{
		targets: []ovsTarget{pinTarget("node-a")},
		values:  map[string]string{"ovs-node-a": "true"},
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)

	result, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if !result.Done || result.Changed || backend.writes != 0 || writer.saves != 0 {
		t.Fatalf("Pin() did not reuse existing protection: result=%+v writes=%d saves=%d", result, backend.writes, writer.saves)
	}
	if _, exists := p.State.Upgrade[versionPinStateKey]; exists {
		t.Fatalf("administrator-owned pin was recorded as Operator-owned: %#v", p.State.Upgrade)
	}

	cleared, err := Pin(context.Background(), p, false)
	if err != nil {
		t.Fatalf("disable Pin() error = %v", err)
	}
	if !cleared.Done || cleared.Changed || backend.writes != 0 || backend.values["ovs-node-a"] != "true" {
		t.Fatalf("disable removed administrator-owned pin: result=%+v writes=%d value=%q", cleared, backend.writes, backend.values["ovs-node-a"])
	}
}

func TestPinEnableIncludesNewReadyInstancesOnReentry(t *testing.T) {
	backend := &pinBackendStub{
		targets: []ovsTarget{pinTarget("node-a")},
		values:  map[string]string{"ovs-node-a": ""},
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)

	result, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("first Pin() result = %+v", result)
	}
	if backend.writes != 1 || backend.values["ovs-node-a"] != "true" || writer.saves != 1 {
		t.Fatalf("partial progress writes=%d saves=%d values=%#v", backend.writes, writer.saves, backend.values)
	}

	backend.targets = []ovsTarget{pinTarget("node-a"), pinTarget("node-b"), pinTarget("node-c")}
	backend.values["ovs-node-b"] = "false"
	backend.values["ovs-node-c"] = ""
	result, err = Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("resumed Pin() error = %v", err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("resumed Pin() result = %+v", result)
	}
	if backend.writes != 3 || writer.saves != 2 {
		t.Fatalf("resumed writes=%d saves=%d, want 3/2", backend.writes, writer.saves)
	}
	raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
	if len(raw) != 3 || raw["node-a"] != "" || raw["node-b"] != "false" || raw["node-c"] != "" {
		t.Fatalf("recorded ownership = %#v", raw)
	}
}

func TestPinEnablePreservesRecordedOriginalAcrossReentry(t *testing.T) {
	backend := &pinBackendStub{
		targets: []ovsTarget{pinTarget("node-a")},
		values:  map[string]string{"ovs-node-a": "false"},
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)
	p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": ""}

	result, err := Pin(context.Background(), p, true)
	if err != nil || !result.Done {
		t.Fatalf("Pin() result=%+v err=%v", result, err)
	}
	if writer.saves != 0 || backend.values["ovs-node-a"] != "true" {
		t.Fatalf("re-entry saves=%d value=%q", writer.saves, backend.values["ovs-node-a"])
	}
	raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
	if raw["node-a"] != "" {
		t.Fatalf("recorded original was overwritten: %#v", raw)
	}

	cleared, err := Pin(context.Background(), p, false)
	if err != nil || !cleared.Done {
		t.Fatalf("disable result=%+v err=%v", cleared, err)
	}
	if backend.values["ovs-node-a"] != "" {
		t.Fatalf("cleanup restored %q, want recorded empty value", backend.values["ovs-node-a"])
	}
}

func TestPinEnablePendingWhenReadBackDoesNotConverge(t *testing.T) {
	backend := &pinBackendStub{
		targets:         []ovsTarget{pinTarget("node-a")},
		values:          map[string]string{"ovs-node-a": "false"},
		simulateNoWrite: true,
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)

	result, err := Pin(context.Background(), p, true)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if result.Done || result.Reason != "VersionPinPending" || result.After <= 0 || !result.Changed {
		t.Fatalf("unverified Pin() result = %+v", result)
	}
	backend.simulateNoWrite = false
	result, err = Pin(context.Background(), p, true)
	if err != nil || !result.Done || !result.Changed {
		t.Fatalf("converged Pin() result=%+v err=%v", result, err)
	}
}

func TestPinEnablePropagatesPersistenceReadAndWriteFailures(t *testing.T) {
	sentinel := errors.New("pin failure")
	t.Run("persistence failure blocks write", func(t *testing.T) {
		log := &pinEventLog{}
		backend := &pinBackendStub{
			log:     log,
			targets: []ovsTarget{pinTarget("node-a")},
			values:  map[string]string{"ovs-node-a": "false"},
		}
		writer := &pinWriterStub{log: log, err: sentinel}
		p := newPinPass(backend, writer)
		_, err := Pin(context.Background(), p, true)
		if !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want persistence failure", err)
		}
		if backend.writes != 0 || log.firstIndex("write:") >= 0 {
			t.Fatalf("OVS write happened before journal persistence: %v", log.entries)
		}
	})

	t.Run("list failure", func(t *testing.T) {
		backend := &pinBackendStub{listErr: sentinel}
		p := newPinPass(backend, &pinWriterStub{})
		if _, err := Pin(context.Background(), p, true); !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want list failure", err)
		}
	})

	t.Run("initial read failure", func(t *testing.T) {
		backend := &pinBackendStub{
			targets: []ovsTarget{pinTarget("node-a")},
			readErr: sentinel,
		}
		writer := &pinWriterStub{}
		p := newPinPass(backend, writer)
		if _, err := Pin(context.Background(), p, true); !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want read failure", err)
		}
		if backend.writes != 0 || writer.saves != 0 {
			t.Fatalf("read failure writes=%d saves=%d", backend.writes, writer.saves)
		}
	})

	t.Run("write failure", func(t *testing.T) {
		log := &pinEventLog{}
		backend := &pinBackendStub{
			log:      log,
			targets:  []ovsTarget{pinTarget("node-a")},
			values:   map[string]string{"ovs-node-a": "false"},
			writeErr: sentinel,
		}
		writer := &pinWriterStub{log: log}
		p := newPinPass(backend, writer)
		if _, err := Pin(context.Background(), p, true); !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want write failure", err)
		}
		if writer.saves != 1 || log.firstIndex("save") > log.firstIndex("write:") {
			t.Fatalf("write failure event order = %v", log.entries)
		}
	})

	t.Run("read-back failure", func(t *testing.T) {
		backend := &pinBackendStub{
			targets:       []ovsTarget{pinTarget("node-a")},
			values:        map[string]string{"ovs-node-a": "false"},
			verifyReadErr: sentinel,
		}
		writer := &pinWriterStub{}
		p := newPinPass(backend, writer)
		if _, err := Pin(context.Background(), p, true); !errors.Is(err, sentinel) {
			t.Fatalf("Pin() error = %v, want read-back failure", err)
		}
		if writer.saves != 1 || backend.writes != 1 {
			t.Fatalf("read-back failure saves=%d writes=%d", writer.saves, backend.writes)
		}
	})
}

func TestPinDisableRestoresOnlyRecordedNodes(t *testing.T) {
	backend := &pinBackendStub{
		targets: []ovsTarget{pinTarget("node-a"), pinTarget("node-b"), pinTarget("node-d")},
		values: map[string]string{
			"ovs-node-a": "true",
			"ovs-node-b": "true",
			"ovs-node-d": "true",
		},
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)
	p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": "", "node-b": "false"}

	result, err := Pin(context.Background(), p, false)
	if err != nil {
		t.Fatalf("Pin() error = %v", err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("Pin() result = %+v", result)
	}
	if backend.values["ovs-node-a"] != "" || backend.values["ovs-node-b"] != "false" || backend.values["ovs-node-d"] != "true" {
		t.Fatalf("restored values = %#v", backend.values)
	}
	if len(backend.writeCalls) != 2 ||
		backend.writeCalls[0] != (pinWriteCall{node: "node-a", value: ""}) ||
		backend.writeCalls[1] != (pinWriteCall{node: "node-b", value: "false"}) {
		t.Fatalf("restore writes = %#v", backend.writeCalls)
	}
	if _, exists := p.State.Upgrade[versionPinStateKey]; exists {
		t.Fatalf("versionPin state remained after cleanup: %#v", p.State.Upgrade)
	}

	again, err := Pin(context.Background(), p, false)
	if err != nil || !again.Done || again.Changed || backend.writes != 2 || writer.saves != 1 {
		t.Fatalf("idempotent cleanup result=%+v err=%v writes=%d saves=%d", again, err, backend.writes, writer.saves)
	}
}

func TestPinDisableKeepsOwnershipUntilRestoreVerified(t *testing.T) {
	backend := &pinBackendStub{
		targets:         []ovsTarget{pinTarget("node-a")},
		values:          map[string]string{"ovs-node-a": "true"},
		simulateNoWrite: true,
	}
	p := newPinPass(backend, &pinWriterStub{})
	p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": "false"}
	if _, err := Pin(t.Context(), p, false); err == nil || p.State.Upgrade[versionPinStateKey] == nil {
		t.Fatalf("unverified restoration lost its checkpoint: state=%v err=%v", p.State.Upgrade, err)
	}
	backend.simulateNoWrite = false
	result, err := Pin(t.Context(), p, false)
	if err != nil || !result.Done || p.State.Upgrade[versionPinStateKey] != nil || backend.values["ovs-node-a"] != "false" {
		t.Fatalf("restore retry result=%+v state=%v err=%v", result, p.State.Upgrade, err)
	}
}

func TestPinDisableChecksWriterBeforeRestoreWrite(t *testing.T) {
	sentinel := errors.New("dispatch blocked")
	backend := &pinBackendStub{
		targets: []ovsTarget{pinTarget("node-a")},
		values:  map[string]string{"ovs-node-a": "true"},
	}
	writer := &pinWriterStub{checkErr: sentinel}
	p := newPinPass(backend, writer)
	p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": ""}

	_, err := Pin(t.Context(), p, false)
	if !errors.Is(err, sentinel) {
		t.Fatalf("Pin() error = %v, want writer check failure", err)
	}
	if writer.checks != 1 || backend.writes != 0 || writer.saves != 0 {
		t.Fatalf("checks=%d writes=%d saves=%d", writer.checks, backend.writes, writer.saves)
	}
	raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
	if raw["node-a"] != "" {
		t.Fatalf("ownership changed after failed Check: %#v", raw)
	}
}

func TestPinDisableIgnoresOldControllerAndUnrelatedPods(t *testing.T) {
	labels := map[string]string{"app.kubernetes.io/name": "kube-ovn-ovs", "app": "ovs"}
	client := fake.NewClientBuilder().WithScheme(pinTestScheme(t)).WithObjects(
		pinDaemonSet("ovs-ovn", "uid-current", 2),
		pinOwnedPod("ovs-old", "node-old", "ovs-ovn", "uid-old", labels),
		pinOwnedPod("ovs-unrelated", "node-old", "unrelated", "uid-unrelated", labels),
		pinOwnedPod("ovs-current", "node-current", "ovs-ovn", "uid-current", nil),
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-old"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-current"}},
	).Build()
	backend := &pinClientBackend{
		client: client,
		values: map[string]string{"ovs-old": "true", "ovs-unrelated": "true", "ovs-current": "true"},
	}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)
	p.Client = client
	p.State.Upgrade[versionPinStateKey] = map[string]any{"node-old": "false", "node-current": "false"}

	result, err := Pin(t.Context(), p, false)
	if err != nil || result.Done || result.Reason != "VersionUnpinPending" || result.After <= 0 {
		t.Fatalf("Pin() result=%+v err=%v", result, err)
	}
	if len(backend.writes) != 1 || backend.writes[0].pod.Name != "ovs-current" || backend.writes[0].node != "node-current" {
		t.Fatalf("restore writes = %#v", backend.writes)
	}
	if backend.values["ovs-old"] != "true" || backend.values["ovs-unrelated"] != "true" || backend.values["ovs-current"] != "false" {
		t.Fatalf("pin values = %#v", backend.values)
	}
	raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
	if len(raw) != 1 || raw["node-old"] != "false" {
		t.Fatalf("remaining ownership = %#v", raw)
	}
	if writer.saves != 1 {
		t.Fatalf("journal saves = %d, want 1", writer.saves)
	}
}

func TestPinDisableDefersOnlyNodesOutsideConvergedPlacement(t *testing.T) {
	backend := &pinBackendStub{values: map[string]string{"ovs-current": "true", "ovs-former": "true"}}
	writer := &pinWriterStub{}
	p := newPinPass(backend, writer)
	p.Client = fake.NewClientBuilder().WithScheme(pinTestScheme(t)).WithObjects(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "current"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "former"}},
	).Build()
	p.OVSNodes = map[string]bool{"current": true}
	p.State.Upgrade[versionPinStateKey] = map[string]any{"current": "false", "former": ""}
	res, err := Pin(t.Context(), p, false)
	if err != nil || res.Done || res.Reason != "VersionUnpinPending" || strings.Contains(res.Message, "former") {
		t.Fatalf("missing current target: %+v, %v", res, err)
	}
	backend.targets = []ovsTarget{pinTarget("current")}
	for i := range 2 {
		res, err = Pin(t.Context(), p, false)
		owned, _, loadErr := loadVersionPinState(p.State)
		if err != nil || !res.Done || res.Reason != "VersionUnpinDeferred" || !strings.Contains(res.Message, "former") ||
			loadErr != nil || len(owned) != 1 || owned["former"] != "" || writer.saves != 1 || backend.writes != 1 {
			t.Fatalf("pass %d: %+v, %v, ownership=%v, %v, saves=%d writes=%d", i, res, err, owned, loadErr, writer.saves, backend.writes)
		}
	}
	backend.targets = append(backend.targets, pinTarget("former"))
	p.OVSNodes["former"] = true
	res, err = Pin(t.Context(), p, false)
	if err != nil || !res.Done || res.Reason != "" || backend.values["ovs-former"] != "" || p.State.Upgrade[versionPinStateKey] != nil {
		t.Fatalf("deferred cleanup: %+v, %v, values=%v, state=%v", res, err, backend.values, p.State.Upgrade)
	}
}

func TestPinDisableHandlesDeletedMissingAndPartiallyRestoredNodes(t *testing.T) {
	t.Run("deleted Node is dropped", func(t *testing.T) {
		backend := &pinBackendStub{
			targets: []ovsTarget{pinTarget("node-a")},
			values:  map[string]string{"ovs-node-a": "true"},
		}
		p := newPinPass(backend, &pinWriterStub{})
		p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": "", "node-gone": "false"}
		p.Client = fake.NewClientBuilder().WithScheme(inspectScheme(t)).WithObjects(
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}},
		).Build()

		result, err := Pin(context.Background(), p, false)
		if err != nil || !result.Done {
			t.Fatalf("Pin() result=%+v err=%v", result, err)
		}
		if backend.values["ovs-node-a"] != "" || len(backend.writeCalls) != 1 {
			t.Fatalf("restore after Node deletion = %#v", backend)
		}
		if _, exists := p.State.Upgrade[versionPinStateKey]; exists {
			t.Fatalf("versionPin state remained: %#v", p.State.Upgrade)
		}
	})

	t.Run("existing Node without OVS Pod waits and resumes", func(t *testing.T) {
		backend := &pinBackendStub{values: map[string]string{"ovs-node-wait": "true"}}
		writer := &pinWriterStub{}
		p := newPinPass(backend, writer)
		p.State.Upgrade[versionPinStateKey] = map[string]any{"node-wait": "false"}
		p.Client = fake.NewClientBuilder().WithScheme(inspectScheme(t)).WithObjects(
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-wait"}},
		).Build()

		result, err := Pin(context.Background(), p, false)
		if err != nil || result.Done || result.Reason != "VersionUnpinPending" || result.After <= 0 {
			t.Fatalf("pending cleanup result=%+v err=%v", result, err)
		}
		if backend.writes != 0 {
			t.Fatalf("cleanup wrote without OVS Pod: %#v", backend.writeCalls)
		}

		backend.targets = []ovsTarget{pinTarget("node-wait")}
		result, err = Pin(context.Background(), p, false)
		if err != nil || !result.Done || backend.values["ovs-node-wait"] != "false" {
			t.Fatalf("resumed cleanup result=%+v err=%v values=%#v", result, err, backend.values)
		}
	})

	t.Run("partial restore persists remaining ownership", func(t *testing.T) {
		backend := &pinBackendStub{
			targets: []ovsTarget{pinTarget("node-a")},
			values:  map[string]string{"ovs-node-a": "true", "ovs-node-wait": "true"},
		}
		writer := &pinWriterStub{}
		p := newPinPass(backend, writer)
		p.State.Upgrade[versionPinStateKey] = map[string]any{"node-a": "", "node-wait": "false"}
		p.Client = fake.NewClientBuilder().WithScheme(inspectScheme(t)).WithObjects(
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-wait"}},
		).Build()

		result, err := Pin(context.Background(), p, false)
		if err != nil || result.Done || result.Reason != "VersionUnpinPending" {
			t.Fatalf("partial cleanup result=%+v err=%v", result, err)
		}
		raw := p.State.Upgrade[versionPinStateKey].(map[string]any)
		if len(raw) != 1 || raw["node-wait"] != "false" {
			t.Fatalf("remaining ownership = %#v", raw)
		}
		if backend.values["ovs-node-a"] != "" || writer.saves != 1 {
			t.Fatalf("partial restore values=%#v saves=%d", backend.values, writer.saves)
		}

		backend.targets = []ovsTarget{pinTarget("node-a"), pinTarget("node-wait")}
		result, err = Pin(context.Background(), p, false)
		if err != nil || !result.Done {
			t.Fatalf("resumed cleanup result=%+v err=%v", result, err)
		}
		if backend.values["ovs-node-wait"] != "false" {
			t.Fatalf("remaining value = %q", backend.values["ovs-node-wait"])
		}
	})

	t.Run("Node lookup error is propagated", func(t *testing.T) {
		backend := &pinBackendStub{}
		p := newPinPass(backend, &pinWriterStub{})
		p.State.Upgrade[versionPinStateKey] = map[string]any{"node-wait": "false"}
		p.Client = fake.NewClientBuilder().WithScheme(runtime.NewScheme()).Build()
		if _, err := Pin(context.Background(), p, false); err == nil || !strings.Contains(err.Error(), "read Node") {
			t.Fatalf("Pin() error = %v, want Node lookup failure", err)
		}
	})
}

func TestReadVersionPinRetriesConnectionWithinTimeout(t *testing.T) {
	target := pinTarget("node-a")
	want := []string{"ovs-vsctl", "--timeout=10", "--retry", "--if-exists", "get", "Open_vSwitch", ".", versionPinExternal}
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		if !slices.Equal(call.command, want) {
			t.Fatalf("read pin command = %v, want %v", call.command, want)
		}
		return "\"true\"\n", "", nil
	}}
	db := &databaseClient{exec: exec}
	if got, err := db.readVersionPin(t.Context(), target); err != nil || got != "true" {
		t.Fatalf("read pin = %q, err = %v", got, err)
	}
	exec.handle = func(execCall) (string, string, error) {
		return "", "", context.DeadlineExceeded
	}
	if _, err := db.readVersionPin(t.Context(), target); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read pin timeout = %v", err)
	}
}

func TestVersionPinCommandsAndValues(t *testing.T) {
	if got := versionPinCommand("true"); !slices.Equal(got, []string{"ovs-vsctl", "--timeout=10", "set", "Open_vSwitch", ".", versionPinExternal + "=true"}) {
		t.Fatalf("true command = %v", got)
	}
	if got := versionPinCommand("false"); !slices.Equal(got, []string{"ovs-vsctl", "--timeout=10", "set", "Open_vSwitch", ".", versionPinExternal + "=false"}) {
		t.Fatalf("false command = %v", got)
	}
	if got := versionPinCommand(""); !slices.Equal(got, []string{"ovs-vsctl", "--timeout=10", "--if-exists", "remove", "Open_vSwitch", ".", "external_ids", "ovn-match-northd-version"}) {
		t.Fatalf("remove command = %v", got)
	}
	if got := versionPinCommand("invalid"); got != nil {
		t.Fatalf("invalid command = %v", got)
	}

	cases := map[string]string{"true": "true", "\"false\"\n": "false", "[]": "", "  ": ""}
	for raw, want := range cases {
		got, err := normalizePinValue(raw)
		if err != nil || got != want {
			t.Fatalf("normalizePinValue(%q) = %q/%v, want %q", raw, got, err, want)
		}
	}
	if _, err := normalizePinValue("unexpected"); err == nil {
		t.Fatal("normalizePinValue() accepted an unexpected value")
	}
}

func TestPinRejectsInvalidPassAndState(t *testing.T) {
	if _, err := Pin(context.Background(), nil, true); err == nil {
		t.Fatal("Pin() accepted nil pass")
	}
	p := newPinPass(&pinBackendStub{}, &pinWriterStub{})
	p.DB = databaseOnlyStub{}
	if _, err := Pin(context.Background(), p, true); err == nil || !strings.Contains(err.Error(), "does not support OVS exec") {
		t.Fatalf("Pin() backend error = %v", err)
	}
	state := model.NewState("uid")
	state.Upgrade[versionPinStateKey] = map[string]any{"node-a": 3}
	if _, _, err := loadVersionPinState(state); err == nil {
		t.Fatal("loadVersionPinState() accepted a non-string value")
	}
	state.Upgrade[versionPinStateKey] = map[string]any{"node-a": "unexpected"}
	if _, _, err := loadVersionPinState(state); err == nil {
		t.Fatal("loadVersionPinState() accepted an unexpected pin value")
	}
}
