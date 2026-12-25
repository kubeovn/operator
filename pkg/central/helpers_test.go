package central

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	testInstallationUID = types.UID("installation-uid")
	testNBCID           = "11111111-1111-4111-8111-111111111111"
	testSBCID           = "55555555-5555-4555-8555-555555555555"
	testNamespace       = "kube-system"
)

type sequenceReader struct {
	next byte
}

func (r *sequenceReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.next
		r.next++
	}
	return len(p), nil
}

func deterministicIdentities(t *testing.T) {
	t.Helper()
	original := identityReader
	identityReader = &sequenceReader{next: 1}
	t.Cleanup(func() { identityReader = original })
}

type memoryWriter struct {
	t           *testing.T
	client      client.Client
	state       *model.State
	saveCount   int
	checkCount  int
	lastSaved   []byte
	loseSave    bool
	failSave    bool
	checkErr    error
	ensureCalls []client.Object
	events      []string
}

func (w *memoryWriter) Save(context.Context) error {
	w.events = append(w.events, "save")
	w.saveCount++
	if w.failSave {
		w.failSave = false
		return errors.New("Save failed before persistence")
	}
	data, err := json.Marshal(w.state)
	if err != nil {
		w.t.Fatalf("marshal journal: %v", err)
	}
	w.lastSaved = data
	if w.loseSave {
		w.loseSave = false
		return errors.New("lost Save response")
	}
	return nil
}

func (w *memoryWriter) Check(context.Context) error {
	w.events = append(w.events, "check")
	w.checkCount++
	return w.checkErr
}

func (w *memoryWriter) Ensure(ctx context.Context, desired client.Object) (bool, error) {
	w.events = append(w.events, "ensure:"+desired.GetName())
	w.ensureCalls = append(w.ensureCalls, desired)
	deployment, ok := desired.(*appsv1.Deployment)
	if !ok {
		return false, fmt.Errorf("unsupported object %T", desired)
	}
	live := &appsv1.Deployment{}
	err := w.client.Get(ctx, client.ObjectKeyFromObject(deployment), live)
	if apierrors.IsNotFound(err) {
		created := deployment.DeepCopy()
		if created.UID == "" {
			created.UID = types.UID("deployment-" + created.Name)
		}
		if err := w.client.Create(ctx, created); err != nil {
			return false, err
		}
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if reflect.DeepEqual(live.Spec, deployment.Spec) {
		return false, nil
	}
	previous := live.DeepCopy()
	live.Spec = *deployment.Spec.DeepCopy()
	live.Labels = deployment.Labels
	live.OwnerReferences = deployment.OwnerReferences
	if err := w.client.Update(ctx, live); err != nil {
		return false, err
	}
	return !reflect.DeepEqual(previous.Spec, live.Spec), nil
}

func (w *memoryWriter) Delete(context.Context, model.Entry) (bool, error) {
	return false, nil
}

type removeCall struct {
	Database string
	CID      string
	SID      string
}

type stubDB struct {
	hosts      map[string]model.Host
	hostErr    map[string]error
	uponRemove func(call removeCall)
	removed    []removeCall
	events     *[]string
}

func newStubDB() *stubDB {
	return &stubDB{hosts: map[string]model.Host{}, hostErr: map[string]error{}}
}

func (d *stubDB) Observe(context.Context, *corev1.Pod, string) (model.Observation, error) {
	return model.Observation{}, nil
}

func (d *stubDB) Inspect(_ context.Context, _ string, binding model.Binding) (model.Host, error) {
	if err := d.hostErr[binding.Node]; err != nil {
		return model.Host{}, err
	}
	if host, ok := d.hosts[binding.Node]; ok {
		return host, nil
	}
	return model.Host{StorageID: "storage-" + binding.Node, Clean: true, Idle: true}, nil
}

func (d *stubDB) Remove(_ context.Context, _ *corev1.Pod, database, cid, sid string) error {
	call := removeCall{Database: database, CID: cid, SID: sid}
	if d.events != nil {
		*d.events = append(*d.events, fmt.Sprintf("remove:%s:%s", database, sid))
	}
	d.removed = append(d.removed, call)
	if d.uponRemove != nil {
		d.uponRemove(call)
	}
	return nil
}

type fixture struct {
	t            *testing.T
	scheme       *runtime.Scheme
	client       client.Client
	writer       *memoryWriter
	db           *stubDB
	pass         *model.Pass
	installation *unstructured.Unstructured
	members      map[string]*unstructured.Unstructured
	nodes        map[string]*corev1.Node
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core types: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add apps types: %v", err)
	}
	for _, kind := range []string{"KubeOVNInstallation", "OVNCentralMember"} {
		gvk := schema.GroupVersionKind{Group: model.Group, Version: "v1alpha1", Kind: kind}
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
	}
	return scheme
}

func newFixture(t *testing.T, nodes []string, withApplied bool) *fixture {
	t.Helper()
	deterministicIdentities(t)
	scheme := newTestScheme(t)
	installation := model.Installation()
	installation.SetName(model.Name)
	installation.SetUID(testInstallationUID)

	objects := []client.Object{installation.DeepCopy()}
	nodeMap := map[string]*corev1.Node{}
	for i, name := range nodes {
		node := testNode(name, fmt.Sprintf("192.0.2.%d", 11+i))
		nodeMap[name] = node
		objects = append(objects, node.DeepCopy())
	}
	memberMap := map[string]*unstructured.Unstructured{}
	bindings := testBindings(nodes)
	addresses := make([]string, len(bindings))
	for i := range bindings {
		addresses[i] = bindings[i].Address
	}
	for i := range bindings {
		bindings[i].StartupIPs = append([]string(nil), addresses...)
	}
	for i, binding := range bindings {
		member := testMember(i, binding.Node, testInstallationUID, types.UID(fmt.Sprintf("member-%d", i)), 1)
		memberMap[member.GetName()] = member
		objects = append(objects, member.DeepCopy())
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()

	state := model.NewState(testInstallationUID)
	state.Bindings = cloneBindings(bindings)
	if withApplied {
		state.Applied = &model.Snapshot{Revision: 1, TopologyRevision: 1, Bindings: cloneBindings(bindings)}
	}
	writer := &memoryWriter{t: t, client: c, state: state}
	db := newStubDB()
	db.events = &writer.events
	p := testPass(c, installation, writer, db, state, memberMap, bindings)
	f := &fixture{
		t: t, scheme: scheme, client: c, writer: writer, db: db, pass: p,
		installation: installation, members: memberMap, nodes: nodeMap,
	}
	if withApplied {
		f.installDeployments()
		f.setHealthy(1)
	}
	return f
}

func testPass(
	c client.Client,
	installation *unstructured.Unstructured,
	writer *memoryWriter,
	db *stubDB,
	state *model.State,
	members map[string]*unstructured.Unstructured,
	bindings []model.Binding,
) *model.Pass {
	serviceIPs := make([]string, len(bindings))
	for i := range bindings {
		serviceIPs[i] = fmt.Sprintf("10.96.0.%d", 11+i)
	}
	p := &model.Pass{
		RenderInput: model.RenderInput{
			UID:        testInstallationUID,
			Config:     map[string]any{"central": map[string]any{"replicas": int64(len(bindings))}},
			Namespace:  testNamespace,
			Bundle:     model.Bundle{Version: "v1.16.0", Architectures: []string{"amd64"}},
			Bindings:   cloneBindings(bindings),
			ServiceIPs: serviceIPs,
			Images:     map[string]string{"kubeovn": "registry/kube-ovn:v1.16.0"},
		},
		Client:       c,
		Writer:       writer,
		DB:           db,
		Installation: installation,
		Members:      cloneMemberMap(members),
		State:        state,
		Observations: map[int]model.Observation{},
		Pods:         map[int]*corev1.Pod{},
		Status:       map[string]any{},
		Managed:      true,
	}
	if p.State.Bindings == nil {
		p.State.Bindings = cloneBindings(bindings)
	}
	writer.state = state
	return p
}

func (f *fixture) installDeployments() {
	f.t.Helper()
	for slot := range f.pass.State.Bindings {
		desired, err := desiredDeployment(f.pass, slot, 1)
		if err != nil {
			f.t.Fatalf("render deployment %d: %v", slot, err)
		}
		if _, err := f.writer.Ensure(context.Background(), desired); err != nil {
			f.t.Fatalf("install deployment %d: %v", slot, err)
		}
	}
	f.writer.ensureCalls = nil
	f.writer.events = nil
}

func newFreshFixture(t *testing.T, nodeNames []string, replicas int64) *fixture {
	t.Helper()
	deterministicIdentities(t)
	scheme := newTestScheme(t)
	installation := model.Installation()
	installation.SetName(model.Name)
	installation.SetUID(testInstallationUID)

	objects := []client.Object{installation.DeepCopy()}
	nodeObjects := make([]corev1.Node, 0, len(nodeNames))
	nodeMap := map[string]*corev1.Node{}
	for i, name := range nodeNames {
		node := testNode(name, fmt.Sprintf("192.0.2.%d", 11+i))
		nodeMap[name] = node
		nodeObjects = append(nodeObjects, *node.DeepCopy())
		objects = append(objects, node.DeepCopy())
	}
	cfg := map[string]any{
		"central": map[string]any{"replicas": replicas, "nodeSelector": map[string]any{}},
		"ovsOvn":  map[string]any{"hostPaths": map[string]any{"ovn": defaultStoragePath}},
	}
	bindings, err := Select(nodeObjects, cfg)
	if err != nil {
		t.Fatalf("select bootstrap bindings: %v", err)
	}
	memberMap := map[string]*unstructured.Unstructured{}
	for slot, binding := range bindings {
		member := testMember(slot, binding.Node, testInstallationUID, types.UID(fmt.Sprintf("member-%d", slot)), 1)
		memberMap[member.GetName()] = member
		objects = append(objects, member.DeepCopy())
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	state := model.NewState(testInstallationUID)
	state.Bindings = cloneBindings(bindings)
	writer := &memoryWriter{t: t, client: c, state: state}
	db := newStubDB()
	db.events = &writer.events
	p := testPass(c, installation, writer, db, state, memberMap, bindings)
	p.Config = cfg
	return &fixture{
		t: t, scheme: scheme, client: c, writer: writer, db: db, pass: p,
		installation: installation, members: memberMap, nodes: nodeMap,
	}
}

func (f *fixture) addNode(name, address string) *corev1.Node {
	f.t.Helper()
	node := testNode(name, address)
	if err := f.client.Create(context.Background(), node.DeepCopy()); err != nil {
		f.t.Fatalf("create Node %s: %v", name, err)
	}
	f.nodes[name] = node
	return node
}

func (f *fixture) deleteDeployment(slot int) {
	f.t.Helper()
	live, err := liveDeployment(context.Background(), f.pass, slot)
	if err != nil {
		f.t.Fatalf("read Deployment %d: %v", slot, err)
	}
	if live == nil {
		f.t.Fatalf("Deployment %d is already absent", slot)
	}
	if err := f.client.Delete(context.Background(), live); err != nil {
		f.t.Fatalf("delete Deployment %d: %v", slot, err)
	}
}

func (f *fixture) setSlotObservation(slot int, pod *corev1.Pod, observation *model.Observation) {
	f.t.Helper()
	if pod == nil {
		delete(f.pass.Pods, slot)
	} else {
		f.pass.Pods[slot] = pod
	}
	if observation == nil {
		delete(f.pass.Observations, slot)
	} else {
		f.pass.Observations[slot] = *observation
	}
}

func (f *fixture) setHealthy(leaderSlot int) {
	f.t.Helper()
	bindings := f.pass.State.Bindings
	for slot := range bindings {
		pod := testPod(slot, bindings[slot])
		f.pass.Pods[slot] = pod
		role := "Follower"
		if slot == leaderSlot {
			role = "Leader"
		}
		f.pass.Observations[slot] = healthyObservation(slot, bindings, pod, role, 10)
	}
}

func (f *fixture) setDeploymentReplicas(slot int, replicas int32) {
	f.t.Helper()
	live, err := liveDeployment(context.Background(), f.pass, slot)
	if err != nil {
		f.t.Fatalf("read deployment %d: %v", slot, err)
	}
	if live == nil {
		f.t.Fatalf("deployment %d not found", slot)
	}
	live.Spec.Replicas = &replicas
	if err := f.client.Update(context.Background(), live); err != nil {
		f.t.Fatalf("update replicas: %v", err)
	}
}

func (f *fixture) updateMember(t *testing.T, slot int, node string) {
	t.Helper()
	ctx := context.Background()
	name := model.SlotName(slot)
	live := model.Member()
	if err := f.client.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
		t.Fatalf("read member %s: %v", name, err)
	}
	if err := unstructured.SetNestedField(live.Object, node, "spec", "nodeName"); err != nil {
		t.Fatalf("set nodeName: %v", err)
	}
	live.SetGeneration(live.GetGeneration() + 1)
	if err := f.client.Update(ctx, live); err != nil {
		t.Fatalf("update member %s: %v", name, err)
	}
	f.members[name] = live.DeepCopy()
	f.pass.Members[name] = live.DeepCopy()
}

func (f *fixture) reloadPass(state *model.State) *model.Pass {
	f.t.Helper()
	members := map[string]*unstructured.Unstructured{}
	for name := range f.members {
		live := model.Member()
		if err := f.client.Get(context.Background(), client.ObjectKey{Name: name}, live); err != nil {
			f.t.Fatalf("read member %s: %v", name, err)
		}
		members[name] = live
	}
	observations := f.pass.Observations
	pods := f.pass.Pods
	if state == nil {
		state = deepCopyState(f.t, f.pass.State)
	}
	f.pass = testPass(f.client, f.installation, f.writer, f.db, state, members, state.Bindings)
	f.pass.Observations = observations
	f.pass.Pods = pods
	return f.pass
}

func (f *fixture) savedState() *model.State {
	f.t.Helper()
	state := &model.State{}
	if len(f.writer.lastSaved) == 0 {
		f.t.Fatal("no journal has been saved")
	}
	if err := json.Unmarshal(f.writer.lastSaved, state); err != nil {
		f.t.Fatalf("unmarshal saved state: %v", err)
	}
	return state
}

func deepCopyState(t *testing.T, state *model.State) *model.State {
	t.Helper()
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	stateCopy := &model.State{}
	if err := json.Unmarshal(data, stateCopy); err != nil {
		t.Fatalf("unmarshal state: %v", err)
	}
	return stateCopy
}

func testBindings(nodes []string) []model.Binding {
	nbSIDs := []string{
		"10000000-0000-4000-8000-000000000001",
		"10000000-0000-4000-8000-000000000002",
		"10000000-0000-4000-8000-000000000003",
	}
	sbSIDs := []string{
		"20000000-0000-4000-8000-000000000001",
		"20000000-0000-4000-8000-000000000002",
		"20000000-0000-4000-8000-000000000003",
	}
	bindings := make([]model.Binding, len(nodes))
	addresses := make([]string, len(nodes))
	for i := range nodes {
		addresses[i] = fmt.Sprintf("192.0.2.%d", 11+i)
	}
	for i, node := range nodes {
		bindings[i] = model.Binding{
			Node: node, NodeUID: types.UID("uid-" + node), Address: addresses[i],
			StorageID: "storage-" + node, StoragePath: defaultStoragePath,
			NBCID: testNBCID, NBSID: nbSIDs[i], SBCID: testSBCID, SBSID: sbSIDs[i],
			StartupIPs: append([]string(nil), addresses...), Mode: "restart",
		}
	}
	return bindings
}

func testNode(name, address string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, UID: types.UID("uid-" + name),
			Labels: map[string]string{
				corev1.LabelArchStable: "amd64",
				defaultCentralSelector: defaultCentralValue,
			},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: address}},
		},
	}
}

func testMember(slot int, node string, installationUID, uid types.UID, generation int64) *unstructured.Unstructured {
	member := model.Member()
	member.SetName(model.SlotName(slot))
	member.SetUID(uid)
	member.SetGeneration(generation)
	member.SetOwnerReferences([]metav1.OwnerReference{model.Owner(installationUID)})
	member.Object["spec"] = map[string]any{
		"installationRef": map[string]any{"name": model.Name, "uid": string(installationUID)},
		"nodeName":        node,
	}
	return member
}

func testPod(slot int, binding model.Binding) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("ovn-central%d-0", slot+1), Namespace: testNamespace,
			UID: types.UID(fmt.Sprintf("pod-%d-%s", slot, binding.Node)),
		},
		Spec: corev1.PodSpec{NodeName: binding.Node, HostNetwork: true},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: binding.Address,
			PodIPs:     []corev1.PodIP{{IP: binding.Address}},
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func healthyObservation(slot int, bindings []model.Binding, pod *corev1.Pod, role string, index int64) model.Observation {
	nbMembers := expectedMembers(bindings, "nb")
	sbMembers := expectedMembers(bindings, "sb")
	binding := bindings[slot]
	return model.Observation{
		NB: model.Database{
			CID: binding.NBCID, SID: binding.NBSID, Role: role,
			Connected: true, CaughtUp: true, Members: nbMembers, Index: index,
		},
		SB: model.Database{
			CID: binding.SBCID, SID: binding.SBSID, Role: role,
			Connected: true, CaughtUp: true, Members: sbMembers, Index: index,
		},
		StorageID: binding.StorageID, PodUID: pod.UID,
		Ready: true, Endpoints: true, Clients: true, Synced: true,
	}
}

func cloneMemberMap(in map[string]*unstructured.Unstructured) map[string]*unstructured.Unstructured {
	out := make(map[string]*unstructured.Unstructured, len(in))
	for key, value := range in {
		out[key] = value.DeepCopy()
	}
	return out
}

func mustReconcile(t *testing.T, p *model.Pass) model.Result {
	t.Helper()
	result, err := Reconcile(context.Background(), p)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	return result
}

func parseNodeIP(t *testing.T, value string) netip.Addr {
	t.Helper()
	address, err := netip.ParseAddr(strings.Trim(value, "[]"))
	if err != nil {
		t.Fatalf("parse IP %q: %v", value, err)
	}
	return address.Unmap()
}
