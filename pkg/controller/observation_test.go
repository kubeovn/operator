package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type installedObservationDB struct {
	binding model.Binding
}

func (db *installedObservationDB) Observe(_ context.Context, pod *corev1.Pod, _ string) (model.Observation, error) {
	return model.Observation{
		PodUID: pod.UID, StoragePath: db.binding.StoragePath,
		Ready: true, Endpoints: true, Clients: true, Synced: true,
		NB: model.Database{
			Connected: true, CaughtUp: true, Role: "Leader",
			CID: db.binding.NBCID, SID: db.binding.NBSID,
			Members: map[string]string{db.binding.NBSID: db.binding.Address},
		},
		SB: model.Database{
			Connected: true, CaughtUp: true, Role: "Leader",
			CID: db.binding.SBCID, SID: db.binding.SBSID,
			Members: map[string]string{db.binding.SBSID: db.binding.Address},
		},
	}, nil
}

func (*installedObservationDB) Inspect(context.Context, string, model.Binding) (model.Host, error) {
	return model.Host{}, errors.New("unexpected host inspection")
}

func (*installedObservationDB) Remove(context.Context, *corev1.Pod, string, string, string) error {
	return errors.New("unexpected voter removal")
}

func TestReleaseValidationFailureReportsLiveInstalledNetwork(t *testing.T) {
	ctx := t.Context()
	r, install := writerFixture(t)
	r.bundle = contractBundle()
	w := openPass(t, r, install)
	cfg, err := config.Resolve(w.Config)
	if err != nil {
		t.Fatal(err)
	}
	binding := model.Binding{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.1",
		StoragePath: "/var/lib/ovn",
		NBCID:       "aaaaaaaa-0000-4000-8000-000000000000",
		NBSID:       "00000000-0000-4000-8000-000000000001",
		SBCID:       "bbbbbbbb-0000-4000-8000-000000000000",
		SBSID:       "11111111-0000-4000-8000-000000000002",
	}
	w.Config = cfg
	w.State.Bindings = []model.Binding{binding}
	w.Bindings = w.State.Bindings
	w.State.Applied = &model.Snapshot{
		Revision: 2, TopologyRevision: 1, Config: cfg, ConfigHash: hash(cfg),
		Bundle: r.bundle, Bindings: w.State.Bindings,
	}
	r.db = &installedObservationDB{binding: binding}

	recordHealthyWorkloads(t, r, w)
	createHealthyCentral(t, r, w, binding)
	if err := w.Save(ctx); err != nil {
		t.Fatal(err)
	}

	mutations := 0
	r.client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if managedNetworkWrite(obj) {
				mutations++
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if managedNetworkWrite(obj) {
				mutations++
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if managedNetworkWrite(obj) {
				mutations++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})

	r.bundle.Version = "v1.19.0"
	r.bundle.UpgradeFrom = "v1.18.1"
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
		t.Fatal(err)
	}

	current := installationFor(t, r.client)
	if current.Object["status"] == nil {
		t.Fatal("missing Installation status")
	}
	status, _, err := unstructured.NestedMap(current.Object, "status")
	if err != nil {
		t.Fatal(err)
	}
	if str(status, "currentVersion") != "v1.18.0" || str(status, "desiredVersion") != "v1.19.0" {
		t.Fatalf("version status changed installed evidence: %v", status)
	}
	checkCondition(t, status, "Degraded", "True", "UnsupportedReleaseProfile")
	checkCondition(t, status, "Upgradeable", "False", "UnsupportedReleaseProfile")
	checkCondition(t, status, "Available", "True", "AsExpected")
	checkCondition(t, status, "CentralTopologyConsistent", "True", "TopologyObserved")
	if mutations != 0 {
		t.Fatalf("read-only validation failure mutated %d managed workloads", mutations)
	}
	central, _ := status["central"].(map[string]any)
	if central["northboundHealthyMembers"] != int64(1) || central["southboundHealthyMembers"] != int64(1) {
		t.Fatalf("live Central health was not refreshed: %v", central)
	}
	assertNoJournalConfigMaps(t, r.client)
}

func TestReportUsesUnknownWithoutIdentityEvidence(t *testing.T) {
	p := statusOnlyPass()
	report(p, model.Result{Reason: "UnsupportedReleaseProfile", Message: "release transition is not qualified"}, nil)
	checkCondition(t, p.Status, "Degraded", "True", "UnsupportedReleaseProfile")
	checkCondition(t, p.Status, "Upgradeable", "False", "UnsupportedReleaseProfile")
	checkCondition(t, p.Status, "Available", "Unknown", "ObservationPending")
	checkCondition(t, p.Status, "CentralTopologyConsistent", "Unknown", "TopologyNotObserved")

	// An observed live identity that conflicts with the committed binding is a
	// real mismatch, even when the requested release validation also failed.
	p = statusOnlyPass()
	p.Pods[0] = &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: "pod-a"},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
	}
	p.Observations[0] = model.Observation{
		PodUID: "pod-a", StoragePath: "/other/ovn",
		NB: model.Database{Connected: true, CID: p.Bindings[0].NBCID, SID: p.Bindings[0].NBSID, Role: "Leader"},
		SB: model.Database{Connected: true, CID: p.Bindings[0].SBCID, SID: p.Bindings[0].SBSID, Role: "Leader"},
	}
	report(p, model.Result{Reason: "UnsupportedReleaseProfile", Message: "release transition is not qualified"}, nil)
	checkCondition(t, p.Status, "CentralTopologyConsistent", "False", "CentralIdentityMismatch")
	checkCondition(t, p.Status, "Degraded", "True", "UnsupportedReleaseProfile")
	message := conditionMessage(p.Status, "Degraded")
	if !strings.Contains(message, "Live Central placement, hostPath or database identity differs") {
		t.Fatalf("conflicting identity was not included in Degraded message: %q", message)
	}

	// Missing identity evidence is unknown, not a mismatch.
	p = statusOnlyPass()
	p.Observations[0] = model.Observation{}
	report(p, model.Result{Done: true}, nil)
	checkCondition(t, p.Status, "CentralTopologyConsistent", "Unknown", "TopologyNotObserved")
	checkCondition(t, p.Status, "Degraded", "True", "CentralQuorumLost")
}

func TestReportQuorumLossAndNativeRecovery(t *testing.T) {
	p := statusOnlyPass()
	template := p.Bindings[0]
	p.Bindings = make([]model.Binding, 3)
	for i, name := range []string{"a", "b", "c"} {
		b := template
		b.Node, b.Address = name, fmt.Sprintf("192.0.2.%d", i+1)
		b.NodeUID = types.UID("node-" + name)
		b.NBSID = "10000000-0000-4000-8000-00000000000" + name
		b.SBSID = "20000000-0000-4000-8000-00000000000" + name
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "central-" + name, UID: types.UID("pod-" + name)},
			Spec:       corev1.PodSpec{NodeName: b.Node},
			Status:     corev1.PodStatus{PodIP: b.Address},
		}
		o, err := (&installedObservationDB{binding: b}).Observe(t.Context(), pod, "")
		if err != nil {
			t.Fatal(err)
		}
		if i != 0 {
			o.NB.Role, o.SB.Role = "Follower", "Follower"
			o.SB.Connected = false
		}
		p.Bindings[i], p.Pods[i], p.Observations[i] = b, pod, o
	}
	p.State.Applied.Bindings = p.Bindings
	p.Status["components"] = []any{
		map[string]any{"name": "kube-ovn-controller", "desired": int64(1), "ready": int64(1)},
		map[string]any{"name": "kube-ovn-cni", "desired": int64(1), "ready": int64(1)},
		map[string]any{"name": "ovs-ovn", "desired": int64(1), "ready": int64(1)},
	}
	report(p, model.Result{Reason: "CentralMemberUnavailable"}, nil)
	checkCondition(t, p.Status, "Available", "False", "CentralQuorumLost")
	checkCondition(t, p.Status, "Degraded", "True", "CentralQuorumLost")
	message := conditionMessage(p.Status, "Available")
	if !strings.Contains(message, "NB healthy voters=3, leaders=1") || !strings.Contains(message, "SB healthy voters=1, leaders=1") {
		t.Fatalf("missing database-specific outage evidence: %q", message)
	}
	for slot, o := range p.Observations {
		o.SB.Connected = true
		p.Observations[slot] = o
	}
	report(p, model.Result{Done: true}, nil)
	checkCondition(t, p.Status, "Available", "True", "AsExpected")
	checkCondition(t, p.Status, "Degraded", "False", "AsExpected")
}

func TestCommittedObservationFailurePreservesValidationReason(t *testing.T) {
	r, install := writerFixture(t)
	w := openPass(t, r, install)
	binding := model.Binding{Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.1"}
	w.State.Bindings = []model.Binding{binding}
	w.Bindings = w.State.Bindings
	w.State.Applied = &model.Snapshot{Bindings: w.State.Bindings, Config: map[string]any{"namespace": w.Namespace}}
	w.Config = map[string]any{"namespace": w.Namespace}
	w.Client = interceptor.NewClient(r.client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				return errors.New("temporary Pod list failure")
			}
			return c.List(ctx, list, opts...)
		},
	})
	res := model.Result{Reason: "UnsupportedReleaseProfile", Message: "release transition is not qualified"}
	observeCommitted(t.Context(), w, &res)
	if res.Reason != "UnsupportedReleaseProfile" ||
		!strings.Contains(res.Message, "release transition is not qualified") ||
		!strings.Contains(res.Message, "installed network observation failed") {
		t.Fatalf("observation hid validation result: %+v", res)
	}
	if len(w.Observations) != 0 {
		t.Fatalf("failed observation kept partial evidence: %+v", w.Observations)
	}
}

func recordHealthyWorkloads(t *testing.T, r *Reconciler, w *writer) {
	t.Helper()
	one := int32(1)
	controller := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-controller", Namespace: w.Namespace, Generation: 1},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "controller", Image: "example.test/kube-ovn:v1.18.0"}}}},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1},
	}
	recordWorkload(t, r, w, controller, "Deployment")
	for _, name := range []string{"ovs-ovn", "kube-ovn-cni"} {
		daemonSet := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.Namespace, Generation: 1},
			Spec: appsv1.DaemonSetSpec{
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "example.test/kube-ovn:v1.18.0"}}}},
			},
			Status: appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 1, UpdatedNumberScheduled: 1, NumberReady: 1},
		}
		recordWorkload(t, r, w, daemonSet, "DaemonSet")
	}
}

func recordWorkload(t *testing.T, r *Reconciler, w *writer, obj client.Object, kind string) {
	t.Helper()
	desired := obj.DeepCopyObject().(client.Object)
	if err := r.client.Create(t.Context(), obj); err != nil {
		t.Fatal(err)
	}
	managed, err := journal.Pack(desired)
	if err != nil {
		t.Fatal(err)
	}
	key := model.Key(kind, obj.GetNamespace(), obj.GetName())
	w.State.Inventory[key] = model.Entry{
		APIVersion: "apps/v1", Kind: kind, Namespace: obj.GetNamespace(), Name: obj.GetName(),
		UID: obj.GetUID(), Managed: managed,
	}
}

func createHealthyCentral(t *testing.T, r *Reconciler, w *writer, binding model.Binding) {
	t.Helper()
	ctx := t.Context()
	controller := true
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: model.CentralName(0), Namespace: w.Namespace, Generation: 1},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{model.SlotLabel: model.SlotName(0)}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ovn-central", Image: "example.test/kube-ovn:v1.18.0"}}},
		}},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
	}
	recordWorkload(t, r, w, deployment, "Deployment")
	replicaSet := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: model.CentralName(0) + "-rs", Namespace: w.Namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: deployment.Name, UID: deployment.UID, Controller: &controller}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: deployment.Spec.Template},
	}
	if err := r.client.Create(ctx, replicaSet); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: model.CentralName(0) + "-pod", Namespace: w.Namespace,
			Labels:          map[string]string{model.SlotLabel: model.SlotName(0)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: &controller}},
		},
		Spec: corev1.PodSpec{NodeName: binding.Node, Containers: deployment.Spec.Template.Spec.Containers},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: binding.Address, PodIPs: []corev1.PodIP{{IP: binding.Address}},
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	if err := r.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: model.CentralName(0), Namespace: w.Namespace},
		Spec: corev1.ServiceSpec{
			ClusterIP: "10.96.0.10", Selector: map[string]string{model.SlotLabel: model.SlotName(0)},
			Ports: []corev1.ServicePort{{Port: 6641}, {Port: 6642}},
		},
	}
	if err := r.client.Create(ctx, service); err != nil {
		t.Fatal(err)
	}
	northboundPort, southboundPort := int32(6641), int32(6642)
	ready := true
	endpointSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: model.CentralName(0) + "-ep", Namespace: w.Namespace,
			Labels:          map[string]string{discoveryv1.LabelServiceName: service.Name},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: service.Name, UID: service.UID, Controller: &controller}},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Port: &northboundPort}, {Port: &southboundPort}},
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{binding.Address},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", UID: pod.UID},
		}},
	}
	if err := r.client.Create(ctx, endpointSlice); err != nil {
		t.Fatal(err)
	}
}

func managedNetworkWrite(obj client.Object) bool {
	switch obj.(type) {
	case *appsv1.Deployment, *appsv1.DaemonSet, *corev1.Service, *discoveryv1.EndpointSlice:
		return true
	}
	return false
}

func statusOnlyPass() *model.Pass {
	binding := model.Binding{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.1", StoragePath: "/etc/origin/ovn",
		NBCID: "aaaaaaaa-0000-4000-8000-000000000000",
		NBSID: "00000000-0000-4000-8000-000000000001",
		SBCID: "bbbbbbbb-0000-4000-8000-000000000000",
		SBSID: "11111111-0000-4000-8000-000000000002",
	}
	p := &model.Pass{
		Installation: model.Installation(), State: &model.State{
			Applied: &model.Snapshot{TopologyRevision: 1, Bindings: []model.Binding{binding}},
			Move:    map[string]any{},
		},
		Bindings: []model.Binding{binding}, Pods: map[int]*corev1.Pod{}, Observations: map[int]model.Observation{},
		Status: map[string]any{}, Now: metav1.Now().Time, Managed: true,
	}
	p.Installation.SetGeneration(1)
	return p
}

func conditionMessage(status map[string]any, kind string) string {
	items, _ := status["conditions"].([]any)
	for _, raw := range items {
		condition, _ := raw.(map[string]any)
		if condition["type"] == kind {
			message, _ := condition["message"].(string)
			return message
		}
	}
	return ""
}
