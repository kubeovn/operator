//go:build integration

package integration

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/controller"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

func TestUpgradeConvergesAfterOVSConfigurationCorrections(t *testing.T) {
	env := startTestEnvironment(t)
	ctx, c := t.Context(), env.admin
	spec := workflowSpec()
	limits := map[string]any{"maxUnavailable": int64(1), "maxSurge": int64(0)}
	if err := unstructured.SetNestedMap(spec, limits, "config", "ovsOvn", "updateStrategy", "rollingUpdate"); err != nil {
		t.Fatal(err)
	}
	createWorkflowObjectsWithSpec(ctx, t, c, spec)
	simulator := newLifecycleSimulator(c)
	db := &raft.SimulatedVersionPins{
		DatabaseClient: newLifecycleDatabase(), Client: env.operator,
		ByNode: map[string]string{workflowNodeName: "false"},
	}
	request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	old, target := workflowBundle(), workflowBundle()
	old.Version, old.UpgradeFrom = "v1.17.5", nil
	target.UpgradeFrom = []string{old.Version}
	converge := func(bundle model.Bundle, revision int64) {
		t.Helper()
		r := controller.New(env.operator, bundle, db)
		driveLifecycle(ctx, t, r, request, simulator, func(ctx context.Context) (bool, error) {
			return lifecycleRevisionReady(ctx, c, revision)
		}, bundle.Version)
		in := getWorkflowInstallation(ctx, c, t)
		record := requireSettledReconciliation(t, in, workflowNamespace, revision)
		if version, _, _ := unstructured.NestedString(in.Object, "status", "currentVersion"); version != bundle.Version {
			t.Fatalf("committed version = %q, want %q", version, bundle.Version)
		}
		if record["release"] != nil || db.ByNode[workflowNodeName] != "false" {
			t.Fatal("completed upgrade retained its target or OVS version protection")
		}
	}
	converge(old, 1)
	getOVS := func() *appsv1.DaemonSet {
		t.Helper()
		var ds appsv1.DaemonSet
		if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "ovs-ovn"}, &ds); err != nil {
			t.Fatal(err)
		}
		return &ds
	}
	applyConfig := func(registry, memory string) *appsv1.DaemonSet {
		t.Helper()
		in := getWorkflowInstallation(ctx, c, t)
		if err := unstructured.SetNestedField(in.Object, registry, "spec", "config", "image", "registry"); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(in.Object, memory, "spec", "config", "ovsOvn", "resources", "requests", "memory"); err != nil {
			t.Fatal(err)
		}
		if err := c.Update(ctx, in); err != nil {
			t.Fatal(err)
		}
		// A new leader must be able to repair the issued rollout from CR status.
		if _, err := controller.New(env.operator, target, db).Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
		ds := getOVS()
		if got, want := ds.Spec.Template.Spec.Containers[0].Image, registry+"/kubeovn/kube-ovn:"+target.Version; got != want {
			t.Fatalf("OVS image = %q, want %q before the failed Pod is ready", got, want)
		}
		if got := ds.Spec.Template.Spec.Containers[0].Resources.Requests.Memory().String(); got != memory {
			t.Fatalf("OVS memory request = %s, want %s", got, memory)
		}
		var controllerDeployment appsv1.Deployment
		if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "kube-ovn-controller"}, &controllerDeployment); err != nil {
			t.Fatal(err)
		}
		if got := controllerDeployment.Spec.Template.Spec.Containers[0].Image; got != ds.Spec.Template.Spec.Containers[0].Image {
			t.Fatalf("controller did not receive the same registry correction as OVS: %s", got)
		}
		in = getWorkflowInstallation(ctx, c, t)
		record := installationReconciliation(t, in)
		requireNoPending(t, record)
		version, _, _ := unstructured.NestedString(in.Object, "status", "currentVersion")
		revision, _, _ := unstructured.NestedInt64(record, "applied", "revision")
		issued, _, _ := unstructured.NestedString(record, "release", "version")
		if version != old.Version || revision != 1 || issued != target.Version || db.ByNode[workflowNodeName] != "true" {
			t.Fatalf("upgrade committed early or lost protection: current=%s revision=%d issued=%s pins=%v", version, revision, issued, db.ByNode)
		}
		return ds
	}

	previous := getOVS()
	issued := applyConfig("broken.example.test", "1Ti")
	for _, tc := range []struct {
		failure  string
		registry string
	}{
		{"Unschedulable", "broken.example.test"},
		{"ImagePullBackOff", "broken-mirror.example.test"},
		{"RunningSidecar", "starting.example.test"},
		{"NotReady", "registry.example.test:5000"},
	} {
		// No surge: the old Pod is gone and the new one cannot run ovs-vsctl.
		simulator.failOVSRollout(ctx, t, previous, issued, tc.failure)
		if _, err := controller.New(env.operator, target, db).Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
		in := getWorkflowInstallation(ctx, c, t)
		requireOVSReadyCount(t, in, 0)
		if tc.failure == "ImagePullBackOff" || tc.failure == "RunningSidecar" {
			lifecycleRequireCondition(t, in, "Degraded", "True", "ImagePullBackOff")
		}
		previous, issued = issued, applyConfig(tc.registry, "512Mi")
		if issued.UID != previous.UID || issued.Generation <= previous.Generation {
			t.Fatalf("expected an in-place OVS template correction after %s", tc.failure)
		}
	}
	converge(target, 2)
	in := getWorkflowInstallation(ctx, c, t)
	requireOVSReadyCount(t, in, 1)
	lifecycleRequireCondition(t, in, "Degraded", "False", "")
}

func TestUpgradeWithNarrowerOVSPlacement(t *testing.T) {
	env := startTestEnvironment(t)
	ctx, c := t.Context(), env.admin
	createWorkflowObjects(ctx, t, c)
	sim := newLifecycleSimulator(c)
	const second = "node-b"
	db := &raft.SimulatedVersionPins{
		DatabaseClient: newLifecycleDatabase(), Client: env.operator,
		ByNode: map[string]string{workflowNodeName: "true", second: "false"},
	}
	request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	old, target := workflowBundle(), workflowBundle()
	old.Version = "v1.17.5"
	target.UpgradeFrom = []string{old.Version}
	converge := func(bundle model.Bundle, revision int64) {
		t.Helper()
		driveLifecycle(ctx, t, controller.New(env.operator, bundle, db), request, sim, func(ctx context.Context) (bool, error) {
			return lifecycleRevisionReady(ctx, c, revision)
		}, bundle.Version)
	}
	converge(old, 1)

	// The regular simulator runs one Node. Add a second OVS instance before
	// the upgrade and again when the Node matches the new selector.
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: second, Labels: map[string]string{"kubernetes.io/os": "linux"}}}
	if err := c.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	other := &lifecycleSimulator{client: c, node: second, nodeIP: "192.0.2.17"}
	node.Status.NodeInfo = corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"}
	node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: other.nodeIP}}
	if err := c.Status().Update(ctx, node); err != nil {
		t.Fatal(err)
	}
	addOVS := func() {
		t.Helper()
		var ds appsv1.DaemonSet
		if err := c.Get(ctx, client.ObjectKey{Namespace: workflowNamespace, Name: "ovs-ovn"}, &ds); err != nil {
			t.Fatal(err)
		}
		if err := other.createReadyPod(ctx, "ovs-ovn-b", ds.Spec.Template, &ds, other.nodeIP, "DaemonSet"); err != nil {
			t.Fatal(err)
		}
		ds.Status.DesiredNumberScheduled, ds.Status.CurrentNumberScheduled = 2, 2
		ds.Status.UpdatedNumberScheduled, ds.Status.NumberReady, ds.Status.NumberAvailable = 2, 2, 2
		if err := c.Status().Update(ctx, &ds); err != nil {
			t.Fatal(err)
		}
	}
	addOVS()
	in := getWorkflowInstallation(ctx, c, t)
	if err := unstructured.SetNestedMap(in.Object, map[string]any{"kube-ovn/role": "master"}, "spec", "config", "ovsOvn", "nodeSelector"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, in); err != nil {
		t.Fatal(err)
	}
	reconcileOnce := func() {
		t.Helper()
		if _, err := controller.New(env.operator, target, db).Reconcile(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce()
	if db.ByNode[second] != "true" {
		t.Fatal("did not protect the second OVS instance before rollout")
	}
	converge(target, 2)
	reconcileOnce()
	in = getWorkflowInstallation(ctx, c, t)
	record := requireSettledReconciliation(t, in, workflowNamespace, 2)
	previous, _, _ := unstructured.NestedString(record, "upgrade", "versionPin", second)
	version, _, _ := unstructured.NestedString(in.Object, "status", "currentVersion")
	if record["release"] != nil || version != target.Version || previous != "false" || db.ByNode[second] != "true" {
		t.Fatalf("upgrade did not commit with deferred cleanup: version=%s previous=%q pins=%v", version, previous, db.ByNode)
	}
	lifecycleRequireCondition(t, in, "Progressing", "False", "VersionUnpinDeferred")
	node.Labels["kube-ovn/role"] = "master"
	if err := c.Update(ctx, node); err != nil {
		t.Fatal(err)
	}
	addOVS()
	reconcileOnce()
	in = getWorkflowInstallation(ctx, c, t)
	record = requireSettledReconciliation(t, in, workflowNamespace, 2)
	if _, found, err := unstructured.NestedMap(record, "upgrade", "versionPin"); err != nil || found ||
		db.ByNode[second] != "false" || db.ByNode[workflowNodeName] != "true" {
		t.Fatalf("same-version cleanup lost ownership or changed the wrong Node: pins=%v, found=%t, %v", db.ByNode, found, err)
	}
	lifecycleRequireCondition(t, in, "Progressing", "False", "AsExpected")
}

func requireOVSReadyCount(t *testing.T, in *unstructured.Unstructured, want int64) {
	t.Helper()
	components, _, err := unstructured.NestedSlice(in.Object, "status", "components")
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range components {
		component := raw.(map[string]any)
		if component["name"] == "ovs-ovn" {
			if component["ready"] != want {
				t.Fatalf("OVS status = %v, want %d ready", component, want)
			}
			return
		}
	}
	t.Fatal("missing OVS component status")
}

func (s *lifecycleSimulator) failOVSRollout(ctx context.Context, t *testing.T, previous, ds *appsv1.DaemonSet, failure string) {
	t.Helper()
	old := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: ds.Namespace,
		Name:      ds.Name + "-" + lifecycleTemplateID(previous.Spec.Template),
	}}
	if err := s.client.Delete(ctx, old, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            ds.Name + "-" + lifecycleTemplateID(ds.Spec.Template),
			Namespace:       ds.Namespace,
			Labels:          ds.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{lifecycleOwner("apps/v1", "DaemonSet", ds)},
		},
		Spec: *ds.Spec.Template.Spec.DeepCopy(),
	}
	pod.Spec.NodeName = s.node
	status := corev1.PodStatus{Phase: corev1.PodPending}
	ovs := corev1.ContainerStatus{Name: "openvswitch", Image: pod.Spec.Containers[0].Image}
	switch failure {
	case "Unschedulable":
		pod.Spec.NodeName = ""
		status.Conditions = []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "Insufficient memory",
		}}
	case "NotReady":
		status.Phase = corev1.PodRunning
		ovs.State.Running = &corev1.ContainerStateRunning{}
		status.ContainerStatuses = []corev1.ContainerStatus{ovs}
	case "ImagePullBackOff", "RunningSidecar":
		ovs.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}
		status.ContainerStatuses = []corev1.ContainerStatus{ovs}
		if failure == "RunningSidecar" {
			status.Phase = corev1.PodRunning
			sidecar := corev1.Container{Name: "metrics", Image: "registry.example.test/metrics:v1"}
			pod.Spec.Containers = append(pod.Spec.Containers, sidecar)
			status.ContainerStatuses = append(status.ContainerStatuses, corev1.ContainerStatus{
				Name: sidecar.Name, Image: sidecar.Image, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			})
		}
	default:
		t.Fatalf("unknown OVS failure %q", failure)
	}
	if err := s.client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status = status
	if err := s.client.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	ds.Status.ObservedGeneration = ds.Generation
	ds.Status.NumberReady, ds.Status.NumberAvailable, ds.Status.NumberUnavailable = 0, 0, 1
	if err := s.client.Status().Update(ctx, ds); err != nil {
		t.Fatal(err)
	}
}
