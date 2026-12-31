//go:build e2e && kindfixtures

package e2e

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
)

func TestUpgradeE2EDowngradeRejectionFixture(t *testing.T) {
	gomega.RegisterTestingT(t)
	in := &operatorv1.KubeOVNInstallation{}
	check := func() { upgradeE2ERequireSafeRollback(in, true) }
	check()
	in.Spec.Upgrade = &operatorv1.UpgradeSpec{}
	check()
	allow := false
	in.Spec.Upgrade.AllowDowngrade = &allow
	check()
	allow = true
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Fatal("downgrade rejection fixture permits a real downgrade")
	}
	upgradeE2ERequireSafeRollback(in, false)
}

func TestUpgradeE2EVersionChange(t *testing.T) {
	for _, tc := range []struct {
		source, target  string
		upgrade, reject bool
	}{
		{"v1.18.0-1a", "v1.18.0-2", false, false},
		{"v1.18.0-2", "v1.18.0-1a", false, false},
		{"v1.18.0", "v1.18.0-rc.1", false, false},
		{"v1.17.5-rc.1", "v1.17.10", true, false},
		{"v1.18.0-rc.1", "v1.17.10", false, true},
		{"dev", "dev", false, false},
		{"dev-a", "dev-b", false, true},
	} {
		upgrade, err := upgradeE2EVersionChange(tc.source, tc.target)
		if upgrade != tc.upgrade || (err != nil) != tc.reject {
			t.Errorf("%s -> %s: upgrade=%t, err=%v", tc.source, tc.target, upgrade, err)
		}
	}
}

func TestUpgradeE2EOperatorSwitchPreservesRelease(t *testing.T) {
	gomega.RegisterTestingT(t)
	baseline := &operatorv1.KubeOVNInstallation{}
	baseline.UID = "installation"
	baseline.Status = operatorv1.KubeOVNInstallationStatus{
		OperatorVersion:   ptr.To("target"),
		CurrentVersion:    ptr.To("v1.18.0"),
		DesiredVersion:    ptr.To("v1.18.0"),
		AppliedRevision:   ptr.To[int64](7),
		AppliedConfigHash: ptr.To("config"),
		Upgrade:           &operatorv1.UpgradeStatus{AttemptID: ptr.To("original")},
		Components: []operatorv1.ComponentStatus{
			{Name: "controller", Version: ptr.To("v1.18.0"), Desired: 1, Ready: 1, Updated: 1},
		},
		Conditions: []metav1.Condition{
			{Type: "Available", Status: metav1.ConditionTrue},
			{Type: "Progressing", Status: metav1.ConditionFalse},
			{Type: "Degraded", Status: metav1.ConditionFalse},
		},
	}
	for _, version := range []string{"source", "target"} {
		current := baseline.DeepCopy()
		current.Status.OperatorVersion = ptr.To(version)
		upgradeE2ERequireSameRelease(current, baseline, version, "v1.18.0")
	}
	tagged := baseline.DeepCopy()
	tagged.Status.CurrentVersion = ptr.To("v1.18.0-rc.1")
	tagged.Status.DesiredVersion = tagged.Status.CurrentVersion
	tagged.Status.Components[0].Version = tagged.Status.CurrentVersion
	tagged.Status.AppliedRevision = ptr.To[int64](8)
	upgradeE2ERequireSameRelease(tagged, baseline, "target", "v1.18.0-rc.1")
	restored := baseline.DeepCopy()
	restored.Status.AppliedRevision = ptr.To[int64](9)
	upgradeE2ERequireSameRelease(restored, tagged, "target", "v1.18.0")
	for name, change := range map[string]func(*operatorv1.KubeOVNInstallationStatus){
		"old leader":      func(s *operatorv1.KubeOVNInstallationStatus) { s.OperatorVersion = ptr.To("target") },
		"current version": func(s *operatorv1.KubeOVNInstallationStatus) { s.CurrentVersion = ptr.To("v1.17.5") },
		"desired version": func(s *operatorv1.KubeOVNInstallationStatus) { s.DesiredVersion = ptr.To("v1.17.5") },
		"revision":        func(s *operatorv1.KubeOVNInstallationStatus) { s.AppliedRevision = ptr.To[int64](8) },
		"upgrade history": func(s *operatorv1.KubeOVNInstallationStatus) { s.Upgrade.AttemptID = ptr.To("replayed") },
	} {
		current := baseline.DeepCopy()
		current.Status.OperatorVersion = ptr.To("source")
		change(&current.Status)
		if gomega.InterceptGomegaFailure(func() { upgradeE2ERequireSameRelease(current, baseline, "source", "v1.18.0") }) == nil {
			t.Errorf("accepted changed %s", name)
		}
	}
}

func TestUpgradeE2ERestoreControllerAnnotation(t *testing.T) {
	const key, marker, other = upgradeE2EAnnotationKey, "test-marker", "example.com/other"
	cases := []struct {
		name     string
		original map[string]any
		live     map[string]any
		want     map[string]any
	}{
		{
			name: "remove a controller section created by the test",
			live: map[string]any{"podAnnotations": map[string]any{key: marker}},
		},
		{
			name:     "remove an annotation map created by the test",
			original: map[string]any{},
			live:     map[string]any{"workerNum": int64(4), "podAnnotations": map[string]any{key: marker}},
			want:     map[string]any{"workerNum": int64(4)},
		},
		{
			name:     "preserve an explicitly empty map",
			original: map[string]any{"podAnnotations": map[string]any{}},
			live:     map[string]any{"podAnnotations": map[string]any{key: marker}},
			want:     map[string]any{"podAnnotations": map[string]any{}},
		},
		{
			name: "preserve an annotation added during the test",
			live: map[string]any{"podAnnotations": map[string]any{key: marker, other: "added"}},
			want: map[string]any{"podAnnotations": map[string]any{other: "added"}},
		},
		{
			name:     "preserve an unrelated annotation updated during the test",
			original: map[string]any{"podAnnotations": map[string]any{other: "original"}},
			live:     map[string]any{"podAnnotations": map[string]any{key: marker, other: "updated"}},
			want:     map[string]any{"podAnnotations": map[string]any{other: "updated"}},
		},
		{
			name:     "restore a preexisting test key",
			original: map[string]any{"podAnnotations": map[string]any{key: "original"}},
			live:     map[string]any{"podAnnotations": map[string]any{key: marker, other: "added"}},
			want:     map[string]any{"podAnnotations": map[string]any{key: "original", other: "added"}},
		},
		{
			name:     "preserve a test key overwritten by another writer",
			original: map[string]any{"podAnnotations": map[string]any{key: "original"}},
			live:     map[string]any{"podAnnotations": map[string]any{key: "updated"}},
			want:     map[string]any{"podAnnotations": map[string]any{key: "updated"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			current := &unstructured.Unstructured{Object: map[string]any{
				"spec": map[string]any{"config": map[string]any{"controller": tc.live}},
			}}
			current.SetGroupVersionKind(operatorv1.GroupVersion.WithKind("KubeOVNInstallation"))
			current.SetName(operatorv1.InstallationName)
			fakeClient := fake.NewClientBuilder().WithObjects(current).Build()
			if err := fakeClient.Get(ctx, client.ObjectKeyFromObject(current), current); err != nil {
				t.Fatal(err)
			}
			base := current.DeepCopy()
			original := &unstructured.Unstructured{Object: map[string]any{}}
			if tc.original != nil {
				if err := unstructured.SetNestedMap(original.Object, tc.original, "spec", "config", "controller"); err != nil {
					t.Fatal(err)
				}
			}
			changed, err := upgradeE2ERestoreConfigValue(current, original, marker, "controller", "podAnnotations", key)
			if err != nil {
				t.Fatal(err)
			}
			if wantChanged := !reflect.DeepEqual(tc.live, tc.want); changed != wantChanged {
				t.Fatalf("patch decision changed=%v, want %v", changed, wantChanged)
			}
			if changed {
				if err := fakeClient.Patch(ctx, current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
					t.Fatal(err)
				}
			}
			got, found, err := unstructured.NestedMap(current.Object, "spec", "config", "controller")
			if err != nil || found != (tc.want != nil) || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("controller = %#v (present %v, error %v), want %#v", got, found, err, tc.want)
			}
		})
	}
}

func TestUpgradeE2ERestoreOVSCPU(t *testing.T) {
	field := []string{"ovsOvn", "resources", "requests", "cpu"}
	path := append([]string{"spec", "config"}, field...)
	for _, tc := range []struct {
		name   string
		config map[string]any
	}{
		{"omitted component", map[string]any{}},
		{"explicit empty requests", map[string]any{"ovsOvn": map[string]any{"resources": map[string]any{"requests": map[string]any{}}}}},
		{"existing request", map[string]any{"ovsOvn": map[string]any{"resources": map[string]any{"requests": map[string]any{"cpu": "350m", "memory": "256Mi"}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseline := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"config": tc.config}}}
			current := baseline.DeepCopy()
			if err := unstructured.SetNestedField(current.Object, "100m", path...); err != nil {
				t.Fatal(err)
			}
			changed, err := upgradeE2ERestoreConfigValue(current, baseline, "100m", field...)
			if err != nil || !changed || !reflect.DeepEqual(current.Object, baseline.Object) {
				t.Fatalf("restore changed=%v err=%v got=%v want=%v", changed, err, current.Object, baseline.Object)
			}
			if changed, err := upgradeE2ERestoreConfigValue(current, baseline, "100m", field...); err != nil || changed {
				t.Fatalf("repeated restore changed=%v err=%v", changed, err)
			}
		})
	}
}

func TestUpgradeE2EWorkloadsIgnoreTerminatingPods(t *testing.T) {
	const namespace = "operands"
	controller := true
	installation := metav1.OwnerReference{Kind: "KubeOVNInstallation", UID: "installation", Controller: &controller}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace, Name: "controller", UID: "deployment", OwnerReferences: []metav1.OwnerReference{installation},
	}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace, Name: "controller-rs", UID: "rs",
		OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", UID: deployment.UID, Controller: &controller}},
	}}
	daemonSet := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace, Name: "agent", UID: "daemonset", OwnerReferences: []metav1.OwnerReference{installation},
	}}
	objects := []client.Object{deployment, rs, daemonSet}
	for _, fixture := range []struct {
		name  string
		owner metav1.OwnerReference
	}{
		{"deployment", metav1.OwnerReference{Kind: "ReplicaSet", UID: rs.UID, Controller: &controller}},
		{"daemonset", metav1.OwnerReference{Kind: "DaemonSet", UID: daemonSet.UID, Controller: &controller}},
	} {
		activeName, terminatingName := fixture.name+"-active", fixture.name+"-terminating"
		active := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace, Name: activeName, UID: types.UID(activeName), OwnerReferences: []metav1.OwnerReference{fixture.owner},
		}}
		terminating := active.DeepCopy()
		terminating.Name, terminating.UID = terminatingName, types.UID(terminatingName)
		now := metav1.Now()
		terminating.DeletionTimestamp = &now
		terminating.Finalizers = []string{"example.com/delete"}
		unmanaged := active.DeepCopy()
		unmanaged.Name, unmanaged.UID = fixture.name+"-unmanaged", types.UID(fixture.name+"-unmanaged")
		unmanaged.OwnerReferences[0].Controller = nil
		objects = append(objects, active, terminating, unmanaged)
	}
	useFixtureClient(t, objects...)

	snapshot, err := upgradeE2EFetchWorkloads(t.Context(), namespace, installation.UID)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := snapshot.deployments[deployment.Name].podUIDs, []string{"deployment-active"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Deployment Pod UIDs = %v, want %v", got, want)
	}
	if got, want := snapshot.daemonSets[daemonSet.Name].podUIDs, []string{"daemonset-active"}; !reflect.DeepEqual(got, want) {
		t.Errorf("DaemonSet Pod UIDs = %v, want %v", got, want)
	}
}

func TestUpgradeE2EPingerAllocationRollout(t *testing.T) {
	snapshot := func(podName, image, address string) (upgradeE2EWorkloadSnapshot, upgradeE2ENetworkSnapshot) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: "operands", UID: types.UID(podName)},
			Spec:       corev1.PodSpec{NodeName: "worker"},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				PodIPs:     []corev1.PodIP{{IP: address}, {IP: "fd00::2"}},
			},
		}
		workloads := upgradeE2EWorkloadSnapshot{
			daemonSets: map[string]upgradeE2EWorkload{
				rolloutPingerName: {uid: "ds", images: map[string]string{"pinger": image}},
			},
			pingerPods: map[string]*corev1.Pod{"worker": pod},
		}
		network := upgradeE2ENetworkSnapshot{ips: map[string]upgradeE2EObjectState{
			podName + ".operands": {uid: types.UID(podName), specRaw: fmt.Sprintf(
				`{"podName":%q,"namespace":"operands","nodeName":"worker","subnet":"default","ipAddress":"fd00::2,%s"}`, podName, address,
			)},
			"kube-ovn-pinger-user.tenant": {uid: "tenant-ip", specRaw: "{}"},
			"node-worker":                 {uid: "node-ip", specRaw: "{}"},
		}}
		return workloads, network
	}
	before, want := snapshot("old", "v1", "10.0.0.2")
	after, got := snapshot("new", "v2", "10.0.0.3")
	if err := upgradeE2ECompareRolloutNetwork(want, got, before, after); err != nil {
		t.Fatal(err)
	}
	reconfigured, network := snapshot("new", "v1", "10.0.0.3")
	pinger := reconfigured.daemonSets[rolloutPingerName]
	pinger.template = &corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"example.com/config": "new"}}}
	reconfigured.daemonSets[rolloutPingerName] = pinger
	if err := upgradeE2ECompareRolloutNetwork(want, network, before, reconfigured); err != nil {
		t.Fatalf("same-version template rollout: %v", err)
	}
	network.ips["old.operands"] = want.ips["old.operands"]
	if err := upgradeE2ECompareRolloutNetwork(want, network, before, reconfigured); !errors.Is(err, errUpgradeE2ERolloutPending) {
		t.Fatalf("expected to wait for the retired Pinger allocation, got %v", err)
	}
	delete(network.ips, "node-worker")
	if err := upgradeE2ECompareRolloutNetwork(want, network, before, reconfigured); err == nil || errors.Is(err, errUpgradeE2ERolloutPending) {
		t.Fatalf("stale Pinger allocation masked a lost node IP: %v", err)
	}
	if err := upgradeE2ECompareNetwork(want, got); err == nil {
		t.Fatal("outside a rollout the original Pod allocation must still be required")
	}
	for name, change := range map[string]func(upgradeE2EWorkloadSnapshot, upgradeE2ENetworkSnapshot){
		"same Pod":       func(w upgradeE2EWorkloadSnapshot, _ upgradeE2ENetworkSnapshot) { w.pingerPods["worker"].UID = "old" },
		"no replacement": func(w upgradeE2EWorkloadSnapshot, _ upgradeE2ENetworkSnapshot) { delete(w.pingerPods, "worker") },
		"unchanged image": func(w upgradeE2EWorkloadSnapshot, _ upgradeE2ENetworkSnapshot) {
			w.daemonSets[rolloutPingerName].images["pinger"] = "v1"
		},
		"wrong address": func(w upgradeE2EWorkloadSnapshot, _ upgradeE2ENetworkSnapshot) {
			w.pingerPods["worker"].Status.PodIPs[0].IP = "10.0.0.4"
		},
		"wrong subnet": func(_ upgradeE2EWorkloadSnapshot, n upgradeE2ENetworkSnapshot) {
			ip := n.ips["new.operands"]
			ip.specRaw = strings.Replace(ip.specRaw, "default", "other", 1)
			n.ips["new.operands"] = ip
		},
		"stale IP": func(_ upgradeE2EWorkloadSnapshot, n upgradeE2ENetworkSnapshot) {
			n.ips["old.operands"] = want.ips["old.operands"]
		},
		"missing allocation": func(_ upgradeE2EWorkloadSnapshot, n upgradeE2ENetworkSnapshot) { delete(n.ips, "new.operands") },
		"tenant IP lost": func(_ upgradeE2EWorkloadSnapshot, n upgradeE2ENetworkSnapshot) {
			delete(n.ips, "kube-ovn-pinger-user.tenant")
		},
		"node IP replaced": func(_ upgradeE2EWorkloadSnapshot, n upgradeE2ENetworkSnapshot) {
			n.ips["node-worker"] = upgradeE2EObjectState{uid: "recreated", specRaw: "{}"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			updated, actual := snapshot("new", "v2", "10.0.0.3")
			change(updated, actual)
			if err := upgradeE2ECompareRolloutNetwork(want, actual, before, updated); err == nil {
				t.Fatal("expected inconsistent allocations to fail comparison")
			}
		})
	}
}

func TestUpgradeE2EConvergedWorkloadTags(t *testing.T) {
	gomega.RegisterTestingT(t)
	const version = "v1.18.0"
	const registry = "registry.example.test:5000"
	const path = "kubeovn/kube-ovn"
	const repository = registry + "/" + path
	const image = repository + ":" + version
	record := &operatorv1.ReconciliationStatus{
		Namespace: "operands",
		Applied: &operatorv1.AppliedSnapshot{Config: operatorv1.JSONObject{
			"image": map[string]any{"registry": registry, "repositories": map[string]any{"kubeovn": path}},
		}},
		Inventory: map[string]operatorv1.InventoryEntry{},
	}
	workload := func(key, ref string) upgradeE2EWorkload {
		spec := corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init", Image: ref}},
			Containers:     []corev1.Container{{Name: "main", Image: ref}},
		}
		template := corev1.PodTemplateSpec{Spec: spec}
		data, err := journal.Pack(map[string]any{"spec": map[string]any{"template": template}})
		if err != nil {
			t.Fatal(err)
		}
		parts := strings.Split(key, "/")
		record.Inventory[key] = operatorv1.InventoryEntry{
			Kind: parts[0], Namespace: parts[1], Name: parts[2], UID: types.UID(key), Managed: data,
		}
		spec.InitContainers = append(spec.InitContainers, corev1.Container{Name: "injected", Image: "example.test/init:1"})
		spec.Containers = append(spec.Containers, corev1.Container{Name: "sidecar", Image: "example.test/sidecar:1"})
		return upgradeE2EWorkload{
			uid: types.UID(key), version: version, generation: 2, observedGeneration: 2, desired: 1, ready: 1, updated: 1,
			images: upgradeE2EContainerImages(&spec),
		}
	}
	const controller = "Deployment/operands/controller"
	snapshot := upgradeE2EWorkloadSnapshot{
		deployments: map[string]upgradeE2EWorkload{"controller": workload(controller, image)},
		daemonSets:  map[string]upgradeE2EWorkload{"ovs-ovn-dpdk": workload("DaemonSet/operands/ovs-ovn-dpdk", image+"-dpdk-x86")},
	}
	check := func() { upgradeE2EAssertConvergedWorkloads(snapshot, version, record) }
	check()
	const monitor = "Deployment/operands/kube-ovn-monitor"
	snapshot.deployments["kube-ovn-monitor"] = workload(monitor, image)
	check()
	delete(snapshot.deployments, "kube-ovn-monitor")
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted a missing or orphaned Monitor Deployment")
	}
	delete(record.Inventory, monitor)
	dpdk := snapshot.daemonSets["ovs-ovn-dpdk"]
	delete(snapshot.daemonSets, "ovs-ovn-dpdk")
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted a missing DaemonSet")
	}
	snapshot.daemonSets["ovs-ovn-dpdk"] = dpdk
	snapshot.deployments["extra"] = snapshot.deployments["controller"]
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted an owned Deployment missing from inventory")
	}
	delete(snapshot.deployments, "extra")
	replaced := snapshot.deployments["controller"]
	replaced.uid = "other"
	snapshot.deployments["controller"] = replaced
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted a Deployment with a different UID")
	}
	snapshot.deployments["controller"] = workload(controller, image)
	for _, ref := range []string{repository + ":v1.17.2", "other.example.test/kubeovn/kube-ovn:" + version, image + "@sha256:abcd", image + "-dpdk-x86"} {
		snapshot.deployments["controller"].images["init/init"] = ref
		if gomega.InterceptGomegaFailure(check) == nil {
			t.Errorf("accepted invalid init container image %q", ref)
		}
	}
	delete(snapshot.deployments["controller"].images, "init/init")
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted a missing managed init container")
	}
	snapshot.deployments["controller"] = workload(controller, image)
	snapshot.daemonSets["ovs-ovn-dpdk"].images["main"] = image
	if gomega.InterceptGomegaFailure(check) == nil {
		t.Error("accepted the main tag for a DPDK container")
	}
}

func TestUpgradeE2EWaitRollout(t *testing.T) {
	oldPoll, oldTimeout := poll, timeout
	t.Cleanup(func() { poll, timeout = oldPoll, oldTimeout })
	poll, timeout = time.Millisecond, time.Second
	attempts := 0
	err := upgradeE2EWaitRollout(t.Context(), func(context.Context) error {
		attempts++
		if attempts == 1 {
			return fmt.Errorf("%w: extra Pod", errUpgradeE2ERolloutPending)
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("converged after %d attempts: %v", attempts, err)
	}
	apiErr := errors.New("list failed")
	attempts = 0
	err = upgradeE2EWaitRollout(t.Context(), func(context.Context) error {
		attempts++
		return apiErr
	})
	if !errors.Is(err, apiErr) || attempts != 1 {
		t.Fatalf("API failure returned %v after %d attempts", err, attempts)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = upgradeE2EWaitRollout(ctx, func(context.Context) error {
		cancel()
		return errUpgradeE2ERolloutPending
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	timeout = 10 * time.Millisecond
	err = upgradeE2EWaitRollout(t.Context(), func(context.Context) error {
		return fmt.Errorf("%w: retired IP", errUpgradeE2ERolloutPending)
	})
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "retired IP") {
		t.Fatalf("expected timeout identifying the pending allocation, got %v", err)
	}
}

func TestUpgradeE2EForwardDaemonSetRollout(t *testing.T) {
	snapshot := func(tag string, pods ...string) upgradeE2EWorkloadSnapshot {
		return upgradeE2EWorkloadSnapshot{daemonSets: map[string]upgradeE2EWorkload{
			rolloutPingerName: {images: map[string]string{"pinger": "kube-ovn:" + tag}, desired: 1, podUIDs: pods},
		}}
	}
	before := snapshot("v1.17.5", "old")
	for _, pods := range [][]string{{"old", "new"}, {"old"}} {
		err := upgradeE2ECheckDaemonSetRollout(before, snapshot("v1.18.0", pods...))
		if !errors.Is(err, errUpgradeE2ERolloutPending) {
			t.Fatalf("expected to wait for Pinger Pods %v, got %v", pods, err)
		}
	}
	for _, after := range []upgradeE2EWorkloadSnapshot{before, snapshot("v1.18.0", "new")} {
		if err := upgradeE2ECheckDaemonSetRollout(before, after); err != nil {
			t.Fatal(err)
		}
	}
}

func TestUpgradeE2EOperatorOnlyTemplateChanges(t *testing.T) {
	snapshot := func() upgradeE2EWorkloadSnapshot {
		return upgradeE2EWorkloadSnapshot{
			deployments: map[string]upgradeE2EWorkload{"controller": {
				uid: "deployment", generation: 1, desired: 1, podUIDs: []string{"old"}, template: &corev1.PodTemplateSpec{},
			}},
			daemonSets: map[string]upgradeE2EWorkload{"ovs-ovn": {
				uid: "daemonset", generation: 1, desired: 1, podUIDs: []string{"stable"}, template: &corev1.PodTemplateSpec{},
			}},
		}
	}
	before, after := snapshot(), snapshot()
	var changes []string
	check := func() error { return upgradeE2ECompareTemplateChanges(before, after, changes) }
	if err := check(); err != nil {
		t.Fatal(err)
	}
	reject := func(msg string) {
		t.Helper()
		if err := check(); err == nil || errors.Is(err, errUpgradeE2ERolloutPending) {
			t.Errorf("expected immediate failure for %s, got %v", msg, err)
		}
	}
	current := after.deployments["controller"]
	current.podUIDs[0] = "new"
	reject("Pod replacement without a template change")
	current.template.Spec.HostNetwork = true
	reject("an unexpected template change and Pod replacement")
	current.podUIDs[0] = "old"
	reject("an unexpected template change before a rollout")
	changes = []string{"controller"}
	current.generation++
	after.deployments["controller"] = current
	if err := check(); !errors.Is(err, errUpgradeE2ERolloutPending) {
		t.Fatalf("expected to wait for a stale Deployment Pod, got %v", err)
	}
	after.daemonSets["ovs-ovn"].podUIDs[0] = "new-ds"
	reject("an unrelated DaemonSet restart during a Deployment rollout")
	after.daemonSets["ovs-ovn"].podUIDs[0] = "stable"
	current.podUIDs[0] = "new"
	if err := check(); err != nil {
		t.Fatal(err)
	}
	changes = []string{"ovs-ovn", "controller"}
	ds := after.daemonSets["ovs-ovn"]
	ds.generation++
	ds.template.Spec.HostNetwork = true
	ds.podUIDs = []string{"new-ds", "stable"}
	after.daemonSets["ovs-ovn"] = ds
	if err := check(); !errors.Is(err, errUpgradeE2ERolloutPending) {
		t.Fatalf("expected to wait for a surging DaemonSet, got %v", err)
	}
	ds.podUIDs[1] = "extra"
	if err := check(); !errors.Is(err, errUpgradeE2ERolloutPending) {
		t.Fatalf("expected to wait for the desired Pod count, got %v", err)
	}
	ds.podUIDs = ds.podUIDs[:1]
	after.daemonSets["ovs-ovn"] = ds
	if err := check(); err != nil {
		t.Fatal(err)
	}
	after = snapshot()
	reject("an expected rollout that did not occur")
	changes = []string{"unknown"}
	reject("a nonexistent workload")
}
