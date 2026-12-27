//go:build e2e && kindfixtures

package e2e

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

func TestUpgradeE2ERestoreControllerAnnotation(t *testing.T) {
	const key, marker, other = upgradeE2EAnnotationKey, "test-marker", "example.com/other"
	cases := []struct {
		name     string
		original *operatorv1.ControllerConfig
		live     map[string]any
		want     map[string]any
	}{
		{
			name: "remove a controller section created by the test",
			live: map[string]any{"podAnnotations": map[string]any{key: marker}},
		},
		{
			name:     "remove an annotation map created by the test",
			original: &operatorv1.ControllerConfig{},
			live:     map[string]any{"workerNum": int64(4), "podAnnotations": map[string]any{key: marker}},
			want:     map[string]any{"workerNum": int64(4)},
		},
		{
			name:     "preserve an explicitly empty map",
			original: &operatorv1.ControllerConfig{PodAnnotations: map[string]string{}},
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
			original: &operatorv1.ControllerConfig{PodAnnotations: map[string]string{other: "original"}},
			live:     map[string]any{"podAnnotations": map[string]any{key: marker, other: "updated"}},
			want:     map[string]any{"podAnnotations": map[string]any{other: "updated"}},
		},
		{
			name:     "restore a preexisting test key",
			original: &operatorv1.ControllerConfig{PodAnnotations: map[string]string{key: "original"}},
			live:     map[string]any{"podAnnotations": map[string]any{key: marker, other: "added"}},
			want:     map[string]any{"podAnnotations": map[string]any{key: "original", other: "added"}},
		},
		{
			name:     "preserve a test key overwritten by another writer",
			original: &operatorv1.ControllerConfig{PodAnnotations: map[string]string{key: "original"}},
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
			changed, err := upgradeE2ERestoreControllerAnnotationValue(current, tc.original, marker)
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

func TestUpgradeE2EConvergedWorkloadDigest(t *testing.T) {
	gomega.RegisterTestingT(t)
	const version = "v1.18.0"
	snapshot := upgradeE2EWorkloadSnapshot{deployments: map[string]upgradeE2EWorkload{
		"controller": {
			version: version, generation: 2, observedGeneration: 2, desired: 1, ready: 1, updated: 1,
			images: map[string]string{"controller": "kubeovn/kube-ovn@sha256:abcd"},
		},
	}}
	upgradeE2EAssertConvergedWorkloads(snapshot, version, "")
	upgradeE2EAssertConvergedWorkloads(snapshot, version, "sha256:abcd")
	err := gomega.InterceptGomegaFailure(func() {
		upgradeE2EAssertConvergedWorkloads(snapshot, version, "sha256:ffff")
	})
	if err == nil {
		t.Error("accepted an image that does not reference the target digest")
	}
}
