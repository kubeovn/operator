package health

import (
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const ns = "kube-ovn"

func newPass(objects ...client.Object) *model.Pass {
	p := &model.Pass{
		RenderInput:  model.RenderInput{Namespace: ns, UID: "installation"},
		Installation: model.Installation(), Managed: true, State: model.NewState("installation"),
		Status: map[string]any{}, Members: map[string]*unstructured.Unstructured{},
		Now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	p.Installation.SetGeneration(1)
	p.Installation.Object["spec"] = map[string]any{"rolloutProgressTimeoutSeconds": int64(120)}
	for _, obj := range objects {
		if m, ok := obj.(*unstructured.Unstructured); ok && m.GetKind() == "OVNCentralMember" {
			p.Members[m.GetName()] = m
		}
	}
	p.Client = fakeClient(objects...)
	return p
}

func fakeClient(objects ...client.Object) client.Client {
	return fake.NewClientBuilder().WithStatusSubresource(model.Member()).WithObjects(objects...).Build()
}

func evaluate(t *testing.T, p *model.Pass, objects ...client.Object) model.Result {
	t.Helper()
	res, err := Evaluate(t.Context(), p, objects)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func metadata(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(name + "-uid"), Generation: 1}
}

func owner(kind string, obj client.Object) []metav1.OwnerReference {
	return []metav1.OwnerReference{{Kind: kind, APIVersion: "apps/v1", Controller: ptr.To(true), Name: obj.GetName(), UID: obj.GetUID()}}
}

func template(name string) corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: "registry.example/kube-ovn:v1.18.0"}}},
	}
}

func readyPod(name, node string, tmpl corev1.PodTemplateSpec) *corev1.Pod {
	spec := tmpl.DeepCopy()
	pod := &corev1.Pod{ObjectMeta: metadata(name), Spec: spec.Spec}
	pod.Labels = spec.Labels
	pod.Spec.NodeName = node
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	return pod
}

func deployment(name string) (*appsv1.Deployment, *appsv1.ReplicaSet, *corev1.Pod) {
	d := &appsv1.Deployment{ObjectMeta: metadata(name)}
	d.Spec.Replicas = ptr.To(int32(1))
	d.Spec.Template = template(name)
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	rs := &appsv1.ReplicaSet{ObjectMeta: metadata(name + "-rs")}
	rs.OwnerReferences = owner("Deployment", d)
	rs.Spec.Template = *d.Spec.Template.DeepCopy()
	pod := readyPod(name+"-pod", "node-a", rs.Spec.Template)
	pod.OwnerReferences = owner("ReplicaSet", rs)
	return d, rs, pod
}

func daemonSet(name string, count int) (*appsv1.DaemonSet, []client.Object) {
	d := &appsv1.DaemonSet{ObjectMeta: metadata(name)}
	d.Spec.Template = template(name)
	d.Spec.UpdateStrategy.Type = appsv1.RollingUpdateDaemonSetStrategyType
	d.Status = appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: int32(count), UpdatedNumberScheduled: int32(count), NumberReady: int32(count)}
	objects := []client.Object{d}
	for i := range count {
		pod := readyPod(fmt.Sprintf("%s-%d", name, i), fmt.Sprintf("node-%d", i), d.Spec.Template)
		pod.OwnerReferences = owner("DaemonSet", d)
		objects = append(objects, pod)
	}
	return d, objects
}

func component(t *testing.T, p *model.Pass, name string) map[string]any {
	t.Helper()
	for _, raw := range asSlice(p.Status["components"]) {
		if item := asMap(raw); item["name"] == name {
			return item
		}
	}
	t.Fatalf("component %s missing from %v", name, p.Status)
	return nil
}
