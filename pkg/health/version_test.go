package health

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func markContainersRunning(pod *corev1.Pod) *corev1.Pod {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = nil
	for _, container := range pod.Spec.Containers {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name: container.Name, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		})
	}
	return pod
}

func TestMixedPodVersionsObservedAndClearedWithoutStatusRelay(t *testing.T) {
	d, objects := daemonSet("ovs-ovn", 2)
	d.Spec.Template.Labels["app.kubernetes.io/version"] = "v1.19.0"
	d.Spec.Template.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.19.0"
	oldPod, newPod := objects[1].(*corev1.Pod), objects[2].(*corev1.Pod)
	oldPod.Labels["app.kubernetes.io/version"] = "v1.18.0"
	oldPod.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.18.0"
	newPod.Labels["app.kubernetes.io/version"] = "v1.19.0"
	markContainersRunning(oldPod)
	markContainersRunning(newPod)
	newPod.Spec.Containers[0].Image = d.Spec.Template.Spec.Containers[0].Image
	target := d.DeepCopy()

	p := newPass(append([]client.Object{d}, objects[1:]...)...)
	p.Bundle = model.Bundle{Version: "v1.19.0"}
	p.State.Applied = &model.Snapshot{Bundle: model.Bundle{Version: "v1.18.0"}}
	p.Status["upgrade"] = map[string]any{"phase": "ApplyingComponents"}

	for range 2 {
		got := evaluate(t, p, target)
		if got.Done || strings.Contains(got.Message, mixedVersionWarningStart) {
			t.Fatalf("mixed-version result = %+v", got)
		}
		if p.MixedVersionWarning == nil ||
			!strings.Contains(*p.MixedVersionWarning, "ovs-ovn=[v1.18.0, v1.19.0]") ||
			!strings.Contains(*p.MixedVersionWarning, "New OVN flow programming may be inconsistent") {
			t.Fatalf("mixed-version observation = %v", p.MixedVersionWarning)
		}
		if message := asString(asMap(p.Status["upgrade"])["message"]); message != "" {
			t.Fatalf("health observation wrote status.upgrade.message = %q", message)
		}
		if len(p.State.Upgrade) != 0 {
			t.Fatalf("health observation wrote journal upgrade state: %#v", p.State.Upgrade)
		}
	}

	oldPod.Spec.Containers[0].Image = newPod.Spec.Containers[0].Image
	oldPod.Labels["app.kubernetes.io/version"] = "v1.19.0"
	p.Client = fakeClient(d, oldPod, newPod)
	got := evaluate(t, p, target)
	if !got.Done || strings.Contains(got.Message, mixedVersionWarningStart) {
		t.Fatalf("converged result = %+v", got)
	}
	if p.MixedVersionWarning == nil || *p.MixedVersionWarning != "" {
		t.Fatalf("converged observation = %v", p.MixedVersionWarning)
	}
	if message := asString(asMap(p.Status["upgrade"])["message"]); message != "" {
		t.Fatalf("converged status message = %q", message)
	}
}

func TestKnownDigestsDistinguishVersionsWithoutComparingArchitectureDigests(t *testing.T) {
	newDigest := "sha256:" + strings.Repeat("a", 64)
	oldDigest := "sha256:" + strings.Repeat("b", 64)
	firstChild := "sha256:" + strings.Repeat("c", 64)
	secondChild := "sha256:" + strings.Repeat("d", 64)

	d, objects := daemonSet("kube-ovn-cni", 2)
	d.Spec.Template.Spec.Containers[0].Image = "registry.example/kubeovn@" + newDigest
	first, second := objects[1].(*corev1.Pod), objects[2].(*corev1.Pod)
	first.Spec.Containers[0].Image = "registry.example/kubeovn@" + oldDigest
	first.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "kube-ovn-cni", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		ImageID: "containerd://registry.example/kubeovn@" + oldDigest,
	}}
	second.Spec.Containers[0].Image = "registry.example/kubeovn@" + newDigest
	second.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "kube-ovn-cni", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		ImageID: "containerd://registry.example/kubeovn@" + firstChild,
	}}
	target := d.DeepCopy()

	p := newPass(d, first, second)
	p.Bundle = model.Bundle{
		Version: "v1.19.0", Architectures: []string{"amd64", "arm64"},
		Digests: map[string]string{"kubeovn": newDigest},
	}
	p.State.Applied = &model.Snapshot{Bundle: model.Bundle{
		Version: "v1.18.0", Digests: map[string]string{"kubeovn": oldDigest},
	}}
	p.Status["upgrade"] = map[string]any{"phase": "ApplyingComponents"}

	got := evaluate(t, p, target)
	if got.Done || p.MixedVersionWarning == nil ||
		!strings.Contains(*p.MixedVersionWarning, "kube-ovn-cni=[v1.18.0, v1.19.0]") {
		t.Fatalf("digest-derived result = %+v, observation = %v", got, p.MixedVersionWarning)
	}
	known := knownImageVersions(p)
	if version := observedPodVersion(second, "kube-ovn-cni", known); version != "v1.19.0" {
		t.Fatalf("multi-arch Pod version = %q, want tree index version", version)
	}

	// Both Pods refer to the multi-arch index while kubelet reports distinct
	// child manifest digests. Child ImageIDs are not versions and must not
	// invent a mixed-version state.
	first.Spec.Containers[0].Image = second.Spec.Containers[0].Image
	first.Status.ContainerStatuses[0].ImageID = "containerd://registry.example/kubeovn@" + firstChild
	second.Status.ContainerStatuses[0].ImageID = "containerd://registry.example/kubeovn@" + secondChild
	p.Client = fakeClient(d, first, second)
	got = evaluate(t, p, target)
	if !got.Done {
		t.Fatalf("matching multi-arch Pods = %+v", got)
	}
	if p.MixedVersionWarning == nil || *p.MixedVersionWarning != "" {
		t.Fatalf("architecture digests created a warning: %v", p.MixedVersionWarning)
	}
}

func TestUnknownAndConflictingVersionEvidenceIsNotInferred(t *testing.T) {
	targetDigest := "sha256:" + strings.Repeat("e", 64)
	childDigest := "sha256:" + strings.Repeat("f", 64)
	known := map[string]string{targetDigest: "v1.19.0"}

	pod := markContainersRunning(readyPod("probe", "node-a", template("kube-ovn-cni")))
	pod.Spec.Containers[0].Image = "registry.example/kube-ovn:nightly"
	if got := observedPodVersion(pod, "kube-ovn-cni", known); got != "" {
		t.Fatalf("non-version tag inferred as %q", got)
	}

	pod.Labels["app.kubernetes.io/version"] = "v1.18.0"
	pod.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.19.0"
	if got := observedPodVersion(pod, "kube-ovn-cni", known); got != "" {
		t.Fatalf("conflicting evidence inferred as %q", got)
	}

	pod.Labels["app.kubernetes.io/version"] = "v1.18.0"
	pod.Spec.Containers[0].Image = "registry.example/kubeovn@sha256:" + strings.Repeat("1", 64)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "kube-ovn-cni", ImageID: "containerd://registry.example/kubeovn@" + childDigest,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	if got := observedPodVersion(pod, "kube-ovn-cni", known); got != "v1.18.0" {
		t.Fatalf("labelled Pod version = %q", got)
	}

	pod.Labels = nil
	pod.Spec.Containers[0].Image = "registry.example/kubeovn@" + targetDigest
	if got := observedPodVersion(pod, "kube-ovn-cni", known); got != "v1.19.0" {
		t.Fatalf("known target digest version = %q", got)
	}
}

func TestVersionEvidenceRequiresRunningPrimaryContainer(t *testing.T) {
	pod := markContainersRunning(readyPod("probe", "node-a", template("kube-ovn-cni")))
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{
		Name: "sidecar", Image: "registry.example/kube-ovn:v1.19.0",
	})
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "kube-ovn-cni", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
		{Name: "sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}
	if got := observedPodVersion(pod, "kube-ovn-cni", nil); got != "" {
		t.Fatalf("waiting primary container inferred %q from a running sidecar", got)
	}

	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	if got := observedPodVersion(pod, "kube-ovn-cni", nil); got != "v1.18.0" {
		t.Fatalf("running primary container version = %q", got)
	}
}

func TestVersionWarningIgnoresNonRunningPods(t *testing.T) {
	d, rs, oldPod := deployment("kube-ovn-controller")
	oldPod.Labels["app.kubernetes.io/version"] = "v1.18.0"
	oldPod.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.18.0"
	markContainersRunning(oldPod)
	target := d.DeepCopy()
	target.Spec.Template.Labels["app.kubernetes.io/version"] = "v1.19.0"
	target.Spec.Template.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.19.0"

	tests := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{
			name: "pending Pod",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodPending
				pod.Status.Conditions = nil
				pod.Status.ContainerStatuses = nil
			},
		},
		{
			name: "creating container",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodPending
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "kube-ovn-controller",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
				}}
			},
		},
		{
			name: "image pull backoff",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "kube-ovn-controller",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: imagePullBackOff}},
				}}
			},
		},
		{
			name: "terminated container",
			mutate: func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "kube-ovn-controller",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
				}}
			},
		},
		{
			name: "terminating Pod",
			mutate: func(pod *corev1.Pod) {
				now := metav1.Now()
				pod.DeletionTimestamp = &now
				pod.Finalizers = []string{"test.example/finalizer"}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := markContainersRunning(readyPod("kube-ovn-controller-new", "node-b", target.Spec.Template))
			candidate.OwnerReferences = owner("ReplicaSet", rs)
			test.mutate(candidate)

			p := newPass(d, rs, oldPod, candidate)
			p.Bundle = model.Bundle{Version: "v1.19.0"}
			p.State.Applied = &model.Snapshot{Bundle: model.Bundle{Version: "v1.18.0"}}
			got := evaluate(t, p, target)
			if strings.Contains(got.Message, mixedVersionWarningStart) {
				t.Fatalf("non-running Pod produced warning: %q", got.Message)
			}
			if p.MixedVersionWarning == nil || *p.MixedVersionWarning != "" {
				t.Fatalf("non-running Pod observation = %v", p.MixedVersionWarning)
			}
		})
	}

	// Once the replacement container is actually running, the mixed versions
	// are observed and must be reported.
	running := markContainersRunning(readyPod("kube-ovn-controller-new", "node-b", target.Spec.Template))
	running.OwnerReferences = owner("ReplicaSet", rs)
	p := newPass(d, rs, oldPod, running)
	p.Bundle = model.Bundle{Version: "v1.19.0"}
	p.State.Applied = &model.Snapshot{Bundle: model.Bundle{Version: "v1.18.0"}}
	evaluate(t, p, target)
	if p.MixedVersionWarning == nil ||
		!strings.Contains(*p.MixedVersionWarning, "kube-ovn-controller=[v1.18.0, v1.19.0]") {
		t.Fatalf("running replacement was not observed: %v", p.MixedVersionWarning)
	}
}

func TestAdoptionIncludesSelectedSharedCentralPodVersion(t *testing.T) {
	d, objects := daemonSet("kube-ovn-cni", 1)
	d.Spec.Template.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.19.0"
	pod := objects[1].(*corev1.Pod)
	pod.Labels["app.kubernetes.io/version"] = "v1.19.0"
	pod.Spec.Containers[0].Image = d.Spec.Template.Spec.Containers[0].Image
	markContainersRunning(pod)
	oldCentral := markContainersRunning(readyPod("ovn-central-old", "node-a", template("ovn-central")))
	oldCentral.Labels["app.kubernetes.io/version"] = "v1.18.0"
	oldCentral.Spec.Containers[0].Image = "registry.example/kube-ovn:v1.18.0"

	p := newPass(d, pod)
	p.Bundle = model.Bundle{Version: "v1.19.0"}
	p.State.Adoption = map[string]any{"phase": "MigratingCentral"}
	p.Pods = map[int]*corev1.Pod{0: oldCentral}

	got := evaluate(t, p, d.DeepCopy())
	if !got.Done || p.MixedVersionWarning == nil ||
		!strings.Contains(*p.MixedVersionWarning, "kube-ovn-cni=[v1.19.0]") ||
		!strings.Contains(*p.MixedVersionWarning, "ovn-central=[v1.18.0]") {
		t.Fatalf("adoption result = %+v, observation = %v", got, p.MixedVersionWarning)
	}
	if p.Status["upgrade"] != nil {
		t.Fatalf("health observation wrote status.upgrade: %#v", p.Status["upgrade"])
	}
	if len(p.State.Upgrade) != 0 {
		t.Fatalf("health observation wrote journal upgrade state: %#v", p.State.Upgrade)
	}
}

func TestMixedVersionWarningSuffixMergeAndSplit(t *testing.T) {
	warning := mixedVersionWarning(map[string]map[string]struct{}{
		"kube-ovn-controller": {"v1.18.0": {}, "v1.19.0": {}},
	})
	if warning == "" {
		t.Fatal("missing warning")
	}
	message := MergeMixedVersionWarning("Deployment rollout failed", warning)
	message = MergeMixedVersionWarning(message, warning)
	if strings.Count(message, mixedVersionWarningStart) != 1 || !strings.HasPrefix(message, "Deployment rollout failed ") {
		t.Fatalf("merged message = %q", message)
	}
	base, extracted := SplitMixedVersionWarning("before " + warning)
	if extracted != warning || base != "before" {
		t.Fatalf("split suffix = %q, %q", base, extracted)
	}
	middle := "before " + warning + " after"
	if base, extracted := SplitMixedVersionWarning(middle); base != middle || extracted != "" {
		t.Fatalf("mid-message warning was rewritten: %q, %q", base, extracted)
	}
}
