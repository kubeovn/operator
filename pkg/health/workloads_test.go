package health

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestDeploymentRollout(t *testing.T) {
	d, rs, pod := deployment("kube-ovn-monitor")
	target := d.DeepCopy()
	p := newPass(d, rs, pod)
	check := func(wantDone bool) {
		t.Helper()
		p.Client = fakeClient(d, rs, pod)
		res := evaluate(t, p, target)
		if res.Done != wantDone || (res.After > 0) == wantDone {
			t.Fatalf("want Done=%t, got %+v", wantDone, res)
		}
	}
	check(true)
	d.Generation++
	check(false)
	d.Status.ObservedGeneration++
	check(true)
	d.Status.AvailableReplicas = 0
	check(false)
	d.Status.AvailableReplicas = 1
	pod.Spec.Containers[0].Image = "old"
	check(false)
	pod.Spec.Containers[0].Image = target.Spec.Template.Spec.Containers[0].Image
	rs.Spec.Template.Spec.Containers[0].Image = "old"
	check(false)
	rs.Spec.Template = *target.Spec.Template.DeepCopy()
	target.Spec.Strategy.Type = appsv1.RecreateDeploymentStrategyType
	check(false)
	d.Spec.Strategy = target.Spec.Strategy
	check(true)
	target.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType}
	d.Spec.Strategy = target.Spec.Strategy
	d.Spec.Strategy.RollingUpdate = &appsv1.RollingUpdateDeployment{MaxSurge: ptr.To(intstr.FromString("25%"))}
	check(true)
	d.Spec.Strategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt32(1))
	check(false)
	d.Spec.Strategy = target.Spec.Strategy
	rs.OwnerReferences[0].UID = "foreign"
	check(false)
	rs.OwnerReferences = owner("Deployment", d)
	check(true)
	if c := component(t, p, d.Name); c["version"] != "v1.18.0" || c["lastProgressTime"] != nil {
		t.Fatal(c)
	}
}

func TestSubmittedDaemonSetRolloutTracksOnlyItsUIDAndGeneration(t *testing.T) {
	ds, objects := daemonSet("kube-ovn-cni", 1)
	target := ds.DeepCopy()
	p := newPass(objects...)
	key := model.Key("DaemonSet", ds.Namespace, ds.Name)
	entry := model.Entry{UID: ds.UID, RolloutGeneration: ds.Generation}
	p.State.Inventory[key] = entry
	ds.Status.ObservedGeneration = 0
	check := func(pending bool, generation int64) {
		t.Helper()
		p.Client = fakeClient(objects...)
		evaluate(t, p, target)
		if p.RolloutPending != pending || p.State.Inventory[key].RolloutGeneration != generation {
			t.Fatalf("rollout pending=%v generation=%d, want %v and %d", p.RolloutPending, p.State.Inventory[key].RolloutGeneration, pending, generation)
		}
	}
	p.Managed = false
	check(true, 1)
	ds.UID = "replacement"
	check(false, 1)
	ds.UID = entry.UID
	ds.Generation++
	check(false, 1)
	p.Managed = true
	check(false, 0)

	ds.Generation = 1
	p.State.Inventory[key] = entry
	check(true, 1)
	ds.Status.ObservedGeneration = 1
	check(false, 0)
	ds.Status.NumberReady = 0
	check(false, 0)
}

func TestProgressDeadlineAppliesToCurrentRevisionOnly(t *testing.T) {
	d, rs, pod := deployment("monitor")
	d.Status.AvailableReplicas = 0
	d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded", Message: "deadline reached token=leak"}}
	p := newPass(d, rs, pod)
	got := evaluate(t, p, d)
	if got.Reason != "UpgradeFailed" || !strings.Contains(got.Message, "generation 1") || !strings.Contains(got.Message, "deadline reached") || strings.Contains(got.Message, "leak") {
		t.Fatal(got)
	}
	d.Generation++
	p.Client = fakeClient(d, rs, pod)
	if got := evaluate(t, p, d); got.Done || got.Reason == "UpgradeFailed" {
		t.Fatal(got)
	}
	d.Status.ObservedGeneration++
	d.Status.AvailableReplicas = 1
	p.Client = fakeClient(d, rs, pod)
	if got := evaluate(t, p, d); !got.Done {
		t.Fatal(got)
	}
}

func TestDaemonSetRollingAndManualRevisions(t *testing.T) {
	d, objects := daemonSet("ovs-ovn", 2)
	first, second := objects[1].(*corev1.Pod), objects[2].(*corev1.Pod)
	old := first.DeepCopy()
	old.Name, old.UID = "old", "old"
	old.Spec.Containers[0].Image = "old"
	first.Status.Conditions[0].Status = corev1.ConditionFalse
	p := newPass(append(objects, old)...)
	for range 2 {
		if res := evaluate(t, p, d); res.Done || res.After != 0 || res.Reason == "RolloutHung" {
			t.Fatal(res)
		}
		p.Now = p.Now.Add(time.Hour)
	}
	first.Status.Conditions[0].Status = corev1.ConditionTrue
	first.Spec.NodeName = second.Spec.NodeName
	p.Client = fakeClient(objects...)
	if res := evaluate(t, p, d); res.Done {
		t.Fatal("two Pods on one Node satisfied two desired Nodes")
	}
	first.Spec.NodeName = "node-0"
	d.Spec.UpdateStrategy.Type = appsv1.OnDeleteDaemonSetStrategyType
	first.Spec.Containers[0].Image = "old"
	second.Spec.Containers[0].Image = "old"
	p.Client = fakeClient(objects...)
	if res := evaluate(t, p, d); res.Reason != "ManualUpdateRequired" || res.After != 0 {
		t.Fatal(res)
	}
	if c := component(t, p, d.Name); strings.Join(stringList(c["manualUpdateNodes"]), ",") != "node-0,node-1" || c["hung"] != nil {
		t.Fatal(c)
	}
	// A terminating old Pod is no longer waiting for administrator action.
	first.Finalizers = []string{"test"}
	first.DeletionTimestamp = &metav1.Time{Time: p.Now}
	second.Spec.Containers[0].Image = d.Spec.Template.Spec.Containers[0].Image
	p.Client = fakeClient(objects...)
	if res := evaluate(t, p, d); res.Done || res.Reason == "ManualUpdateRequired" {
		t.Fatal(res)
	}
	d.Status.DesiredNumberScheduled, d.Status.UpdatedNumberScheduled, d.Status.NumberReady = 1, 1, 1
	p.Client = fakeClient(d, second)
	if res := evaluate(t, p, d); !res.Done || component(t, p, d.Name)["manualUpdateNodes"] != nil {
		t.Fatal(res)
	}
	d.Generation++
	p.Client = fakeClient(d, second)
	if res := evaluate(t, p, d); res.Done {
		t.Fatal(res)
	}
	d.Status.ObservedGeneration++
	d.Status.UpdatedNumberScheduled = 0
	p.Client = fakeClient(d, second)
	if res := evaluate(t, p, d); res.Done {
		t.Fatal(res)
	}
	d.Status.UpdatedNumberScheduled = 1
	p.Client = fakeClient(d, second)
	p.State.Inventory[model.Key("DaemonSet", ns, d.Name)] = model.Entry{UID: "other"}
	if res := evaluate(t, p, d); res.Reason != "WorkloadIdentityMismatch" {
		t.Fatal(res)
	}
}

func TestDaemonSetPodNodeAffinity(t *testing.T) {
	ds, objects := daemonSet("ovs-ovn", 1)
	pod := objects[1].(*corev1.Pod)
	// Hybrid mode keeps kernel OVS off userspace nodes. The DaemonSet
	// controller replaces that constraint with the assigned Node name.
	ds.Spec.Template.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key: "ovn.kubernetes.io/ovs_dp_type", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"userspace"},
			}},
		}}},
	}}
	pod.Spec.Affinity = ds.Spec.Template.Spec.Affinity.DeepCopy()
	binding := corev1.NodeSelectorRequirement{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{pod.Spec.NodeName}}
	required := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	required.NodeSelectorTerms = []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{binding}}}
	check := func(target *appsv1.DaemonSet) model.Result {
		t.Helper()
		return evaluate(t, newPass(objects...), target)
	}
	if res := check(ds); !res.Done {
		t.Fatalf("controller-assigned Pod rejected: %+v", res)
	}
	ds.Status.UpdatedNumberScheduled = 0
	if res := check(ds); res.Done {
		t.Fatal("accepted a previous DaemonSet revision with the same Node binding")
	}
	ds.Status.UpdatedNumberScheduled = 1
	drift := ds.DeepCopy()
	drift.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Key = "other"
	if res := check(drift); res.Done {
		t.Fatal("accepted a DaemonSet with the wrong affinity")
	}
	required.NodeSelectorTerms[0].MatchFields[0].Values[0] = "wrong-node"
	if res := check(ds); res.Done {
		t.Fatal("accepted a Pod bound to a different Node")
	}
	required.NodeSelectorTerms[0].MatchFields[0].Values[0] = pod.Spec.NodeName
	ds.Spec.UpdateStrategy.Type = appsv1.OnDeleteDaemonSetStrategyType
	if res := check(ds); !res.Done {
		t.Fatalf("current Pod marked for manual replacement: %+v", res)
	}
	pod.Spec.Containers[0].Image = "old"
	if res := check(ds); res.Reason != "ManualUpdateRequired" {
		t.Fatalf("old image with the correct Node binding: %+v", res)
	}
}

func TestOVSNodesTrackBothDaemonSets(t *testing.T) {
	kernel, kernelPods := daemonSet("ovs-ovn", 1)
	dpdk, dpdkPods := daemonSet("ovs-ovn-dpdk", 1)
	dpdkPods[1].(*corev1.Pod).Spec.NodeName = "node-1"
	p := newPass(append(kernelPods, dpdkPods...)...)
	if res := evaluate(t, p, kernel, dpdk); !res.Done || len(p.OVSNodes) != 2 || !p.OVSNodes["node-0"] || !p.OVSNodes["node-1"] {
		t.Fatalf("hybrid placement: %+v, nodes=%v", res, p.OVSNodes)
	}
	if res := evaluate(t, p, kernel); !res.Done || len(p.OVSNodes) != 1 || !p.OVSNodes["node-0"] {
		t.Fatalf("kernel-only placement: %+v, nodes=%v", res, p.OVSNodes)
	}
}

func TestRequiredDaemonSetWithNoNodes(t *testing.T) {
	for _, name := range []string{"ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-cni", "kube-ovn-pinger"} {
		d, objects := daemonSet(name, 0)
		res := evaluate(t, newPass(objects...), d)
		if res.Done != (name == "kube-ovn-pinger") || res.After != 0 || !res.Done && !strings.Contains(res.Message, "desired=0 updated=0 ready=0") {
			t.Fatal(name, res)
		}
	}
}

func TestImageAndCrashLoopFaultsRecoverIndependently(t *testing.T) {
	for _, reason := range []string{"ErrImagePull", "ImagePullBackOff", "ErrImageNeverPull"} {
		t.Run(reason, func(t *testing.T) {
			d, objs := daemonSet("kube-ovn-cni", 1)
			d.Spec.UpdateStrategy.Type = appsv1.OnDeleteDaemonSetStrategyType
			pod := objs[1].(*corev1.Pod)
			pod.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "registry/init:v1"}}
			pod.Spec.Containers[0].Image = "old"
			pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "init", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: "denied https://user:pass@host/path?token=leak Authorization: Bearer sensitive"}}}}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: d.Name, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}}
			p := newPass(objs...)
			res := evaluate(t, p, d)
			if res.Done || res.Reason != reason || res.After != 0 {
				t.Fatal(res)
			}
			for _, want := range []string{d.Name, pod.Name, pod.Spec.NodeName, "init", "registry/init:v1", "denied", "CrashLoopBackOff"} {
				if !strings.Contains(res.Message, want) {
					t.Fatalf("%s missing from %s", want, res.Message)
				}
			}
			for _, secret := range []string{"user:pass", "leak", "sensitive"} {
				if strings.Contains(res.Message, secret) {
					t.Fatal("credentials exposed")
				}
			}
			pod.Status.InitContainerStatuses = nil
			p.Client = fakeClient(objs...)
			if res := evaluate(t, p, d); res.Reason != "RolloutHung" || component(t, p, d.Name)["hung"] != true {
				t.Fatal(res)
			}
			pod.Status.ContainerStatuses = nil
			p.Client = fakeClient(objs...)
			if res := evaluate(t, p, d); res.Reason != "ManualUpdateRequired" || component(t, p, d.Name)["hung"] != nil {
				t.Fatal(res)
			}
			pod.Spec.Containers[0].Image = d.Spec.Template.Spec.Containers[0].Image
			p.Client = fakeClient(objs...)
			if res := evaluate(t, p, d); !res.Done {
				t.Fatal(res)
			}
		})
	}
}
