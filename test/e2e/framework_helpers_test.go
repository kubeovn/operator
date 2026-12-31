//go:build e2e && kindfixtures

package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestCentralRefreshRolesAfterElection(t *testing.T) {
	g := gomega.NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(operatorv1.AddToScheme(scheme)).To(gomega.Succeed())
	in := &operatorv1.KubeOVNInstallation{}
	in.Name, in.UID = operatorv1.InstallationName, "installation"
	in.Status.Central = &operatorv1.CentralStatus{NorthboundLeader: ptr.To("pod-a"), SouthboundLeader: ptr.To("pod-b")}
	slots := make([]centralE2ESlot, 3)
	live := make([]model.Observation, 3)
	members := make([]*operatorv1.OVNCentralMember, len(slots))
	for i, name := range []string{"pod-a", "pod-b", "pod-c"} {
		slots[i].Pod.Name = name
		member := &slots[i].Member
		member.Name, member.UID = centralE2ESlotName(i), types.UID(name)
		member.Spec.InstallationRef.UID = in.UID
		member.Status.Northbound = &operatorv1.DatabaseStatus{Role: operatorv1.DatabaseRoleFollower}
		member.Status.Southbound = &operatorv1.DatabaseStatus{Role: operatorv1.DatabaseRoleFollower}
		members[i] = member.DeepCopy()
		live[i].NB.Role, live[i].SB.Role = "Follower", "Follower"
	}
	live[0].NB.Role, live[1].SB.Role = "Leader", "Leader"
	check := func() error {
		reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(in, members[0], members[1], members[2]).Build()
		return centralE2ERefreshRoles(t.Context(), reader, slots, live)
	}
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("NB/SB roles")))
	members[0].Status.Northbound.Role = operatorv1.DatabaseRoleLeader
	members[1].Status.Southbound.Role = operatorv1.DatabaseRoleLeader
	in.Status.Central.SouthboundLeader = ptr.To("pod-a")
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("NB/SB leaders")))
	in.Status.Central.SouthboundLeader = ptr.To("pod-b")
	g.Expect(check()).To(gomega.Succeed())
	g.Expect(slots[0].Member.Status.Northbound.Role).To(gomega.Equal(operatorv1.DatabaseRoleLeader))

	live[2].NB.Role = "Leader"
	members[2].Status.Northbound.Role = operatorv1.DatabaseRoleLeader
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("NB/SB leaders")))

	// Both surviving voters must agree with the published election result.
	slots, live = slots[:2], live[:2]
	in.Status.Central.SouthboundLeader = nil
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("published")))
	in.Status.Central.SouthboundLeader = ptr.To("pod-a")
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("NB/SB leaders")))
	in.Status.Central.SouthboundLeader = ptr.To("pod-b")
	members[0].Status.Northbound.Role = operatorv1.DatabaseRoleFollower
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("NB/SB roles")))
	members[0].Status.Northbound.Role = operatorv1.DatabaseRoleLeader
	g.Expect(check()).To(gomega.Succeed())

	slots, live = slots[:1], live[:1]
	in.Status.Central.SouthboundLeader = nil
	g.Expect(check()).To(gomega.MatchError(gomega.ContainSubstring("published")))
	in.Status.Central.SouthboundLeader = ptr.To("pod-a")
	members[0].Status.Southbound.Role = operatorv1.DatabaseRoleLeader
	live[0].SB.Role = "Leader"
	g.Expect(check()).To(gomega.Succeed())
	live[0].Standalone = true
	in.Status.Central = nil
	g.Expect(check()).To(gomega.Succeed())
}

func TestWaitForDefaultServiceAccount(t *testing.T) {
	resource := corev1.Resource("serviceaccounts")
	for _, tc := range []struct {
		name      string
		firstErr  error
		wantCalls int
	}{
		{"pending creation", apierrors.NewNotFound(resource, "default"), 2},
		{"access denied", apierrors.NewForbidden(resource, "default", nil), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			calls := 0
			reader := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Get: func(_ context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
					g.Expect(key).To(gomega.Equal(client.ObjectKey{Namespace: "probe", Name: "default"}))
					g.Expect(obj).To(gomega.BeAssignableToTypeOf(&corev1.ServiceAccount{}))
					calls++
					if calls == 1 {
						return tc.firstErr
					}
					return nil
				},
			}).Build()
			err := waitForDefaultServiceAccount(t.Context(), reader, "probe", time.Millisecond, time.Second)
			g.Expect(calls).To(gomega.Equal(tc.wantCalls))
			if tc.wantCalls == 1 {
				g.Expect(err).To(gomega.MatchError(tc.firstErr))
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
		})
	}
}

func TestChartOperatorReplicas(t *testing.T) {
	g := gomega.NewWithT(t)
	got, err := chartE2EOperatorReplicas(nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(got).To(gomega.Equal(int32(2)))
	for _, value := range []any{1.0, "1"} {
		got, err = chartE2EOperatorReplicas(map[string]any{"replicas": value})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(got).To(gomega.Equal(int32(1)))
	}
	for _, invalid := range []any{nil, true, 0.0, -1.0, 1.5, "01", "2147483648", "two"} {
		_, err := chartE2EOperatorReplicas(map[string]any{"replicas": invalid})
		g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("operator.replicas")), "input %v", invalid)
	}
}

func TestReconcileSemanticNoopWithExplicitControllerReplicas(t *testing.T) {
	g := gomega.NewWithT(t)
	in := &operatorv1.KubeOVNInstallation{}
	in.Spec.Config = &operatorv1.Config{
		Central: &operatorv1.CentralConfig{Replicas: ptr.To[int32](3)},
		Controller: &operatorv1.ControllerConfig{
			Replicas: ptr.To[int32](1), WorkerNum: ptr.To[int32](3),
			GCInterval: ptr.To("360s"), InspectInterval: ptr.To("20s"), OVNTimeout: ptr.To("60s"),
		},
	}
	patch, err := reconcileSemanticNoopControllerPatch(in)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(patch).To(gomega.Equal(map[string]any{"workerNum": nil}))

	in.Spec.Config.Controller.WorkerNum = ptr.To[int32](4)
	in.Spec.Config.Controller.GCInterval = ptr.To("300s")
	in.Spec.Config.Controller.InspectInterval = ptr.To("30s")
	in.Spec.Config.Controller.OVNTimeout = ptr.To("90s")
	patch, err = reconcileSemanticNoopControllerPatch(in)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(patch).To(gomega.BeNil())
}

func TestInstallationReadyRequiresCurrentConditions(t *testing.T) {
	in := &operatorv1.KubeOVNInstallation{}
	in.Generation = 2
	in.Status.ObservedGeneration = ptr.To(in.Generation)
	in.Status.CurrentVersion = ptr.To("v1.18.0")
	in.Status.AppliedRevision = ptr.To[int64](1)
	in.Status.Conditions = []metav1.Condition{
		{Type: "Available", Status: metav1.ConditionTrue, ObservedGeneration: in.Generation},
		{Type: "Progressing", Status: metav1.ConditionFalse, ObservedGeneration: in.Generation},
		{Type: "Degraded", Status: metav1.ConditionFalse, ObservedGeneration: in.Generation},
	}
	if ready, issue := frameworkInstallationReady(in); !ready {
		t.Fatalf("complete installation was rejected: %s", issue)
	}
	for i, cond := range in.Status.Conditions {
		t.Run(cond.Type, func(t *testing.T) {
			missing, unknown, stale := in.DeepCopy(), in.DeepCopy(), in.DeepCopy()
			missing.Status.Conditions = append(missing.Status.Conditions[:i], missing.Status.Conditions[i+1:]...)
			unknown.Status.Conditions[i].Status = metav1.ConditionUnknown
			stale.Status.Conditions[i].ObservedGeneration--
			for reason, current := range map[string]*operatorv1.KubeOVNInstallation{"missing": missing, "unknown": unknown, "stale": stale} {
				if ready, issue := frameworkInstallationReady(current); ready || issue == "" {
					t.Errorf("%s condition returned ready=%t issue=%q", reason, ready, issue)
				}
			}
		})
	}
}

func TestReconciliationReadyRequiresAuthoritativeState(t *testing.T) {
	in := &operatorv1.KubeOVNInstallation{}
	in.Name = operatorv1.InstallationName
	in.UID = "installation-uid"
	in.Generation = 2
	in.Spec.Config = &operatorv1.Config{Namespace: ptr.To("kube-ovn")}
	in.Status.ObservedGeneration = ptr.To(in.Generation)
	in.Status.AppliedRevision = ptr.To[int64](3)
	in.Status.AppliedConfigHash = ptr.To("config-hash")
	in.Status.CurrentVersion = ptr.To("v1.18.0")
	in.Status.Central = &operatorv1.CentralStatus{TopologyRevision: ptr.To[int64](2)}
	binding := frameworkBindingStatus{
		Node: "node-1", NodeUID: "node-uid", Address: "192.0.2.1",
		StoragePath: "/etc/origin/ovn",
		NBCID:       "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid",
	}
	recon := &frameworkReconciliation{
		InstallationUID: string(in.UID),
		Namespace:       "kube-ovn",
		Applied: &frameworkAppliedState{
			Revision: 3, TopologyRevision: 2,
			Config:     map[string]any{"namespace": "kube-ovn"},
			ConfigHash: "config-hash",
			Bundle:     operatorv1.ReleaseBundle{Version: "v1.18.0", OperatorVersion: "v0.1.0"},
			Bindings:   []frameworkBindingStatus{binding},
		},
		Bindings:  []frameworkBindingStatus{binding},
		Inventory: map[string]json.RawMessage{"Deployment/kube-ovn/example": json.RawMessage(`{"uid":"resource-uid"}`)},
	}
	if issue := frameworkReconciliationReadyIssue(in, recon); issue != "" {
		t.Fatalf("complete reconciliation was rejected: %s", issue)
	}

	mutations := map[string]func(*operatorv1.KubeOVNInstallation, *frameworkReconciliation){
		"missing reconciliation": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) { *r = frameworkReconciliation{} },
		"wrong UID":              func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) { r.InstallationUID = "other" },
		"empty namespace":        func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) { r.Namespace = "" },
		"missing applied":        func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) { r.Applied = nil },
		"missing Operator version": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Applied.Bundle.OperatorVersion = ""
		},
		"mismatched component version": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Applied.Bundle.Version = "v1.17.5"
		},
		"empty config": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Applied.Config = nil
		},
		"empty inventory": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Inventory = nil
		},
		"pending": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Pending = json.RawMessage(`{"key":"Deployment/kube-ovn/example","action":"delete"}`)
		},
		"cleanup": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Cleanup = json.RawMessage(`{"entries":[]}`)
		},
		"active slot": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) { r.ActiveSlot = "central-0" },
		"moveRef": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.MoveRef = &frameworkMoveReference{Name: "central-0", UID: "member-uid", Digest: "digest"}
		},
		"topology mismatch": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Bindings[0].Node = "node-2"
		},
		"storage path mismatch": func(_ *operatorv1.KubeOVNInstallation, r *frameworkReconciliation) {
			r.Bindings[0].StoragePath = "/var/lib/ovn"
		},
		"revision mismatch": func(i *operatorv1.KubeOVNInstallation, _ *frameworkReconciliation) {
			i.Status.AppliedRevision = ptr.To[int64](2)
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			currentInstallation := in.DeepCopy()
			currentReconciliation := *recon
			appliedCopy := *recon.Applied
			appliedCopy.Bindings = append([]frameworkBindingStatus(nil), recon.Applied.Bindings...)
			currentReconciliation.Applied = &appliedCopy
			currentReconciliation.Bindings = append([]frameworkBindingStatus(nil), recon.Bindings...)
			mutate(currentInstallation, &currentReconciliation)
			if issue := frameworkReconciliationReadyIssue(currentInstallation, &currentReconciliation); issue == "" {
				t.Fatal("mutated reconciliation was accepted")
			}
		})
	}
}

func useFixtureClient(t *testing.T, objects ...client.Object) {
	t.Helper()
	previous := f
	t.Cleanup(func() { f = previous })
	f = &Framework{Client: fake.NewClientBuilder().WithObjects(objects...).Build()}
}

func TestDeploymentPods(t *testing.T) {
	labels := map[string]string{"app": "operator"}
	meta := func(name string, owners ...metav1.OwnerReference) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "management", UID: types.UID(name), Labels: labels, OwnerReferences: owners}
	}
	deployment := &appsv1.Deployment{
		ObjectMeta: meta("operator"),
		Spec:       appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}},
	}
	deploymentRef := *metav1.NewControllerRef(deployment, appsv1.SchemeGroupVersion.WithKind("Deployment"))
	rs := &appsv1.ReplicaSet{ObjectMeta: meta("owned", deploymentRef)}
	deploymentRef.UID = "previous-deployment"
	oldRS := &appsv1.ReplicaSet{ObjectMeta: meta("old", deploymentRef)}
	rsKind := appsv1.SchemeGroupVersion.WithKind("ReplicaSet")
	rsRef := *metav1.NewControllerRef(rs, rsKind)
	active := &corev1.Pod{ObjectMeta: meta("active", rsRef)}
	terminating := &corev1.Pod{ObjectMeta: meta("terminating", rsRef)}
	terminating.DeletionTimestamp = ptr.To(metav1.Now())
	terminating.Finalizers = []string{"example.com/cleanup"}
	passiveRef := rsRef
	passiveRef.Controller = ptr.To(false)
	staleRef := rsRef
	staleRef.UID = "previous-rs"
	useFixtureClient(t, rs, oldRS, active, terminating,
		&corev1.Pod{ObjectMeta: meta("foreign", *metav1.NewControllerRef(oldRS, rsKind))},
		&corev1.Pod{ObjectMeta: meta("orphan")},
		&corev1.Pod{ObjectMeta: meta("non-controller", passiveRef)},
		&corev1.Pod{ObjectMeta: meta("stale", staleRef)},
	)
	g := gomega.NewWithT(t)
	all, err := deploymentPods(t.Context(), f.Client, deployment)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(all).To(gomega.ConsistOf(gomega.HaveField("Name", active.Name), gomega.HaveField("Name", terminating.Name)))
	current, err := activeDeploymentPods(t.Context(), deployment)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(current).To(gomega.ConsistOf(gomega.HaveField("Name", active.Name)))
}

func TestNetworkPodRetained(t *testing.T) {
	gomega.RegisterTestingT(t)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: "test", UID: "pod"},
		Spec:       corev1.PodSpec{NodeName: "node1"},
		Status:     corev1.PodStatus{PodIPs: []corev1.PodIP{{IP: "10.16.0.2"}, {IP: "fd00::2"}}},
	}
	useFixtureClient(t, pod)
	networkAssertPodRetained(t.Context(), f, pod)
	before := pod.DeepCopy()
	before.Status.PodIPs[1].IP = "fd00::3"
	err := gomega.InterceptGomegaFailure(func() {
		networkAssertPodRetained(t.Context(), f, before)
	})
	if err == nil {
		t.Error("accepted a change to the secondary Pod IP")
	}
}

func TestSmokeServiceBackends(t *testing.T) {
	leader := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "central", UID: "leader", Labels: map[string]string{"role": "nb"}},
		Status:     corev1.PodStatus{PodIP: "10.0.0.1"},
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "ovn-nb", Namespace: "test"},
		Spec:       corev1.ServiceSpec{Selector: leader.Labels, ClusterIP: "10.96.0.1"},
	}
	endpoint := discoveryv1.Endpoint{
		Addresses:  []string{leader.Status.PodIP},
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", UID: leader.UID},
	}
	follower := endpoint.DeepCopy()
	follower.TargetRef.UID = "follower"
	for _, tc := range []struct {
		name      string
		endpoints []discoveryv1.Endpoint
		valid     bool
	}{
		{"leader", []discoveryv1.Endpoint{endpoint}, true},
		{"follower", []discoveryv1.Endpoint{*follower}, false},
		{"duplicate", []discoveryv1.Endpoint{endpoint, endpoint}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useFixtureClient(t, &discoveryv1.EndpointSlice{
				ObjectMeta:  metav1.ObjectMeta{Name: "nb", Namespace: service.Namespace, Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}},
				AddressType: discoveryv1.AddressTypeIPv4,
				Ports:       []discoveryv1.EndpointPort{{Port: ptr.To[int32](6641)}},
				Endpoints:   tc.endpoints,
			})
			err := smokeVerifyServiceBackends(t.Context(), service.Namespace, service, []int32{6641}, map[types.UID]*corev1.Pod{leader.UID: leader})
			if (err == nil) != tc.valid {
				t.Fatalf("backend check returned %v, want valid=%v", err, tc.valid)
			}
		})
	}
}
