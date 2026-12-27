package controller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func helmAdoptionFixture(t *testing.T) *Reconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := apiextv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("installation-a")
	install.SetGeneration(1)
	install.SetFinalizers([]string{model.Finalizer})
	install.Object["spec"] = map[string]any{"adoption": map[string]any{"mode": "Adopt", "releaseName": "network", "releaseNamespace": "store"}}
	var sequence int
	mapper := meta.NewDefaultRESTMapper(nil)
	c := fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithStatusSubresource(install, model.Member()).WithObjects(install).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			sequence++
			obj.SetUID(types.UID(fmt.Sprintf("uid-%d", sequence)))
			switch v := obj.(type) {
			case *apiextv1.CustomResourceDefinition:
				establishTestCRD(mapper, v)
			case *corev1.Service:
				if v.Spec.ClusterIP == "" {
					v.Spec.ClusterIP = fmt.Sprintf("10.96.1.%d", sequence)
				}
			case *appsv1.Deployment, *appsv1.DaemonSet:
				obj.SetGeneration(1)
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	r := New(c, contractBundle(), nil)
	r.db = &installedObservationDB{binding: model.Binding{
		Node: "node-a", Address: "192.0.2.10", StorageID: "source-disk", StoragePath: "/etc/origin/ovn",
		NBCID: "aaaaaaaa-0000-4000-8000-000000000000", NBSID: "00000000-0000-4000-8000-000000000001",
		SBCID: "bbbbbbbb-0000-4000-8000-000000000000", SBSID: "11111111-0000-4000-8000-000000000002",
	}}
	seedHelmAdoptionSource(t, r)

	return r
}

func TestAdoptionReducesCentralWhileClientsAreRollingOut(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	// Keep the release constant to isolate the rollout dependency from OVS version pinning.
	r.bundle.Version = "v1.16.21"
	r.bundle.MinimumAdoptVersion = r.bundle.Version
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
	key := client.ObjectKey{Namespace: "kube-system", Name: "ovn-central"}
	var endpointsPublished bool
	for range 12 {
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		var shared appsv1.Deployment
		if err := r.client.Get(ctx, key, &shared); err != nil {
			t.Fatal(err)
		}
		if *shared.Spec.Replicas == 0 {
			var cni appsv1.DaemonSet
			if err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: "kube-ovn-cni"}, &cni); err != nil {
				t.Fatal(err)
			}
			if !endpointsPublished || cni.Status.NumberReady != 0 {
				t.Fatalf("unexpected reduction: member endpoints=%t, ready CNI Pods=%d", endpointsPublished, cni.Status.NumberReady)
			}
			return
		}
		if endpointsPublished {
			continue
		}
		var svc corev1.Service
		err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: model.CentralName(0)}, &svc)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		// Simulate EndpointSlice reconciliation for the slot Service only.
		var nb, sb discoveryv1.EndpointSlice
		for name, es := range map[string]*discoveryv1.EndpointSlice{"ovn-nb-slice": &nb, "ovn-sb-slice": &sb} {
			if err := r.client.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name}, es); err != nil {
				t.Fatal(err)
			}
		}
		nb.ObjectMeta = metav1.ObjectMeta{
			Name: "member-slice", Namespace: key.Namespace,
			Labels:          map[string]string{discoveryv1.LabelServiceName: svc.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(&svc, corev1.SchemeGroupVersion.WithKind("Service"))},
		}
		nb.Ports = append(nb.Ports, sb.Ports...)
		if err := r.client.Create(ctx, &nb); err != nil {
			t.Fatal(err)
		}
		endpointsPublished = true
	}
	t.Fatal("ready Central did not start migration with an unready CNI DaemonSet")
}

func TestUnsupportedAdoptionSourceStopsBeforeTransfer(t *testing.T) {
	ctx := t.Context()
	r := helmAdoptionFixture(t)
	const sourceVersion = "v1.16.21"
	if r.bundle.MinimumAdoptVersion != "v1.16.23" {
		t.Fatalf("fixture minimum adoption version = %q", r.bundle.MinimumAdoptVersion)
	}
	before := snapshotAdoptionSources(t, r, "kube-system")
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}

	for attempt := range 2 {
		// The same release check must hold for immediate adoption and paused preview.
		if attempt == 1 {
			current := installationFor(t, r.client)
			section(section(current.Object, "spec"), "upgrade")["paused"] = true
			if err := r.client.Update(ctx, current); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("attempt %d: Reconcile() error = %v", attempt+1, err)
		}
		current := installationFor(t, r.client)
		status := current.Object["status"].(map[string]any)
		if phase := str(status, "adoption", "phase"); phase != "PreparingTarget" {
			t.Fatalf("attempt %d: adoption phase = %q, want PreparingTarget", attempt+1, phase)
		}
		if reason := str(status, "adoption", "reason"); reason != "UnsupportedReleaseProfile" {
			t.Fatalf("attempt %d: adoption reason = %q, want UnsupportedReleaseProfile", attempt+1, reason)
		}
		if phase := str(status, "adoption", "configImport", "phase"); phase != "Succeeded" {
			t.Fatalf("attempt %d: config import phase = %q, want Succeeded", attempt+1, phase)
		}
		message := str(status, "adoption", "message")
		for _, want := range []string{"unsupported release profile", `source.version="` + sourceVersion + `"`, `older than minimumAdoptVersion="v1.16.23"`} {
			if !strings.Contains(message, want) {
				t.Fatalf("attempt %d: diagnostic %q lacks %q", attempt+1, message, want)
			}
		}
		checkCondition(t, status, "Degraded", "True", "UnsupportedReleaseProfile")
		checkCondition(t, status, "Upgradeable", "False", "UnsupportedReleaseProfile")
		if str(status, "adoption", "lastCheckpoint") != "" || str(status, "adoption", "planRef", "name") != "" {
			t.Fatalf("attempt %d: rejected source reached checkpoint %q or preview %q", attempt+1,
				str(status, "adoption", "lastCheckpoint"), str(status, "adoption", "planRef", "name"))
		}

		passed := openPass(t, r, current)
		if passed.State.Release != nil || passed.State.ActiveSlot != "" || passed.State.Pending != nil || len(passed.State.Inventory) != 0 {
			t.Fatalf("attempt %d: rejected adoption prepared transfer state: release=%v active=%q pending=%+v inventory=%v",
				attempt+1, passed.State.Release, passed.State.ActiveSlot, passed.State.Pending, passed.State.Inventory)
		}
		for _, key := range []string{"transferStarted", "networkWriteStarted", "metadataTransferDone", "scaleWriteStarted"} {
			if passed.State.Adoption[key] == true {
				t.Fatalf("attempt %d: rejected adoption set %s", attempt+1, key)
			}
		}
		if plans := adoptionPlanCount(t, r); plans != 0 {
			t.Fatalf("attempt %d: published %d preview ConfigMaps for an unsupported source", attempt+1, plans)
		}
		after := snapshotAdoptionSources(t, r, "kube-system")
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("attempt %d: rejected adoption changed source resources or Helm history", attempt+1)
		}
	}

	// Correcting the bundle profile admits the same recorded import on the next
	// pass. The pause keeps the assertion before version pinning and the first
	// network write while still proving that the corrected bundle can be driven.
	r.bundle.MinimumAdoptVersion = sourceVersion
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("corrected bundle Reconcile() error = %v", err)
	}
	corrected := installationFor(t, r.client)
	status := corrected.Object["status"].(map[string]any)
	if phase, reason := str(status, "adoption", "phase"), str(status, "adoption", "reason"); phase != "Paused" || reason != "UpgradePaused" {
		t.Fatalf("corrected bundle adoption phase/reason = %q/%q, want Paused/UpgradePaused", phase, reason)
	}
	if str(status, "adoption", "planRef", "name") == "" {
		t.Fatal("corrected bundle did not publish an adoption preview")
	}
	passed := openPass(t, r, corrected)
	if passed.State.Release != nil || len(passed.State.Inventory) != 0 || passed.State.Adoption["transferStarted"] == true ||
		passed.State.Adoption["networkWriteStarted"] == true {
		t.Fatalf("paused corrected redrive crossed the transfer boundary: release=%v inventory=%v adoption=%v",
			passed.State.Release, passed.State.Inventory, passed.State.Adoption)
	}
	if after := snapshotAdoptionSources(t, r, "kube-system"); !reflect.DeepEqual(before, after) {
		t.Fatal("corrected paused preview changed source resources or Helm history")
	}
	if plans := adoptionPlanCount(t, r); plans != 1 {
		t.Fatalf("preview ConfigMaps after corrected redrive = %d, want 1", plans)
	}
}

type adoptionSourceState struct {
	Deployments []appsv1.Deployment
	Services    []corev1.Service
	Pods        []corev1.Pod
	Helm        corev1.Secret
}

func snapshotAdoptionSources(t *testing.T, r *Reconciler, namespace string) adoptionSourceState {
	t.Helper()
	ctx := t.Context()
	var deployments appsv1.DeploymentList
	if err := r.client.List(ctx, &deployments, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var services corev1.ServiceList
	if err := r.client.List(ctx, &services, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := r.client.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var history corev1.Secret
	if err := r.client.Get(ctx, client.ObjectKey{Namespace: "store", Name: "sh.helm.release.v1.network.v7"}, &history); err != nil {
		t.Fatal(err)
	}
	return adoptionSourceState{
		Deployments: deployments.Items,
		Services:    services.Items,
		Pods:        pods.Items,
		Helm:        history,
	}
}

func adoptionPlanCount(t *testing.T, r *Reconciler) int {
	t.Helper()
	plans := &corev1.ConfigMapList{}
	if err := r.client.List(t.Context(), plans, client.MatchingLabels{"operator.kubeovn.io/adoption-plan": "true"}); err != nil {
		t.Fatal(err)
	}
	return len(plans.Items)
}

func seedHelmAdoptionSource(t *testing.T, r *Reconciler) {
	t.Helper()
	const (
		namespace   = "kube-system"
		storageNS   = "store"
		sourceImage = "mirror.example/acp/kube-ovn:v1.16.21"
		storagePath = "/etc/origin/ovn"
		address     = "192.0.2.10"
		digest      = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	ctx := t.Context()
	create := func(obj client.Object) {
		t.Helper()
		if err := r.client.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"kubernetes.io/hostname": "node-a"}},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: address}},
			NodeInfo:  corev1.NodeSystemInfo{Architecture: "amd64"},
		},
	}
	create(node)

	labels := map[string]string{"app": "ovn-central"}
	one := int32(1)
	podSpec := corev1.PodSpec{
		HostNetwork: true,
		Volumes: []corev1.Volume{{
			Name:         "host-config-ovn",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: storagePath}},
		}},
		Containers: []corev1.Container{{
			Name: "ovn-central", Image: sourceImage, ImagePullPolicy: corev1.PullIfNotPresent,
			Env:          []corev1.EnvVar{{Name: "NODE_IPS", Value: address}, {Name: "ENABLE_SSL", Value: "false"}},
			VolumeMounts: []corev1.VolumeMount{{Name: "host-config-ovn", MountPath: "/etc/ovn"}},
		}},
	}
	deployment := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central", Namespace: namespace, Generation: 1,
			Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
			Annotations: map[string]string{"meta.helm.sh/release-name": "network", "meta.helm.sh/release-namespace": storageNS},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: podSpec},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
	}
	create(deployment)

	replicaSet := &appsv1.ReplicaSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central-rs", Namespace: namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(deployment, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		},
	}
	create(replicaSet)

	ready := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-central-0", Namespace: namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(replicaSet, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))},
		},
		Spec: *podSpec.DeepCopy(),
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: address, PodIPs: []corev1.PodIP{{IP: address}},
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "ovn-central", ImageID: "docker-pullable://mirror.example/acp/kube-ovn@" + digest}},
		},
	}
	pod.Spec.NodeName = node.Name
	create(pod)

	manifestObjects := []client.Object{deployment}
	protocol := corev1.ProtocolTCP
	for _, svc := range []struct {
		name string
		ip   string
		port int32
	}{{"ovn-nb", "10.96.0.9", 6641}, {"ovn-sb", "10.96.0.10", 6642}} {
		service := &corev1.Service{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: metav1.ObjectMeta{
				Name: svc.name, Namespace: namespace,
				Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
				Annotations: map[string]string{"meta.helm.sh/release-name": "network", "meta.helm.sh/release-namespace": storageNS},
			},
			Spec: corev1.ServiceSpec{
				ClusterIP: svc.ip, Selector: labels,
				Ports: []corev1.ServicePort{{Name: svc.name, Port: svc.port, Protocol: corev1.ProtocolTCP}},
			},
		}
		create(service)
		endpointSlice := &discoveryv1.EndpointSlice{
			TypeMeta: metav1.TypeMeta{APIVersion: discoveryv1.SchemeGroupVersion.String(), Kind: "EndpointSlice"},
			ObjectMeta: metav1.ObjectMeta{
				Name: svc.name + "-slice", Namespace: namespace,
				Labels:          map[string]string{discoveryv1.LabelServiceName: svc.name},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service"))},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Ports:       []discoveryv1.EndpointPort{{Name: &svc.name, Port: &svc.port, Protocol: &protocol}},
			Endpoints: []discoveryv1.Endpoint{{
				Addresses: []string{address}, Conditions: discoveryv1.EndpointConditions{Ready: &ready},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: pod.Name, Namespace: namespace, UID: pod.UID},
			}},
		}
		create(endpointSlice)
		manifestObjects = append(manifestObjects, service)
	}

	release := map[string]any{
		"name": "network", "namespace": storageNS, "version": int64(7), "manifest": helmManifest(t, manifestObjects...),
		"info": map[string]any{"status": "deployed"},
		"chart": map[string]any{
			"metadata": map[string]any{"name": "cpaas-kube-ovn", "version": "v4.5.9", "appVersion": "v1.16.21"},
			"values": map[string]any{
				"namespace": namespace, "OVN_CENTRAL_MODE": "cluster", "MASTER_NODES": address,
				"networking": map[string]any{"NET_STACK": "ipv4"},
				"ipv4": map[string]any{
					"POD_CIDR": "10.24.0.0/16", "POD_GATEWAY": "10.24.0.1",
					"SVC_CIDR": "10.96.0.0/12", "JOIN_CIDR": "100.64.0.0/16",
				},
			},
		},
		"config": map[string]any{},
	}
	history := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sh.helm.release.v1.network.v7", Namespace: storageNS,
			Labels: map[string]string{"owner": "helm", "name": "network", "status": "deployed", "version": "7"},
		},
		Type: "helm.sh/release.v1",
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString([]byte(jsonText(t, release))))},
	}
	create(history)
}

func helmManifest(t *testing.T, objects ...client.Object) string {
	t.Helper()
	converter := runtime.DefaultUnstructuredConverter
	documents := make([]string, 0, len(objects))
	for _, object := range objects {
		raw, err := converter.ToUnstructured(object)
		if err != nil {
			t.Fatal(err)
		}
		switch object.(type) {
		case *appsv1.Deployment:
			raw["apiVersion"], raw["kind"] = "apps/v1", "Deployment"
		case *corev1.Service:
			raw["apiVersion"], raw["kind"] = "v1", "Service"
		default:
			t.Fatalf("unexpected manifest object %T", object)
		}
		delete(raw, "status")
		metadata, ok := raw["metadata"].(map[string]any)
		if !ok {
			t.Fatalf("manifest object %T has no metadata map", object)
		}
		for _, key := range []string{"uid", "resourceVersion", "generation", "creationTimestamp", "managedFields", "ownerReferences"} {
			delete(metadata, key)
		}
		documents = append(documents, jsonText(t, raw))
	}
	return strings.Join(documents, "\n---\n")
}

func jsonText(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
