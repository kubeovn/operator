package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	testNamespace        = "kube-system"
	testInstallationUID  = types.UID("installation-uid")
	testReleaseName      = "kube-ovn"
	testReleaseNamespace = "kube-system"
	testSourceVersion    = "v1.15.0"
	testTargetVersion    = "v1.16.0"
	testTemplateRevision = "r2"
)

var (
	testSourceImageDigest = "sha256:" + strings.Repeat("1", 64)
	testTargetImageDigest = "sha256:" + strings.Repeat("2", 64)
)

func stubAdoptionFunctions(t *testing.T) {
	t.Helper()
	oldImport, oldResolve, oldRender := importRelease, resolveConfig, renderCentral
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return nil, errors.New("unexpected Helm import")
	}
	resolveConfig = func(raw map[string]any) (map[string]any, error) {
		out := deepCopyMap(raw)
		if out == nil {
			out = map[string]any{}
		}
		if mapString(out, "namespace") == "" {
			out["namespace"] = testNamespace
		}
		return out, nil
	}
	renderCentral = testRenderCentral
	t.Cleanup(func() {
		importRelease, resolveConfig, renderCentral = oldImport, oldResolve, oldRender
	})
}

func testRenderCentral(input model.RenderInput, slot int, replicas int32) (*appsv1.Deployment, error) {
	configHash, err := canonicalHash(input.Config)
	if err != nil {
		return nil, err
	}
	marker := input.Bundle.Version + "|" + input.Bundle.TemplateRevision + "|" + configHash
	selectorLabels := map[string]string{
		"app":                     "ovn-central",
		model.SlotLabel:           model.SlotName(slot),
		"kubeovn.io/central-role": "dedicated",
	}
	image := input.Images["kubeovn"]
	if image == "" {
		image = "registry.example/kube-ovn:" + input.Bundle.Version
	}
	desiredReplicas := replicas
	binding := input.Bindings[slot]
	return &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       input.Namespace,
			Name:            model.CentralName(slot),
			Labels:          selectorLabels,
			OwnerReferences: []metav1.OwnerReference{model.Owner(input.UID)},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &desiredReplicas,
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      selectorLabels,
					Annotations: map[string]string{"test.template": marker},
				},
				Spec: corev1.PodSpec{
					NodeName: binding.Node,
					Volumes: []corev1.Volume{{
						Name:         "database",
						VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: binding.StoragePath}},
					}},
					Containers: []corev1.Container{{Name: "central", Image: image}},
				},
			},
		},
	}, nil
}

type fakeAdoptionWriter struct {
	t                  *testing.T
	client             client.Client
	state              *model.State
	saveCount          int
	checkCount         int
	ensureCalls        []string
	changedEnsureCalls []string
	deleteCalls        []string
	checkErr           error
	lastSaved          []byte
	afterEnsureHook    func(client.Object, bool)
}

func (w *fakeAdoptionWriter) Save(context.Context) error {
	data, err := json.Marshal(w.state)
	if err != nil {
		return fmt.Errorf("marshal journal: %w", err)
	}
	w.lastSaved = data
	w.saveCount++
	return nil
}

func (w *fakeAdoptionWriter) Check(context.Context) error {
	w.checkCount++
	return w.checkErr
}

func (w *fakeAdoptionWriter) Ensure(ctx context.Context, obj client.Object) (bool, error) {
	deployment, ok := obj.(*appsv1.Deployment)
	if !ok {
		return false, fmt.Errorf("unexpected Ensure object %T", obj)
	}
	w.ensureCalls = append(w.ensureCalls, deployment.Name)
	key := model.Key("Deployment", deployment.Namespace, deployment.Name)
	live := &appsv1.Deployment{}
	err := w.client.Get(ctx, client.ObjectKeyFromObject(deployment), live)
	if apierrors.IsNotFound(err) {
		created := deployment.DeepCopy()
		if created.UID == "" {
			created.UID = types.UID("deployment-" + created.Name)
		}
		if created.Generation == 0 {
			created.Generation = 1
		}
		created.Status = appsv1.DeploymentStatus{ObservedGeneration: created.Generation - 1}
		if err := w.client.Create(ctx, created); err != nil {
			return false, err
		}
		w.changedEnsureCalls = append(w.changedEnsureCalls, created.Name)
		w.recordInventory(key, created)
		if w.afterEnsureHook != nil {
			w.afterEnsureHook(created, true)
		}
		return true, nil
	}
	if err != nil {
		return false, err
	}
	changed := !reflect.DeepEqual(live.Spec, deployment.Spec) ||
		!reflect.DeepEqual(live.Labels, deployment.Labels) ||
		!reflect.DeepEqual(live.OwnerReferences, deployment.OwnerReferences)
	if changed {
		live.Spec = *deployment.Spec.DeepCopy()
		live.Labels = cloneStringMap(deployment.Labels)
		live.OwnerReferences = append([]metav1.OwnerReference(nil), deployment.OwnerReferences...)
		live.Generation++
		live.Status = appsv1.DeploymentStatus{ObservedGeneration: live.Generation - 1}
		if err := w.client.Update(ctx, live); err != nil {
			return false, err
		}
		w.changedEnsureCalls = append(w.changedEnsureCalls, live.Name)
	}
	w.recordInventory(key, live)
	if w.afterEnsureHook != nil {
		w.afterEnsureHook(live, changed)
	}
	return changed, nil
}

func (w *fakeAdoptionWriter) recordInventory(key string, deployment *appsv1.Deployment) {
	w.state.Inventory[key] = model.Entry{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Namespace:  deployment.Namespace,
		Name:       deployment.Name,
		UID:        deployment.UID,
	}
}

func (w *fakeAdoptionWriter) Delete(ctx context.Context, entry model.Entry) (bool, error) {
	w.deleteCalls = append(w.deleteCalls, entry.Name)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.FromAPIVersionAndKind(entry.APIVersion, entry.Kind))
	obj.SetNamespace(entry.Namespace)
	obj.SetName(entry.Name)
	if err := w.client.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if entry.UID != "" && obj.GetUID() != entry.UID {
		return false, fmt.Errorf("delete UID mismatch for %s: %s != %s", entry.Name, obj.GetUID(), entry.UID)
	}
	if err := w.client.Delete(ctx, obj); err != nil {
		return false, err
	}
	delete(w.state.Inventory, model.Key(entry.Kind, entry.Namespace, entry.Name))
	return true, nil
}

func cloneStringMap(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	out := make(map[string]string, len(source))
	for key, value := range source {
		out[key] = value
	}
	return out
}

type fakeDatabase struct {
	observe func(context.Context, *corev1.Pod, string) (model.Observation, error)
	inspect func(context.Context, string, model.Binding) (model.Host, error)
	removed []string
}

func (d *fakeDatabase) Observe(ctx context.Context, pod *corev1.Pod, serviceIP string) (model.Observation, error) {
	if d.observe != nil {
		return d.observe(ctx, pod, serviceIP)
	}
	return model.Observation{}, errors.New("unexpected database observation")
}

func (d *fakeDatabase) Inspect(ctx context.Context, namespace string, binding model.Binding) (model.Host, error) {
	if d.inspect != nil {
		return d.inspect(ctx, namespace, binding)
	}
	return model.Host{StorageID: binding.StorageID, Clean: true, Idle: true}, nil
}

func (d *fakeDatabase) Remove(_ context.Context, _ *corev1.Pod, database, cid, sid string) error {
	d.removed = append(d.removed, database+":"+cid+":"+sid)
	return nil
}

type adoptionFixture struct {
	t            *testing.T
	scheme       *runtime.Scheme
	client       client.Client
	writer       *fakeAdoptionWriter
	db           *fakeDatabase
	pass         *model.Pass
	installation *unstructured.Unstructured
	bindings     []model.Binding
	nodes        map[string]*corev1.Node
	services     map[int]*corev1.Service
	shared       *appsv1.Deployment
	sharedRS     *appsv1.ReplicaSet
	sourcePods   map[int]*corev1.Pod
	configMap    *corev1.ConfigMap
	observeHook  func(slot int, observation *model.Observation)
	hostHook     func(binding model.Binding) model.Host
	bundle       model.Bundle
	resolved     map[string]any
}

func newAdoptionFixture(t *testing.T, voters int) *adoptionFixture {
	t.Helper()
	bindings := testBindings(voters)
	resolved := map[string]any{
		"namespace": testNamespace,
		"image": map[string]any{
			"registry":     "registry.example",
			"repositories": map[string]any{"kubeovn": "kube-ovn", "natGw": "vpc-nat-gateway"},
		},
		"central": map[string]any{
			"replicas": int64(voters),
		},
		"networking": map[string]any{
			"pods": map[string]any{"cidr": map[string]any{"v4": "10.16.0.0/16"}},
		},
	}
	bundle := model.Bundle{
		OperatorVersion:  "v0.1.0",
		Version:          testTargetVersion,
		TemplateRevision: testTemplateRevision,
		ProfileID:        "test-profile",
		Digests: map[string]string{
			"kubeovn": testTargetImageDigest,
			"natGw":   "sha256:" + strings.Repeat("3", 64),
			"dpdk":    "sha256:" + strings.Repeat("4", 64),
		},
		Architectures: []string{"amd64"},
		AdoptFrom:     []string{testSourceVersion, testTargetVersion},
	}

	installation := model.Installation()
	installation.SetName(model.Name)
	installation.SetNamespace("")
	installation.SetUID(testInstallationUID)
	installation.SetGeneration(1)
	installation.SetResourceVersion("1")
	installation.Object["spec"] = map[string]any{
		"managementState": "Managed",
		"adoption": map[string]any{
			"mode":             "Adopt",
			"releaseName":      testReleaseName,
			"releaseNamespace": testReleaseNamespace,
		},
	}
	installation.Object["status"] = map[string]any{}

	objects := []client.Object{installation.DeepCopy()}
	nodes := map[string]*corev1.Node{}
	for i, binding := range bindings {
		node := &corev1.Node{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
			ObjectMeta: metav1.ObjectMeta{Name: binding.Node, UID: binding.NodeUID, ResourceVersion: "1", Generation: 1},
			Status: corev1.NodeStatus{
				NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64"},
				Addresses: []corev1.NodeAddress{
					{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("192.0.2.%d", 100+i)},
				},
			},
		}
		nodes[binding.Node] = node
		objects = append(objects, node)
	}

	shared := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            sharedDeploymentName,
			UID:             "shared-deployment-uid",
			ResourceVersion: "1",
			Generation:      1,
			Annotations: map[string]string{
				helmReleaseNameAnnotation:      testReleaseName,
				helmReleaseNamespaceAnnotation: testReleaseNamespace,
			},
			Labels: map[string]string{managedByLabel: "Helm"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: int32Pointer(int32(voters)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ovn-central"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ovn-central"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "central", Image: "registry.example/kube-ovn:" + testSourceVersion}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: int32(voters), ReadyReplicas: int32(voters), AvailableReplicas: int32(voters), ObservedGeneration: 1},
	}
	objects = append(objects, shared.DeepCopy())

	sharedRS := &appsv1.ReplicaSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            "ovn-central-abc",
			UID:             "shared-replicaset-uid",
			ResourceVersion: "1",
			Generation:      1,
			OwnerReferences: []metav1.OwnerReference{controllerReferenceFor("Deployment", sharedDeploymentName, shared.UID, "apps/v1")},
		},
		Spec:   appsv1.ReplicaSetSpec{Replicas: int32Pointer(int32(voters)), Selector: shared.Spec.Selector},
		Status: appsv1.ReplicaSetStatus{Replicas: int32(voters), ReadyReplicas: int32(voters), AvailableReplicas: int32(voters), ObservedGeneration: 1},
	}
	objects = append(objects, sharedRS.DeepCopy())

	sourcePods := map[int]*corev1.Pod{}
	for i, binding := range bindings {
		pod := testPod(fmt.Sprintf("ovn-central-abc-%c", 'a'+i), types.UID("source-pod-"+model.SlotName(i)), binding, sharedRS.UID, "ovn-central-abc", true)
		pod.Annotations = map[string]string{"ovn.kubernetes.io/source": "helm"}
		sourcePods[i] = pod
		objects = append(objects, pod.DeepCopy())
	}

	services := map[int]*corev1.Service{}
	for i := range bindings {
		service := &corev1.Service{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       testNamespace,
				Name:            model.CentralName(i),
				UID:             types.UID(fmt.Sprintf("service-uid-%d", i)),
				ResourceVersion: "1",
				Annotations: map[string]string{
					helmReleaseNameAnnotation:      testReleaseName,
					helmReleaseNamespaceAnnotation: testReleaseNamespace,
				},
				Labels: map[string]string{managedByLabel: "Helm"},
			},
			Spec: corev1.ServiceSpec{
				ClusterIP: fmt.Sprintf("10.96.0.%d", 11+i),
				Selector: map[string]string{
					"app":           "ovn-central",
					model.SlotLabel: model.SlotName(i),
				},
				Ports: []corev1.ServicePort{
					{Name: "north", Protocol: corev1.ProtocolTCP, Port: 6641},
					{Name: "south", Protocol: corev1.ProtocolTCP, Port: 6642},
				},
			},
		}
		services[i] = service
		objects = append(objects, service.DeepCopy())
	}

	configMap := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            "ovn-config",
			UID:             "configmap-uid",
			ResourceVersion: "1",
			Annotations: map[string]string{
				helmReleaseNameAnnotation:      testReleaseName,
				helmReleaseNamespaceAnnotation: testReleaseNamespace,
			},
			Labels: map[string]string{managedByLabel: "Helm"},
		},
		Data: map[string]string{"mode": "helm"},
	}
	objects = append(objects, configMap.DeepCopy())

	scheme := newAdoptionScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID(types.UID("created-" + obj.GetName()))
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()

	state := model.NewState(testInstallationUID)
	db := &fakeDatabase{}
	writer := &fakeAdoptionWriter{t: t, client: c, state: state}
	serviceIPs := make([]string, voters)
	for i := range serviceIPs {
		serviceIPs[i] = fmt.Sprintf("10.96.0.%d", 11+i)
	}
	p := &model.Pass{
		RenderInput: model.RenderInput{
			Config:     nil,
			Namespace:  testNamespace,
			UID:        testInstallationUID,
			Bundle:     bundle,
			Bindings:   cloneBindings(bindings),
			ServiceIPs: serviceIPs,
			Images:     map[string]string{"kubeovn": "registry.example/kube-ovn:" + testTargetVersion},
		},
		Client:       c,
		Writer:       writer,
		DB:           db,
		Installation: installation.DeepCopy(),
		Status:       map[string]any{},
		Now:          time.Unix(1700000000, 0).UTC(),
		Managed:      true,
	}
	p.State = state

	f := &adoptionFixture{
		t:            t,
		scheme:       scheme,
		client:       c,
		writer:       writer,
		db:           db,
		pass:         p,
		installation: installation,
		bindings:     bindings,
		nodes:        nodes,
		services:     services,
		shared:       shared,
		sharedRS:     sharedRS,
		sourcePods:   sourcePods,
		configMap:    configMap,
		bundle:       bundle,
		resolved:     resolved,
	}
	db.observe = func(_ context.Context, pod *corev1.Pod, _ string) (model.Observation, error) {
		return f.observationForPod(pod), nil
	}
	db.inspect = func(_ context.Context, _ string, binding model.Binding) (model.Host, error) {
		if f.hostHook != nil {
			return f.hostHook(binding), nil
		}
		return model.Host{StorageID: binding.StorageID, Clean: true, Idle: true}, nil
	}
	f.refresh()
	return f
}

func newAdoptionScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core types: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add apps types: %v", err)
	}
	scheme.AddKnownTypeWithName(schema.GroupVersionKind{Group: model.Group, Version: "v1alpha1", Kind: "KubeOVNInstallation"}, &unstructured.Unstructured{})
	return scheme
}

func controllerReferenceFor(kind, name string, uid types.UID, apiVersion string) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid, Controller: &controller}
}

func int32Pointer(value int32) *int32 { return &value }

func testBindings(voters int) []model.Binding {
	nodes := []string{"node-a", "node-b", "node-c"}
	addresses := []string{"192.0.2.11", "192.0.2.12", "192.0.2.13"}
	out := make([]model.Binding, voters)
	for i := range out {
		out[i] = model.Binding{
			Node:        nodes[i],
			NodeUID:     types.UID("node-uid-" + nodes[i]),
			Address:     addresses[i],
			StorageID:   "storage-" + nodes[i],
			StoragePath: "/var/lib/ovn/" + nodes[i],
			NBCID:       fmt.Sprintf("nb-cid-%d", i),
			NBSID:       fmt.Sprintf("nb-sid-%d", i),
			SBCID:       fmt.Sprintf("sb-cid-%d", i),
			SBSID:       fmt.Sprintf("sb-sid-%d", i),
			StartupIPs:  append([]string(nil), addresses[:voters]...),
			Mode:        "restart",
		}
	}
	return out
}

func testPod(name string, uid types.UID, binding model.Binding, rsUID types.UID, rsName string, bound bool) *corev1.Pod {
	labels := map[string]string{"app": "ovn-central"}
	if bound {
		labels[model.SlotLabel] = slotForNode(binding.Node)
	}
	ready := corev1.ConditionTrue
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       testNamespace,
			Name:            name,
			UID:             uid,
			ResourceVersion: "1",
			Labels:          labels,
			OwnerReferences: []metav1.OwnerReference{controllerReferenceFor("ReplicaSet", rsName, rsUID, "apps/v1")},
		},
		Spec: corev1.PodSpec{
			NodeName: binding.Node,
			Volumes: []corev1.Volume{{
				Name:         "database",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: binding.StoragePath}},
			}},
			Containers: []corev1.Container{{Name: "central", Image: "registry.example/kube-ovn:" + testSourceVersion}},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIP:  binding.Address,
			PodIPs: []corev1.PodIP{{IP: binding.Address}},
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodReady, Status: ready,
			}},
		},
	}
}

func slotForNode(node string) string {
	switch node {
	case "node-a":
		return "central-0"
	case "node-b":
		return "central-1"
	case "node-c":
		return "central-2"
	default:
		return ""
	}
}

func (f *adoptionFixture) observationForPod(pod *corev1.Pod) model.Observation {
	if pod == nil {
		return model.Observation{}
	}
	slot := -1
	for i, binding := range f.bindings {
		if pod.Spec.NodeName == binding.Node {
			slot = i
			break
		}
	}
	if slot < 0 {
		return model.Observation{PodUID: pod.UID}
	}
	binding := f.bindings[slot]
	members := make(map[string]string, len(f.bindings))
	for _, candidate := range f.bindings {
		members[candidate.NBSID] = candidate.Address
		members[candidate.SBSID] = candidate.Address
	}
	role := "Follower"
	if slot == 0 {
		role = "Leader"
	}
	observation := model.Observation{
		PodUID:    pod.UID,
		Ready:     podReady(pod),
		Endpoints: pod.Labels[model.SlotLabel] == model.SlotName(slot),
		Clients:   true,
		Synced:    true,
		StorageID: binding.StorageID,
		NB: model.Database{
			CID: binding.NBCID, SID: binding.NBSID, Role: role,
			Connected: true, CaughtUp: true, Members: members,
		},
		SB: model.Database{
			CID: binding.SBCID, SID: binding.SBSID, Role: role,
			Connected: true, CaughtUp: true, Members: members,
		},
	}
	if f.observeHook != nil {
		f.observeHook(slot, &observation)
	}
	return observation
}

func (f *adoptionFixture) refresh() {
	f.t.Helper()
	pods := &corev1.PodList{}
	if err := f.client.List(context.Background(), pods, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list Pods: %v", err)
	}
	deployments := &appsv1.DeploymentList{}
	if err := f.client.List(context.Background(), deployments, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list Deployments: %v", err)
	}
	byName := make(map[string]*appsv1.Deployment, len(deployments.Items))
	for i := range deployments.Items {
		byName[deployments.Items[i].Name] = &deployments.Items[i]
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := f.client.List(context.Background(), replicaSets, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list ReplicaSets: %v", err)
	}
	rsByUID := make(map[types.UID]*appsv1.ReplicaSet, len(replicaSets.Items))
	for i := range replicaSets.Items {
		rsByUID[replicaSets.Items[i].UID] = &replicaSets.Items[i]
	}
	rsByDeployment := map[types.UID]*appsv1.ReplicaSet{}
	for i := range replicaSets.Items {
		owner := controllerReference(replicaSets.Items[i].OwnerReferences)
		if owner != nil && owner.Kind == "Deployment" {
			rsByDeployment[owner.UID] = &replicaSets.Items[i]
		}
	}
	shared := byName[sharedDeploymentName]
	f.pass.Pods = map[int]*corev1.Pod{}
	f.pass.Observations = map[int]model.Observation{}
	for slot, binding := range f.bindings {
		var selected *corev1.Pod
		if deployment := byName[model.CentralName(slot)]; deployment != nil && deployment.Spec.Replicas != nil && *deployment.Spec.Replicas > 0 {
			if rs := rsByDeployment[deployment.UID]; rs != nil {
				for i := range pods.Items {
					pod := &pods.Items[i]
					owner := controllerReference(pod.OwnerReferences)
					if owner != nil && rsByUID[owner.UID] == rs && pod.DeletionTimestamp == nil {
						selected = pod
						break
					}
				}
			}
		}
		if selected == nil && shared != nil {
			for i := range pods.Items {
				pod := &pods.Items[i]
				if pod.Spec.NodeName != binding.Node || pod.DeletionTimestamp != nil {
					continue
				}
				owner := controllerReference(pod.OwnerReferences)
				if owner == nil || owner.Kind != "ReplicaSet" {
					continue
				}
				rs := rsByUID[owner.UID]
				if rs == nil {
					continue
				}
				deployment := controllerReference(rs.OwnerReferences)
				if deployment != nil && deployment.UID == shared.UID {
					selected = pod
					break
				}
			}
		}
		if selected != nil {
			f.pass.Pods[slot] = selected.DeepCopy()
			f.pass.Observations[slot] = f.observationForPod(selected)
		}
	}
}

// settle simulates kube-controller-manager and kubelet after an Operator
// mutation: Deployment status, ReplicaSet replacement, Pod creation/deletion
// and the source scale-down chosen by Kubernetes.
func (f *adoptionFixture) settle() {
	f.t.Helper()
	ctx := context.Background()
	deployments := &appsv1.DeploymentList{}
	if err := f.client.List(ctx, deployments, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list Deployments: %v", err)
	}
	deploymentByName := map[string]*appsv1.Deployment{}
	for i := range deployments.Items {
		deploymentByName[deployments.Items[i].Name] = &deployments.Items[i]
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := f.client.List(ctx, replicaSets, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list ReplicaSets: %v", err)
	}
	rsByName := map[string]*appsv1.ReplicaSet{}
	for i := range replicaSets.Items {
		rsByName[replicaSets.Items[i].Name] = &replicaSets.Items[i]
	}
	pods := &corev1.PodList{}
	if err := f.client.List(ctx, pods, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list Pods: %v", err)
	}

	if shared := deploymentByName[sharedDeploymentName]; shared != nil {
		target := int32(0)
		if shared.Spec.Replicas != nil {
			target = *shared.Spec.Replicas
		}
		if err := f.client.Update(ctx, shared); err != nil {
			f.t.Fatalf("settle shared Deployment: %v", err)
		}
		shared.Status.Replicas = target
		shared.Status.ReadyReplicas = target
		shared.Status.AvailableReplicas = target
		shared.Status.ObservedGeneration = shared.Generation
		if err := f.client.Status().Update(ctx, shared); err != nil {
			f.t.Fatalf("settle shared Deployment status: %v", err)
		}
		if rs := rsByName["ovn-central-abc"]; rs != nil {
			rs.Spec.Replicas = int32Pointer(target)
			if err := f.client.Update(ctx, rs); err != nil {
				f.t.Fatalf("settle shared ReplicaSet: %v", err)
			}
			rs.Status.Replicas = target
			rs.Status.ReadyReplicas = target
			rs.Status.AvailableReplicas = target
			rs.Status.ObservedGeneration = rs.Generation
			if err := f.client.Status().Update(ctx, rs); err != nil {
				f.t.Fatalf("settle shared ReplicaSet status: %v", err)
			}
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			owner := controllerReference(pod.OwnerReferences)
			if owner == nil || owner.UID != f.sharedRS.UID {
				continue
			}
			slot := -1
			for idx, binding := range f.bindings {
				if binding.Node == pod.Spec.NodeName {
					slot = idx
					break
				}
			}
			if slot >= int(target) {
				if err := f.client.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
					f.t.Fatalf("delete departing source Pod %s: %v", pod.Name, err)
				}
			}
		}
	} else {
		if rs := rsByName["ovn-central-abc"]; rs != nil {
			_ = f.client.Delete(ctx, rs)
		}
		for i := range pods.Items {
			owner := controllerReference(pods.Items[i].OwnerReferences)
			if owner != nil && owner.UID == f.sharedRS.UID {
				_ = f.client.Delete(ctx, &pods.Items[i])
			}
		}
	}

	for slot, binding := range f.bindings {
		dep := deploymentByName[model.CentralName(slot)]
		if dep == nil {
			continue
		}
		rsName := dep.Name + "-rs"
		rs := rsByName[rsName]
		ownerUID := dep.UID
		if rs == nil || controllerReference(rs.OwnerReferences) == nil || controllerReference(rs.OwnerReferences).UID != ownerUID {
			if rs != nil {
				_ = f.client.Delete(ctx, rs)
			}
			rs = &appsv1.ReplicaSet{
				TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "ReplicaSet"},
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       testNamespace,
					Name:            rsName,
					UID:             types.UID("rs-" + dep.Name + "-" + string(dep.UID)),
					Generation:      1,
					OwnerReferences: []metav1.OwnerReference{controllerReferenceFor("Deployment", dep.Name, dep.UID, "apps/v1")},
				},
				Spec: appsv1.ReplicaSetSpec{Replicas: dep.Spec.Replicas, Selector: dep.Spec.Selector},
			}
			if err := f.client.Create(ctx, rs); err != nil {
				f.t.Fatalf("create ReplicaSet for %s: %v", dep.Name, err)
			}
		}
		desired := deploymentReplicaCount(dep)
		var dedicatedPod *corev1.Pod
		for i := range pods.Items {
			pod := &pods.Items[i]
			owner := controllerReference(pod.OwnerReferences)
			if owner != nil && owner.UID == rs.UID {
				dedicatedPod = pod
				break
			}
		}
		if desired == 0 {
			if dedicatedPod != nil {
				if err := f.client.Delete(ctx, dedicatedPod); err != nil && !apierrors.IsNotFound(err) {
					f.t.Fatalf("delete stopped dedicated Pod: %v", err)
				}
			}
			rs.Spec.Replicas = int32Pointer(0)
			if err := f.client.Update(ctx, rs); err != nil {
				f.t.Fatalf("scale dedicated ReplicaSet to zero: %v", err)
			}
			rs.Status = appsv1.ReplicaSetStatus{ObservedGeneration: rs.Generation}
			if err := f.client.Status().Update(ctx, rs); err != nil {
				f.t.Fatalf("settle zero dedicated ReplicaSet status: %v", err)
			}
			dep.Status = appsv1.DeploymentStatus{ObservedGeneration: dep.Generation}
			if err := f.client.Status().Update(ctx, dep); err != nil {
				f.t.Fatalf("settle zero dedicated Deployment: %v", err)
			}
			continue
		}
		marker := dep.Spec.Template.Annotations["test.template"]
		if dedicatedPod == nil || dedicatedPod.Annotations["test.template"] != marker {
			if dedicatedPod != nil {
				if err := f.client.Delete(ctx, dedicatedPod); err != nil && !apierrors.IsNotFound(err) {
					f.t.Fatalf("replace dedicated Pod: %v", err)
				}
			}
			pod := testPod(dep.Name+"-pod", types.UID(fmt.Sprintf("%s-pod-%d", dep.Name, dep.Generation)), binding, rs.UID, rsName, true)
			pod.Labels = cloneStringMap(dep.Spec.Template.Labels)
			pod.Spec = *dep.Spec.Template.Spec.DeepCopy()
			pod.Annotations = cloneStringMap(dep.Spec.Template.Annotations)
			pod.Status.PodIP = binding.Address
			pod.Status.PodIPs = []corev1.PodIP{{IP: binding.Address}}
			pod.Status.Phase = corev1.PodRunning
			pod.ResourceVersion = ""
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			if err := f.client.Create(ctx, pod); err != nil {
				f.t.Fatalf("create dedicated Pod for %s: %v", dep.Name, err)
			}
		}
		rs.Spec.Replicas = int32Pointer(desired)
		if err := f.client.Update(ctx, rs); err != nil {
			f.t.Fatalf("settle dedicated ReplicaSet spec: %v", err)
		}
		rs.Status = appsv1.ReplicaSetStatus{Replicas: desired, ReadyReplicas: desired, AvailableReplicas: desired, ObservedGeneration: rs.Generation}
		if err := f.client.Status().Update(ctx, rs); err != nil {
			f.t.Fatalf("settle dedicated ReplicaSet status: %v", err)
		}
		dep.Status = appsv1.DeploymentStatus{
			ObservedGeneration: dep.Generation,
			Replicas:           desired,
			UpdatedReplicas:    desired,
			ReadyReplicas:      desired,
			AvailableReplicas:  desired,
		}
		if err := f.client.Status().Update(ctx, dep); err != nil {
			f.t.Fatalf("settle dedicated Deployment status: %v", err)
		}
	}
	f.refresh()
}

func (f *adoptionFixture) sourceMap() map[string]types.UID {
	out := map[string]types.UID{
		model.Key("Deployment", testNamespace, sharedDeploymentName): f.shared.UID,
		model.Key("ConfigMap", testNamespace, f.configMap.Name):      f.configMap.UID,
	}
	for i, service := range f.services {
		out[model.Key("Service", testNamespace, model.CentralName(i))] = service.UID
	}
	return out
}

func (f *adoptionFixture) helmSource() *helmimport.Source {
	resources := map[string]types.UID{
		model.Key("Deployment", testNamespace, sharedDeploymentName): f.shared.UID,
		model.Key("ConfigMap", testNamespace, f.configMap.Name):      f.configMap.UID,
	}
	for i, service := range f.services {
		resources[model.Key("Service", testNamespace, model.CentralName(i))] = service.UID
	}
	return &helmimport.Source{
		Config:      deepCopyMap(f.resolved),
		Namespace:   testNamespace,
		Hash:        strings.Repeat("a", 64),
		Version:     testSourceVersion,
		ImageDigest: testSourceImageDigest,
		Revision:    5,
		Bindings:    cloneBindings(f.bindings),
		Resources:   resources,
		Shared:      f.shared.DeepCopy(),
		AccountPullSecrets: map[string]bool{
			"kubeovn": true,
		},
		Drift: []string{"legacy_v1_defaults"},
	}
}

func (f *adoptionFixture) installSpecConfig() {
	f.t.Helper()
	live := model.Installation()
	if err := f.client.Get(context.Background(), client.ObjectKey{Name: model.Name}, live); err != nil {
		f.t.Fatalf("read Installation: %v", err)
	}
	obj := live.DeepCopy()
	if err := unstructured.SetNestedMap(obj.Object, deepCopyMap(f.resolved), "spec", "config"); err != nil {
		f.t.Fatalf("set spec.config: %v", err)
	}
	if err := f.client.Update(context.Background(), obj); err != nil {
		f.t.Fatalf("update spec.config: %v", err)
	}
	f.installation = obj
	f.pass.Installation = obj.DeepCopy()
	f.pass.Config = deepCopyMap(f.resolved)
}

func (f *adoptionFixture) installJournal(checkpoint string, completed ...int) {
	f.t.Helper()
	f.installSpecConfig()
	state := f.pass.State
	state.Source = f.sourceMap()
	sharedJSON, err := json.Marshal(f.shared)
	if err != nil {
		f.t.Fatalf("marshal shared template: %v", err)
	}
	state.SharedTemplate = sharedJSON
	state.Bindings = cloneBindings(f.bindings)
	f.pass.Bindings = cloneBindings(f.bindings)
	sourceUIDs := map[string]any{}
	originalUIDs := map[string]any{}
	for i := range f.bindings {
		uid := string(f.sourcePods[i].UID)
		sourceUIDs[model.SlotName(i)] = uid
		originalUIDs[model.SlotName(i)] = uid
	}
	serviceUIDs := map[string]any{}
	serviceIPs := map[string]any{}
	for i, service := range f.services {
		serviceUIDs[model.SlotName(i)] = string(service.UID)
		serviceIPs[model.SlotName(i)] = service.Spec.ClusterIP
	}
	completedValues := make([]any, 0, len(completed))
	for _, slot := range completed {
		completedValues = append(completedValues, model.SlotName(slot))
	}
	configHash, err := canonicalHash(f.resolved)
	if err != nil {
		f.t.Fatalf("hash config: %v", err)
	}
	state.Adoption = map[string]any{
		"workloadNamespace":           testNamespace,
		"releaseName":                 testReleaseName,
		"releaseNamespace":            testReleaseNamespace,
		"helmRevision":                int64(5),
		"configHash":                  configHash,
		"detectedVersion":             testSourceVersion,
		"sourceImageDigest":           testSourceImageDigest,
		"targetVersion":               f.bundle.Version,
		"targetImageDigest":           f.bundle.Digests["kubeovn"],
		adoptionImportedConfig:        deepCopyMap(f.resolved),
		adoptionConfigImport:          map[string]any{"phase": "Succeeded", "helmRevision": int64(5), "configHash": configHash},
		adoptionOriginalCount:         int64(len(f.bindings)),
		"sharedUID":                   string(f.shared.UID),
		"accountPullSecrets":          map[string]any{"kubeovn": true},
		adoptionSourcePodUIDs:         sourceUIDs,
		adoptionOriginalSourcePodUIDs: originalUIDs,
		adoptionDedicatedUIDs:         map[string]any{},
		adoptionServiceUIDs:           serviceUIDs,
		adoptionServiceIPs:            serviceIPs,
		adoptionCompletedMembers:      completedValues,
		adoptionNetworkWriteStarted:   checkpoint != checkpointApplyPending,
		adoptionMetadataTransferDone:  checkpoint != checkpointApplyPending,
		"lastCheckpoint":              checkpoint,
		"phase":                       phaseApplyingComponents,
	}
	sourceHash, err := importedSourceHash(f.pass, f.helmSource(), f.resolved, f.bindings, testNamespace)
	if err != nil {
		f.t.Fatalf("hash source evidence: %v", err)
	}
	state.Adoption["sourceHash"] = sourceHash
	state.Adoption[adoptionConfigImport].(map[string]any)["sourceHash"] = sourceHash
	if checkpoint != "" && checkpoint != checkpointApplyPending {
		state.Adoption[adoptionTransferStarted] = true
	}
	f.writer.state = state
	importRelease = func(context.Context, client.Client, string, string) (*helmimport.Source, error) {
		return f.helmSource(), nil
	}
}

func (f *adoptionFixture) migrateUntil(t *testing.T, condition func(*model.Pass) bool, maxSteps int) []model.Result {
	t.Helper()
	results := make([]model.Result, 0, maxSteps)
	for step := range maxSteps {
		f.settle()
		if res, err := BindSourcePods(t.Context(), f.pass); err != nil {
			t.Fatalf("step %d BindSourcePods: %v", step, err)
		} else if !res.Done {
			results = append(results, res)
			continue
		}
		res, err := Migrate(t.Context(), f.pass)
		if err != nil {
			t.Fatalf("step %d Migrate: %v", step, err)
		}
		results = append(results, res)
		if condition(f.pass) {
			return results
		}
	}
	t.Fatalf("adoption did not converge after %d steps; checkpoint=%s phase=%s", maxSteps, adoptString(f.pass, "lastCheckpoint"), adoptString(f.pass, "phase"))
	return results
}

func (f *adoptionFixture) sharedReplicas() int32 {
	live := &appsv1.Deployment{}
	if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: sharedDeploymentName}, live); err != nil {
		return -1
	}
	return deploymentReplicaCount(live)
}

func (f *adoptionFixture) dedicatedDeployment(slot int) *appsv1.Deployment {
	live := &appsv1.Deployment{}
	if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: model.CentralName(slot)}, live); err != nil {
		f.t.Fatalf("read dedicated Deployment %s: %v", model.CentralName(slot), err)
	}
	return live
}

func (f *adoptionFixture) sourcePodsRemaining() []string {
	pods := &corev1.PodList{}
	if err := f.client.List(context.Background(), pods, client.InNamespace(testNamespace)); err != nil {
		f.t.Fatalf("list Pods: %v", err)
	}
	var names []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := controllerReference(pod.OwnerReferences)
		if owner != nil && owner.UID == f.sharedRS.UID {
			names = append(names, pod.Name)
		}
	}
	sort.Strings(names)
	return names
}
