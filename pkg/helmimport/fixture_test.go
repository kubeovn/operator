package helmimport

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	workloadNS  = "kube-system"
	storageNS   = "helm-storage"
	releaseName = "network"
	sourceImage = "mirror.example/acp/kube-ovn:v1.16.21"
	storagePath = "/etc/origin/ovn"
)

// A nil embedded client makes any attempted API other than Get/List fail.
type readOnly struct {
	client.Client
	reader client.Reader
}

func (c readOnly) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.reader.Get(ctx, key, obj, opts...)
}

func (c readOnly) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.reader.List(ctx, list, opts...)
}

func ptr[T any](v T) *T { return &v }

func owned(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name: name, Namespace: workloadNS, UID: types.UID(name + "-uid"),
		Labels:      map[string]string{"app.kubernetes.io/managed-by": "Helm"},
		Annotations: map[string]string{"meta.helm.sh/release-name": releaseName, "meta.helm.sh/release-namespace": storageNS},
	}
}

type fixture struct {
	release   release
	shared    *appsv1.Deployment
	account   *corev1.ServiceAccount
	rs        *appsv1.ReplicaSet
	pods      []*corev1.Pod
	nodes     []*corev1.Node
	services  []*corev1.Service
	slices    []*discoveryv1.EndpointSlice
	inventory []client.Object
	external  []client.Object
}

func newFixture(n int) *fixture {
	ips := []string{"192.0.2.33", "192.0.2.11", "192.0.2.22"}[:n]
	f := &fixture{}
	r := &f.release
	r.Name, r.Namespace, r.Version, r.Info.Status = releaseName, storageNS, 7, "deployed"
	r.Chart.Metadata.Name, r.Chart.Metadata.Version, r.Chart.Metadata.AppVersion = "cpaas-kube-ovn", "v4.5.9", "1.16.21"
	r.Chart.Values = map[string]any{
		"namespace": workloadNS, "OVN_CENTRAL_MODE": "cluster", "MASTER_NODES": strings.Join(ips, ","),
		"networking": map[string]any{"NET_STACK": "ipv4", "ENABLE_SSL": true, "EXCLUDE_IPS": "10.24.0.8"},
		"ipv4":       map[string]any{"POD_CIDR": "10.24.0.0/16", "POD_GATEWAY": "10.24.0.1", "SVC_CIDR": "10.96.0.0/12", "JOIN_CIDR": "100.64.0.0/16"},
		"global":     map[string]any{"registry": map[string]any{"address": "mirror.example", "imagePullSecrets": []any{"pull-one", "pull-two"}}},
	}
	r.Config = map[string]any{"networking": map[string]any{"ENABLE_SSL": false, "EXCLUDE_IPS": ""}, "secret": "DO-NOT-EXPORT"}
	f.account = &corev1.ServiceAccount{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, ObjectMeta: owned("ovn-ovs"), ImagePullSecrets: []corev1.LocalObjectReference{{Name: "pull-one"}, {Name: "pull-two"}}}
	labels := map[string]string{"app": "ovn-central"}
	f.shared = &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: owned("ovn-central"),
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(n)), Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{
				HostNetwork: true, ServiceAccountName: f.account.Name,
				Volumes: []corev1.Volume{{Name: "host-config-ovn", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: storagePath}}}},
				Containers: []corev1.Container{{
					Name: "ovn-central", Image: sourceImage, ImagePullPolicy: corev1.PullIfNotPresent,
					Env:          []corev1.EnvVar{{Name: "NODE_IPS", Value: strings.Join(ips, ",")}, {Name: "ENABLE_SSL", Value: "false"}, {Name: "PROBE_INTERVAL", Value: "0"}},
					VolumeMounts: []corev1.VolumeMount{{Name: "host-config-ovn", MountPath: "/etc/ovn"}},
				}},
			}},
		},
		Status: appsv1.DeploymentStatus{Replicas: int32(n), ReadyReplicas: int32(n), AvailableReplicas: int32(n)},
	}
	f.rs = &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: workloadNS, Name: "ovn-central-rs", UID: "rs-original",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(f.shared, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
	}}
	f.inventory = []client.Object{f.shared, f.account}
	f.external = []client.Object{f.rs}
	for i, ip := range ips {
		name := fmt.Sprintf("node-%d", n-i)
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
			{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("2001:db8::%d", i+1)}, {Type: corev1.NodeInternalIP, Address: ip},
		}}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "central-" + name, Namespace: workloadNS, UID: types.UID("pod-" + name), Labels: map[string]string{"app": "ovn-central"},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(f.rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))},
			},
			Spec: *f.shared.Spec.Template.Spec.DeepCopy(), Status: corev1.PodStatus{
				Phase: corev1.PodRunning, PodIP: ip,
				Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "ovn-central", ImageID: "docker-pullable://mirror.example/acp/kube-ovn@sha256:" + strings.Repeat("a", 64)}},
			},
		}
		pod.Spec.NodeName = name
		pod.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "external-admission-only"}}
		f.pods = append(f.pods, pod)
		f.nodes = append(f.nodes, node)
		f.external = append(f.external, node, pod)
	}
	for i, name := range []string{"ovn-nb", "ovn-sb"} {
		port := int32(6641 + i)
		pod := f.pods[i%n]
		pod.Labels[name+"-leader"] = "true"
		svc := &corev1.Service{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}, ObjectMeta: owned(name), Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeClusterIP, ClusterIP: fmt.Sprintf("10.96.0.%d", i+9),
			Selector: map[string]string{"app": "ovn-central", name + "-leader": "true"},
			Ports:    []corev1.ServicePort{{Name: name, Protocol: corev1.ProtocolTCP, Port: port}},
		}}
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: workloadNS, Name: name + "-slice", Labels: map[string]string{discoveryv1.LabelServiceName: name},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(svc, schema.GroupVersionKind{Version: "v1", Kind: "Service"})},
			},
			AddressType: discoveryv1.AddressTypeIPv4, Ports: []discoveryv1.EndpointPort{{Name: &name, Port: &port}},
			Endpoints: []discoveryv1.Endpoint{{
				Addresses: []string{pod.Status.PodIP}, Conditions: discoveryv1.EndpointConditions{Ready: ptr(true)},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: pod.Name, Namespace: workloadNS, UID: pod.UID},
			}},
		}
		f.services = append(f.services, svc)
		f.slices = append(f.slices, slice)
		f.inventory = append(f.inventory, svc)
		f.external = append(f.external, slice)
	}
	return f
}

func (f *fixture) manifest(t *testing.T) {
	t.Helper()
	var docs []string
	for _, obj := range f.inventory {
		cloned := obj.DeepCopyObject().(client.Object)
		cloned.SetAnnotations(nil)
		cloned.SetLabels(nil)
		cloned.SetUID("")
		b, err := json.Marshal(cloned)
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, string(b))
	}
	docs = append(docs, "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: ignored\n  annotations:\n    helm.sh/hook: pre-install\n")
	f.release.Manifest = strings.Join(docs, "\n---\n")
}

func record(t *testing.T, r release, configMap, compress bool) client.Object {
	t.Helper()
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if compress {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		data = buf.Bytes()
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	meta := metav1.ObjectMeta{
		Namespace: storageNS, Name: fmt.Sprintf("sh.helm.release.v1.%s.v%d", releaseName, r.Version),
		Labels: map[string]string{"owner": "helm", "name": releaseName, "status": r.Info.Status, "version": strconv.FormatInt(r.Version, 10)},
	}
	if configMap {
		return &corev1.ConfigMap{ObjectMeta: meta, Data: map[string]string{"release": encoded}}
	}
	return &corev1.Secret{ObjectMeta: meta, Type: "helm.sh/release.v1", Data: map[string][]byte{"release": []byte(encoded)}}
}

func (f *fixture) run(t *testing.T, storage ...client.Object) (*Source, error) {
	t.Helper()
	if len(storage) == 0 {
		if f.release.Manifest == "" {
			f.manifest(t)
		}
		storage = []client.Object{record(t, f.release, false, true)}
	}
	c := fake.NewClientBuilder().WithObjects(f.inventory...).WithObjects(f.external...).WithObjects(storage...).Build()
	return Import(t.Context(), readOnly{reader: c}, releaseName, storageNS)
}

func (f *fixture) success(t *testing.T) *Source {
	t.Helper()
	s, err := f.run(t)
	if err != nil {
		t.Fatal(err)
	}
	if s.Resources[model.Key("Deployment", workloadNS, "ovn-central")] != f.shared.UID {
		t.Fatal("shared UID not verified")
	}
	return s
}
