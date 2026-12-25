package admission

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	admissionwebhook "sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	testOperatorSA = "system:serviceaccount:kube-ovn-system:kube-ovn-operator"
	testClusterUID = types.UID("installation-uid-1")
)

func newAdmissionClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	metav1.AddToGroupVersion(scheme, schema.GroupVersion{Version: "v1"})
	copiedObjects := make([]client.Object, len(objects))
	for i, obj := range objects {
		if obj == nil {
			continue
		}
		copied, ok := obj.DeepCopyObject().(client.Object)
		if !ok {
			t.Fatalf("copy admission object %T: deep copy does not implement client.Object", obj)
		}
		copiedObjects[i] = copied
	}
	// The fake client initializes resource versions in place while building.
	// Keep parallel subtests from sharing the same backing objects.
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(copiedObjects...).Build()
}

func testInstallation(uid types.UID, namespace string) *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.SetUID(uid)
	config := map[string]any{
		"networking": map[string]any{"stack": "IPv4"},
		"central":    map[string]any{"replicas": int64(3)},
	}
	if namespace != "" {
		config["namespace"] = namespace
	}
	obj.Object["spec"] = map[string]any{"config": config}
	return obj
}

func testAdoptInstallation(uid types.UID) *unstructured.Unstructured {
	obj := model.Installation()
	obj.SetName(model.Name)
	obj.SetUID(uid)
	obj.Object["spec"] = map[string]any{
		"adoption": map[string]any{
			"mode":             "Adopt",
			"releaseName":      "kube-ovn",
			"releaseNamespace": "kube-system",
		},
	}
	return obj
}

func testMember(name string, installationUID types.UID, node string) *unstructured.Unstructured {
	obj := model.Member()
	obj.SetName(name)
	obj.SetUID(types.UID("member-" + name + "-uid"))
	obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(installationUID)})
	obj.Object["spec"] = map[string]any{
		"installationRef": map[string]any{
			"name": model.Name,
			"uid":  string(installationUID),
		},
		"nodeName": node,
	}
	return obj
}

func testRecord(t *testing.T, namespace string, uid types.UID, pending *model.Intent, mutate func(*model.State)) *corev1.ConfigMap {
	t.Helper()
	state := model.NewState(uid)
	state.Pending = pending
	if mutate != nil {
		mutate(state)
	}
	compressed, err := journal.Pack(state)
	if err != nil {
		t.Fatalf("pack journal state: %v", err)
	}
	return &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      model.RecordName,
			Labels:    map[string]string{journal.InstallationUIDLabel: string(uid)},
		},
		Data: map[string]string{journal.StateKey: base64.StdEncoding.EncodeToString(compressed)},
	}
}

func rawObject(t *testing.T, obj any) runtime.RawExtension {
	t.Helper()
	if obj == nil {
		return runtime.RawExtension{}
	}
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal admission object: %v", err)
	}
	return runtime.RawExtension{Raw: data}
}

func admissionRequest(operation admissionv1.Operation, name, namespace string, obj, old, options any) admissionwebhook.Request {
	req := admissionv1.AdmissionRequest{
		Operation: operation,
		Name:      name,
		Namespace: namespace,
		UserInfo:  authenticationv1.UserInfo{Username: testOperatorSA},
	}
	if obj != nil {
		req.Object = runtime.RawExtension{Raw: mustJSON(obj)}
	}
	if old != nil {
		req.OldObject = runtime.RawExtension{Raw: mustJSON(old)}
	}
	if options != nil {
		req.Options = runtime.RawExtension{Raw: mustJSON(options)}
	}
	return admissionwebhook.Request{AdmissionRequest: req}
}

func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}
