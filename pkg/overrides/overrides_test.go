package overrides

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

type writerStub struct {
	saves    int
	checks   int
	fail     error
	checkErr error
}

func (w *writerStub) Ensure(context.Context, client.Object) (bool, error) { return false, nil }
func (w *writerStub) Delete(context.Context, model.Entry) (bool, error)   { return false, nil }
func (w *writerStub) Save(context.Context) error {
	w.saves++
	return w.fail
}

func (w *writerStub) Check(context.Context) error {
	w.checks++
	if w.checkErr != nil {
		return w.checkErr
	}
	return w.fail
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func nodeObject(name string, uid types.UID, annotations map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:            name,
		UID:             uid,
		ResourceVersion: "7",
		Annotations:     annotations,
	}}
}

func passFor(c client.Client, w model.Writer, overrides map[string]any) *model.Pass {
	return &model.Pass{
		RenderInput: model.RenderInput{
			Config: map[string]any{"agent": map[string]any{"tunnelInterface": map[string]any{"overrides": overrides}}},
		},
		Client:  c,
		Writer:  w,
		State:   model.NewState("installation-a"),
		Managed: true,
	}
}

func TestReconcilePatchesNodeAndHonorsManualEdits(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", map[string]string{"preserve": "yes"})
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})

	result, err := Reconcile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Done || !result.Changed {
		t.Fatalf("result = %+v", result)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations[TunnelInterfaceAnnotation] != "ens3" || live.Annotations["preserve"] != "yes" {
		t.Fatalf("annotations = %v", live.Annotations)
	}
	if len(live.OwnerReferences) != 0 || len(live.Finalizers) != 0 {
		t.Fatalf("Node was adopted: owners=%v finalizers=%v", live.OwnerReferences, live.Finalizers)
	}
	if w.saves != 2 || w.checks != 2 {
		t.Fatalf("journal calls: saves=%d checks=%d", w.saves, w.checks)
	}

	live.Annotations[TunnelInterfaceAnnotation] = "manual0"
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "manual0" {
		t.Fatalf("manual annotation was overwritten with %q", got)
	}

	p.Config["agent"].(map[string]any)["tunnelInterface"].(map[string]any)["overrides"] = map[string]any{"worker-01": "ens4"}
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "ens4" {
		t.Fatalf("changed configuration did not apply: %q", got)
	}

	p.Config["agent"].(map[string]any)["tunnelInterface"].(map[string]any)["overrides"] = map[string]any{}
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "ens4" {
		t.Fatalf("removed override changed the annotation to %q", got)
	}
	if len(p.State.Overrides) != 0 {
		t.Fatalf("override record was not pruned: %v", p.State.Overrides)
	}
}

func TestReconcileDefersMissingNode(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})

	result, err := Reconcile(ctx, p)
	if err != nil || !result.Done || result.Changed {
		t.Fatalf("missing Node should not block: result=%+v err=%v", result, err)
	}
	if len(p.State.Overrides) != 0 || w.saves != 0 {
		t.Fatalf("missing Node changed state: overrides=%v saves=%d", p.State.Overrides, w.saves)
	}
	node := nodeObject("worker-01", "node-a", nil)
	node.ResourceVersion = ""
	if err := c.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	if result, err := Reconcile(ctx, p); err != nil || !result.Changed {
		t.Fatalf("registered Node was not updated: result=%+v err=%v", result, err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "ens3" {
		t.Fatalf("annotation = %q", got)
	}
}

func TestReconcileSkipsUserspaceAndUnmanagedNodes(t *testing.T) {
	ctx := t.Context()
	userspace := nodeObject("dpdk-01", "node-dpdk", nil)
	userspace.Labels = map[string]string{OVSDatapathLabel: "userspace"}
	kernel := nodeObject("worker-01", "node-a", nil)
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(userspace, kernel).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"dpdk-01": "ens3", "worker-01": "ens4"})
	p.Managed = false

	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"dpdk-01", "worker-01"} {
		live := &corev1.Node{}
		if err := c.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
			t.Fatal(err)
		}
		if len(live.Annotations) != 0 {
			t.Fatalf("unmanaged Node %s annotations = %v", name, live.Annotations)
		}
	}

	p.Managed = true
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	dpdk := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "dpdk-01"}, dpdk); err != nil {
		t.Fatal(err)
	}
	if len(dpdk.Annotations) != 0 {
		t.Fatalf("userspace Node was annotated: %v", dpdk.Annotations)
	}
	worker := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, worker); err != nil {
		t.Fatal(err)
	}
	if worker.Annotations[TunnelInterfaceAnnotation] != "ens4" {
		t.Fatalf("kernel Node annotation = %v", worker.Annotations)
	}
}

func TestReconcileAdoptionPreservesImportedAnnotation(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", map[string]string{TunnelInterfaceAnnotation: "edited-by-admin"})
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})
	p.State.Adoption = map[string]any{"importedConfig": map[string]any{
		"agent": map[string]any{"tunnelInterface": map[string]any{"overrides": map[string]any{"worker-01": "ens3"}}},
	}}

	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "edited-by-admin" {
		t.Fatalf("adoption rewrote annotation to %q", got)
	}
	if record := decodeRecord(p.State.Overrides["worker-01"]); record.UID != "node-a" || record.Value != "ens3" {
		t.Fatalf("import record = %+v", record)
	}

	p.Config["agent"].(map[string]any)["tunnelInterface"].(map[string]any)["overrides"] = map[string]any{"worker-01": "ens5"}
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "ens5" {
		t.Fatalf("changed override after import = %q", got)
	}
}

func TestReconcileReappliesOnReplacementNodeAndUsesPreconditions(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", nil)
	var patchOps []map[string]any
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(data, &patchOps); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	assertPatchTests(t, patchOps, "node-a")

	if err := c.Delete(ctx, node); err != nil {
		t.Fatal(err)
	}
	replacement := nodeObject("worker-01", "node-b", nil)
	replacement.ResourceVersion = ""
	if err := c.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	patchOps = nil
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations[TunnelInterfaceAnnotation] != "ens3" {
		t.Fatalf("replacement annotation = %v", live.Annotations)
	}
	assertPatchTests(t, patchOps, "node-b")
}

func assertPatchTests(t *testing.T, ops []map[string]any, uid string) {
	t.Helper()
	if len(ops) < 3 {
		t.Fatalf("patch operations = %#v", ops)
	}
	if ops[0]["op"] != "test" || ops[0]["path"] != "/metadata/uid" || ops[0]["value"] != uid {
		t.Fatalf("UID precondition missing: %#v", ops[0])
	}
	if ops[1]["op"] != "test" || ops[1]["path"] != "/metadata/resourceVersion" {
		t.Fatalf("resourceVersion precondition missing: %#v", ops[1])
	}
}

func TestReconcileReturnsStalePatchFailureAndCanRetry(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", nil)
	fail := true
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if fail {
				return errors.New("stale resourceVersion")
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})
	result, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "stale resourceVersion") {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if result.Reason != "TunnelOverrideFailed" {
		t.Fatalf("reason = %q", result.Reason)
	}
	fail = false
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations[TunnelInterfaceAnnotation] != "ens3" {
		t.Fatalf("annotation = %v", live.Annotations)
	}
}

func TestReconcileUsesLatestConfigurationAfterFailedPatch(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", nil)
	failPatch := true
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if failPatch {
				return errors.New("temporary conflict")
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	w := &writerStub{}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})
	if _, err := Reconcile(ctx, p); err == nil {
		t.Fatal("expected first patch to fail")
	}
	record := decodeRecord(p.State.Overrides["worker-01"])
	if record.PendingValue != "ens3" {
		t.Fatalf("pending record = %+v", record)
	}

	failPatch = false
	p.Config["agent"].(map[string]any)["tunnelInterface"].(map[string]any)["overrides"] = map[string]any{"worker-01": "ens5"}
	if _, err := Reconcile(ctx, p); err != nil {
		t.Fatal(err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if got := live.Annotations[TunnelInterfaceAnnotation]; got != "ens5" {
		t.Fatalf("obsolete pending value was applied: %q", got)
	}
	record = decodeRecord(p.State.Overrides["worker-01"])
	if record.Value != "ens5" || record.PendingValue != "" {
		t.Fatalf("verified record = %+v", record)
	}
}

func TestReconcileStopsBeforePatchWhenCheckFails(t *testing.T) {
	ctx := t.Context()
	node := nodeObject("worker-01", "node-a", nil)
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(node).Build()
	w := &writerStub{checkErr: errors.New("request superseded")}
	p := passFor(c, w, map[string]any{"worker-01": "ens3"})

	_, err := Reconcile(ctx, p)
	if err == nil || !strings.Contains(err.Error(), "request superseded") {
		t.Fatalf("err = %v", err)
	}
	live := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: "worker-01"}, live); err != nil {
		t.Fatal(err)
	}
	if len(live.Annotations) != 0 {
		t.Fatalf("patch dispatched after failed check: %v", live.Annotations)
	}
}
