package manager

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

func testManagementCRDs(established ...bool) []client.Object {
	objects := make([]client.Object, 0, len(managementCRDNames))
	for i, name := range managementCRDNames {
		status := apiextensionsv1.ConditionFalse
		if i < len(established) && established[i] {
			status = apiextensionsv1.ConditionTrue
		}
		objects = append(objects, &apiextensionsv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: apiextensionsv1.CustomResourceDefinitionStatus{
				Conditions: []apiextensionsv1.CustomResourceDefinitionCondition{{
					Type:   apiextensionsv1.Established,
					Status: status,
				}},
			},
		})
	}
	return objects
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme() error = %v", err)
	}
	return scheme
}

func TestEnsureManagementCRDs(t *testing.T) {
	scheme := testScheme(t)
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true, true)...).Build()); err != nil {
		t.Fatalf("established CRDs rejected: %v", err)
	}
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true, false)...).Build()); err == nil || !strings.Contains(err.Error(), "not Established") {
		t.Fatalf("unestablished CRD error = %v", err)
	}
	if err := ensureManagementCRDs(context.Background(), fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(testManagementCRDs(true)...).Build()); err == nil {
		t.Fatal("missing management CRD was accepted")
	}
	if err := ensureManagementCRDs(context.Background(), nil); err == nil {
		t.Fatal("nil reader was accepted")
	}
}

func TestReadinessCheck(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(testManagementCRDs(true, true)...).Build()
	check := readinessCheck{
		webhook: healthz.Ping,
		reader:  c,
		timeout: time.Second,
	}
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err != nil {
		t.Fatalf("ready check failed: %v", err)
	}
	check.webhook = func(*http.Request) error { return errors.New("not listening") }
	if err := check.Check(httptest.NewRequest(http.MethodGet, "/readyz", nil)); err == nil || !strings.Contains(err.Error(), "not listening") {
		t.Fatalf("webhook failure error = %v", err)
	}
}

type eventualReader struct {
	client.Reader
	calls atomic.Int32
}

func (r *eventualReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if r.calls.Add(1) == 1 {
		return errors.New("CRD not observed yet")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestWaitForManagementCRDs(t *testing.T) {
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(testManagementCRDs(true, true)...).Build()
	reader := &eventualReader{Reader: base}
	if err := waitForManagementCRDs(context.Background(), reader); err != nil {
		t.Fatalf("waitForManagementCRDs() error = %v", err)
	}
	if reader.calls.Load() < 3 {
		t.Fatalf("reader calls = %d, want retry across both CRDs", reader.calls.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	empty := fake.NewClientBuilder().WithScheme(testScheme(t)).Build()
	if err := waitForManagementCRDs(ctx, empty); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitForManagementCRDs(cancelled) error = %v", err)
	}
}
