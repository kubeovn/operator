package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func policyTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := apiextv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func policyTestANPCRD(api policyAPI) *apiextv1.CustomResourceDefinition {
	plural := strings.TrimSuffix(api.crdName, "."+policyAPIGroup)
	return &apiextv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: api.crdName, UID: types.UID(api.crdName + "-uid")},
		Spec: apiextv1.CustomResourceDefinitionSpec{
			Group: policyAPIGroup,
			Scope: apiextv1.ClusterScoped,
			Names: apiextv1.CustomResourceDefinitionNames{
				Plural: plural, Singular: strings.TrimSuffix(api.kind, "Policy"), Kind: api.kind,
			},
			Versions: []apiextv1.CustomResourceDefinitionVersion{{Name: api.version, Served: true, Storage: true}},
		},
	}
}

func policyTestPackagedCNP(t *testing.T) *apiextv1.CustomResourceDefinition {
	t.Helper()
	crd, err := render.ClusterNetworkPolicyCRD()
	if err != nil {
		t.Fatalf("ClusterNetworkPolicyCRD() error = %v", err)
	}
	crd.UID = "clusternetworkpolicy-crd-uid"
	return crd
}

func policyTestLegacyCNP(t *testing.T) *apiextv1.CustomResourceDefinition {
	t.Helper()
	target := policyTestPackagedCNP(t)
	var alpha apiextv1.CustomResourceDefinitionVersion
	for _, version := range target.Spec.Versions {
		if version.Name == policyAPIVersionAlpha2 {
			alpha = *version.DeepCopy()
			break
		}
	}
	if alpha.Name == "" {
		t.Fatal("packaged ClusterNetworkPolicy has no v1alpha2 version")
	}
	alpha.Served, alpha.Storage = true, true
	legacy := &apiextv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: clusterNetworkPolicyCRD,
			UID:  "legacy-cnp-crd-uid",
			Annotations: map[string]string{
				"policy.networking.k8s.io/bundle-version": "v0.3.0",
			},
		},
		Spec: *target.Spec.DeepCopy(),
	}
	legacy.Spec.Versions = []apiextv1.CustomResourceDefinitionVersion{alpha}
	return legacy
}

func policyTestInstallation(enabled, adopting, finalizer bool) *unstructured.Unstructured {
	install := model.Installation()
	install.SetName(model.Name)
	install.SetUID("policy-installation-uid")
	install.SetGeneration(1)
	spec := map[string]any{
		"config": map[string]any{
			"namespace": "kube-system",
			"features":  map[string]any{"enableAnp": enabled},
		},
	}
	if adopting {
		spec["adoption"] = map[string]any{
			"mode": "Adopt", "releaseName": "network", "releaseNamespace": "store",
		}
	}
	install.Object["spec"] = spec
	if finalizer {
		install.SetFinalizers([]string{model.Finalizer})
	}
	return install
}

func policyTestNode() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-a",
			UID:    "node-a-uid",
			Labels: map[string]string{"kube-ovn/role": "master"},
		},
		Status: corev1.NodeStatus{
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.10"}},
			NodeInfo:  corev1.NodeSystemInfo{Architecture: "amd64"},
		},
	}
}

func policyTestClient(
	t *testing.T,
	install *unstructured.Unstructured,
	mapper *meta.DefaultRESTMapper,
	objects []client.Object,
	mutate func(*interceptor.Funcs),
) client.Client {
	t.Helper()
	funcs := interceptor.Funcs{}
	if mutate != nil {
		mutate(&funcs)
	}
	builder := fake.NewClientBuilder().
		WithScheme(policyTestScheme(t)).
		WithRESTMapper(mapper).
		WithStatusSubresource(install, model.Member()).
		WithInterceptorFuncs(funcs)
	builder = builder.WithObjects(append([]client.Object{install}, objects...)...)
	return builder.Build()
}

func policyTestAdoptionPass(
	t *testing.T,
	c client.Client,
	install *unstructured.Unstructured,
) (*Reconciler, *writer) {
	t.Helper()
	r := New(c, contractBundle(), nil)
	w := openPass(t, r, install)
	w.State.Adoption["detectedVersion"] = r.bundle.Version
	w.State.Bindings = []model.Binding{{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
		StorageID: "disk-a", StoragePath: "/var/lib/ovn",
		NBCID: "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid",
	}}
	w.Bindings = w.State.Bindings
	return r, w
}

func TestDefaultFreshPolicyDisabledDoesNotAccessPolicyAPIs(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(false, false, false)
	mapper := meta.NewDefaultRESTMapper(nil)
	accessed := false
	c := policyTestClient(t, install, mapper, nil, func(funcs *interceptor.Funcs) {
		funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*apiextv1.CustomResourceDefinition); ok &&
				(key.Name == adminNetworkPolicyCRD || key.Name == baselineAdminPolicyCRD || key.Name == clusterNetworkPolicyCRD) {
				accessed = true
			}
			return c.Get(ctx, key, obj, opts...)
		}
	})
	r := New(c, contractBundle(), nil)
	w := openPass(t, r, install)
	w.State.Bindings = []model.Binding{{Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10"}}
	w.Bindings = w.State.Bindings
	result, err := prepare(ctx, w.Pass)
	if err != nil || !result.Done {
		t.Fatalf("prepare() = %+v, %v; want Done=true", result, err)
	}
	if accessed {
		t.Fatal("disabled ANP accessed policy API CRDs")
	}
}

func TestEnabledFreshPolicyAPIsMissingReportsUnavailable(t *testing.T) {
	tests := []struct {
		name     string
		objects  func(*testing.T, *meta.DefaultRESTMapper) []client.Object
		wantText []string
	}{
		{
			name: "all missing",
			objects: func(*testing.T, *meta.DefaultRESTMapper) []client.Object {
				return nil
			},
			wantText: []string{"AdminNetworkPolicy", "v1alpha1", adminNetworkPolicyCRD},
		},
		{
			name: "CNP serves only v1alpha2",
			objects: func(t *testing.T, mapper *meta.DefaultRESTMapper) []client.Object {
				anp := policyTestANPCRD(adminNetworkPolicyAPI)
				banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
				cnp := policyTestLegacyCNP(t)
				establishTestCRD(mapper, anp)
				establishTestCRD(mapper, banp)
				establishTestCRD(mapper, cnp)
				return []client.Object{anp, banp, cnp}
			},
			wantText: []string{"ClusterNetworkPolicy", "v1beta1", clusterNetworkPolicyCRD},
		},
		{
			name: "required CRD not Established",
			objects: func(t *testing.T, mapper *meta.DefaultRESTMapper) []client.Object {
				anp := policyTestANPCRD(adminNetworkPolicyAPI)
				banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
				cnp := policyTestPackagedCNP(t)
				establishTestCRD(mapper, anp)
				establishTestCRD(mapper, banp)
				establishTestCRD(mapper, cnp)
				anp.Status.Conditions = nil
				return []client.Object{anp, banp, cnp}
			},
			wantText: []string{"AdminNetworkPolicy", "v1alpha1", "not Established"},
		},
		{
			name: "required CRD not discoverable",
			objects: func(t *testing.T, mapper *meta.DefaultRESTMapper) []client.Object {
				anp := policyTestANPCRD(adminNetworkPolicyAPI)
				banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
				cnp := policyTestPackagedCNP(t)
				establishTestCRD(mapper, anp)
				establishTestCRD(mapper, banp)
				establishTestCRD(mapper, cnp)
				return []client.Object{anp, banp, cnp}
			},
			wantText: []string{"AdminNetworkPolicy", "v1alpha1", "not discoverable"},
			// Mapper is cleared below for this case.
		},
	}
	for index, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			install := policyTestInstallation(true, false, false)
			mapper := meta.NewDefaultRESTMapper(nil)
			objects := tc.objects(t, mapper)
			if index == len(tests)-1 {
				mapper = meta.NewDefaultRESTMapper(nil)
			}
			var legacyBefore *apiextv1.CustomResourceDefinition
			for _, object := range objects {
				if crd, ok := object.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
					legacyBefore = crd.DeepCopy()
				}
			}
			c := policyTestClient(t, install, mapper, objects, nil)
			r := New(c, contractBundle(), nil)
			request := reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			current := installationFor(t, c)
			if len(current.GetFinalizers()) != 0 {
				t.Fatalf("rejected policy prerequisites added finalizers: %v", current.GetFinalizers())
			}
			status := section(current.Object, "status")
			if phase := str(status, "bootstrap", "phase"); phase != "Blocked" {
				t.Fatalf("bootstrap phase = %q, want Blocked", phase)
			}
			if reason := str(status, "bootstrap", "reason"); reason != policyAPIsUnavailable {
				t.Fatalf("bootstrap reason = %q, want %s", reason, policyAPIsUnavailable)
			}
			message := str(status, "bootstrap", "message")
			for _, want := range tc.wantText {
				if !strings.Contains(message, want) {
					t.Fatalf("bootstrap message %q lacks %q", message, want)
				}
			}
			checkCondition(t, status, "Degraded", "True", policyAPIsUnavailable)
			checkCondition(t, status, "Progressing", "False", policyAPIsUnavailable)
			if legacyBefore != nil {
				live := &apiextv1.CustomResourceDefinition{}
				if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(legacyBefore.Spec, live.Spec) ||
					!reflect.DeepEqual(legacyBefore.Annotations, live.Annotations) {
					t.Fatalf("fresh install changed external CNP CRD: %#v", live)
				}
				if strings.Contains(message, "ClusterNetworkPolicy") && !strings.Contains(message, "v1beta1") {
					t.Fatalf("CNP message lacks version: %q", message)
				}
			}
		})
	}
}

func TestPolicyCRDReadErrorIsPreserved(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, false, false)
	mapper := meta.NewDefaultRESTMapper(nil)
	sentinel := errors.New("policy CRD read failed")
	c := policyTestClient(t, install, mapper, nil, func(funcs *interceptor.Funcs) {
		funcs.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*apiextv1.CustomResourceDefinition); ok && key.Name == adminNetworkPolicyCRD {
				return sentinel
			}
			return c.Get(ctx, key, obj, opts...)
		}
	})
	r := New(c, contractBundle(), nil)
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Reconcile() error = %v, want original error", err)
	}
	current := installationFor(t, c)
	if len(current.GetFinalizers()) != 0 {
		t.Fatalf("failed policy CRD read added finalizers: %v", current.GetFinalizers())
	}
}

func TestEnabledFreshCompatiblePolicyAPIsPassWithoutWrites(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, false, false)
	section(section(install.Object, "spec"), "config")["central"] = map[string]any{"replicas": int64(1)}
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestPackagedCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	node := policyTestNode()
	objects := []client.Object{anp, banp, cnp}
	c := policyTestClient(t, install, mapper, append(objects, node), nil)
	before := map[string]*apiextv1.CustomResourceDefinition{}
	for _, object := range objects {
		before[object.GetName()] = object.(*apiextv1.CustomResourceDefinition).DeepCopy()
	}
	r := New(c, contractBundle(), nil)
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: model.Name}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	current := installationFor(t, c)
	if len(current.GetFinalizers()) != 1 || current.GetFinalizers()[0] != model.Finalizer {
		t.Fatalf("finalizers = %v, want finalizer after accepted prerequisites", current.GetFinalizers())
	}
	for name, expected := range before {
		live := &apiextv1.CustomResourceDefinition{}
		if err := c.Get(ctx, client.ObjectKey{Name: name}, live); err != nil {
			t.Fatal(err)
		}
		if live.ResourceVersion != expected.ResourceVersion || !reflect.DeepEqual(live.Spec, expected.Spec) ||
			!reflect.DeepEqual(live.Annotations, expected.Annotations) {
			t.Fatalf("fresh compatible CRD %s was modified: got %#v, want %#v", name, live, expected)
		}
	}
}

func TestAdoptedPolicyPreflightAllowsLegacyCNPWithoutMutation(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, true, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestLegacyCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	dryRuns, crdUpdates := 0, 0
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, func(funcs *interceptor.Funcs) {
		funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if crd, ok := obj.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
				options := &client.UpdateOptions{}
				options.ApplyOptions(opts)
				if len(options.DryRun) > 0 {
					dryRuns++
				} else {
					crdUpdates++
				}
			}
			return c.Update(ctx, obj, opts...)
		}
	})
	_, w := policyTestAdoptionPass(t, c, install)
	result, err := prepare(ctx, w.Pass)
	if err != nil || !result.Done {
		t.Fatalf("prepare() = %+v, %v; want Done=true", result, err)
	}
	if dryRuns != 1 || crdUpdates != 0 {
		t.Fatalf("preflight dry-runs=%d updates=%d, want 1/0", dryRuns, crdUpdates)
	}
	live := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
		t.Fatal(err)
	}
	if len(live.Spec.Versions) != 1 || live.Spec.Versions[0].Name != policyAPIVersionAlpha2 ||
		!live.Spec.Versions[0].Served || !live.Spec.Versions[0].Storage ||
		live.Annotations[managedUID] != "" {
		t.Fatalf("preflight mutated legacy CNP CRD: %#v", live)
	}
}

func TestAdoptedLegacyCNPConversionUsesDurableWriterBeforeReuse(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, true, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestLegacyCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	crdUpdates := 0
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, func(funcs *interceptor.Funcs) {
		funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if crd, ok := obj.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
				options := &client.UpdateOptions{}
				options.ApplyOptions(opts)
				if len(options.DryRun) == 0 {
					crdUpdates++
					crd.Status.Conditions = []apiextv1.CustomResourceDefinitionCondition{{
						Type: apiextv1.Established, Status: apiextv1.ConditionTrue,
					}}
					establishTestCRD(mapper, crd)
				}
			}
			return c.Update(ctx, obj, opts...)
		}
	})
	_, w := policyTestAdoptionPass(t, c, install)
	result, err := prepare(ctx, w.Pass)
	if err != nil || !result.Done {
		t.Fatalf("prepare() = %+v, %v; want Done=true", result, err)
	}
	if crdUpdates != 0 {
		t.Fatalf("preflight rewrote CNP CRD %d times", crdUpdates)
	}
	result, err = reconcilePolicyAPIs(ctx, w.Pass)
	if err != nil || !result.Done || !result.Changed {
		t.Fatalf("reconcilePolicyAPIs() = %+v, %v; want Done=true Changed=true", result, err)
	}
	if crdUpdates != 1 {
		t.Fatalf("CNP updates = %d, want 1", crdUpdates)
	}
	live := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
		t.Fatal(err)
	}
	if live.UID != "legacy-cnp-crd-uid" {
		t.Fatalf("CNP UID = %q, want preserved identity", live.UID)
	}
	versions := map[string]apiextv1.CustomResourceDefinitionVersion{}
	for _, version := range live.Spec.Versions {
		versions[version.Name] = version
	}
	if alpha := versions[policyAPIVersionAlpha2]; !alpha.Served || alpha.Storage {
		t.Fatalf("v1alpha2 after conversion = %#v", alpha)
	}
	if beta := versions[policyAPIVersionBeta1]; !beta.Served || !beta.Storage {
		t.Fatalf("v1beta1 after conversion = %#v", beta)
	}
	if len(live.OwnerReferences) != 0 {
		t.Fatalf("converted CNP CRD gained owner references: %#v", live.OwnerReferences)
	}
	entry, tracked := w.State.Inventory[model.Key("CustomResourceDefinition", "", clusterNetworkPolicyCRD)]
	if !tracked || !entry.Retain || entry.UID != "legacy-cnp-crd-uid" {
		t.Fatalf("retained CNP inventory entry = %#v, tracked=%t", entry, tracked)
	}

	// A compatible CRD from now on must pass without rewriting or mutating it.
	before := live.DeepCopy()
	result, err = reconcilePolicyAPIs(ctx, w.Pass)
	if err != nil || !result.Done || result.Changed {
		t.Fatalf("reconcilePolicyAPIs() on compatible CNP = %+v, %v", result, err)
	}
	if crdUpdates != 1 {
		t.Fatalf("compatible CNP was rewritten: updates=%d", crdUpdates)
	}
	after := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion != before.ResourceVersion || !reflect.DeepEqual(after.Spec, before.Spec) ||
		!reflect.DeepEqual(after.Annotations, before.Annotations) {
		t.Fatalf("compatible CNP changed after reuse: %#v", after)
	}
}

func TestAdoptedLegacyCNPConversionRecoversInterruptedUpdate(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, true, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestLegacyCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	updateCalls := 0
	lost := false
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, func(funcs *interceptor.Funcs) {
		funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if crd, ok := obj.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
				options := &client.UpdateOptions{}
				options.ApplyOptions(opts)
				if len(options.DryRun) == 0 {
					updateCalls++
					crd.Status.Conditions = []apiextv1.CustomResourceDefinitionCondition{{
						Type: apiextv1.Established, Status: apiextv1.ConditionTrue,
					}}
					establishTestCRD(mapper, crd)
					if err := c.Update(ctx, obj, opts...); err != nil {
						return err
					}
					if !lost {
						lost = true
						return context.DeadlineExceeded
					}
					return nil
				}
			}
			return c.Update(ctx, obj, opts...)
		}
	})
	_, w := policyTestAdoptionPass(t, c, install)
	if result, err := prepare(ctx, w.Pass); err != nil || !result.Done {
		t.Fatalf("prepare() = %+v, %v", result, err)
	}
	if _, err := reconcilePolicyAPIs(ctx, w.Pass); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reconcilePolicyAPIs() error = %v, want lost update", err)
	}
	if updateCalls != 1 {
		t.Fatalf("CNP updates before recovery = %d, want 1", updateCalls)
	}
	reopened := installationFor(t, c)
	r := New(c, contractBundle(), nil)
	restarted := openPass(t, r, reopened)
	if restarted.State.Pending == nil {
		t.Fatal("lost CNP update did not retain a durable pending intent")
	}
	if err := restarted.resolve(ctx); err != nil {
		t.Fatalf("resolve lost CNP update: %v", err)
	}
	entry, tracked := restarted.State.Inventory[model.Key("CustomResourceDefinition", "", clusterNetworkPolicyCRD)]
	if restarted.State.Pending != nil || !tracked || !entry.Retain || entry.UID != "legacy-cnp-crd-uid" {
		t.Fatalf("recovered CNP state: pending=%+v entry=%#v tracked=%t", restarted.State.Pending, entry, tracked)
	}
	restarted.State.Adoption["detectedVersion"] = r.bundle.Version
	restarted.State.Bindings = []model.Binding{{
		Node: "node-a", NodeUID: "node-a-uid", Address: "192.0.2.10",
		NBCID: "nb-cid", NBSID: "nb-sid", SBCID: "sb-cid", SBSID: "sb-sid",
	}}
	restarted.Bindings = restarted.State.Bindings
	result, err := reconcilePolicyAPIs(ctx, restarted.Pass)
	if err != nil || !result.Done || result.Changed {
		t.Fatalf("reconcilePolicyAPIs() after recovery = %+v, %v", result, err)
	}
	if updateCalls != 1 {
		t.Fatalf("recovered CNP update was replayed: calls=%d", updateCalls)
	}
}

func TestAdoptedCompatiblePolicyAPIsAreNotRewritten(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, true, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestPackagedCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	dryRuns, crdUpdates := 0, 0
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, func(funcs *interceptor.Funcs) {
		funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if crd, ok := obj.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
				options := &client.UpdateOptions{}
				options.ApplyOptions(opts)
				if len(options.DryRun) > 0 {
					dryRuns++
				} else {
					crdUpdates++
				}
			}
			return c.Update(ctx, obj, opts...)
		}
	})
	before := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, before); err != nil {
		t.Fatal(err)
	}
	_, w := policyTestAdoptionPass(t, c, install)
	if result, err := prepare(ctx, w.Pass); err != nil || !result.Done {
		t.Fatalf("prepare() = %+v, %v", result, err)
	}
	if result, err := reconcilePolicyAPIs(ctx, w.Pass); err != nil || !result.Done || result.Changed {
		t.Fatalf("reconcilePolicyAPIs() = %+v, %v", result, err)
	}
	if dryRuns != 0 || crdUpdates != 0 {
		t.Fatalf("compatible CRDs touched: dryRuns=%d updates=%d", dryRuns, crdUpdates)
	}
	if len(w.State.Inventory) != 0 {
		t.Fatalf("compatible CRDs entered retained inventory: %#v", w.State.Inventory)
	}
	live := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
		t.Fatal(err)
	}
	if live.ResourceVersion != before.ResourceVersion || !reflect.DeepEqual(live.Spec, before.Spec) ||
		!reflect.DeepEqual(live.Annotations, before.Annotations) ||
		!reflect.DeepEqual(live.OwnerReferences, before.OwnerReferences) {
		t.Fatalf("compatible CNP CRD changed: got %#v, want %#v", live, before)
	}
}

func TestAdoptedPolicyDryRunRejectionReportsUnavailable(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, true, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestLegacyCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, func(funcs *interceptor.Funcs) {
		funcs.Update = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if crd, ok := obj.(*apiextv1.CustomResourceDefinition); ok && crd.Name == clusterNetworkPolicyCRD {
				options := &client.UpdateOptions{}
				options.ApplyOptions(opts)
				if len(options.DryRun) > 0 {
					return apierrors.NewInvalid(
						schema.GroupKind{Group: "apiextensions.k8s.io", Kind: "CustomResourceDefinition"},
						crd.Name, nil,
					)
				}
			}
			return c.Update(ctx, obj, opts...)
		}
	})
	_, w := policyTestAdoptionPass(t, c, install)
	result, err := prepare(ctx, w.Pass)
	if err != nil {
		t.Fatalf("prepare() error = %v", err)
	}
	if result.Done || result.Reason != policyAPIsUnavailable {
		t.Fatalf("prepare() = %+v, want PolicyAPIsUnavailable", result)
	}
	for _, want := range []string{"ClusterNetworkPolicy", "v1beta1", clusterNetworkPolicyCRD, "rejected"} {
		if !strings.Contains(result.Message, want) {
			t.Fatalf("dry-run rejection message %q lacks %q", result.Message, want)
		}
	}
	if str(w.Status, "adoption", "reason") != policyAPIsUnavailable {
		t.Fatalf("adoption status reason = %q, want %s", str(w.Status, "adoption", "reason"), policyAPIsUnavailable)
	}
	live := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
		t.Fatal(err)
	}
	if len(live.Spec.Versions) != 1 || live.Spec.Versions[0].Name != policyAPIVersionAlpha2 {
		t.Fatalf("rejected preflight changed CNP CRD: %#v", live.Spec.Versions)
	}
	if len(w.State.Inventory) != 0 {
		t.Fatalf("rejected preflight populated inventory: %#v", w.State.Inventory)
	}
}

func TestNonAdoptedEnableDoesNotMigrateLegacyCNP(t *testing.T) {
	ctx := t.Context()
	install := policyTestInstallation(true, false, true)
	mapper := meta.NewDefaultRESTMapper(nil)
	anp := policyTestANPCRD(adminNetworkPolicyAPI)
	banp := policyTestANPCRD(baselineAdminNetworkPolicyAPI)
	cnp := policyTestLegacyCNP(t)
	establishTestCRD(mapper, anp)
	establishTestCRD(mapper, banp)
	establishTestCRD(mapper, cnp)
	c := policyTestClient(t, install, mapper, []client.Object{anp, banp, cnp}, nil)
	r, w := policyTestAdoptionPass(t, c, install)
	w.State.Applied = &model.Snapshot{
		Revision: 1, TopologyRevision: 1,
		Config: w.Config, ConfigHash: hash(w.Config), Bundle: r.bundle,
		Bindings: w.State.Bindings,
	}
	w.State.Adoption = map[string]any{}
	result, err := reconcilePolicyAPIs(ctx, w.Pass)
	if err != nil {
		t.Fatalf("reconcilePolicyAPIs() error = %v", err)
	}
	if result.Done || result.Reason != policyAPIsUnavailable {
		t.Fatalf("reconcilePolicyAPIs() = %+v, want PolicyAPIsUnavailable", result)
	}
	live := &apiextv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: clusterNetworkPolicyCRD}, live); err != nil {
		t.Fatal(err)
	}
	if len(live.Spec.Versions) != 1 || live.Spec.Versions[0].Name != policyAPIVersionAlpha2 || live.Spec.Versions[0].Storage != true {
		t.Fatalf("non-adopted enable rewrote CNP CRD: %#v", live.Spec.Versions)
	}
	if len(w.State.Inventory) != 0 {
		t.Fatalf("non-adopted enable recorded retained CNP: %#v", w.State.Inventory)
	}
}
