// Package helmimport reads a deployed Kube-OVN release and its Kubernetes
// evidence. Only the adoption reconciler may publish or act on that evidence.
package helmimport

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// Source contains only verified inputs. Namespace is the workload namespace,
// Version is the component version, and Revision is the Helm revision.
// ImageDigest stays empty when no single registry digest represents the source.
// Bindings follow NODE_IPS and record the database host path. Adoption uses
// DB.Observe to verify the live mount and database identities.
type Source struct {
	Config                                map[string]any
	Namespace, Hash, Version, ImageDigest string
	Revision                              int64
	Bindings                              []model.Binding
	Resources                             map[string]types.UID
	Shared                                *appsv1.Deployment
	AccountPullSecrets                    map[string]bool
	Drift                                 []string
}

type workload struct {
	name, component string
	template        corev1.PodTemplateSpec
	manifest        corev1.PodTemplateSpec
	live            *unstructured.Unstructured
}

type snapshot struct {
	*Source
	reader    client.Reader
	release   *release
	values    map[string]any
	workloads []workload
	accounts  map[string]account
	services  map[string]*corev1.Service
	nodes     []corev1.Node
	pods      map[types.UID]*corev1.Pod
	images    map[string]string
	observed  map[string]any
	natImage  string
}

// Import is read-only. Narrow the client to Reader at the package boundary.
func Import(ctx context.Context, c client.Client, name, namespace string) (*Source, error) {
	r, err := deployed(ctx, c, name, namespace)
	if err != nil {
		return nil, err
	}
	s := &snapshot{
		Source: &Source{Revision: r.Version, Resources: map[string]types.UID{}, AccountPullSecrets: map[string]bool{}, Config: map[string]any{}},
		reader: c, release: r, values: merge(r.Chart.Values, r.Config),
		accounts: map[string]account{}, services: map[string]*corev1.Service{},
		images: map[string]string{}, observed: map[string]any{},
	}
	if err := s.inventory(ctx); err != nil {
		return nil, err
	}
	if err := s.bind(ctx); err != nil {
		return nil, err
	}
	if err := s.endpoints(ctx); err != nil {
		return nil, err
	}
	if err := s.configure(); err != nil {
		return nil, err
	}
	slices.Sort(s.Drift)
	s.Drift = slices.Compact(s.Drift)

	// Include stable, non-secret source inputs only. The adoption layer binds
	// this hash to the Installation UID and the two live database identities.
	ips := map[string][]string{}
	selectors := map[string]any{}
	for name, svc := range s.services {
		selectors["Service/"+name] = svc.Spec.Selector
		ips[name] = svc.Spec.ClusterIPs
		if len(ips[name]) == 0 {
			ips[name] = []string{svc.Spec.ClusterIP}
		}
	}
	for _, w := range s.workloads {
		selectors[w.name] = map[string]any{"selector": get(w.live.Object, "spec.selector"), "labels": w.template.Labels, "account": w.template.Spec.ServiceAccountName}
	}
	evidence := map[string]any{
		"release": name, "namespace": namespace, "revision": r.Version, "chart": r.Chart.Metadata,
		"images": s.images, "digest": s.ImageDigest, "version": s.Version, "config": s.Config,
		"bindings": s.Bindings, "resources": s.Resources, "serviceIPs": ips, "selectors": selectors, "accounts": s.AccountPullSecrets,
	}
	data, err := json.Marshal(evidence)
	if err != nil {
		return nil, fmt.Errorf("encode Helm evidence: %w", err)
	}
	s.Hash = fmt.Sprintf("%x", sha256.Sum256(data))
	return s.Source, nil
}

func (s *snapshot) inventory(ctx context.Context) error {
	docs := yaml.NewYAMLReader(bufio.NewReader(strings.NewReader(s.release.Manifest)))
	var objects []*unstructured.Unstructured
	for {
		doc, err := docs.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read Helm manifest: %w", err)
		}
		u := &unstructured.Unstructured{}
		if err := yaml.UnmarshalStrict(doc, &u.Object); err != nil {
			return errors.New("invalid Helm manifest YAML")
		}
		if len(u.Object) == 0 || u.GetAnnotations()["helm.sh/hook"] != "" {
			continue
		}
		if u.GetName() == "" {
			return errors.New("unnamed resource in Helm manifest")
		}
		if cluster, ok := resourceScope(u.GetKind(), u.GetAPIVersion()); !ok {
			return fmt.Errorf("unsupported Helm manifest kind or API version for %s", u.GetKind())
		} else if cluster {
			if u.GetNamespace() != "" {
				return fmt.Errorf("cluster-scoped %s has a namespace", u.GetKind())
			}
		} else if u.GetNamespace() == "" {
			u.SetNamespace(s.release.Namespace)
		}
		if u.GetKind() == "Deployment" && u.GetName() == "ovn-central" {
			if s.Namespace != "" {
				return errors.New("multiple shared ovn-central Deployments")
			}
			s.Namespace = u.GetNamespace()
		}
		objects = append(objects, u)
	}
	if s.Namespace == "" {
		return errors.New("unsupported release profile: missing shared ovn-central Deployment")
	}
	if ns, ok := s.values["namespace"]; ok && ns != s.Namespace {
		return errors.New("values.namespace conflicts with ovn-central workload namespace")
	}
	seen := map[types.UID]string{}
	for _, want := range objects {
		kind, ns, name := want.GetKind(), want.GetNamespace(), want.GetName()
		key := model.Key(kind, ns, name)
		if ns != "" && ns != s.Namespace && (key != "ConfigMap/kube-public/cni-kube-ovn") {
			return fmt.Errorf("%s outside workload namespace", key)
		}
		if _, exists := s.Resources[key]; exists {
			return fmt.Errorf("duplicate Helm resource %s", key)
		}
		if (kind == "Secret" || kind == "ConfigMap") && strings.HasPrefix(name, "sh.helm.release.v1.") {
			return errors.New("helm release storage cannot be part of the resource inventory")
		}
		if kind == "PersistentVolumeClaim" {
			return fmt.Errorf("unsupported Central storage or layout: %s", key)
		}
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(want.GroupVersionKind())
		if err := s.reader.Get(ctx, client.ObjectKeyFromObject(want), live); err != nil {
			return fmt.Errorf("read Helm resource %s: %w", key, err)
		}
		uid := live.GetUID()
		if uid == "" || want.GetUID() != "" && uid != want.GetUID() || seen[uid] != "" {
			return fmt.Errorf("missing, duplicated or changed UID for %s", key)
		}
		if live.GetDeletionTimestamp() != nil || metav1.GetControllerOf(live) != nil ||
			live.GetAnnotations()["meta.helm.sh/release-name"] != s.release.Name ||
			live.GetAnnotations()["meta.helm.sh/release-namespace"] != s.release.Namespace ||
			live.GetLabels()["app.kubernetes.io/managed-by"] != "Helm" {
			return fmt.Errorf("cannot verify exclusive Helm ownership of %s", key)
		}
		seen[uid], s.Resources[key] = key, uid
		if err := s.collect(want, live); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if kind != "Secret" {
			for _, field := range []string{"spec", "data", "imagePullSecrets", "rules", "subjects", "roleRef"} {
				if v, ok := want.Object[field]; ok && !matchesManifest(v, live.Object[field]) {
					s.Drift = append(s.Drift, key+"."+field+" differs from Helm manifest")
				}
			}
		}
	}
	return nil
}

// Ignore fields added by API defaulting and controllers, including Service
// allocations. Report paths only: ConfigMaps and arguments can contain secrets.
func matchesManifest(want, live any) bool {
	switch v := want.(type) {
	case map[string]any:
		m, ok := live.(map[string]any)
		if !ok {
			return live == nil && len(v) == 0
		}
		for k, child := range v {
			if !matchesManifest(child, m[k]) {
				return false
			}
		}
		return true
	case []any:
		a, ok := live.([]any)
		if !ok || len(v) != len(a) {
			return false
		}
		for i, child := range v {
			if !matchesManifest(child, a[i]) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(want, live)
	}
}

// Only inventory kinds whose keys the adoption journal can subsequently verify.
func resourceScope(kind, api string) (cluster, ok bool) {
	switch kind {
	case "Service", "ConfigMap", "Secret", "ServiceAccount", "PersistentVolumeClaim", "Namespace":
		return kind == "Namespace", api == "v1"
	case "Deployment", "DaemonSet":
		return false, api == "apps/v1"
	case "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding":
		return strings.HasPrefix(kind, "Cluster"), api == "rbac.authorization.k8s.io/v1"
	case "CustomResourceDefinition":
		return true, api == "apiextensions.k8s.io/v1"
	case "PriorityClass":
		return true, api == "scheduling.k8s.io/v1"
	case "ValidatingWebhookConfiguration", "MutatingWebhookConfiguration":
		return true, api == "admissionregistration.k8s.io/v1"
	case "PodDisruptionBudget":
		return false, api == "policy/v1"
	case "NetworkPolicy":
		return false, api == "networking.k8s.io/v1"
	default:
		return false, false
	}
}

var components = map[string]string{
	"ovn-central": "central", "kube-ovn-controller": "controller", "kube-ovn-monitor": "monitor",
	"ovs-ovn": "ovsOvn", "kube-ovn-cni": "agent", "kube-ovn-pinger": "pinger", "ovn-ic-controller": "ic", "ovs-ovn-dpdk": "dpdk",
}

func (s *snapshot) collect(want, live *unstructured.Unstructured) error {
	name := live.GetName()
	converter := runtime.DefaultUnstructuredConverter
	switch live.GetKind() {
	case "Deployment", "DaemonSet":
		comp := components[name]
		if comp == "" || (live.GetKind() == "Deployment") != (comp == "central" || comp == "controller" || comp == "monitor" || comp == "ic") {
			return errors.New("unsupported source workload or dedicated Central layout")
		}
		w := workload{name: name, component: comp, live: live}
		for _, pair := range []struct {
			u *unstructured.Unstructured
			t *corev1.PodTemplateSpec
		}{{want, &w.manifest}, {live, &w.template}} {
			spec, _, _ := unstructured.NestedMap(pair.u.Object, "spec", "template")
			if converter.FromUnstructured(spec, pair.t) != nil || len(pair.t.Spec.Containers) == 0 {
				return errors.New("invalid workload template")
			}
			// Compare canonical resource quantities and empty values, e.g.
			// 1000m and 1 are the same CPU request.
			normalized, err := converter.ToUnstructured(pair.t)
			if err != nil {
				return errors.New("cannot normalize workload template")
			}
			if err := unstructured.SetNestedMap(pair.u.Object, normalized, "spec", "template"); err != nil {
				return err
			}
		}
		if !reflect.DeepEqual(get(want.Object, "spec.selector"), get(live.Object, "spec.selector")) {
			return errors.New("workload selector changed from Helm manifest")
		}
		// A field absent from the release can have been added after install.
		for _, field := range []string{"strategy", "updateStrategy", "template.spec.imagePullSecrets", "template.spec.nodeSelector", "template.spec.affinity", "template.spec.tolerations"} {
			key := "spec." + field
			a, b := get(want.Object, key), get(live.Object, key)
			if a == nil && matchesManifest(b, nil) {
				continue
			}
			if !reflect.DeepEqual(a, b) {
				s.Drift = append(s.Drift, model.Key(live.GetKind(), s.Namespace, name)+"."+key+" differs from Helm manifest")
			}
		}
		for i, c := range w.template.Spec.Containers {
			if i < len(w.manifest.Spec.Containers) && !apiequality.Semantic.DeepEqual(w.manifest.Spec.Containers[i].Resources, c.Resources) {
				s.Drift = append(s.Drift, name+"/"+c.Name+".resources differs from Helm manifest")
			}
		}
		if comp == "central" {
			s.Shared = &appsv1.Deployment{}
			if converter.FromUnstructured(live.Object, s.Shared) != nil {
				return errors.New("invalid shared Deployment")
			}
			if replicas := get(want.Object, "spec.replicas"); replicas != nil && replicas != get(live.Object, "spec.replicas") {
				return errors.New("shared replica count changed from Helm manifest")
			}
			// The journal only needs the original template and Deployment
			// identity, never another controller's serialized object history.
			s.Shared.ManagedFields = nil
			delete(s.Shared.Annotations, corev1.LastAppliedConfigAnnotation)
			for _, annotations := range []map[string]string{s.Shared.Annotations, s.Shared.Spec.Template.Annotations} {
				for k, v := range annotations {
					if sensitive(k, v) {
						return errors.New("cannot journal sensitive Central annotations")
					}
				}
			}
		}
		s.workloads = append(s.workloads, w)
	case "Service":
		svc := &corev1.Service{}
		if converter.FromUnstructured(live.Object, svc) != nil {
			return errors.New("invalid Service")
		}
		if !reflect.DeepEqual(get(want.Object, "spec.selector"), get(live.Object, "spec.selector")) {
			return errors.New("service selector changed from Helm manifest")
		}
		s.services[name] = svc
	case "ServiceAccount":
		var a, b corev1.ServiceAccount
		if converter.FromUnstructured(want.Object, &a) != nil || converter.FromUnstructured(live.Object, &b) != nil {
			return errors.New("invalid ServiceAccount")
		}
		s.accounts[name] = account{a.ImagePullSecrets, b.ImagePullSecrets}
	case "ConfigMap":
		switch name {
		case "ovn-vpc-nat-config":
			s.natImage, _ = get(live.Object, "data.image").(string)
			if s.natImage == "" {
				return errors.New("missing data.image")
			}
		case "ovn-vpc-nat-gw-config":
			return s.setting("natGw.enabled", get(live.Object, "data.enable-vpc-nat-gw"), boolean)
		}
	}
	return nil
}
