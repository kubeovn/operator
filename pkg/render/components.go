package render

import (
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

// Components renders only the non-Central workloads. The caller allocates the
// member Services first and passes their ClusterIPs in slot order.
func Components(in model.RenderInput) ([]client.Object, error) {
	r, err := newComponentRenderer(in)
	if err != nil {
		return nil, fmt.Errorf("render components: %w", err)
	}

	cfg := &r.cfg
	cni := componentCNIAsset
	switch {
	case *cfg.Networking.IPsec.Enabled && *cfg.Features.EnableTProxy:
		cni = componentCNIIPSecTProxyAsset
	case *cfg.Networking.IPsec.Enabled:
		cni = componentCNIIPSecAsset
	case *cfg.Features.EnableTProxy:
		cni = componentCNITProxyAsset
	}

	var objects []client.Object
	for _, workload := range []struct {
		section, asset string
		enabled        bool
	}{
		{"controller", componentControllerAsset, *cfg.Controller.Replicas > 0},
		{"monitor", componentMonitorAsset, *cfg.Monitor.Replicas > 0},
		{"ovsOvn", componentOVSAsset, true},
		{"ovsOvn", componentOVSDPDKAsset, *cfg.OVSOvn.DPDKHybrid.Enabled},
		{"agent", cni, true},
		{"pinger", componentPingerAsset, true},
		{"global", componentInterconnectionAsset, *cfg.Features.EnableOVNInterconnections},
	} {
		if !workload.enabled {
			continue
		}
		obj, err := r.workload(workload.section, workload.asset)
		if err != nil {
			return nil, fmt.Errorf("render %s: %w", workload.asset, err)
		}
		objects = append(objects, obj)
	}
	return objects, nil
}

type componentRenderer struct {
	in      model.RenderInput
	cfg     api.Config
	network componentNetwork
	image   string
}

func newComponentRenderer(in model.RenderInput) (*componentRenderer, error) {
	if in.Namespace == "" || in.UID == "" {
		return nil, errors.New("namespace and Installation UID are required")
	}
	count := len(in.ServiceIPs)
	if count != 1 && count != 3 {
		return nil, fmt.Errorf("OVN_DB_IPS requires one or three member Service IPs, got %d", count)
	}
	if len(in.Bindings) != 0 && len(in.Bindings) != count {
		return nil, fmt.Errorf("OVN_DB_IPS has %d entries for %d bindings", count, len(in.Bindings))
	}
	if _, err := centralAddresses("OVN_DB_IPS", in.ServiceIPs, count, 0); err != nil {
		return nil, err
	}
	image, err := componentImage(in, "kubeovn")
	if err != nil {
		return nil, err
	}

	// Direct render callers may supply partial settings and Go-native maps or
	// slices. Resolve them with the same defaults and validation as admission.
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&in.Config)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		raw = map[string]any{}
	}
	if ns, ok := raw["namespace"]; ok && ns != in.Namespace {
		return nil, fmt.Errorf("config.namespace does not match workload namespace %q", in.Namespace)
	}
	raw["namespace"] = in.Namespace
	if replicas, ok, err := componentInt64At(raw, "central", "replicas"); err != nil {
		return nil, err
	} else if !ok {
		// Partial render inputs still have the exact membership from the Services.
		if err := unstructured.SetNestedField(raw, int64(count), "central", "replicas"); err != nil {
			return nil, err
		}
	} else if replicas != int64(count) {
		return nil, fmt.Errorf("central.replicas %d does not match %d member Service IPs", replicas, count)
	}

	// A zero target means no workload in the render inventory. Admission only
	// accepts positive counts for running Deployments.
	var stopped []string
	for _, name := range []string{"controller", "monitor"} {
		if section, ok := raw[name].(map[string]any); ok && section["replicas"] == int64(0) {
			stopped = append(stopped, name)
			delete(section, "replicas")
		}
	}
	in.Config, err = config.Resolve(raw)
	if err != nil {
		return nil, err
	}
	if err := release.ValidateDPDK(in.Config, nil); err != nil {
		return nil, err
	}
	for _, name := range stopped {
		in.Config[name].(map[string]any)["replicas"] = int64(0)
	}
	r := &componentRenderer{in: in, image: image}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(in.Config, &r.cfg); err != nil {
		return nil, fmt.Errorf("decode component configuration: %w", err)
	}
	ovs, ovn := path.Clean(*r.cfg.OVSOvn.HostPaths.OVS), path.Clean(*r.cfg.OVSOvn.HostPaths.OVN)
	if ovn == "/" || ovs == "/" || ovs == ovn {
		return nil, errors.New("ovsOvn.hostPaths.ovn and ovsOvn.hostPaths.ovs must be distinct non-root directories")
	}
	r.network, err = componentNetworkSettings(in.Config)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// The common part of each component's resolved configuration. Decode optional
// fields without losing the distinction between omitted and empty lists.
type componentPodSettings struct {
	Replicas          *int32                         `json:"replicas"`
	Strategy          appsv1.DeploymentStrategy      `json:"strategy"`
	UpdateStrategy    appsv1.DaemonSetUpdateStrategy `json:"updateStrategy"`
	NodeSelector      map[string]string              `json:"nodeSelector"`
	Tolerations       []corev1.Toleration            `json:"tolerations"`
	Affinity          *corev1.Affinity               `json:"affinity"`
	PriorityClassName string                         `json:"priorityClassName"`
	PodLabels         map[string]string              `json:"podLabels"`
	PodAnnotations    map[string]string              `json:"podAnnotations"`
	Resources         *api.ResourceRequirements      `json:"resources"`
	Logging           *api.LoggingSettings           `json:"logging"`
	StartupProbe      *api.ProbeConfig               `json:"startupProbe"`
	ReadinessProbe    *api.ProbeConfig               `json:"readinessProbe"`
	LivenessProbe     *api.ProbeConfig               `json:"livenessProbe"`
	ExtraArgs         []string                       `json:"extraArgs"`
	ExtraEnv          []corev1.EnvVar                `json:"extraEnv"`
}

func (r *componentRenderer) workload(section, asset string) (client.Object, error) {
	var opts componentPodSettings
	if settings, ok := r.in.Config[section].(map[string]any); ok {
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(settings, &opts); err != nil {
			return nil, err
		}
	}

	var obj client.Object
	var template *corev1.PodTemplateSpec
	var selector *metav1.LabelSelector
	switch asset {
	case componentControllerAsset, componentMonitorAsset, componentInterconnectionAsset:
		d, err := componentLoadDeployment(asset)
		if err != nil {
			return nil, err
		}
		if asset != componentInterconnectionAsset {
			d.Spec.Replicas, d.Spec.Strategy = opts.Replicas, opts.Strategy
		}
		obj, template, selector = d, &d.Spec.Template, d.Spec.Selector
	default:
		ds, err := componentLoadDaemonSet(asset)
		if err != nil {
			return nil, err
		}
		ds.Spec.UpdateStrategy = opts.UpdateStrategy
		obj, template, selector = ds, &ds.Spec.Template, ds.Spec.Selector
	}

	obj.SetNamespace(r.in.Namespace)
	obj.SetOwnerReferences([]metav1.OwnerReference{model.Owner(r.in.UID)})
	labels := maps.Clone(selector.MatchLabels)
	if r.in.Bundle.Version != "" {
		labels["app.kubernetes.io/version"] = r.in.Bundle.Version
	}
	obj.SetLabels(labels)
	// The writer restores each adopted object's full recorded selector. Keep
	// both conventions on the template for legacy and v2 Service backends.
	maps.Copy(template.Labels, selector.MatchLabels)
	r.placement(template, &opts, asset)
	if err := r.containers(template, &opts, asset); err != nil {
		return nil, err
	}
	return obj, nil
}

func (r *componentRenderer) placement(template *corev1.PodTemplateSpec, opts *componentPodSettings, asset string) {
	pod := &template.Spec
	maps.Copy(template.Labels, opts.PodLabels)
	template.Annotations = opts.PodAnnotations
	if opts.PriorityClassName != "" {
		pod.PriorityClassName = opts.PriorityClassName
	}
	if opts.Tolerations != nil {
		pod.Tolerations = opts.Tolerations
	}
	if opts.NodeSelector != nil {
		pod.NodeSelector = opts.NodeSelector
	}
	if opts.Affinity != nil {
		// Imported affinity already includes all of the source's terms.
		pod.Affinity = opts.Affinity
	} else if pod.Affinity != nil {
		if r.in.Legacy {
			anti := pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
			anti[0].LabelSelector.MatchLabels = map[string]string{"app": template.Labels["app"]}
		}
		if asset == componentMonitorAsset || asset == componentInterconnectionAsset {
			// The monitor reads local OVN sockets. Use the installation's
			// master labels, including on clusters with a custom selector.
			required := r.cfg.Central.NodeSelector
			node := pod.Affinity.NodeAffinity
			if len(required) == 0 {
				pod.Affinity.NodeAffinity = nil
			} else {
				term := &node.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0]
				term.MatchExpressions = nil
				for _, key := range slices.Sorted(maps.Keys(required)) {
					term.MatchExpressions = append(term.MatchExpressions, corev1.NodeSelectorRequirement{
						Key: key, Operator: corev1.NodeSelectorOpIn, Values: []string{required[key]},
					})
				}
			}
		}
	}

	if *r.cfg.OVSOvn.DPDKHybrid.Enabled && (asset == componentOVSAsset || asset == componentOVSDPDKAsset) {
		componentDatapathPlacement(pod, asset == componentOVSDPDKAsset)
	}
}

func componentDatapathPlacement(pod *corev1.PodSpec, dpdk bool) {
	const label = "ovn.kubernetes.io/ovs_dp_type"
	if dpdk {
		if pod.NodeSelector == nil {
			pod.NodeSelector = make(map[string]string)
		}
		pod.NodeSelector[label] = "userspace"
		pod.NodeSelector[corev1.LabelArchStable] = "amd64"
		return
	}
	// Required terms are ORed. Exclude userspace nodes in every kernel term
	// so the two DaemonSets never start OVS on the same host.
	if pod.Affinity == nil {
		pod.Affinity = &corev1.Affinity{}
	}
	if pod.Affinity.NodeAffinity == nil {
		pod.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	node := pod.Affinity.NodeAffinity
	if node.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		node.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{}}}
	}
	terms := node.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	for i := range terms {
		terms[i].MatchExpressions = append(terms[i].MatchExpressions, corev1.NodeSelectorRequirement{
			Key: label, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"userspace"},
		})
	}
}
