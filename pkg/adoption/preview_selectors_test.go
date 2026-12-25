package adoption

import (
	"maps"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestPreviewLegacySelectorsMatchReconciliation(t *testing.T) {
	const namespace = "kube-system"
	oldSelector := &metav1.LabelSelector{
		MatchLabels: map[string]string{"app": "legacy"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "static", Operator: metav1.LabelSelectorOpIn, Values: []string{"legacy"}},
			{Key: "absent-from-live", Operator: metav1.LabelSelectorOpDoesNotExist},
		},
	}
	newSelector := &metav1.LabelSelector{MatchLabels: map[string]string{
		"app.kubernetes.io/name":    "rendered",
		"app.kubernetes.io/part-of": "kube-ovn",
	}}
	oldPodLabels := map[string]string{
		"app":    "legacy",
		"static": "legacy",
	}
	newPodLabels := map[string]string{
		"app.kubernetes.io/name":    "rendered",
		"app.kubernetes.io/part-of": "kube-ovn",
		"static":                    "rendered",
		"absent-from-live":          "rendered",
	}

	deploymentKey := model.Key("Deployment", namespace, "kube-ovn-controller")
	daemonSetKey := model.Key("DaemonSet", namespace, "ovs-ovn")
	serviceKey := model.Key("Service", namespace, "kube-ovn-controller")
	memberServiceKey := model.Key("Service", namespace, model.CentralName(0))
	createdDeploymentKey := model.Key("Deployment", namespace, model.CentralName(0))

	renderedDeployment := testPreviewDeployment(namespace, "kube-ovn-controller", newSelector, newPodLabels)
	renderedDaemonSet := testPreviewDaemonSet(namespace, "ovs-ovn", newSelector, newPodLabels)
	renderedService := testPreviewService(namespace, "kube-ovn-controller", map[string]string{"app.kubernetes.io/name": "rendered"})
	memberService := testPreviewService(namespace, model.CentralName(0), map[string]string{
		model.SlotLabel:          model.SlotName(0),
		"app.kubernetes.io/name": "ovn-central",
	})
	createdDeployment := testPreviewDeployment(namespace, model.CentralName(0), newSelector, newPodLabels)

	targets := map[string]client.Object{
		deploymentKey:        renderedDeployment,
		daemonSetKey:         renderedDaemonSet,
		serviceKey:           renderedService,
		memberServiceKey:     memberService,
		createdDeploymentKey: createdDeployment,
	}
	liveSources := map[string]*unstructured.Unstructured{
		deploymentKey:    previewLiveObject(t, testPreviewDeployment(namespace, "kube-ovn-controller", oldSelector, oldPodLabels)),
		daemonSetKey:     previewLiveObject(t, testPreviewDaemonSet(namespace, "ovs-ovn", oldSelector, oldPodLabels)),
		serviceKey:       previewLiveObject(t, testPreviewService(namespace, "kube-ovn-controller", map[string]string{"app": "legacy"})),
		memberServiceKey: previewLiveObject(t, testPreviewService(namespace, model.CentralName(0), map[string]string{"app": "legacy"})),
	}
	if err := preservePreviewSelectors(targets, liveSources); err != nil {
		t.Fatalf("preservePreviewSelectors() error = %v", err)
	}

	p := &model.Pass{
		RenderInput: model.RenderInput{Namespace: namespace},
		State: &model.State{Source: map[string]types.UID{
			deploymentKey: "deployment-uid",
			daemonSetKey:  "daemonset-uid",
			serviceKey:    "service-uid",
		}},
	}
	resources, creates, err := previewResources(p, targets, liveSources, nil)
	if err != nil {
		t.Fatalf("previewResources() error = %v", err)
	}
	for _, resource := range resources {
		for _, change := range resource.Changes {
			if change.Path == "spec.selector" || strings.HasPrefix(change.Path, "spec.selector.") {
				t.Errorf("%s/%s still reports selector change %#v", resource.Kind, resource.Name, change)
			}
		}
		switch resource.Kind {
		case "Deployment", "DaemonSet":
			if !maps.Equal(resource.Selector, oldSelector.MatchLabels) {
				t.Errorf("%s selector = %#v, want %#v", resource.Name, resource.Selector, oldSelector.MatchLabels)
			}
			if resource.PodLabels["static"] != "legacy" || resource.PodLabels["app"] != "legacy" {
				t.Errorf("%s pod labels = %#v, want legacy selector labels", resource.Name, resource.PodLabels)
			}
			if _, exists := resource.PodLabels["absent-from-live"]; exists {
				t.Errorf("%s pod labels retained expression label absent from live template: %#v", resource.Name, resource.PodLabels)
			}
		case "Service":
			if !maps.Equal(resource.Selector, map[string]string{"app": "legacy"}) {
				t.Errorf("Service selector = %#v, want legacy selector", resource.Selector)
			}
		}
	}

	if got := memberService.Spec.Selector; got[model.SlotLabel] != model.SlotName(0) || got["app"] == "legacy" {
		t.Fatalf("member Service selector = %#v, want rendered slot selector", got)
	}
	if got := createdDeployment.Spec.Selector; !reflect.DeepEqual(got, newSelector) {
		t.Fatalf("new Deployment selector = %#v, want %#v", got, newSelector)
	}
	memberCreate := findPreviewResource(creates, "Service", model.CentralName(0))
	if memberCreate == nil || memberCreate.Selector[model.SlotLabel] != model.SlotName(0) {
		t.Fatalf("member Service create preview = %#v, want slot selector", memberCreate)
	}
	created := findPreviewResource(creates, "Deployment", model.CentralName(0))
	if created == nil || !maps.Equal(created.Selector, newSelector.MatchLabels) {
		t.Fatalf("new Deployment create preview = %#v, want rendered selector", created)
	}
}

func testPreviewDeployment(namespace, name string, selector *metav1.LabelSelector, labels map[string]string) *appsv1.Deployment {
	return &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: appsv1.DeploymentSpec{
			Selector: selector,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}},
		},
	}
}

func testPreviewDaemonSet(namespace, name string, selector *metav1.LabelSelector, labels map[string]string) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: selector,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}},
		},
	}
}

func testPreviewService(namespace, name string, selector map[string]string) *corev1.Service {
	return &corev1.Service{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: selector,
		},
	}
}

func previewLiveObject(t *testing.T, object client.Object) *unstructured.Unstructured {
	t.Helper()
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(object)
	if err != nil {
		t.Fatalf("convert live object: %v", err)
	}
	live := &unstructured.Unstructured{Object: raw}
	live.SetGroupVersionKind(object.GetObjectKind().GroupVersionKind())
	return live
}

func findPreviewResource(resources []previewResource, kind, name string) *previewResource {
	for i := range resources {
		if resources[i].Kind == kind && resources[i].Name == name {
			return &resources[i]
		}
	}
	return nil
}
