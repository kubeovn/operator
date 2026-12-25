package resource

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// PreserveLegacySelectors keeps the adopted live selector and the pod template
// labels required by that selector on the desired workload or Service.
func PreserveLegacySelectors(desired, prior client.Object) {
	switch object := desired.(type) {
	case *appsv1.Deployment:
		previous := prior.(*appsv1.Deployment)
		object.Spec.Selector = previous.Spec.Selector.DeepCopy()
		preserveSelectorLabels(&object.Spec.Template, object.Spec.Selector, previous.Spec.Template.Labels)
	case *appsv1.DaemonSet:
		previous := prior.(*appsv1.DaemonSet)
		object.Spec.Selector = previous.Spec.Selector.DeepCopy()
		preserveSelectorLabels(&object.Spec.Template, object.Spec.Selector, previous.Spec.Template.Labels)
	case *corev1.Service:
		previous := prior.(*corev1.Service)
		if object.Spec.Selector[model.SlotLabel] == "" {
			object.Spec.Selector = previous.Spec.Selector
		}
	}
}

func preserveSelectorLabels(pod *corev1.PodTemplateSpec, selector *metav1.LabelSelector, prior map[string]string) {
	if selector == nil {
		return
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	for key, value := range selector.MatchLabels {
		pod.Labels[key] = value
	}
	for _, expression := range selector.MatchExpressions {
		if value, exists := prior[expression.Key]; exists {
			pod.Labels[expression.Key] = value
		} else {
			delete(pod.Labels, expression.Key)
		}
	}
}
