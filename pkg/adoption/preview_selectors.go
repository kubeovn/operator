package adoption

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/resource"
)

func preservePreviewSelectors(targets map[string]client.Object, liveSources map[string]*unstructured.Unstructured) error {
	for key, target := range targets {
		live := liveSources[key]
		if live == nil {
			continue
		}
		var prior client.Object
		switch target.(type) {
		case *appsv1.Deployment:
			prior = &appsv1.Deployment{}
		case *appsv1.DaemonSet:
			prior = &appsv1.DaemonSet{}
		case *corev1.Service:
			prior = &corev1.Service{}
		default:
			continue
		}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(live.Object, prior); err != nil {
			return fmt.Errorf("decode adoption preview source %s: %w", key, err)
		}
		resource.PreserveLegacySelectors(target, prior)
	}
	return nil
}
