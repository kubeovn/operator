package resource

import (
	"maps"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestPreserveLegacySelectorsKeepsWorkloadSelectorsAndRequiredLabels(t *testing.T) {
	tests := []struct {
		name    string
		desired client.Object
		prior   client.Object
		extract func(client.Object) (*metav1.LabelSelector, map[string]string)
	}{
		{
			name:    "Deployment",
			desired: &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Selector: renderedSelector(), Template: renderedTemplate()}},
			prior:   &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Selector: legacySelector(), Template: legacyTemplate()}},
			extract: deploymentSelectorAndLabels,
		},
		{
			name:    "DaemonSet",
			desired: &appsv1.DaemonSet{Spec: appsv1.DaemonSetSpec{Selector: renderedSelector(), Template: renderedTemplate()}},
			prior:   &appsv1.DaemonSet{Spec: appsv1.DaemonSetSpec{Selector: legacySelector(), Template: legacyTemplate()}},
			extract: daemonSetSelectorAndLabels,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			priorSelector, _ := tt.extract(tt.prior)
			expectedSelector := priorSelector.DeepCopy()

			PreserveLegacySelectors(tt.desired, tt.prior)
			gotSelector, gotLabels := tt.extract(tt.desired)

			if !reflect.DeepEqual(gotSelector, expectedSelector) {
				t.Fatalf("selector = %#v, want %#v", gotSelector, expectedSelector)
			}
			wantLabels := map[string]string{
				"app":                       "legacy",
				"static":                    "from-live",
				"app.kubernetes.io/name":    "rendered",
				"app.kubernetes.io/part-of": "kube-ovn",
				"unrelated-template-label":  "rendered",
				"not-a-selector-label":      "preserved",
			}
			if _, exists := gotLabels["absent-from-live"]; exists {
				t.Fatalf("selector expression label absent from the live template was not removed: %#v", gotLabels)
			}
			for key, want := range wantLabels {
				if got := gotLabels[key]; got != want {
					t.Errorf("template label %q = %q, want %q", key, got, want)
				}
			}
			if !maps.Equal(gotLabels, wantLabels) {
				t.Fatalf("template labels = %#v, want %#v", gotLabels, wantLabels)
			}
		})
	}
}

func TestPreserveLegacySelectorsKeepsLegacyServiceButNotMemberService(t *testing.T) {
	prior := &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "legacy"}}}
	legacy := &corev1.Service{Spec: corev1.ServiceSpec{Selector: map[string]string{"app.kubernetes.io/name": "rendered"}}}
	PreserveLegacySelectors(legacy, prior)
	if want := map[string]string{"app": "legacy"}; !maps.Equal(legacy.Spec.Selector, want) {
		t.Fatalf("legacy Service selector = %#v, want %#v", legacy.Spec.Selector, want)
	}

	memberSelector := map[string]string{
		"app.kubernetes.io/name": "ovn-central",
		model.SlotLabel:          model.SlotName(0),
	}
	member := &corev1.Service{Spec: corev1.ServiceSpec{Selector: maps.Clone(memberSelector)}}
	PreserveLegacySelectors(member, prior)
	if !maps.Equal(member.Spec.Selector, memberSelector) {
		t.Fatalf("member Service selector = %#v, want %#v", member.Spec.Selector, memberSelector)
	}
}

func legacySelector() *metav1.LabelSelector {
	return &metav1.LabelSelector{
		MatchLabels: map[string]string{"app": "legacy"},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{Key: "static", Operator: metav1.LabelSelectorOpIn, Values: []string{"from-live"}},
			{Key: "absent-from-live", Operator: metav1.LabelSelectorOpDoesNotExist},
		},
	}
}

func renderedSelector() *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{
		"app.kubernetes.io/name":    "rendered",
		"app.kubernetes.io/part-of": "kube-ovn",
	}}
}

func legacyTemplate() corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
		"app":             "legacy",
		"static":          "from-live",
		"non-selector":    "legacy",
		"unused-template": "legacy",
	}}}
}

func renderedTemplate() corev1.PodTemplateSpec {
	return corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
		"app.kubernetes.io/name":    "rendered",
		"app.kubernetes.io/part-of": "kube-ovn",
		"static":                    "rendered",
		"absent-from-live":          "rendered",
		"unrelated-template-label":  "rendered",
		"not-a-selector-label":      "preserved",
	}}}
}

func deploymentSelectorAndLabels(object client.Object) (*metav1.LabelSelector, map[string]string) {
	deployment := object.(*appsv1.Deployment)
	return deployment.Spec.Selector, deployment.Spec.Template.Labels
}

func daemonSetSelectorAndLabels(object client.Object) (*metav1.LabelSelector, map[string]string) {
	daemonSet := object.(*appsv1.DaemonSet)
	return daemonSet.Spec.Selector, daemonSet.Spec.Template.Labels
}
