package resource

import (
	"context"
	"errors"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	k8sresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	testNamespace       = "kube-ovn"
	installationUID     = types.UID("installation-uid")
	objectUID           = types.UID("object-uid")
	testResourceVersion = "17"
)

func TestApplyCreatesMissingObject(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	desired := desiredDeployment()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}

	written, changed, err := Apply(context.Background(), c, desired, nil, "", false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	if written == desired {
		t.Fatal("Apply() returned the input desired object instead of a copy")
	}
	if len(desired.OwnerReferences) != 1 {
		t.Fatalf("Apply() mutated desired owner references: %#v", desired.OwnerReferences)
	}

	live := &appsv1.Deployment{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(desired), live); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if live.Name != desired.Name || live.Namespace != desired.Namespace {
		t.Fatalf("created object identity = %s/%s, want %s/%s", live.Namespace, live.Name, desired.Namespace, desired.Name)
	}
	if len(live.OwnerReferences) != 1 || live.OwnerReferences[0].UID != installationUID {
		t.Fatalf("created owner references = %#v", live.OwnerReferences)
	}
	if *live.Spec.Replicas != 3 {
		t.Fatalf("created replicas = %d, want 3", *live.Spec.Replicas)
	}
}

func TestApplyNoOpSkipsWriteAndPreservesDefaults(t *testing.T) {
	t.Parallel()
	live := desiredConfigMap()
	live.UID = objectUID
	initialRV := testResourceVersion
	live.ResourceVersion = initialRV
	live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	live.Finalizers = []string{"example.com/external-protection"}
	live.Labels["external"] = "keep"
	live.Annotations["external"] = "keep"
	live.Data["external"] = "keep"

	base := newClient(t, live)
	updateCalls := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updateCalls++
			return underlying.Update(ctx, obj, opts...)
		},
	})
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	previous := desired.DeepCopy()

	written, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if changed {
		t.Fatal("Apply() changed = true, want false")
	}
	if updateCalls != 0 {
		t.Fatalf("Update() calls = %d, want 0", updateCalls)
	}
	configMap, ok := written.(*corev1.ConfigMap)
	if !ok {
		t.Fatalf("written type = %T, want *v1.ConfigMap", written)
	}
	if !reflect.DeepEqual(configMap.Finalizers, []string{"example.com/external-protection"}) {
		t.Fatalf("finalizers = %#v", configMap.Finalizers)
	}
	if configMap.Labels["external"] != "keep" || configMap.Annotations["external"] != "keep" || configMap.Data["external"] != "keep" {
		t.Fatalf("external fields not preserved: labels=%v annotations=%v data=%v", configMap.Labels, configMap.Annotations, configMap.Data)
	}
}

func TestApplyReconcilesManagedFieldsAndPreservesInjectedEntries(t *testing.T) {
	t.Parallel()
	three := int32(3)
	thirty := int64(30)
	trueValue := true
	falseValue := false

	live := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "kube-ovn-controller",
			Namespace:       testNamespace,
			UID:             objectUID,
			ResourceVersion: testResourceVersion,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Finalizers:      []string{"external.example.com/finalizer"},
			Labels: map[string]string{
				"managed":  "old",
				"removed":  "yes",
				"external": "keep",
			},
			Annotations: map[string]string{
				"managed":  "old",
				"removed":  "yes",
				"external": "keep",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &three,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app":          "kube-ovn-controller",
						"managed-pod":  "old",
						"removed-pod":  "yes",
						"injected-pod": "keep",
					},
					Annotations: map[string]string{"injected-pod": "keep"},
				},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &thirty,
					EnableServiceLinks:            &trueValue,
					Containers: []corev1.Container{
						{
							Name:                     "kube-ovn-controller",
							Image:                    "registry.example/controller:old",
							TerminationMessagePath:   "/dev/termination-log",
							TerminationMessagePolicy: corev1.TerminationMessageReadFile,
							Env: []corev1.EnvVar{
								{Name: "MANAGED", Value: "old"},
								{Name: "OLD_MANAGED", Value: "remove"},
								{Name: "INJECTED", Value: "keep"},
								{Name: "SWITCH", Value: "old"},
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									Exec: &corev1.ExecAction{Command: []string{"old-check"}},
								},
								InitialDelaySeconds: 7,
							},
							EnvFrom: []corev1.EnvFromSource{{
								Prefix: "PREFIX",
								ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{
									Name: "old-settings",
								}},
							}},
							VolumeMounts: []corev1.VolumeMount{{Name: "injected", MountPath: "/injected"}},
						},
						{
							Name:  "injected-sidecar",
							Image: "registry.example/sidecar:v1",
						},
					},
				},
			},
		},
	}
	base := newClient(t, live)
	observedRV := ""
	updateCalls := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updateCalls++
			observedRV = obj.GetResourceVersion()
			return underlying.Update(ctx, obj, opts...)
		},
	})

	previous := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels: map[string]string{
				"managed": "old",
				"removed": "yes",
			},
			Annotations: map[string]string{
				"managed": "old",
				"removed": "yes",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &three,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					"app":         "kube-ovn-controller",
					"managed-pod": "old",
					"removed-pod": "yes",
				}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:  "kube-ovn-controller",
					Image: "registry.example/controller:old",
					Env: []corev1.EnvVar{
						{Name: "MANAGED", Value: "old"},
						{Name: "OLD_MANAGED", Value: "remove"},
						{Name: "SWITCH", Value: "old"},
					},
					EnvFrom: []corev1.EnvFromSource{{
						Prefix: "PREFIX",
						ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{
							Name: "old-settings",
						}},
					}},
					LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"old-check"}}}},
				}}},
			},
		},
	}
	zero := int32(0)
	desired := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels:          map[string]string{"managed": "new"},
			Annotations:     map[string]string{"managed": "new"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &zero,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					"app":         "kube-ovn-controller",
					"managed-pod": "new",
				}},
				Spec: corev1.PodSpec{
					EnableServiceLinks: &falseValue,
					Containers: []corev1.Container{{
						Name:  "kube-ovn-controller",
						Image: "registry.example/controller:new",
						Env: []corev1.EnvVar{
							{Name: "MANAGED", Value: "new"},
							{Name: "NEW", Value: "add"},
							{Name: "SWITCH", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "settings"}, Key: "switch"}}},
						},
						EnvFrom: []corev1.EnvFromSource{{
							Prefix: "PREFIX",
							SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{
								Name: "new-settings",
							}},
						}},
						LivenessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8080)},
							},
							PeriodSeconds: 10,
						},
					}},
				},
			},
		},
	}

	_, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	if updateCalls != 1 {
		t.Fatalf("Update() calls = %d, want 1", updateCalls)
	}
	if observedRV != testResourceVersion {
		t.Fatalf("Update() resourceVersion = %q, want %q", observedRV, testResourceVersion)
	}

	got := &appsv1.Deployment{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Labels["managed"] != "new" || got.Labels["external"] != "keep" {
		t.Fatalf("labels = %#v", got.Labels)
	}
	if _, ok := got.Labels["removed"]; ok {
		t.Fatalf("removed label still present: %#v", got.Labels)
	}
	if got.Annotations["managed"] != "new" || got.Annotations["external"] != "keep" {
		t.Fatalf("annotations = %#v", got.Annotations)
	}
	if _, ok := got.Annotations["removed"]; ok {
		t.Fatalf("removed annotation still present: %#v", got.Annotations)
	}
	if !reflect.DeepEqual(got.Finalizers, []string{"external.example.com/finalizer"}) {
		t.Fatalf("finalizers = %#v", got.Finalizers)
	}
	if *got.Spec.Replicas != 0 {
		t.Fatalf("replicas = %d, want 0", *got.Spec.Replicas)
	}
	if got.Spec.Template.Spec.EnableServiceLinks == nil || *got.Spec.Template.Spec.EnableServiceLinks {
		t.Fatalf("enableServiceLinks = %v, want false", got.Spec.Template.Spec.EnableServiceLinks)
	}
	if got.Spec.Selector.MatchLabels["app"] != "kube-ovn-controller" {
		t.Fatalf("selector = %#v", got.Spec.Selector)
	}
	podLabels := got.Spec.Template.Labels
	if podLabels["app"] != "kube-ovn-controller" || podLabels["managed-pod"] != "new" || podLabels["injected-pod"] != "keep" {
		t.Fatalf("pod labels = %#v", podLabels)
	}
	if _, ok := podLabels["removed-pod"]; ok {
		t.Fatalf("removed pod label still present: %#v", podLabels)
	}
	if len(got.Spec.Template.Spec.Containers) != 2 {
		t.Fatalf("container count = %d, want 2", len(got.Spec.Template.Spec.Containers))
	}
	controller := got.Spec.Template.Spec.Containers[0]
	if controller.Name != "kube-ovn-controller" || controller.Image != "registry.example/controller:new" {
		t.Fatalf("controller container = %#v", controller)
	}
	if controller.TerminationMessagePath != "/dev/termination-log" {
		t.Fatalf("terminationMessagePath = %q", controller.TerminationMessagePath)
	}
	if len(controller.VolumeMounts) != 1 || controller.VolumeMounts[0].Name != "injected" {
		t.Fatalf("injected volume mounts = %#v", controller.VolumeMounts)
	}
	env := map[string]corev1.EnvVar{}
	for _, item := range controller.Env {
		env[item.Name] = item
	}
	if env["MANAGED"].Value != "new" || env["NEW"].Value != "add" || env["INJECTED"].Value != "keep" {
		t.Fatalf("env = %#v", env)
	}
	if _, ok := env["OLD_MANAGED"]; ok {
		t.Fatalf("old managed env still present: %#v", env)
	}
	if env["SWITCH"].Value != "" || env["SWITCH"].ValueFrom == nil {
		t.Fatalf("env SWITCH did not replace value with valueFrom: %#v", env["SWITCH"])
	}
	if len(controller.EnvFrom) != 1 || controller.EnvFrom[0].ConfigMapRef != nil || controller.EnvFrom[0].SecretRef == nil || controller.EnvFrom[0].SecretRef.Name != "new-settings" {
		t.Fatalf("envFrom did not replace configMapRef with secretRef: %#v", controller.EnvFrom)
	}
	if controller.LivenessProbe == nil || controller.LivenessProbe.HTTPGet == nil || controller.LivenessProbe.Exec != nil {
		t.Fatalf("liveness probe did not replace exec handler: %#v", controller.LivenessProbe)
	}
	if controller.LivenessProbe.InitialDelaySeconds != 7 || controller.LivenessProbe.PeriodSeconds != 10 {
		t.Fatalf("probe defaults were not preserved: %#v", controller.LivenessProbe)
	}
	if got.Spec.Template.Spec.Containers[1].Name != "injected-sidecar" {
		t.Fatalf("sidecar = %#v", got.Spec.Template.Spec.Containers[1])
	}
	if previous.Labels["removed"] != "yes" {
		t.Fatal("Apply() mutated previous render")
	}
}

func TestApplyEquivalentResourceQuantitySkipsUpdate(t *testing.T) {
	t.Parallel()
	one := int32(1)
	live := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "controller",
			Namespace:       testNamespace,
			UID:             objectUID,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "controller"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: "controller",
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU: k8sresource.MustParse("100m"),
					}},
				}}},
			},
		},
	}
	base := newClient(t, live)
	updateCalls := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updateCalls++
			return underlying.Update(ctx, obj, opts...)
		},
	})
	desired := live.DeepCopy()
	desired.UID = ""
	desired.ResourceVersion = ""
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	desired.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = k8sresource.MustParse("0.1")
	previous := desired.DeepCopy()

	_, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if changed || updateCalls != 0 {
		t.Fatalf("changed = %v, update calls = %d; want no write for equivalent quantity", changed, updateCalls)
	}
}

func TestApplyAdoptionPreservesWorkloadSelectorAndPodLabels(t *testing.T) {
	t.Parallel()
	one := int32(1)
	live := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kube-ovn-controller",
			Namespace: testNamespace,
			UID:       objectUID,
			Labels:    map[string]string{"injected": "keep"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "kube-ovn-controller", "static": "legacy"},
					Annotations: map[string]string{"legacy": "true"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "controller", Image: "image:v1"}}},
			},
		},
	}
	base := newClient(t, live)
	c := interceptor.NewClient(base, interceptor.Funcs{})
	desired := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels:          map[string]string{"operator": "owned"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app.kubernetes.io/name": "kube-ovn-controller", "new-static": "yes"},
					Annotations: map[string]string{"operator": "new"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "controller", Image: "image:v1"}}},
			},
		},
	}

	_, changed, err := Apply(context.Background(), c, desired, nil, objectUID, true)
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if !changed {
		t.Fatal("Apply() changed = false, want metadata ownership change")
	}
	got := &appsv1.Deployment{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if len(got.OwnerReferences) != 1 || got.OwnerReferences[0].UID != installationUID {
		t.Fatalf("owner references = %#v", got.OwnerReferences)
	}
	if got.Labels["operator"] != "owned" || got.Labels["injected"] != "keep" {
		t.Fatalf("top-level labels = %#v", got.Labels)
	}
	if got.Spec.Selector.MatchLabels["app"] != "kube-ovn-controller" {
		t.Fatalf("adopted selector changed: %#v", got.Spec.Selector)
	}
	if _, ok := got.Spec.Selector.MatchLabels["app.kubernetes.io/name"]; ok {
		t.Fatalf("adopted selector gained new label: %#v", got.Spec.Selector)
	}
	if got.Spec.Template.Labels["app"] != "kube-ovn-controller" || got.Spec.Template.Labels["static"] != "legacy" {
		t.Fatalf("adopted pod labels changed: %#v", got.Spec.Template.Labels)
	}
	if _, ok := got.Spec.Template.Labels["new-static"]; ok {
		t.Fatalf("adopted pod gained new label during ownership transfer: %#v", got.Spec.Template.Labels)
	}
	if got.Spec.Template.Annotations["legacy"] != "true" || got.Spec.Template.Annotations["operator"] != "" {
		t.Fatalf("adopted pod annotations changed: %#v", got.Spec.Template.Annotations)
	}
}

func TestApplyAdoptionReplacesMutuallyExclusiveFields(t *testing.T) {
	t.Parallel()
	one := int32(1)
	live := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kube-ovn-controller",
			Namespace: testNamespace,
			UID:       objectUID,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "controller"}},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "state",
						VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/old"}},
					}},
					Containers: []corev1.Container{{
						Name:  "controller",
						Image: "registry.example/controller:v1",
						Env: []corev1.EnvVar{
							{Name: "SWITCH", Value: "old"},
						},
						EnvFrom: []corev1.EnvFromSource{{
							Prefix:       "CONFIG",
							ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "old"}},
						}},
						LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
							Exec: &corev1.ExecAction{Command: []string{"old-check"}},
						}},
					}},
				},
			},
		},
	}
	c := newClient(t, live)
	desired := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &one,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "controller"}},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "state",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:  "controller",
						Image: "registry.example/controller:v1",
						Env: []corev1.EnvVar{{
							Name: "SWITCH",
							ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: "settings"},
								Key:                  "switch",
							}},
						}},
						EnvFrom: []corev1.EnvFromSource{{
							Prefix:    "CONFIG",
							SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "new"}},
						}},
						LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8080)},
						}},
					}},
				},
			},
		},
	}

	if _, changed, err := Apply(context.Background(), c, desired, nil, objectUID, true); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	got := &appsv1.Deployment{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	container := got.Spec.Template.Spec.Containers[0]
	if len(container.Env) != 1 || container.Env[0].Value != "" || container.Env[0].ValueFrom == nil {
		t.Fatalf("env = %#v, want valueFrom only", container.Env)
	}
	if len(container.EnvFrom) != 1 || container.EnvFrom[0].ConfigMapRef != nil || container.EnvFrom[0].SecretRef == nil {
		t.Fatalf("envFrom = %#v, want secretRef only", container.EnvFrom)
	}
	if container.LivenessProbe == nil || container.LivenessProbe.Exec != nil || container.LivenessProbe.HTTPGet == nil {
		t.Fatalf("probe = %#v, want httpGet only", container.LivenessProbe)
	}
	if len(got.Spec.Template.Spec.Volumes) != 1 || got.Spec.Template.Spec.Volumes[0].HostPath != nil || got.Spec.Template.Spec.Volumes[0].EmptyDir == nil {
		t.Fatalf("volume = %#v, want emptyDir only", got.Spec.Template.Spec.Volumes)
	}
}

func TestApplyRejectsUIDAndOwnershipConflicts(t *testing.T) {
	t.Parallel()
	foreign := installationOwner(types.UID("other-installation"))
	desiredOwner := installationOwner(installationUID)
	tests := []struct {
		name         string
		liveOwners   []metav1.OwnerReference
		desiredOwner bool
		expectedUID  types.UID
		adopt        bool
		wantErr      error
	}{
		{
			name:         "wrong UID",
			liveOwners:   []metav1.OwnerReference{desiredOwner},
			desiredOwner: true,
			expectedUID:  types.UID("wrong-uid"),
			wantErr:      ErrUIDMismatch,
		},
		{
			name:         "unowned object without adoption",
			liveOwners:   nil,
			desiredOwner: true,
			expectedUID:  objectUID,
			wantErr:      ErrOwnershipConflict,
		},
		{
			name:         "foreign controller during adoption",
			liveOwners:   []metav1.OwnerReference{foreign},
			desiredOwner: true,
			expectedUID:  objectUID,
			adopt:        true,
			wantErr:      ErrOwnershipConflict,
		},
		{
			name:         "foreign controller when target has no owner",
			liveOwners:   []metav1.OwnerReference{foreign},
			desiredOwner: false,
			expectedUID:  objectUID,
			wantErr:      ErrOwnershipConflict,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			live := desiredConfigMap()
			live.UID = objectUID
			live.OwnerReferences = tt.liveOwners
			base := newClient(t, live)
			updateCalls := 0
			c := interceptor.NewClient(base, interceptor.Funcs{
				Update: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					updateCalls++
					return underlying.Update(ctx, obj, opts...)
				},
			})
			desired := desiredConfigMap()
			desired.Data["managed"] = "new"
			if tt.desiredOwner {
				desired.OwnerReferences = []metav1.OwnerReference{desiredOwner}
			}
			_, changed, err := Apply(context.Background(), c, desired, nil, tt.expectedUID, tt.adopt)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Apply() error = %v, want %v", err, tt.wantErr)
			}
			if changed || updateCalls != 0 {
				t.Fatalf("conflict caused a write: changed=%v updates=%d", changed, updateCalls)
			}
		})
	}
}

func TestApplyClearsRemovedManagedMetadataAndPreservesUnrelatedEntries(t *testing.T) {
	t.Parallel()
	live := desiredConfigMap()
	live.UID = objectUID
	live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	live.Labels = map[string]string{"managed": "old", "removed": "yes", "external": "keep"}
	live.Annotations = map[string]string{"removed": "yes", "external": "keep"}
	live.Finalizers = []string{"external.example.com/finalizer"}
	live.Data = map[string]string{"managed": "old", "removed": "yes", "external": "keep"}
	c := newClient(t, live)

	previous := desiredConfigMap()
	previous.Labels = map[string]string{"managed": "old", "removed": "yes"}
	previous.Annotations = map[string]string{"removed": "yes"}
	previous.Data = map[string]string{"managed": "old", "removed": "yes"}
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	desired.Labels = map[string]string{"managed": "new"}

	if _, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}

	got := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Labels["managed"] != "new" || got.Labels["external"] != "keep" {
		t.Fatalf("labels = %#v", got.Labels)
	}
	if _, ok := got.Labels["removed"]; ok {
		t.Fatalf("removed label still present: %#v", got.Labels)
	}
	if _, ok := got.Annotations["removed"]; ok {
		t.Fatalf("removed annotation still present: %#v", got.Annotations)
	}
	if got.Annotations["external"] != "keep" {
		t.Fatalf("external annotation lost: %#v", got.Annotations)
	}
	if got.Data["managed"] != "old" {
		t.Fatalf("data managed value = %q, want unchanged old", got.Data["managed"])
	}
	if _, ok := got.Data["removed"]; ok {
		t.Fatalf("removed data key still present: %#v", got.Data)
	}
	if got.Data["external"] != "keep" {
		t.Fatalf("external data key lost: %#v", got.Data)
	}
	if !reflect.DeepEqual(got.Finalizers, []string{"external.example.com/finalizer"}) {
		t.Fatalf("external finalizer lost: %#v", got.Finalizers)
	}
}

func TestApplyRepairsDeploymentStrategyDrift(t *testing.T) {
	t.Parallel()
	target := desiredDeployment()
	target.Spec.Strategy.Type = appsv1.RecreateDeploymentStrategyType
	live := target.DeepCopy()
	live.UID = objectUID
	surge := intstr.FromString("25%")
	live.Spec.Strategy = appsv1.DeploymentStrategy{
		Type:          appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &surge},
	}
	c := newClient(t, live)
	for _, wantChanged := range []bool{true, false} {
		got, changed, err := Apply(t.Context(), c, target, target.DeepCopy(), objectUID, false)
		if err != nil || changed != wantChanged {
			t.Fatalf("Apply() changed=%t, want %t, err=%v", changed, wantChanged, err)
		}
		if strategy := got.(*appsv1.Deployment).Spec.Strategy; strategy != target.Spec.Strategy {
			t.Fatalf("strategy = %#v, want Recreate without rollingUpdate", strategy)
		}
	}
}

func TestApplyDaemonSetClearsIncompatibleUpdateStrategy(t *testing.T) {
	t.Parallel()
	maxUnavailable := intstr.FromInt32(1)
	live := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kube-ovn-cni",
			Namespace: testNamespace,
			UID:       objectUID,
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-cni"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "kube-ovn-cni"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "cni", Image: "registry.example/cni:v1"}}},
			},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{
				Type:          appsv1.RollingUpdateDaemonSetStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDaemonSet{MaxUnavailable: &maxUnavailable},
			},
		},
	}
	c := newClient(t, live)
	desired := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-cni"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "kube-ovn-cni"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "cni", Image: "registry.example/cni:v1"}}},
			},
			UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.OnDeleteDaemonSetStrategyType},
		},
	}

	if _, changed, err := Apply(context.Background(), c, desired, nil, objectUID, true); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	got := &appsv1.DaemonSet{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType || got.Spec.UpdateStrategy.RollingUpdate != nil {
		t.Fatalf("updateStrategy = %#v, want OnDelete without rollingUpdate", got.Spec.UpdateStrategy)
	}
	if got.Spec.Selector.MatchLabels["app"] != "kube-ovn-cni" {
		t.Fatalf("selector = %#v", got.Spec.Selector)
	}
}

func TestApplyPreservesServiceAllocationsAndRetainedNodePorts(t *testing.T) {
	t.Parallel()
	live := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "ovn-central1",
			Namespace:       testNamespace,
			UID:             objectUID,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels:          map[string]string{"external": "keep"},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:      "10.96.0.21",
			ClusterIPs:     []string{"10.96.0.21"},
			IPFamilies:     []corev1.IPFamily{corev1.IPv4Protocol},
			IPFamilyPolicy: ipFamilyPolicyPtr(corev1.IPFamilyPolicySingleStack),
			Selector:       map[string]string{"app": "ovn-central", "slot": "0"},
			Ports: []corev1.ServicePort{
				{Name: "nb", Port: 6641, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6641), NodePort: 30001},
				{Name: "sb", Port: 6642, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6642), NodePort: 30002},
			},
		},
	}
	c := newClient(t, live)
	previous := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: live.Name, Namespace: live.Namespace},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
			{Name: "nb", Port: 6641, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6641)},
			{Name: "sb", Port: 6642, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6642)},
		}},
	}
	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:      "10.10.10.10",
			ClusterIPs:     []string{"10.10.10.10", "fd00::10"},
			IPFamilies:     []corev1.IPFamily{corev1.IPv6Protocol},
			IPFamilyPolicy: ipFamilyPolicyPtr(corev1.IPFamilyPolicyPreferDualStack),
			Selector:       map[string]string{"app": "ovn-central", "slot": "0"},
			Ports: []corev1.ServicePort{
				{Name: "nb", Port: 6641, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6651), NodePort: 0},
			},
		},
	}

	if _, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	got := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Spec.ClusterIP != "10.96.0.21" || !reflect.DeepEqual(got.Spec.ClusterIPs, []string{"10.96.0.21"}) {
		t.Fatalf("cluster IP allocation changed: %q %#v", got.Spec.ClusterIP, got.Spec.ClusterIPs)
	}
	if !reflect.DeepEqual(got.Spec.IPFamilies, []corev1.IPFamily{corev1.IPv4Protocol}) {
		t.Fatalf("ipFamilies = %#v", got.Spec.IPFamilies)
	}
	if got.Spec.IPFamilyPolicy == nil || *got.Spec.IPFamilyPolicy != corev1.IPFamilyPolicySingleStack {
		t.Fatalf("ipFamilyPolicy = %v", got.Spec.IPFamilyPolicy)
	}
	if len(got.Spec.Ports) != 1 {
		t.Fatalf("ports = %#v, want only retained nb port", got.Spec.Ports)
	}
	port := got.Spec.Ports[0]
	if port.Name != "nb" || port.NodePort != 30001 || port.TargetPort.IntValue() != 6651 {
		t.Fatalf("retained port = %#v", port)
	}
	if got.Labels["external"] != "keep" {
		t.Fatalf("external labels lost: %#v", got.Labels)
	}
}

func TestApplyProtectsNativeTLSSecretDataAndRenewalMetadata(t *testing.T) {
	t.Parallel()
	live := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "kube-ovn-tls",
			Namespace:       testNamespace,
			UID:             objectUID,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels:          map[string]string{"managed": "old"},
			Annotations: map[string]string{
				tlsCertificateHashKey: "renewed-hash",
				"external":            "keep",
			},
		},
		Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{
			"cacert": []byte("renewed-ca"),
			"cert":   []byte("renewed-cert"),
			"key":    []byte("renewed-key"),
		},
	}
	c := newClient(t, live)
	desired := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
			Labels:          map[string]string{"managed": "new"},
			Annotations: map[string]string{
				tlsCertificateHashKey: "stale-render",
				"operator":            "label",
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"cacert": []byte("replacement-ca"),
			"cert":   []byte("replacement-cert"),
			"key":    []byte("replacement-key"),
		},
	}

	if _, changed, err := Apply(context.Background(), c, desired, nil, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want metadata update")
	}
	got := &corev1.Secret{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if string(got.Data["cacert"]) != "renewed-ca" || string(got.Data["cert"]) != "renewed-cert" || string(got.Data["key"]) != "renewed-key" {
		t.Fatalf("native certificate data overwritten: %#v", got.Data)
	}
	if got.Type != corev1.SecretTypeTLS {
		t.Fatalf("secret type = %q, want %q", got.Type, corev1.SecretTypeTLS)
	}
	if got.Annotations[tlsCertificateHashKey] != "renewed-hash" {
		t.Fatalf("renewal annotation = %q, want renewed-hash", got.Annotations[tlsCertificateHashKey])
	}
	if got.Annotations["external"] != "keep" || got.Annotations["operator"] != "label" {
		t.Fatalf("annotations = %#v", got.Annotations)
	}
	if got.Labels["managed"] != "new" {
		t.Fatalf("labels = %#v", got.Labels)
	}
}

func TestApplyUnstructuredPreservesStatusAndServerMetadata(t *testing.T) {
	t.Parallel()
	live := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":              "controller",
			"namespace":         testNamespace,
			"uid":               string(objectUID),
			"resourceVersion":   testResourceVersion,
			"creationTimestamp": "2026-01-01T00:00:00Z",
			"generation":        int64(4),
		},
		"spec": map[string]any{
			"replicas": int64(1),
			"selector": map[string]any{"matchLabels": map[string]any{"app": "controller"}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{"app": "controller"}},
				"spec": map[string]any{"containers": []any{map[string]any{
					"name":  "controller",
					"image": "registry.example/controller:old",
				}}},
			},
		},
		"status": map[string]any{"replicas": int64(2), "availableReplicas": int64(2)},
	}}
	live.SetOwnerReferences([]metav1.OwnerReference{installationOwner(installationUID)})
	c := newClient(t, live)
	desired := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "controller",
			"namespace": testNamespace,
		},
		"spec": map[string]any{
			"replicas": int64(0),
			"selector": map[string]any{"matchLabels": map[string]any{"app": "controller"}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{"app": "controller"}},
				"spec": map[string]any{"containers": []any{map[string]any{
					"name":  "controller",
					"image": "registry.example/controller:new",
				}}},
			},
		},
		"status": map[string]any{"replicas": int64(99)},
	}}
	desired.SetOwnerReferences([]metav1.OwnerReference{installationOwner(installationUID)})
	previous := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      "controller",
			"namespace": testNamespace,
		},
		"spec": map[string]any{
			"replicas": int64(1),
			"selector": map[string]any{"matchLabels": map[string]any{"app": "controller"}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{"app": "controller"}},
				"spec": map[string]any{"containers": []any{map[string]any{
					"name":  "controller",
					"image": "registry.example/controller:old",
				}}},
			},
		},
	}}

	if _, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	got := &unstructured.Unstructured{}
	got.SetAPIVersion("apps/v1")
	got.SetKind("Deployment")
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: "controller"}, got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	replicas, found, err := unstructured.NestedInt64(got.Object, "status", "replicas")
	if err != nil || !found || replicas != 2 {
		t.Fatalf("status replicas = %d found=%v err=%v, want preserved 2", replicas, found, err)
	}
	containers, found, err := unstructured.NestedSlice(got.Object, "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("containers found=%v err=%v value=%#v", found, err, containers)
	}
	container := containers[0].(map[string]any)
	if container["image"] != "registry.example/controller:new" {
		t.Fatalf("container image = %v, want new", container["image"])
	}
	if got.GetUID() != objectUID || got.GetResourceVersion() == "" || got.GetGeneration() != 4 {
		t.Fatalf("server metadata changed: uid=%q rv=%q generation=%d", got.GetUID(), got.GetResourceVersion(), got.GetGeneration())
	}
}

func TestApplyPropagatesUpdateConflictWithoutRetry(t *testing.T) {
	t.Parallel()
	live := desiredConfigMap()
	live.UID = objectUID
	live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	base := newClient(t, live)
	updateCalls := 0
	conflict := apierrors.NewConflict(corev1.Resource("configmaps"), live.Name, errors.New("changed concurrently"))
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			updateCalls++
			return conflict
		},
	})
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	desired.Data["managed"] = "new"

	_, changed, err := Apply(context.Background(), c, desired, desired.DeepCopy(), objectUID, false)
	if !apierrors.IsConflict(err) {
		t.Fatalf("Apply() error = %v, want conflict", err)
	}
	if changed || updateCalls != 1 {
		t.Fatalf("changed = %v, update calls = %d; want one conflicted attempt", changed, updateCalls)
	}
}

func TestApplyPropagatesReadErrorsWithoutCreate(t *testing.T) {
	t.Parallel()
	base := newClient(t)
	createCalls := 0
	readErr := apierrors.NewInternalError(errors.New("storage unavailable"))
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return readErr
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			createCalls++
			return nil
		},
	})
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}

	_, changed, err := Apply(context.Background(), c, desired, nil, "", false)
	if !errors.Is(err, readErr) {
		t.Fatalf("Apply() error = %v, want wrapped read error", err)
	}
	if changed || createCalls != 0 {
		t.Fatalf("read error changed=%v create calls=%d", changed, createCalls)
	}
}

func TestDeleteVerifiesOwnerUIDAndResourceVersion(t *testing.T) {
	t.Parallel()
	t.Run("deletes matching object", func(t *testing.T) {
		live := desiredConfigMap()
		live.UID = objectUID
		live.ResourceVersion = testResourceVersion
		live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
		c := newClient(t, live)
		target := live.DeepCopy()

		deleted, err := Delete(context.Background(), c, target, objectUID)
		if err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		if !deleted {
			t.Fatal("Delete() deleted = false, want true")
		}
		got := &corev1.ConfigMap{}
		err = c.Get(context.Background(), client.ObjectKeyFromObject(live), got)
		if !apierrors.IsNotFound(err) {
			t.Fatalf("Get() error = %v, want NotFound", err)
		}
		deleted, err = Delete(context.Background(), c, target, objectUID)
		if err != nil || deleted {
			t.Fatalf("second Delete() = (%v, %v), want (false, nil)", deleted, err)
		}
	})

	t.Run("rejects wrong UID", func(t *testing.T) {
		live := desiredConfigMap()
		live.UID = objectUID
		live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
		c := newClient(t, live)
		if _, err := Delete(context.Background(), c, live.DeepCopy(), types.UID("other")); !errors.Is(err, ErrUIDMismatch) {
			t.Fatalf("Delete() error = %v, want ErrUIDMismatch", err)
		}
		assertExists(t, c, live)
	})

	t.Run("rejects missing or foreign owner", func(t *testing.T) {
		live := desiredConfigMap()
		live.UID = objectUID
		live.OwnerReferences = []metav1.OwnerReference{installationOwner(types.UID("foreign"))}
		c := newClient(t, live)
		target := live.DeepCopy()
		target.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
		if _, err := Delete(context.Background(), c, target, objectUID); !errors.Is(err, ErrOwnershipConflict) {
			t.Fatalf("Delete() with mismatched owner error = %v, want ErrOwnershipConflict", err)
		}
		target.OwnerReferences = nil
		if _, err := Delete(context.Background(), c, target, objectUID); !errors.Is(err, ErrOwnershipConflict) {
			t.Fatalf("Delete() foreign controller error = %v, want ErrOwnershipConflict", err)
		}
		assertExists(t, c, live)
	})

	t.Run("rejects stale resourceVersion", func(t *testing.T) {
		live := desiredConfigMap()
		live.UID = objectUID
		live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
		c := newClient(t, live)
		target := live.DeepCopy()
		current := &corev1.ConfigMap{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), current); err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		target.ResourceVersion = current.ResourceVersion
		changed := current.DeepCopy()
		changed.Data["managed"] = "changed"
		if err := c.Update(context.Background(), changed); err != nil {
			t.Fatalf("Update() error = %v", err)
		}
		_, err := Delete(context.Background(), c, target, objectUID)
		if !apierrors.IsConflict(err) {
			t.Fatalf("Delete() error = %v, want conflict", err)
		}
		assertExists(t, c, live)
	})

	t.Run("deletes unowned recorded resource", func(t *testing.T) {
		live := desiredConfigMap()
		live.UID = objectUID
		c := newClient(t, live)
		deleted, err := Delete(context.Background(), c, live.DeepCopy(), objectUID)
		if err != nil || !deleted {
			t.Fatalf("Delete() = (%v, %v), want (true, nil)", deleted, err)
		}
	})
}

func TestApplyRejectsPreviousOfAnotherKind(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	desired := desiredConfigMap()
	previous := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}

	_, changed, err := Apply(context.Background(), c, desired, previous, "", false)
	if !errors.Is(err, ErrInvalidObject) {
		t.Fatalf("Apply() error = %v, want ErrInvalidObject", err)
	}
	if changed {
		t.Fatal("Apply() changed = true for mismatched previous kind")
	}
}

func TestApplyRejectsMultipleControllerOwners(t *testing.T) {
	t.Parallel()
	base := newClient(t)
	createCalls := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			createCalls++
			return nil
		},
	})
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{
		installationOwner(installationUID),
		installationOwner(types.UID("second-controller")),
	}

	_, changed, err := Apply(context.Background(), c, desired, nil, "", false)
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("Apply() error = %v, want ErrOwnershipConflict", err)
	}
	if changed || createCalls != 0 {
		t.Fatalf("invalid owners changed=%v create calls=%d", changed, createCalls)
	}
}

func TestApplyCreateRaceReturnsAlreadyExists(t *testing.T) {
	t.Parallel()
	base := newClient(t)
	createCalls := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return apierrors.NewNotFound(corev1.Resource("configmaps"), "settings")
		},
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			createCalls++
			return apierrors.NewAlreadyExists(corev1.Resource("configmaps"), "settings")
		},
	})
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}

	_, changed, err := Apply(context.Background(), c, desired, nil, "", false)
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("Apply() error = %v, want AlreadyExists", err)
	}
	if changed || createCalls != 1 {
		t.Fatalf("changed=%v create calls=%d, want one attempt", changed, createCalls)
	}
}

func TestApplyServicePortAllocationSurvivesUnnamedTarget(t *testing.T) {
	t.Parallel()
	live := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "ovn-central1",
			Namespace:       testNamespace,
			UID:             objectUID,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "10.96.0.31",
			Ports: []corev1.ServicePort{{
				Name: "nb", Port: 6641, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6641), NodePort: 30011,
			}},
		},
	}
	c := newClient(t, live)
	previous := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: live.Name, Namespace: live.Namespace},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "nb", Port: 6641, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(6641), NodePort: 30011}},
		},
	}
	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            live.Name,
			Namespace:       live.Namespace,
			OwnerReferences: []metav1.OwnerReference{installationOwner(installationUID)},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Port: 6641, TargetPort: intstr.FromInt32(6651)}},
		},
	}

	if _, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want true")
	}
	got := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if len(got.Spec.Ports) != 1 {
		t.Fatalf("ports = %#v", got.Spec.Ports)
	}
	if got.Spec.Ports[0].NodePort != 30011 || got.Spec.Ports[0].TargetPort.IntValue() != 6651 {
		t.Fatalf("port = %#v, want retained nodePort 30011 and new targetPort 6651", got.Spec.Ports[0])
	}
}

func TestApplyUnstructuredEmptyMapListRemovesOnlyManagedEntries(t *testing.T) {
	t.Parallel()
	deployment := func(env []any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      "controller",
				"namespace": testNamespace,
			},
			"spec": map[string]any{
				"selector": map[string]any{"matchLabels": map[string]any{"app": "controller"}},
				"template": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{"app": "controller"}},
					"spec": map[string]any{"containers": []any{map[string]any{
						"name":  "controller",
						"image": "registry.example/controller:v1",
						"env":   env,
					}}},
				},
			},
		}}
	}
	live := deployment([]any{
		map[string]any{"name": "MANAGED", "value": "old"},
		map[string]any{"name": "INJECTED", "value": "keep"},
	})
	live.SetUID(objectUID)
	live.SetOwnerReferences([]metav1.OwnerReference{installationOwner(installationUID)})
	c := newClient(t, live)
	previous := deployment([]any{map[string]any{"name": "MANAGED", "value": "old"}})
	desired := deployment([]any{})
	desired.SetOwnerReferences([]metav1.OwnerReference{installationOwner(installationUID)})

	if _, changed, err := Apply(context.Background(), c, desired, previous, objectUID, false); err != nil {
		t.Fatalf("Apply() error = %v", err)
	} else if !changed {
		t.Fatal("Apply() changed = false, want managed env removal")
	}
	got := &unstructured.Unstructured{}
	got.SetAPIVersion("apps/v1")
	got.SetKind("Deployment")
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(live), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	containers, found, err := unstructured.NestedSlice(got.Object, "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("containers found=%v err=%v value=%#v", found, err, containers)
	}
	env, found, err := unstructured.NestedSlice(containers[0].(map[string]any), "env")
	if err != nil || !found || len(env) != 1 {
		t.Fatalf("env found=%v err=%v value=%#v, want only injected entry", found, err, env)
	}
	entry := env[0].(map[string]any)
	if entry["name"] != "INJECTED" || entry["value"] != "keep" {
		t.Fatalf("remaining env = %#v, want injected entry", entry)
	}
}

func TestApplyAndDeleteRejectTerminatingObject(t *testing.T) {
	t.Parallel()
	now := metav1.Now()
	live := desiredConfigMap()
	live.UID = objectUID
	live.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}
	live.DeletionTimestamp = &now
	live.Finalizers = []string{"example.com/hold"}
	c := newClient(t, live)
	desired := desiredConfigMap()
	desired.OwnerReferences = []metav1.OwnerReference{installationOwner(installationUID)}

	if _, _, err := Apply(context.Background(), c, desired, nil, objectUID, false); !errors.Is(err, ErrTerminating) {
		t.Fatalf("Apply() error = %v, want ErrTerminating", err)
	}
	if deleted, err := Delete(context.Background(), c, live.DeepCopy(), objectUID); err != nil || deleted {
		t.Fatalf("Delete() = (%v, %v), want (false, nil) for terminating object", deleted, err)
	}
}

func desiredDeployment() *appsv1.Deployment {
	replicas := int32(3)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-ovn-controller", Namespace: testNamespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kube-ovn-controller"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "kube-ovn-controller"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "kube-ovn-controller", Image: "registry.example/kube-ovn:v1"}}},
			},
		},
	}
}

func desiredConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "settings",
			Namespace:   testNamespace,
			Labels:      map[string]string{"managed": "old"},
			Annotations: map[string]string{"managed": "old"},
		},
		Data: map[string]string{"managed": "old"},
	}
}

func installationOwner(uid types.UID) metav1.OwnerReference {
	controller := true
	blockOwnerDeletion := true
	return metav1.OwnerReference{
		APIVersion:         "operator.kubeovn.io/v1alpha1",
		Kind:               "KubeOVNInstallation",
		Name:               "cluster",
		UID:                uid,
		Controller:         &controller,
		BlockOwnerDeletion: &blockOwnerDeletion,
	}
}

func ipFamilyPolicyPtr(value corev1.IPFamilyPolicy) *corev1.IPFamilyPolicy {
	return &value
}

func newClient(t *testing.T, objects ...client.Object) client.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("corev1.AddToScheme() error = %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("appsv1.AddToScheme() error = %v", err)
	}
	builder := fake.NewClientBuilder().WithScheme(scheme)
	if len(objects) > 0 {
		builder = builder.WithObjects(objects...)
	}
	return builder.Build()
}

func assertExists(t *testing.T, c client.Client, object client.Object) {
	t.Helper()
	live := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(object), live); err != nil {
		t.Fatalf("object unexpectedly absent: %v", err)
	}
}
