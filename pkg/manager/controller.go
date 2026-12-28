package manager

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const networkControllerName = "kube-ovn-network"

type networkController struct {
	reconciler reconcile.Reconciler
}

// SetupWithManager registers the singleton Network Controller with mgr.
func (c *networkController) SetupWithManager(mgr ctrlmanager.Manager) error {
	events := make(chan event.GenericEvent, 1)
	// Prepopulate the initial pass. The leader-only controller consumes it after
	// cache synchronization and election, including when no Installation exists.
	events <- event.GenericEvent{Object: model.Installation()}

	scheduler := newWakeupScheduler(events)
	wrapped := &scheduledReconciler{next: c.reconciler, schedule: scheduler.Schedule}
	enqueue := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{singletonRequest()}
	})

	networkBuilder := ctrl.NewControllerManagedBy(mgr).Named(networkControllerName)
	for _, gvk := range watchedGVKs() {
		// Metadata-only informers keep Secret contents out of the cache while
		// still delivering every change needed to trigger a live read.
		networkBuilder = networkBuilder.WatchesMetadata(metadataObject(gvk), enqueue,
			builder.WithPredicates(networkEventPredicate(gvk)))
	}
	networkBuilder = networkBuilder.
		WatchesRawSource(source.Channel(events, enqueue)).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1})
	if err := networkBuilder.Complete(wrapped); err != nil {
		scheduler.Close()
		return err
	}
	if err := mgr.Add(ctrlmanager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		scheduler.Close()
		return nil
	})); err != nil {
		scheduler.Close()
		return err
	}
	return nil
}

func registerNetworkController(mgr ctrlmanager.Manager, reconciler reconcile.Reconciler) error {
	return (&networkController{reconciler: reconciler}).SetupWithManager(mgr)
}

func watchedGVKs() []schema.GroupVersionKind {
	return []schema.GroupVersionKind{
		schema.FromAPIVersionAndKind(model.APIVersion, "KubeOVNInstallation"),
		schema.FromAPIVersionAndKind(model.APIVersion, "OVNCentralMember"),
		corev1.SchemeGroupVersion.WithKind("Node"),
		appsv1.SchemeGroupVersion.WithKind("Deployment"),
		appsv1.SchemeGroupVersion.WithKind("DaemonSet"),
		schema.FromAPIVersionAndKind("apps/v1", "ReplicaSet"),
		schema.FromAPIVersionAndKind("v1", "ServiceAccount"),
		schema.FromAPIVersionAndKind("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "ClusterRole"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "ClusterRoleBinding"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "Role"),
		schema.FromAPIVersionAndKind("rbac.authorization.k8s.io/v1", "RoleBinding"),
		corev1.SchemeGroupVersion.WithKind("Pod"),
		corev1.SchemeGroupVersion.WithKind("Service"),
		discoveryv1.SchemeGroupVersion.WithKind("EndpointSlice"),
		corev1.SchemeGroupVersion.WithKind("ConfigMap"),
		corev1.SchemeGroupVersion.WithKind("Secret"),
	}
}

func metadataObject(gvk schema.GroupVersionKind) *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{}
	obj.SetGroupVersionKind(gvk)
	return obj
}
