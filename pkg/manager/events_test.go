package manager

import (
	"testing"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestNetworkEventPredicateRelevantObjects(t *testing.T) {
	t.Parallel()
	installation := schema.FromAPIVersionAndKind(model.APIVersion, "KubeOVNInstallation")
	member := schema.FromAPIVersionAndKind(model.APIVersion, "OVNCentralMember")
	node := schema.FromAPIVersionAndKind("v1", "Node")
	deployment := schema.FromAPIVersionAndKind("apps/v1", "Deployment")
	daemonSet := schema.FromAPIVersionAndKind("apps/v1", "DaemonSet")
	replicaSet := schema.FromAPIVersionAndKind("apps/v1", "ReplicaSet")
	pod := schema.FromAPIVersionAndKind("v1", "Pod")
	service := schema.FromAPIVersionAndKind("v1", "Service")
	serviceAccount := schema.FromAPIVersionAndKind("v1", "ServiceAccount")
	endpointSlice := schema.FromAPIVersionAndKind("discovery.k8s.io/v1", "EndpointSlice")
	configMap := schema.FromAPIVersionAndKind("v1", "ConfigMap")
	secret := schema.FromAPIVersionAndKind("v1", "Secret")
	crd := schema.FromAPIVersionAndKind("apiextensions.k8s.io/v1", "CustomResourceDefinition")

	tests := []struct {
		name   string
		gvk    schema.GroupVersionKind
		object client.Object
		want   bool
	}{
		{name: "installation", gvk: installation, object: partialObject(installation, "cluster", nil), want: true},
		{name: "member", gvk: member, object: partialObject(member, "central-0", nil), want: true},
		{name: "node", gvk: node, object: partialObject(node, "node-a", nil), want: true},
		{name: "crd", gvk: crd, object: partialObject(crd, "subnets.kubeovn.io", nil), want: true},
		{name: "service account", gvk: serviceAccount, object: partialObject(serviceAccount, "example", nil), want: true},
		{name: "named deployment", gvk: deployment, object: partialObject(deployment, "ovn-central", nil), want: true},
		{name: "legacy labelled deployment", gvk: deployment, object: partialObject(deployment, "custom", legacyNetworkLabels()), want: true},
		{name: "named daemonset", gvk: daemonSet, object: partialObject(daemonSet, "kube-ovn-cni", nil), want: true},
		{name: "replicaset owned by deployment", gvk: replicaSet, object: partialObject(replicaSet, "custom",
			nil, ownerReference("apps/v1", "Deployment", "ovn-central")), want: true},
		{name: "pod with legacy labels", gvk: pod, object: partialObject(pod, "central-a", legacyNetworkLabels()), want: true},
		{name: "pod with legacy app label", gvk: pod, object: partialObject(pod, "central-b", map[string]string{
			eventAppLabel: "ovn-central",
		}), want: true},
		{name: "source pod with slot label", gvk: pod, object: partialObject(pod, "source-a", map[string]string{
			model.SlotLabel: "central-1",
		}), want: true},
		{name: "pod owned by replicaset", gvk: pod, object: partialObject(pod, "pod-a", nil,
			ownerReference("apps/v1", "ReplicaSet", "kube-ovn-controller-abc"),
		), want: true},
		{name: "legacy central service", gvk: service, object: partialObject(service, "ovn-nb", nil), want: true},
		{name: "v2 service labels", gvk: service, object: partialObject(service, "custom", map[string]string{
			eventPartOfLabel: eventPartOfValue,
		}), want: true},
		{name: "endpointslice service label", gvk: endpointSlice, object: partialObject(
			endpointSlice, "ovn-nb-abc", map[string]string{discoveryv1.LabelServiceName: "ovn-nb"},
		), want: true},
		{name: "endpointslice service owner", gvk: endpointSlice, object: partialObject(
			endpointSlice, "custom", nil, ownerReference("v1", "Service", "ovn-sb"),
		), want: true},
		{name: "operator journal", gvk: configMap, object: partialObject(configMap, "kube-ovn-operator-applied-config", nil), want: false},
		{name: "archived operator journal", gvk: configMap, object: partialObject(configMap, "kube-ovn-operator-applied-config-uid", nil), want: false},
		{name: "adoption plan", gvk: configMap, object: partialObject(configMap, eventPlanConfigPrefix+"abc", nil), want: true},
		{name: "nat config", gvk: configMap, object: partialObject(configMap, "ovn-vpc-nat-config", nil), want: true},
		{name: "nat gateway config", gvk: configMap, object: partialObject(configMap, "ovn-vpc-nat-gw-config", nil), want: true},
		{name: "cni config", gvk: configMap, object: partialObject(configMap, "cni-kube-ovn", nil), want: true},
		{name: "helm configmap storage", gvk: configMap, object: partialObject(configMap, eventHelmRevisionPrefix+"network.v1",
			helmReleaseLabels()), want: true},
		{name: "tls secret", gvk: secret, object: partialObject(secret, "kube-ovn-tls", nil), want: true},
		{name: "helm secret storage", gvk: secret, object: partialObject(secret, eventHelmRevisionPrefix+"network.v1",
			helmReleaseLabels()), want: true},
		{name: "unrelated deployment", gvk: deployment, object: partialObject(deployment, "web", nil), want: false},
		{name: "unrelated daemonset", gvk: daemonSet, object: partialObject(
			daemonSet, "calico-node", map[string]string{eventAppLabel: "calico-node"},
		), want: false},
		{name: "unrelated replicaset", gvk: replicaSet, object: partialObject(replicaSet, "web-123", nil,
			ownerReference("apps/v1", "Deployment", "web")), want: false},
		{name: "unrelated pod", gvk: pod, object: partialObject(pod, "web-a", map[string]string{eventAppLabel: "web"}), want: false},
		{name: "ambiguous network component label", gvk: pod, object: partialObject(
			pod, "other-network-a", map[string]string{
				eventComponentLabel: eventComponentValue,
			},
		), want: false},
		{name: "unrelated service", gvk: service, object: partialObject(service, "kubernetes", nil), want: false},
		{name: "unrelated endpointslice", gvk: endpointSlice, object: partialObject(
			endpointSlice, "kubernetes-abc", map[string]string{discoveryv1.LabelServiceName: "kubernetes"},
		), want: false},
		{name: "unrelated configmap", gvk: configMap, object: partialObject(configMap, "kube-root-ca.crt", nil), want: false},
		{name: "unrelated secret", gvk: secret, object: partialObject(secret, "registry-auth", nil), want: false},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := networkEventPredicate(test.gvk).Create(event.CreateEvent{Object: test.object}); got != test.want {
				t.Fatalf("create relevance = %t, want %t", got, test.want)
			}
			if got := networkEventPredicate(test.gvk).Delete(event.DeleteEvent{Object: test.object}); got != test.want {
				t.Fatalf("delete relevance = %t, want %t", got, test.want)
			}
		})
	}
}

func TestNetworkEventPredicateUpdateKeepsTransitions(t *testing.T) {
	t.Parallel()
	gvk := schema.FromAPIVersionAndKind("v1", "Pod")
	predicate := networkEventPredicate(gvk)
	relevant := partialObject(gvk, "pod", map[string]string{eventPartOfLabel: eventPartOfValue})
	unrelated := partialObject(gvk, "pod", map[string]string{eventAppLabel: "web"})

	if !predicate.Update(event.UpdateEvent{ObjectOld: unrelated, ObjectNew: relevant}) {
		t.Fatal("transition into relevant metadata was filtered")
	}
	if !predicate.Update(event.UpdateEvent{ObjectOld: relevant, ObjectNew: unrelated}) {
		t.Fatal("transition out of relevant metadata was filtered")
	}
	if predicate.Update(event.UpdateEvent{ObjectOld: unrelated, ObjectNew: partialObject(gvk, "pod", map[string]string{eventAppLabel: "web"})}) {
		t.Fatal("unrelated update was not filtered")
	}
	if !predicate.Generic(event.GenericEvent{Object: relevant}) || predicate.Generic(event.GenericEvent{Object: unrelated}) {
		t.Fatal("generic event filtering did not follow metadata relevance")
	}
	if predicate.Create(event.CreateEvent{Object: nil}) || predicate.Delete(event.DeleteEvent{Object: nil}) {
		t.Fatal("nil object event was accepted")
	}
}

func partialObject(gvk schema.GroupVersionKind, name string, labels map[string]string, owners ...metav1.OwnerReference) client.Object {
	object := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, OwnerReferences: owners}}
	object.SetGroupVersionKind(gvk)
	return object
}

func ownerReference(apiVersion, kind, name string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name}
}

func legacyNetworkLabels() map[string]string {
	return map[string]string{
		eventComponentLabel: eventComponentValue,
		eventTypeLabel:      eventInfraValue,
	}
}

func helmReleaseLabels() map[string]string {
	return map[string]string{
		eventHelmOwnerLabel: eventHelmOwnerValue,
		eventHelmNameLabel:  "network",
	}
}
