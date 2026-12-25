package manager

import (
	"strings"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	eventPartOfLabel        = "app.kubernetes.io/part-of"
	eventPartOfValue        = "kube-ovn"
	eventComponentLabel     = "component"
	eventComponentValue     = "network"
	eventTypeLabel          = "type"
	eventInfraValue         = "infra"
	eventAppLabel           = "app"
	eventHelmOwnerLabel     = "owner"
	eventHelmOwnerValue     = "helm"
	eventHelmNameLabel      = "name"
	eventHelmRevisionPrefix = "sh.helm.release.v1."
	eventPlanConfigPrefix   = "kube-ovn-operator-plan-"
)

// networkEventPredicate drops changes from clearly unrelated cluster traffic
// before they reach the singleton reconcile queue. Installation, Member,
// Node, CRD, ServiceAccount and RBAC events stay unfiltered because they are
// rare or, for Node readiness, carry relevant state outside the metadata.
func networkEventPredicate(gvk schema.GroupVersionKind) predicate.Predicate {
	relevant := func(object client.Object) bool {
		return isRelevantNetworkObject(gvk.Kind, object)
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return relevant(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return relevant(e.ObjectOld) || relevant(e.ObjectNew)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return relevant(e.Object)
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return relevant(e.Object)
		},
	}
}

func isRelevantNetworkObject(kind string, object client.Object) bool {
	if object == nil {
		return false
	}
	switch kind {
	case "Deployment":
		return isNetworkDeployment(object.GetName()) || hasNetworkLabels(object)
	case "DaemonSet":
		return isNetworkDaemonSet(object.GetName()) || hasNetworkLabels(object)
	case "ReplicaSet", "Pod":
		return hasNetworkLabels(object) || hasNetworkWorkloadPrefix(object.GetName()) || ownedByNetworkWorkload(object)
	case "Service":
		return isNetworkService(object.GetName()) || hasNetworkLabels(object)
	case "EndpointSlice":
		return isNetworkEndpointSlice(object)
	case "ConfigMap":
		return isNetworkConfigMap(object)
	case "Secret":
		return isNetworkSecret(object)
	default:
		return true
	}
}

func hasNetworkLabels(object metav1.Object) bool {
	labels := object.GetLabels()
	if len(labels) == 0 {
		return false
	}
	if labels[eventPartOfLabel] == eventPartOfValue || labels[model.SlotLabel] != "" {
		return true
	}
	if labels[eventComponentLabel] == eventComponentValue && labels[eventTypeLabel] == eventInfraValue {
		return true
	}
	return isLegacyNetworkApp(labels[eventAppLabel])
}

func isLegacyNetworkApp(name string) bool {
	switch name {
	case "ovn-central", "kube-ovn-controller", "kube-ovn-monitor", "kube-ovn-cni",
		"ovs", "ovs-dpdk", "kube-ovn-pinger", "ovn-ic-controller":
		return true
	default:
		return false
	}
}

func isNetworkDeployment(name string) bool {
	switch name {
	case "ovn-central", "ovn-central1", "ovn-central2", "ovn-central3",
		"kube-ovn-controller", "kube-ovn-monitor", "ovn-ic-controller":
		return true
	default:
		return false
	}
}

func isNetworkDaemonSet(name string) bool {
	switch name {
	case "ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-cni", "kube-ovn-pinger":
		return true
	default:
		return false
	}
}

func hasNetworkWorkloadPrefix(name string) bool {
	for _, workload := range []string{
		"ovn-central", "ovn-central1", "ovn-central2", "ovn-central3",
		"kube-ovn-controller", "kube-ovn-monitor", "ovn-ic-controller",
		"ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-cni", "kube-ovn-pinger",
	} {
		if strings.HasPrefix(name, workload+"-") {
			return true
		}
	}
	return false
}

func ownedByNetworkWorkload(object metav1.Object) bool {
	for _, owner := range object.GetOwnerReferences() {
		if owner.APIVersion != "apps/v1" {
			continue
		}
		switch owner.Kind {
		case "Deployment":
			if isNetworkDeployment(owner.Name) {
				return true
			}
		case "DaemonSet":
			if isNetworkDaemonSet(owner.Name) {
				return true
			}
		case "ReplicaSet":
			if hasNetworkWorkloadPrefix(owner.Name) {
				return true
			}
		}
	}
	return false
}

func isNetworkService(name string) bool {
	switch name {
	case "ovn-central", "ovn-central1", "ovn-central2", "ovn-central3",
		"ovn-nb", "ovn-sb", "ovn-northd",
		"kube-ovn-controller", "kube-ovn-cni", "kube-ovn-pinger", "kube-ovn-monitor":
		return true
	default:
		return false
	}
}

func isNetworkEndpointSlice(object metav1.Object) bool {
	if isNetworkService(object.GetLabels()[discoveryv1.LabelServiceName]) {
		return true
	}
	for _, owner := range object.GetOwnerReferences() {
		if owner.APIVersion == "v1" && owner.Kind == "Service" && isNetworkService(owner.Name) {
			return true
		}
	}
	return false
}

func isNetworkConfigMap(object client.Object) bool {
	name := object.GetName()
	switch name {
	case model.RecordName, "ovn-vpc-nat-config", "ovn-vpc-nat-gw-config", "cni-kube-ovn":
		return true
	}
	return strings.HasPrefix(name, eventPlanConfigPrefix) || isHelmReleaseStorage(object) || hasNetworkLabels(object)
}

func isNetworkSecret(object client.Object) bool {
	switch object.GetName() {
	case "kube-ovn-tls", "ovn-ipsec-ca", "ovn-ipsec-signer":
		return true
	default:
		return isHelmReleaseStorage(object) || hasNetworkLabels(object)
	}
}

func isHelmReleaseStorage(object metav1.Object) bool {
	labels := object.GetLabels()
	return strings.HasPrefix(object.GetName(), eventHelmRevisionPrefix) &&
		labels[eventHelmOwnerLabel] == eventHelmOwnerValue &&
		labels[eventHelmNameLabel] != ""
}
