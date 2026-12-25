package helmimport

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"path"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func address(raw string) string {
	ip, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil || ip.Zone() != "" || !ip.IsGlobalUnicast() {
		return ""
	}
	return ip.Unmap().String()
}

func addresses(raw string) ([]string, error) {
	ips := strings.Split(raw, ",")
	for i, text := range ips {
		ip := address(text)
		if ip == "" || slices.Contains(ips[:i], ip) {
			return nil, errors.New("missing, invalid or duplicate Central address")
		}
		ips[i] = ip
	}
	return ips, nil
}

func hostPath(spec *corev1.PodSpec, m corev1.VolumeMount) (string, error) {
	for _, v := range spec.Volumes {
		if v.Name == m.Name && v.HostPath != nil && m.SubPath == "" && m.SubPathExpr == "" &&
			path.IsAbs(v.HostPath.Path) && path.Clean(v.HostPath.Path) != "/" {
			return v.HostPath.Path, nil
		}
	}
	return "", fmt.Errorf("mount %s requires a direct hostPath", m.MountPath)
}

// Old charts run both databases in one container. Split-process charts
// still share the same host directory and startup order across NB and SB.
func centralLayout(spec *corev1.PodSpec) ([]string, string, error) {
	if !spec.HostNetwork {
		return nil, "", errors.New("central requires hostNetwork")
	}
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			return nil, "", errors.New("central requires hostPath storage, PVCs are unsupported")
		}
	}
	var order []string
	var storage string
	seen := map[string]bool{}
	for _, c := range spec.Containers {
		role := map[string]string{"ovn-central": "manager", "central": "manager", "ovn-nb": "nb", "ovn-sb": "sb", "ovn-northd": "northd"}[c.Name]
		if role == "" || seen[role] {
			return nil, "", errors.New("unsupported or duplicate Central container")
		}
		seen[role] = true
		var ips []string
		var component string
		var dir string
		for _, e := range c.Env {
			switch e.Name {
			case "NODE_IPS":
				parsed, err := addresses(e.Value)
				if err != nil || ips != nil || e.ValueFrom != nil {
					return nil, "", fmt.Errorf("%s has invalid NODE_IPS", c.Name)
				}
				ips = parsed
			case "OVN_CENTRAL_COMPONENT":
				if component != "" || e.Value != role {
					return nil, "", fmt.Errorf("%s component identity mismatch", c.Name)
				}
				component = e.Value
			case "DB_CLUSTER_ADDR", "OVN_NB_ADDR", "OVN_SB_ADDR":
				return nil, "", fmt.Errorf("unsupported Central endpoint override %s", e.Name)
			}
		}
		if len(spec.Containers) > 1 && component == "" || len(spec.Containers) == 1 && component == "manager" {
			return nil, "", errors.New("incomplete Central NB/SB process layout")
		}
		for _, m := range c.VolumeMounts {
			if strings.HasPrefix(path.Clean(m.MountPath), "/etc/ovn/") {
				return nil, "", errors.New("nested mount shadows Central database hostPath")
			}
			if path.Clean(m.MountPath) != "/etc/ovn" {
				continue
			}
			p, err := hostPath(spec, m)
			if err != nil || m.ReadOnly || dir != "" {
				return nil, "", errors.New("central requires one writable /etc/ovn hostPath")
			}
			dir = p
		}
		if dir == "" || storage != "" && storage != dir {
			return nil, "", errors.New("missing or conflicting Central database hostPath")
		}
		if len(ips) == 0 || order != nil && !slices.Equal(ips, order) {
			return nil, "", errors.New("inconsistent Central NODE_IPS order")
		}
		order, storage = ips, dir
	}
	if !seen["manager"] || len(seen) > 1 && (!seen["nb"] || !seen["sb"]) {
		return nil, "", errors.New("incomplete Central NB/SB container identities")
	}
	return order, storage, nil
}

func (s *snapshot) bind(ctx context.Context) error {
	d := s.Shared
	if d == nil || d.Spec.Replicas == nil || (*d.Spec.Replicas != 1 && *d.Spec.Replicas != 3) || d.Spec.Paused {
		return errors.New("shared ovn-central must have one or three active replicas")
	}
	count := int(*d.Spec.Replicas)
	if d.Status.ObservedGeneration < d.Generation || d.Status.Replicas > 0 && (d.Status.Replicas != *d.Spec.Replicas || d.Status.ReadyReplicas != *d.Spec.Replicas || d.Status.AvailableReplicas != *d.Spec.Replicas) {
		return errors.New("shared ovn-central Deployment has unsettled replicas")
	}
	sel, err := metav1.LabelSelectorAsSelector(d.Spec.Selector)
	if err != nil || sel.Empty() || !sel.Matches(labels.Set(d.Spec.Template.Labels)) {
		return errors.New("invalid ovn-central Deployment selector")
	}
	order, dir, err := centralLayout(&d.Spec.Template.Spec)
	if err != nil {
		return err
	}
	if len(order) != count {
		return errors.New("central voter count differs from NODE_IPS")
	}
	for _, w := range s.workloads {
		if w.component == "central" {
			ips, p, err := centralLayout(&w.manifest.Spec)
			if err != nil || !slices.Equal(ips, order) || p != dir {
				return errors.New("central NODE_IPS order or storage differs from manifest")
			}
		}
		for _, c := range w.template.Spec.Containers {
			for _, e := range c.Env {
				if e.Name == "OVN_NB_ADDR" || e.Name == "OVN_SB_ADDR" {
					return fmt.Errorf("%s has unsupported database endpoint override %s", w.name, e.Name)
				}
				if e.Name == "OVN_DB_IPS" {
					ips, err := addresses(e.Value)
					if err != nil || !slices.Equal(ips, order) {
						return fmt.Errorf("%s OVN_DB_IPS differs from ordered Central addresses", w.name)
					}
				}
			}
		}
	}
	if err := s.checkLayoutValues(order); err != nil {
		return err
	}
	var deployments appsv1.DeploymentList
	if err := s.reader.List(ctx, &deployments, client.InNamespace(s.Namespace)); err != nil {
		return fmt.Errorf("list Central Deployments: %w", err)
	}
	for i := range deployments.Items {
		other := &deployments.Items[i]
		if other.UID != d.UID && (strings.HasPrefix(other.Name, "ovn-central") || sel.Matches(labels.Set(other.Spec.Template.Labels))) {
			return fmt.Errorf("conflicting dedicated Central Deployment %s", other.Name)
		}
	}

	var nodes corev1.NodeList
	if err := s.reader.List(ctx, &nodes); err != nil {
		return fmt.Errorf("list Nodes for Central bindings: %w", err)
	}
	s.nodes = nodes.Items
	byIP := map[string]*corev1.Node{}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		for _, a := range node.Status.Addresses {
			ip := address(a.Address)
			if a.Type != corev1.NodeInternalIP || !slices.Contains(order, ip) {
				continue
			}
			if byIP[ip] != nil {
				return fmt.Errorf("ambiguous Node InternalIP %s", ip)
			}
			byIP[ip] = node
		}
	}
	var list corev1.PodList
	if err := s.reader.List(ctx, &list, client.InNamespace(s.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return fmt.Errorf("list shared Central Pods: %w", err)
	}
	if len(list.Items) != count {
		return fmt.Errorf("shared Deployment selects %d Pods for %d voters", len(list.Items), count)
	}
	s.pods = map[types.UID]*corev1.Pod{}
	byNode := map[string]*corev1.Pod{}
	var rs appsv1.ReplicaSet
	for i := range list.Items {
		pod := &list.Items[i]
		owner := metav1.GetControllerOf(pod)
		if pod.UID == "" || s.pods[pod.UID] != nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning ||
			!slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue }) {
			return fmt.Errorf("central Pod %s missing unique UID or not ready", pod.Name)
		}
		if owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "ReplicaSet" || owner.UID == "" {
			return fmt.Errorf("central Pod %s has no ReplicaSet controller", pod.Name)
		}
		if i == 0 {
			if err := s.reader.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: owner.Name}, &rs); err != nil {
				return fmt.Errorf("read Central ReplicaSet: %w", err)
			}
			parent := metav1.GetControllerOf(&rs)
			if rs.DeletionTimestamp != nil || parent == nil || parent.APIVersion != "apps/v1" || parent.Kind != "Deployment" || parent.Name != d.Name || parent.UID != d.UID {
				return errors.New("central ReplicaSet is not owned by shared Deployment UID")
			}
		}
		if owner.UID != rs.UID || owner.Name != rs.Name {
			return fmt.Errorf("central Pod %s has conflicting ReplicaSet UID", pod.Name)
		}
		ips, p, err := centralLayout(&pod.Spec)
		if err != nil || !slices.Equal(ips, order) || p != dir {
			return fmt.Errorf("central Pod %s NODE_IPS or storage does not match Deployment", pod.Name)
		}
		if byNode[pod.Spec.NodeName] != nil || pod.Spec.NodeName == "" {
			return errors.New("central Pods must occupy distinct Nodes")
		}
		byNode[pod.Spec.NodeName], s.pods[pod.UID] = pod, pod
	}
	used := map[types.UID]bool{}
	for i, ip := range order {
		node := byIP[ip]
		if node == nil || node.UID == "" || node.DeletionTimestamp != nil || used[node.UID] || !labels.SelectorFromSet(d.Spec.Template.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
			return fmt.Errorf("%s lacks a unique eligible Node for %s", model.SlotName(i), ip)
		}
		used[node.UID] = true
		pod := byNode[node.Name]
		if pod == nil || !podHasIP(pod, ip) || pod.Labels[model.SlotLabel] != "" && pod.Labels[model.SlotLabel] != model.SlotName(i) {
			return fmt.Errorf("%s Pod identity does not match Node %s and %s", model.SlotName(i), node.Name, ip)
		}
		s.Bindings = append(s.Bindings, model.Binding{Node: node.Name, NodeUID: node.UID, Address: ip, StartupIPs: slices.Clone(order), StoragePath: dir, Mode: "restart"})
	}
	return nil
}

func (s *snapshot) checkLayoutValues(order []string) error {
	if n := get(s.values, "central.replicas"); n != nil && n != int64(len(order)) {
		return errors.New("central.replicas conflicts with the shared Deployment")
	}
	for _, key := range []string{"OVN_CENTRAL_MODE", "central.mode", "installMode", "central.hcp.enabled", "ovn-central.hcp.enabled"} {
		if v := get(s.values, key); v != nil {
			var required any = "cluster"
			if key == "installMode" {
				required = "full"
			} else if strings.HasSuffix(key, ".enabled") {
				required = false
			}
			if v != required {
				return fmt.Errorf("unsupported release profile: %s", key)
			}
		}
	}
	for _, key := range []string{"MASTER_NODES", "masterNodes"} {
		v := s.values[key]
		if v == nil || v == "" {
			continue
		}
		raw, ok := v.(string)
		if !ok {
			arr, ok := v.([]any)
			if !ok {
				return fmt.Errorf("invalid %s", key)
			}
			if len(arr) == 0 {
				continue
			}
			var ips []string
			for _, a := range arr {
				ip, _ := a.(string)
				ips = append(ips, ip)
			}
			raw = strings.Join(ips, ",")
		}
		ips, err := addresses(raw)
		if err != nil || !slices.Equal(ips, order) {
			return fmt.Errorf("%s differs from ordered Central NODE_IPS", key)
		}
	}
	return nil
}

func podHasIP(pod *corev1.Pod, ip string) bool {
	return ip != "" && (address(pod.Status.PodIP) == ip || slices.ContainsFunc(pod.Status.PodIPs, func(a corev1.PodIP) bool { return address(a.IP) == ip }))
}

func (s *snapshot) endpoints(ctx context.Context) error {
	for i := range s.Bindings {
		var svc corev1.Service
		err := s.reader.Get(ctx, client.ObjectKey{Namespace: s.Namespace, Name: model.CentralName(i)}, &svc)
		if err == nil {
			return fmt.Errorf("member Service name collision: %s", svc.Name)
		}
		if client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("check member Service collision: %w", err)
		}
	}
	for _, check := range []struct {
		name string
		port int32
	}{{"ovn-nb", 6641}, {"ovn-sb", 6642}, {"ovn-northd", 6643}} {
		svc := s.services[check.name]
		if svc == nil && check.name == "ovn-northd" {
			continue
		}
		if svc == nil || address(svc.Spec.ClusterIP) == "" || len(svc.Spec.Selector) == 0 || !slices.ContainsFunc(svc.Spec.Ports, func(p corev1.ServicePort) bool {
			return p.Port == check.port && (p.Protocol == "" || p.Protocol == corev1.ProtocolTCP) && (p.TargetPort.IntVal == 0 || p.TargetPort.IntVal == check.port)
		}) {
			return fmt.Errorf("missing or invalid %s database Service", check.name)
		}
		if err := s.checkBackend(ctx, svc, check.port); err != nil {
			return fmt.Errorf("%s: %w", check.name, err)
		}
		for _, b := range s.Bindings {
			if address(svc.Spec.ClusterIP) == b.Address {
				return fmt.Errorf("%s ClusterIP collides with Central voter address", check.name)
			}
		}
		if check.name != "ovn-northd" {
			for k, v := range map[string]string{"type": string(svc.Spec.Type), "loadBalancerIP": svc.Spec.LoadBalancerIP, "externalTrafficPolicy": string(svc.Spec.ExternalTrafficPolicy)} {
				if v != "" {
					if err := s.observe("central.service."+k, v); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (s *snapshot) checkBackend(ctx context.Context, svc *corev1.Service, port int32) error {
	var list discoveryv1.EndpointSliceList
	if err := s.reader.List(ctx, &list, client.InNamespace(s.Namespace), client.MatchingLabels{discoveryv1.LabelServiceName: svc.Name}); err != nil {
		return fmt.Errorf("list EndpointSlices: %w", err)
	}
	selector := labels.SelectorFromSet(svc.Spec.Selector)
	selected := 0
	for _, pod := range s.pods {
		if selector.Matches(labels.Set(pod.Labels)) {
			selected++
		}
	}
	if selected != 1 {
		return errors.New("database Service must select exactly one Central backend")
	}
	var backend types.UID
	primaryReady := false
	for i := range list.Items {
		slice := &list.Items[i]
		owner := metav1.GetControllerOf(slice)
		if slice.DeletionTimestamp != nil || owner == nil || owner.APIVersion != "v1" || owner.Kind != "Service" || owner.Name != svc.Name || owner.UID != svc.UID {
			return errors.New("EndpointSlice does not belong to verified Service UID")
		}
		if !slices.ContainsFunc(slice.Ports, func(p discoveryv1.EndpointPort) bool {
			return p.Port != nil && *p.Port == port && (p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP)
		}) {
			return errors.New("EndpointSlice lacks expected TCP port")
		}
		for _, ep := range slice.Endpoints {
			if ep.Conditions.Ready != nil && !*ep.Conditions.Ready || ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
				continue
			}
			ref := ep.TargetRef
			if ref == nil || ref.Kind != "Pod" || ref.Namespace != s.Namespace || len(ep.Addresses) == 0 {
				return errors.New("invalid EndpointSlice target")
			}
			pod := s.pods[ref.UID]
			if pod == nil || ref.Name != pod.Name || !selector.Matches(labels.Set(pod.Labels)) || ep.NodeName != nil && *ep.NodeName != pod.Spec.NodeName ||
				backend != "" && backend != ref.UID {
				return errors.New("EndpointSlice backend does not identify a unique selected Central Pod")
			}
			for _, raw := range ep.Addresses {
				ip := address(raw)
				if !podHasIP(pod, ip) || slice.AddressType != discoveryv1.AddressTypeIPv4 && slice.AddressType != discoveryv1.AddressTypeIPv6 || strings.Contains(ip, ":") != (slice.AddressType == discoveryv1.AddressTypeIPv6) {
					return errors.New("EndpointSlice address differs from Central Pod")
				}
				if strings.Contains(ip, ":") == strings.Contains(svc.Spec.ClusterIP, ":") {
					primaryReady = true
				}
			}
			backend = pod.UID
		}
	}
	if backend == "" || !primaryReady {
		return errors.New("no ready EndpointSlice backend")
	}
	return nil
}
