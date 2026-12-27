package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	versionPinStateKey = "versionPin"
	versionPinExternal = "external_ids:ovn-match-northd-version"
	pinRequeueDelay    = 2 * time.Second
)

type ovsTarget struct {
	pod       *corev1.Pod
	container string
	node      string
	running   bool
}

type ovsTargetGroup struct {
	daemonSet string
	desired   int
	targets   []ovsTarget
}

var ovsDaemonSetNames = [...]string{"ovs-ovn", "ovs-ovn-dpdk"}

type versionPinBackend interface {
	listOVSTargets(ctx context.Context, namespace string) ([]ovsTargetGroup, error)
	readVersionPin(ctx context.Context, target ovsTarget) (string, error)
	writeVersionPin(ctx context.Context, target ovsTarget, value string) error
}

func (d *databaseClient) listOVSTargets(ctx context.Context, namespace string) ([]ovsTargetGroup, error) {
	daemonsets := &appsv1.DaemonSetList{}
	if err := d.client.List(ctx, daemonsets, ctrlclient.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list OVS DaemonSets in %s: %w", namespace, err)
	}
	byName := make(map[string]*appsv1.DaemonSet, len(ovsDaemonSetNames))
	for i := range daemonsets.Items {
		daemonset := &daemonsets.Items[i]
		switch daemonset.Name {
		case "ovs-ovn", "ovs-ovn-dpdk":
			byName[daemonset.Name] = daemonset
		}
	}
	groups := make([]ovsTargetGroup, 0, len(byName))
	groupByUID := make(map[types.UID]int, len(byName))
	for _, name := range ovsDaemonSetNames {
		daemonset, ok := byName[name]
		if !ok {
			continue
		}
		desired := max(int(daemonset.Status.DesiredNumberScheduled), 0)
		groups = append(groups, ovsTargetGroup{daemonSet: daemonset.Name, desired: desired})
		if daemonset.UID != "" {
			groupByUID[daemonset.UID] = len(groups) - 1
		}
	}
	if len(groups) == 0 {
		return nil, nil
	}

	pods := &corev1.PodList{}
	if err := d.client.List(ctx, pods, ctrlclient.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list OVS Pods in %s: %w", namespace, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		controller := metav1.GetControllerOf(pod)
		if controller == nil || controller.Kind != "DaemonSet" {
			continue
		}
		index, ok := groupByUID[controller.UID]
		if !ok || controller.Name != groups[index].daemonSet {
			continue
		}
		container := selectContainer(pod, "openvswitch")
		if container == "" {
			continue
		}
		node := pod.Spec.NodeName
		groups[index].targets = append(groups[index].targets, ovsTarget{
			pod:       pod.DeepCopy(),
			container: container,
			node:      node,
			running:   podRunning(pod) && node != "",
		})
	}

	for i := range groups {
		slices.SortFunc(groups[i].targets, func(a, b ovsTarget) int {
			if cmp := strings.Compare(a.node, b.node); cmp != 0 {
				return cmp
			}
			return strings.Compare(a.pod.Name, b.pod.Name)
		})
	}
	return groups, nil
}

func (d *databaseClient) readVersionPin(ctx context.Context, target ovsTarget) (string, error) {
	if target.pod == nil || target.container == "" {
		return "", errors.New("read OVS version pin target: missing Pod or container")
	}
	// During a surge rollout the new OVS Pod briefly replaces the shared
	// db.sock. Retry the connection within the existing read deadline.
	stdout, err := d.run(ctx, target.pod, target.container,
		"ovs-vsctl", "--timeout=10", "--retry", "--if-exists", "get", "Open_vSwitch", ".", versionPinExternal)
	if err != nil {
		return "", fmt.Errorf("read OVS version pin on Node %s Pod %s: %w", target.node, target.pod.Name, err)
	}
	return normalizePinValue(stdout)
}

func (d *databaseClient) writeVersionPin(ctx context.Context, target ovsTarget, value string) error {
	if target.pod == nil || target.container == "" {
		return errors.New("write OVS version pin target: missing Pod or container")
	}
	value, err := normalizePinValue(value)
	if err != nil {
		return fmt.Errorf("write OVS version pin on Node %s: %w", target.node, err)
	}
	command := versionPinCommand(value)
	if command == nil {
		return fmt.Errorf("write OVS version pin on Node %s: unsupported value %q", target.node, value)
	}
	if _, err := d.run(ctx, target.pod, target.container, command...); err != nil {
		return fmt.Errorf("write OVS version pin %q on Node %s Pod %s: %w", value, target.node, target.pod.Name, err)
	}
	observed, err := d.readVersionPin(ctx, target)
	if err != nil {
		return err
	}
	if observed != value {
		return fmt.Errorf("verify OVS version pin on Node %s Pod %s: expected %q, observed %q", target.node, target.pod.Name, value, observed)
	}
	return nil
}

func versionPinCommand(value string) []string {
	switch value {
	case "true", "false":
		return []string{"ovs-vsctl", "--timeout=10", "set", "Open_vSwitch", ".", versionPinExternal + "=" + value}
	case "":
		return []string{"ovs-vsctl", "--timeout=10", "--if-exists", "remove", "Open_vSwitch", ".", "external_ids", "ovn-match-northd-version"}
	default:
		return nil
	}
}

func normalizePinValue(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	value = strings.Trim(value, `"'`)
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" || value == "[]" {
		return "", nil
	}
	if value != "true" && value != "false" {
		return "", fmt.Errorf("unexpected OVS version pin value %q", raw)
	}
	return value, nil
}

// Pin enables version-skew protection before a component release changes and
// removes only controls this Operator recorded as its own. Configuration-only
// changes skip version preparation. The journal records ownership before the
// first OVS write so a restart can safely resume or clean it up.
func Pin(ctx context.Context, p *model.Pass, enable bool) (model.Result, error) {
	if p == nil {
		return model.Result{}, errors.New("pin OVS version: missing reconciliation pass")
	}
	backend, ok := p.DB.(versionPinBackend)
	if !ok || backend == nil {
		return model.Result{}, errors.New("pin OVS version: database client does not support OVS exec")
	}
	if p.State == nil {
		p.State = model.NewState(p.UID)
	}
	if enable && !requiresVersionPin(p) {
		return model.Result{Done: true}, nil
	}

	namespace := operandNamespace(p)
	if enable {
		return enableVersionPin(ctx, p, backend, namespace)
	}
	return disableVersionPin(ctx, p, backend, namespace)
}

func requiresVersionPin(p *model.Pass) bool {
	if p.State == nil || p.State.Applied == nil {
		return true
	}
	applied := p.State.Applied.Bundle
	if applied.Version != p.Bundle.Version || applied.TemplateRevision != p.Bundle.TemplateRevision {
		return true
	}
	if !maps.Equal(applied.Digests, p.Bundle.Digests) {
		return true
	}
	return false
}

func operandNamespace(p *model.Pass) string {
	if p.Namespace != "" {
		return p.Namespace
	}
	if raw, ok := p.Config["namespace"].(string); ok && raw != "" {
		return raw
	}
	return "kube-system"
}

func enableVersionPin(ctx context.Context, p *model.Pass, backend versionPinBackend, namespace string) (model.Result, error) {
	owned, _, err := loadVersionPinState(p.State)
	if err != nil {
		return model.Result{}, err
	}
	owned = maps.Clone(owned)

	groups, err := backend.listOVSTargets(ctx, namespace)
	if err != nil {
		return model.Result{}, err
	}
	if len(groups) == 0 {
		return pinPending("waiting for OVS DaemonSets before version skew", false), nil
	}
	targets := flattenOVSTargets(groups)

	stateChanged := false
	writes := make([]ovsTarget, 0, len(targets))
	for _, target := range targets {
		if !target.running || target.node == "" {
			continue
		}
		value, err := backend.readVersionPin(ctx, target)
		if err != nil {
			return model.Result{}, err
		}
		value, err = normalizePinValue(value)
		if err != nil {
			return model.Result{}, fmt.Errorf("read OVS version pin on Node %s: %w", target.node, err)
		}
		if value == "true" {
			continue
		}
		if _, exists := owned[target.node]; !exists {
			owned[target.node] = value
			stateChanged = true
		}
		writes = append(writes, target)
	}

	if stateChanged {
		if err := saveVersionPinState(ctx, p, owned, true); err != nil {
			return model.Result{}, err
		}
	}

	wrote := false
	for _, target := range writes {
		if err := checkPinWriter(ctx, p); err != nil {
			return model.Result{}, err
		}
		if err := backend.writeVersionPin(ctx, target, "true"); err != nil {
			return model.Result{}, err
		}
		wrote = true
	}

	pinnedByGroup, verified, err := verifyEnabledPins(ctx, backend, groups)
	if err != nil {
		return model.Result{}, err
	}
	changed := stateChanged || wrote
	if !verified {
		return pinPending("waiting for OVS version protection read-back to converge", changed), nil
	}

	var uncovered []string
	for i := range groups {
		if len(pinnedByGroup[i]) < groups[i].desired {
			uncovered = append(uncovered, fmt.Sprintf("%s has %d of %d verified OVS Nodes", groups[i].daemonSet, len(pinnedByGroup[i]), groups[i].desired))
		}
	}
	if len(uncovered) > 0 {
		return pinPending("waiting for OVS version protection coverage: "+strings.Join(uncovered, "; "), changed), nil
	}
	return model.Result{Done: true, Changed: changed}, nil
}

func flattenOVSTargets(groups []ovsTargetGroup) []ovsTarget {
	count := 0
	for i := range groups {
		count += len(groups[i].targets)
	}
	targets := make([]ovsTarget, 0, count)
	for i := range groups {
		targets = append(targets, groups[i].targets...)
	}
	slices.SortFunc(targets, func(a, b ovsTarget) int {
		if cmp := strings.Compare(a.node, b.node); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.pod.Name, b.pod.Name)
	})
	return targets
}

func verifyEnabledPins(ctx context.Context, backend versionPinBackend, groups []ovsTargetGroup) ([]map[string]bool, bool, error) {
	pinnedByGroup := make([]map[string]bool, len(groups))
	verified := true
	for i := range groups {
		pinnedNodes := make(map[string]bool)
		for _, target := range groups[i].targets {
			if !target.running || target.node == "" {
				continue
			}
			value, err := backend.readVersionPin(ctx, target)
			if err != nil {
				return nil, false, err
			}
			value, err = normalizePinValue(value)
			if err != nil {
				return nil, false, fmt.Errorf("read OVS version pin on Node %s: %w", target.node, err)
			}
			if value != "true" {
				verified = false
				continue
			}
			pinnedNodes[target.node] = true
		}
		pinnedByGroup[i] = pinnedNodes
	}
	return pinnedByGroup, verified, nil
}

func pinPending(message string, changed bool) model.Result {
	return model.Result{
		Changed: changed,
		Reason:  "VersionPinPending",
		Message: message,
		After:   pinRequeueDelay,
	}
}

func disableVersionPin(ctx context.Context, p *model.Pass, backend versionPinBackend, namespace string) (model.Result, error) {
	owned, hadState, err := loadVersionPinState(p.State)
	if err != nil {
		return model.Result{}, err
	}
	if len(owned) == 0 {
		if hadState {
			if err := saveVersionPinState(ctx, p, map[string]string{}, false); err != nil {
				return model.Result{}, err
			}
			return model.Result{Done: true, Changed: true}, nil
		}
		return model.Result{Done: true}, nil
	}

	groups, err := backend.listOVSTargets(ctx, namespace)
	if err != nil {
		return model.Result{}, err
	}
	byNode := make(map[string]ovsTarget)
	for i := range groups {
		for _, target := range groups[i].targets {
			if !target.running || target.node == "" {
				continue
			}
			if _, exists := byNode[target.node]; !exists {
				byNode[target.node] = target
			}
		}
	}

	remaining := maps.Clone(owned)
	changed := false
	pending := make([]string, 0)
	for _, node := range sortedPinNodes(owned) {
		target, exists := byNode[node]
		if !exists {
			deleted, err := nodeDeleted(ctx, p.Client, node)
			if err != nil {
				return model.Result{}, err
			}
			if deleted {
				delete(remaining, node)
				changed = true
				continue
			}
			pending = append(pending, node)
			continue
		}
		previous, err := normalizePinValue(owned[node])
		if err != nil {
			return model.Result{}, fmt.Errorf("restore OVS version pin on Node %s: %w", node, err)
		}
		value, err := backend.readVersionPin(ctx, target)
		if err != nil {
			return model.Result{}, err
		}
		value, err = normalizePinValue(value)
		if err != nil {
			return model.Result{}, fmt.Errorf("read OVS version pin on Node %s: %w", node, err)
		}
		if value != previous {
			if err := checkPinWriter(ctx, p); err != nil {
				return model.Result{}, err
			}
			if err := backend.writeVersionPin(ctx, target, previous); err != nil {
				return model.Result{}, err
			}
		}
		delete(remaining, node)
		changed = true
	}

	if len(pending) > 0 {
		if changed {
			if err := saveVersionPinState(ctx, p, remaining, true); err != nil {
				return model.Result{}, err
			}
		}
		message := fmt.Sprintf("waiting for running OVS Pods to restore version protection on Nodes %s", strings.Join(pending, ", "))
		return model.Result{Changed: changed, Reason: "VersionUnpinPending", Message: message, After: pinRequeueDelay}, nil
	}
	if err := saveVersionPinState(ctx, p, map[string]string{}, false); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true, Changed: changed || hadState}, nil
}

func nodeDeleted(ctx context.Context, c ctrlclient.Client, name string) (bool, error) {
	if c == nil {
		return false, nil
	}
	node := &corev1.Node{}
	err := c.Get(ctx, ctrlclient.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Node %s for OVS version pin cleanup: %w", name, err)
	}
	return false, nil
}

func loadVersionPinState(state *model.State) (map[string]string, bool, error) {
	if state == nil || state.Upgrade == nil {
		return map[string]string{}, false, nil
	}
	raw, exists := state.Upgrade[versionPinStateKey]
	if !exists || raw == nil {
		return map[string]string{}, false, nil
	}
	owned := map[string]string{}
	add := func(node string, item any) error {
		text, ok := item.(string)
		if !ok {
			return fmt.Errorf("read OVS version pin state: value for Node %s is %T", node, item)
		}
		value, err := normalizePinValue(text)
		if err != nil {
			return fmt.Errorf("read OVS version pin state for Node %s: %w", node, err)
		}
		owned[node] = value
		return nil
	}
	switch value := raw.(type) {
	case map[string]string:
		for node, item := range value {
			if err := add(node, item); err != nil {
				return nil, false, err
			}
		}
	case map[string]any:
		for node, item := range value {
			if err := add(node, item); err != nil {
				return nil, false, err
			}
		}
	default:
		return nil, false, fmt.Errorf("read OVS version pin state: unexpected type %T", raw)
	}
	return owned, true, nil
}

func saveVersionPinState(ctx context.Context, p *model.Pass, owned map[string]string, keep bool) error {
	if p.State == nil {
		return errors.New("persist OVS version pin state: missing reconciliation state")
	}
	if p.Writer != nil {
		if err := checkPinWriter(ctx, p); err != nil {
			return err
		}
	}
	if p.State.Upgrade == nil {
		p.State.Upgrade = map[string]any{}
	}
	if !keep || len(owned) == 0 {
		delete(p.State.Upgrade, versionPinStateKey)
	} else {
		values := make(map[string]any, len(owned))
		for node, previous := range owned {
			values[node] = previous
		}
		p.State.Upgrade[versionPinStateKey] = values
	}
	if p.Writer == nil {
		return nil
	}
	if err := p.Writer.Save(ctx); err != nil {
		return fmt.Errorf("persist OVS version pin state: %w", err)
	}
	return nil
}

func checkPinWriter(ctx context.Context, p *model.Pass) error {
	if p == nil || p.Writer == nil {
		return errors.New("pin OVS version: missing writer")
	}
	if err := p.Writer.Check(ctx); err != nil {
		return fmt.Errorf("check OVS version pin dispatch: %w", err)
	}
	return nil
}

func sortedPinNodes(owned map[string]string) []string {
	nodes := make([]string, 0, len(owned))
	for node := range owned {
		nodes = append(nodes, node)
	}
	slices.Sort(nodes)
	return nodes
}
