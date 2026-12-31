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
}

type versionPinBackend interface {
	listOVSTargets(ctx context.Context, namespace string) ([]ovsTarget, error)
	readVersionPin(ctx context.Context, target ovsTarget) (string, error)
	writeVersionPin(ctx context.Context, target ovsTarget, value string) error
}

func (d *databaseClient) listOVSTargets(ctx context.Context, namespace string) ([]ovsTarget, error) {
	daemonsets := &appsv1.DaemonSetList{}
	if err := d.client.List(ctx, daemonsets, ctrlclient.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list OVS DaemonSets in %s: %w", namespace, err)
	}
	owners := make(map[types.UID]string)
	for i := range daemonsets.Items {
		ds := &daemonsets.Items[i]
		if ds.UID != "" && (ds.Name == "ovs-ovn" || ds.Name == "ovs-ovn-dpdk") {
			owners[ds.UID] = ds.Name
		}
	}
	if len(owners) == 0 {
		return nil, nil
	}

	pods := &corev1.PodList{}
	if err := d.client.List(ctx, pods, ctrlclient.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list OVS Pods in %s: %w", namespace, err)
	}
	// Waiting for every scheduled Pod would block the very template update
	// needed to recover from a failed image pull or an unschedulable request.
	var targets []ovsTarget
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podRunning(pod) || pod.Spec.NodeName == "" {
			continue
		}
		controller := metav1.GetControllerOf(pod)
		if controller == nil || controller.Kind != "DaemonSet" || owners[controller.UID] != controller.Name {
			continue
		}
		// Running alone can mean only a sidecar is up, or OVS is still
		// starting and its database socket is unavailable.
		const container = "openvswitch"
		if slices.ContainsFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
			return s.Name == container && s.State.Running != nil && s.Ready
		}) {
			targets = append(targets, ovsTarget{pod: pod, container: container, node: pod.Spec.NodeName})
		}
	}
	slices.SortFunc(targets, func(a, b ovsTarget) int {
		if cmp := strings.Compare(a.node, b.node); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.pod.Name, b.pod.Name)
	})
	return targets, nil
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
	command := versionPinCommand(value)
	if command == nil {
		return fmt.Errorf("write OVS version pin on Node %s: unsupported value %q", target.node, value)
	}
	if _, err := d.run(ctx, target.pod, target.container, command...); err != nil {
		return fmt.Errorf("write OVS version pin %q on Node %s Pod %s: %w", value, target.node, target.pod.Name, err)
	}
	return nil
}

// Verify through the same backend for both protection and restoration.
func writeAndReadVersionPin(ctx context.Context, p *model.Pass, backend versionPinBackend, target ovsTarget, value string) (string, error) {
	if err := checkPinWriter(ctx, p); err != nil {
		return "", err
	}
	if err := backend.writeVersionPin(ctx, target, value); err != nil {
		return "", err
	}
	return backend.readVersionPin(ctx, target)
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

// Pin enables version-skew protection before the Kube-OVN version changes and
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
	return !model.SameComponentVersion(p.State.Applied.Bundle.Version, p.Bundle.Version)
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

	targets, err := backend.listOVSTargets(ctx, namespace)
	if err != nil {
		return model.Result{}, err
	}
	stateChanged := false
	writes := make([]ovsTarget, 0, len(targets))
	for _, target := range targets {
		value, err := backend.readVersionPin(ctx, target)
		if err != nil {
			return model.Result{}, err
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
		if err := saveVersionPinState(ctx, p, owned); err != nil {
			return model.Result{}, err
		}
	}

	for _, target := range writes {
		value, err := writeAndReadVersionPin(ctx, p, backend, target, "true")
		if err != nil {
			return model.Result{}, err
		}
		if value != "true" {
			return model.Result{
				Changed: true,
				Reason:  "VersionPinPending",
				Message: fmt.Sprintf("waiting for OVS version protection on Node %s", target.node),
				After:   pinRequeueDelay,
			}, nil
		}
	}
	return model.Result{Done: true, Changed: len(writes) > 0}, nil
}

func disableVersionPin(ctx context.Context, p *model.Pass, backend versionPinBackend, namespace string) (model.Result, error) {
	owned, hadState, err := loadVersionPinState(p.State)
	if err != nil {
		return model.Result{}, err
	}
	if len(owned) == 0 {
		if hadState {
			if err := saveVersionPinState(ctx, p, nil); err != nil {
				return model.Result{}, err
			}
			return model.Result{Done: true, Changed: true}, nil
		}
		return model.Result{Done: true}, nil
	}

	targets, err := backend.listOVSTargets(ctx, namespace)
	if err != nil {
		return model.Result{}, err
	}
	byNode := make(map[string]ovsTarget)
	for _, target := range targets {
		if _, exists := byNode[target.node]; !exists {
			byNode[target.node] = target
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
			// After workload convergence a Node outside both OVS DaemonSets
			// has no Pod to exec into. Keep its original value for re-entry.
			if p.OVSNodes == nil || p.OVSNodes[node] {
				pending = append(pending, node)
			}
			continue
		}
		previous := owned[node]
		value, err := backend.readVersionPin(ctx, target)
		if err != nil {
			return model.Result{}, err
		}
		if value != previous {
			observed, err := writeAndReadVersionPin(ctx, p, backend, target, previous)
			if err != nil {
				return model.Result{}, err
			}
			if observed != previous {
				return model.Result{}, fmt.Errorf("restore OVS version pin on Node %s: expected %q, observed %q", node, previous, observed)
			}
		}
		delete(remaining, node)
		changed = true
	}

	if changed {
		if err := saveVersionPinState(ctx, p, remaining); err != nil {
			return model.Result{}, err
		}
	}
	if len(pending) > 0 {
		message := fmt.Sprintf("waiting for ready OVS containers to restore version protection on Nodes %s", strings.Join(pending, ", "))
		return model.Result{Changed: changed, Reason: "VersionUnpinPending", Message: message, After: pinRequeueDelay}, nil
	}
	if len(remaining) > 0 {
		message := fmt.Sprintf("OVS version protection will be restored when OVS returns to Nodes %s", strings.Join(sortedPinNodes(remaining), ", "))
		return model.Result{Done: true, Changed: changed, Reason: "VersionUnpinDeferred", Message: message}, nil
	}
	return model.Result{Done: true, Changed: changed}, nil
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

func saveVersionPinState(ctx context.Context, p *model.Pass, owned map[string]string) error {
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
	if len(owned) == 0 {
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
