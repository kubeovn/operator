// Package central reconciles OVN Central members, their placement and Raft membership.
package central

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	defaultCentralReplicas = 3
	defaultCentralSelector = "kube-ovn/role"
	defaultCentralValue    = "master"
	defaultStoragePath     = "/etc/origin/ovn"
)

type selection struct {
	replicas     int64
	nodeSelector map[string]string
	storagePath  string
}

// Select binds the configured number of Central instances to the first eligible
// Nodes in ascending name order. Node readiness is intentionally ignored because
// host-network Central Pods can start before the primary CNI.
func Select(nodes []corev1.Node, cfg map[string]any) ([]model.Binding, error) {
	options, err := resolveSelection(cfg)
	if err != nil {
		return nil, err
	}
	candidates := eligibleNodes(nodes, options.nodeSelector)
	if int64(len(candidates)) < options.replicas {
		return nil, fmt.Errorf("need %d eligible Central Nodes, found %d", options.replicas, len(candidates))
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].node.Name < candidates[j].node.Name
	})
	selected := candidates[:options.replicas]
	addressOwners := make(map[string]string, len(selected))
	addresses := make([]string, len(selected))
	for i := range selected {
		addresses[i] = selected[i].address
		if owner, found := addressOwners[addresses[i]]; found {
			return nil, fmt.Errorf("selected Central Nodes %s and %s share InternalIP %s", owner, selected[i].node.Name, addresses[i])
		}
		addressOwners[addresses[i]] = selected[i].node.Name
	}

	bindings := make([]model.Binding, len(selected))
	for i := range selected {
		mode := "join"
		if i == 0 {
			mode = "seed"
		}
		bindings[i] = model.Binding{
			Node:        selected[i].node.Name,
			NodeUID:     selected[i].node.UID,
			Address:     selected[i].address,
			StoragePath: options.storagePath,
			StartupIPs:  append([]string(nil), addresses...),
			Mode:        mode,
			Standalone:  options.replicas == 1,
		}
	}
	return bindings, nil
}

type candidateNode struct {
	node    corev1.Node
	address string
}

func eligibleNodes(nodes []corev1.Node, selector map[string]string) []candidateNode {
	candidates := make([]candidateNode, 0, len(nodes))
	seen := map[string]bool{}
	for i := range nodes {
		node := &nodes[i]
		if node.Name == "" || node.UID == "" || seen[node.Name] || !matchesSelector(node, selector) {
			continue
		}
		address, ok := primaryInternalIP(node)
		if !ok {
			continue
		}
		seen[node.Name] = true
		candidates = append(candidates, candidateNode{node: *node, address: address})
	}
	return candidates
}

func matchesSelector(node *corev1.Node, selector map[string]string) bool {
	for key, expected := range selector {
		actual, found := node.Labels[key]
		if !found || actual != expected {
			return false
		}
	}
	return true
}

func primaryInternalIP(node *corev1.Node) (string, bool) {
	for _, item := range node.Status.Addresses {
		if item.Type != corev1.NodeInternalIP {
			continue
		}
		address, err := netip.ParseAddr(strings.TrimSpace(item.Address))
		if err == nil {
			return address.Unmap().String(), true
		}
	}
	return "", false
}

func resolveSelection(cfg map[string]any) (selection, error) {
	replicas, err := centralReplicas(cfg)
	if err != nil {
		return selection{}, err
	}
	selector, err := centralNodeSelector(cfg)
	if err != nil {
		return selection{}, err
	}
	path, err := centralStoragePath(cfg)
	if err != nil {
		return selection{}, err
	}
	return selection{replicas: replicas, nodeSelector: selector, storagePath: path}, nil
}

func centralReplicas(cfg map[string]any) (int64, error) {
	section, err := centralConfig(cfg)
	if err != nil {
		return 0, err
	}
	if section == nil {
		return defaultCentralReplicas, nil
	}
	raw, found := section["replicas"]
	if !found || raw == nil {
		return defaultCentralReplicas, nil
	}
	replicas, ok := intValue(raw)
	if !ok || (replicas != 1 && replicas != 3) {
		return 0, errors.New("config.central.replicas must be 1 or 3")
	}
	return replicas, nil
}

func centralNodeSelector(cfg map[string]any) (map[string]string, error) {
	for _, name := range []string{"central", "global"} {
		section, ok := cfg[name].(map[string]any)
		if !ok && cfg[name] != nil {
			return nil, fmt.Errorf("config.%s must be an object", name)
		}
		selector, ok := stringMap(section["nodeSelector"])
		if !ok {
			return nil, fmt.Errorf("config.%s.nodeSelector must contain string labels", name)
		}
		if selector != nil {
			return selector, nil
		}
	}
	return map[string]string{defaultCentralSelector: defaultCentralValue}, nil
}

func centralStoragePath(cfg map[string]any) (string, error) {
	path, found, err := nestedString(cfg, "ovsOvn", "hostPaths", "ovn")
	if err != nil {
		return "", err
	}
	if !found || strings.TrimSpace(path) == "" {
		return defaultStoragePath, nil
	}
	path = strings.TrimSpace(path)
	if !strings.HasPrefix(path, "/") {
		return "", errors.New("config.ovsOvn.hostPaths.ovn must be an absolute path")
	}
	return path, nil
}

func centralConfig(cfg map[string]any) (map[string]any, error) {
	if cfg == nil {
		return nil, nil
	}
	raw, found := cfg["central"]
	if !found || raw == nil {
		return nil, nil
	}
	section, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("config.central must be an object")
	}
	return section, nil
}

func stringMap(value any) (map[string]string, bool) {
	switch typed := value.(type) {
	case nil:
		return nil, true
	case map[string]string:
		return maps.Clone(typed), true
	case map[string]any:
		if typed == nil {
			return nil, true
		}
		out := make(map[string]string, len(typed))
		for key, item := range typed {
			text, ok := item.(string)
			if !ok {
				return nil, false
			}
			out[key] = text
		}
		return out, true
	default:
		return nil, false
	}
}

func intValue(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case uint:
		if uint64(typed) > ^uint64(0)>>1 {
			return 0, false
		}
		return int64(typed), true
	case uint32:
		return int64(typed), true
	case uint64:
		if typed > ^uint64(0)>>1 {
			return 0, false
		}
		return int64(typed), true
	case float64:
		integer := int64(typed)
		return integer, float64(integer) == typed
	case json.Number:
		integer, err := typed.Int64()
		return integer, err == nil
	default:
		return 0, false
	}
}
