package central

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	replacementStagePreparing         = "Preparing"
	replacementStageStoppingSource    = "StoppingSource"
	replacementStageRemovingOldMember = "RemovingOldMember"
	replacementStageJoiningNewMember  = "JoiningNewMember"
	replacementStageVerifying         = "Verifying"
	replacementStageUpdatingEndpoints = "UpdatingEndpoints"
	replacementStageCommitting        = "Committing"

	raftPhasePending    = "Pending"
	raftPhaseRemoving   = "Removing"
	raftPhaseRemoved    = "Removed"
	raftPhaseJoining    = "Joining"
	raftPhaseCatchingUp = "CatchingUp"
	raftPhaseReady      = "Ready"
	raftPhaseUnknown    = "Unknown"
)

func cloneBindings(in []model.Binding) []model.Binding {
	if in == nil {
		return nil
	}
	out := make([]model.Binding, len(in))
	copy(out, in)
	for i := range out {
		out[i].StartupIPs = append([]string(nil), in[i].StartupIPs...)
	}
	return out
}

func setBindings(p *model.Pass, bindings []model.Binding) {
	p.State.Bindings = cloneBindings(bindings)
	p.Bindings = cloneBindings(bindings)
}

func workingBinding(p *model.Pass, slot int) (model.Binding, error) {
	if p != nil && p.State != nil && slot >= 0 && slot < len(p.State.Bindings) {
		return p.State.Bindings[slot], nil
	}
	if p != nil && slot >= 0 && slot < len(p.Bindings) {
		return p.Bindings[slot], nil
	}
	return model.Binding{}, fmt.Errorf("missing working Central binding %d", slot)
}

func committedBinding(p *model.Pass, slot int) (model.Binding, error) {
	if p != nil && p.State != nil && p.State.Applied != nil &&
		slot >= 0 && slot < len(p.State.Applied.Bindings) {
		return cloneBindings(p.State.Applied.Bindings)[slot], nil
	}
	return workingBinding(p, slot)
}

func topologyPendingPublication(p *model.Pass) bool {
	if p == nil || p.State == nil || p.State.Applied == nil ||
		len(p.State.Applied.Bindings) != len(p.State.Bindings) {
		return false
	}
	for i := range p.State.Bindings {
		applied := p.State.Applied.Bindings[i]
		working := p.State.Bindings[i]
		if applied.NodeUID != working.NodeUID || applied.Node != working.Node || applied.Standalone != working.Standalone ||
			!sameAddress(applied.Address, working.Address) ||
			!sameUUID(applied.NBCID, working.NBCID) || !sameUUID(applied.SBCID, working.SBCID) ||
			!sameUUID(applied.NBSID, working.NBSID) || !sameUUID(applied.SBSID, working.SBSID) {
			return true
		}
	}
	return false
}

func loadBindings(p *model.Pass) ([]model.Binding, error) {
	if p.State == nil {
		return nil, errors.New("central state is nil")
	}
	var bindings []model.Binding
	switch {
	case len(p.State.Bindings) > 0:
		bindings = cloneBindings(p.State.Bindings)
	case len(p.Bindings) > 0:
		bindings = cloneBindings(p.Bindings)
	default:
		return nil, errors.New("central bindings are not selected")
	}
	if len(bindings) == 0 || len(bindings) > 3 {
		return nil, fmt.Errorf("unsupported Central member count %d", len(bindings))
	}
	path, err := centralStoragePath(p.Config)
	if err != nil {
		return nil, err
	}
	for i := range bindings {
		if bindings[i].StoragePath == "" {
			bindings[i].StoragePath = path
		}
		if bindings[i].Node == "" || bindings[i].NodeUID == "" || bindings[i].Address == "" {
			return nil, fmt.Errorf("central slot %d has an incomplete placement binding", i)
		}
	}
	if len(bindings) > 1 && len(bindings) != 3 {
		return nil, fmt.Errorf("central supports one or three instances, got %d", len(bindings))
	}
	if err := fillStartupIPs(bindings); err != nil {
		return nil, err
	}
	setBindings(p, bindings)
	return bindings, nil
}

func fillStartupIPs(bindings []model.Binding) error {
	addresses := make([]string, len(bindings))
	for i := range bindings {
		if bindings[i].Address == "" {
			return fmt.Errorf("central slot %d has no address", i)
		}
		addresses[i] = bindings[i].Address
	}
	for i := range bindings {
		if len(bindings[i].StartupIPs) == 0 {
			bindings[i].StartupIPs = append([]string(nil), addresses...)
		}
		if len(bindings[i].StartupIPs) == 0 {
			return fmt.Errorf("central slot %d has no startup peer list", i)
		}
	}
	return nil
}

func desiredMemberNode(p *model.Pass, slot int) (string, error) {
	name := model.SlotName(slot)
	member := p.Members[name]
	if member == nil {
		if slot < len(p.State.Bindings) {
			return p.State.Bindings[slot].Node, nil
		}
		return "", fmt.Errorf("missing OVNCentralMember %s", name)
	}
	node, found, err := unstructured.NestedString(member.Object, "spec", "nodeName")
	if err != nil {
		return "", fmt.Errorf("read %s spec.nodeName: %w", name, err)
	}
	if !found || strings.TrimSpace(node) == "" {
		return "", fmt.Errorf("OVNCentralMember %s has empty spec.nodeName", name)
	}
	return node, nil
}

func nestedString(cfg map[string]any, path ...string) (string, bool, error) {
	if cfg == nil {
		return "", false, nil
	}
	value, found, err := unstructured.NestedString(cfg, path...)
	if err != nil {
		return "", false, fmt.Errorf("config.%s must be a string: %w", strings.Join(path, "."), err)
	}
	return value, found, nil
}

func pendingResult(reason, message string) model.Result {
	return model.Result{Reason: reason, Message: message, After: 2 * time.Second}
}

func recoveryResult(message string) model.Result {
	return model.Result{Reason: "RecoveryRequired", Message: message}
}

func changedResult(reason, message string) model.Result {
	return model.Result{Changed: true, Reason: reason, Message: message}
}
