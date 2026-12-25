// Package overrides applies narrowly scoped Node annotations configured on a
// KubeOVNInstallation. Nodes remain externally owned and are never modified
// beyond the configured tunnel interface annotation.
package overrides

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	// TunnelInterfaceAnnotation is consumed by kube-ovn-daemon and takes
	// precedence over the kernel datapath --iface default.
	TunnelInterfaceAnnotation = "ovn.kubernetes.io/tunnel_interface"
	// OVSDatapathLabel selects the userspace DPDK datapath when set to
	// "userspace". Per-Node kernel overrides do not apply to those Nodes.
	OVSDatapathLabel = "ovn.kubernetes.io/ovs_dp_type"

	annotationPointer = "/metadata/annotations/ovn.kubernetes.io~1tunnel_interface"
)

type appliedRecord struct {
	UID          types.UID
	Value        string
	PendingUID   types.UID
	PendingValue string
}

// Reconcile applies configured kernel datapath tunnel interface overrides. A
// missing Node is deferred until an event observes that Node again. Once an
// override has been imported or verified for a Node UID, later manual edits to
// the annotation are left alone unless the configured value changes.
func Reconcile(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := validatePass(p); err != nil {
		return failed("OverrideInvalidContext", err), err
	}
	if !p.Managed {
		return model.Result{Done: true}, nil
	}
	desired, err := configured(p.Config)
	if err != nil {
		return failed("InvalidTunnelOverride", err), err
	}
	if p.State.Overrides == nil {
		p.State.Overrides = map[string]any{}
	}
	imported := importedOverrides(p)
	names := sortedNames(desired)
	changed := false
	for _, name := range names {
		value := desired[name]
		didChange, err := reconcileNode(ctx, p, name, value, imported)
		if err != nil {
			return failed("TunnelOverrideFailed", fmt.Errorf("node %s: %w", name, err)), err
		}
		changed = changed || didChange
	}
	pruneUnconfigured(p.State.Overrides, desired)
	return model.Result{Done: true, Changed: changed}, nil
}

func validatePass(p *model.Pass) error {
	if p == nil {
		return errors.New("reconciliation pass is nil")
	}
	if p.Client == nil {
		return errors.New("kubernetes client is nil")
	}
	if p.Writer == nil {
		return errors.New("journal writer is nil")
	}
	if p.State == nil {
		return errors.New("journal state is nil")
	}
	if p.Config == nil {
		return errors.New("configuration is nil")
	}
	return nil
}

func configured(config map[string]any) (map[string]string, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(config, "agent", "tunnelInterface", "overrides")
	if err != nil {
		return nil, fmt.Errorf("read agent.tunnelInterface.overrides: %w", err)
	}
	if !found || raw == nil {
		return map[string]string{}, nil
	}
	switch values := raw.(type) {
	case map[string]string:
		return copyStrings(values), nil
	case map[string]any:
		out := make(map[string]string, len(values))
		for name, rawValue := range values {
			value, ok := rawValue.(string)
			if !ok {
				return nil, fmt.Errorf("override for node %q is not a string", name)
			}
			out[name] = value
		}
		return out, nil
	default:
		return nil, fmt.Errorf("overrides must be a string map, got %T", raw)
	}
}

func copyStrings(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func importedOverrides(p *model.Pass) map[string]string {
	if p.State == nil || p.State.Applied != nil || len(p.State.Adoption) == 0 {
		return nil
	}
	config, ok := p.State.Adoption["importedConfig"].(map[string]any)
	if !ok {
		return nil
	}
	values, err := configured(config)
	if err != nil {
		return nil
	}
	return values
}

func sortedNames(values map[string]string) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func reconcileNode(ctx context.Context, p *model.Pass, name, desired string, imported map[string]string) (bool, error) {
	node := &corev1.Node{}
	err := p.Client.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		delete(p.State.Overrides, name)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Node: %w", err)
	}
	if node.Labels[OVSDatapathLabel] == "userspace" {
		delete(p.State.Overrides, name)
		return false, nil
	}
	record := decodeRecord(p.State.Overrides[name])
	if record.UID == node.UID && record.Value == desired {
		return false, nil
	}
	replaced := recordPresent(record) && record.UID != node.UID
	if replaced {
		// A different Node object now owns the name. Conditional write
		// preconditions below protect against replacing the wrong object.
		record = appliedRecord{}
	}
	if !replaced && !recordPresent(record) {
		if importedValue, ok := imported[name]; ok && importedValue == desired {
			record.UID, record.Value = node.UID, desired
			clearPending(&record)
			p.State.Overrides[name] = encodeRecord(record)
			return false, p.Writer.Save(ctx)
		}
	}
	if node.Annotations[TunnelInterfaceAnnotation] == desired {
		record.UID, record.Value = node.UID, desired
		clearPending(&record)
		p.State.Overrides[name] = encodeRecord(record)
		return false, p.Writer.Save(ctx)
	}
	return writeAnnotation(ctx, p, name, node, desired, record)
}

func recordPresent(record appliedRecord) bool {
	return record.UID != "" || record.Value != "" || record.PendingUID != "" || record.PendingValue != ""
}

func writeAnnotation(ctx context.Context, p *model.Pass, name string, node *corev1.Node, desired string, record appliedRecord) (bool, error) {
	if node.UID == "" || node.ResourceVersion == "" {
		return false, errors.New("live Node lacks UID or resourceVersion for conditional patch")
	}
	if err := p.Writer.Check(ctx); err != nil {
		return false, err
	}
	record.PendingUID, record.PendingValue = node.UID, desired
	p.State.Overrides[name] = encodeRecord(record)
	if err := p.Writer.Save(ctx); err != nil {
		return false, fmt.Errorf("persist Node override intent: %w", err)
	}
	if err := p.Writer.Check(ctx); err != nil {
		clearPending(&record)
		p.State.Overrides[name] = encodeRecord(record)
		if saveErr := p.Writer.Save(ctx); saveErr != nil {
			return false, errors.Join(err, saveErr)
		}
		return false, err
	}
	patch, err := annotationPatch(node, desired)
	if err != nil {
		return false, err
	}
	target := &corev1.Node{}
	target.SetName(node.Name)
	target.SetResourceVersion(node.ResourceVersion)
	if err := p.Client.Patch(ctx, target, client.RawPatch(types.JSONPatchType, patch)); err != nil {
		return false, fmt.Errorf("patch %s: %w", TunnelInterfaceAnnotation, err)
	}
	verified := &corev1.Node{}
	if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, verified); err != nil {
		return false, fmt.Errorf("verify Node: %w", err)
	}
	if verified.UID != node.UID {
		return false, fmt.Errorf("node UID changed from %q to %q", node.UID, verified.UID)
	}
	if verified.Annotations[TunnelInterfaceAnnotation] != desired {
		return false, fmt.Errorf("annotation is %q after patch, expected %q", verified.Annotations[TunnelInterfaceAnnotation], desired)
	}
	record.UID, record.Value = verified.UID, desired
	clearPending(&record)
	p.State.Overrides[name] = encodeRecord(record)
	if err := p.Writer.Save(ctx); err != nil {
		return false, fmt.Errorf("persist verified Node override: %w", err)
	}
	return true, nil
}

func annotationPatch(node *corev1.Node, desired string) ([]byte, error) {
	ops := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": string(node.UID)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": node.ResourceVersion},
	}
	if node.Annotations == nil {
		ops = append(ops, map[string]any{
			"op":    "add",
			"path":  "/metadata/annotations",
			"value": map[string]string{TunnelInterfaceAnnotation: desired},
		})
	} else {
		op := "add"
		if _, found := node.Annotations[TunnelInterfaceAnnotation]; found {
			op = "replace"
		}
		ops = append(ops, map[string]any{"op": op, "path": annotationPointer, "value": desired})
	}
	patch, err := json.Marshal(ops)
	if err != nil {
		return nil, fmt.Errorf("encode Node patch: %w", err)
	}
	return patch, nil
}

func clearPending(record *appliedRecord) {
	record.PendingUID = ""
	record.PendingValue = ""
}

func decodeRecord(raw any) appliedRecord {
	values, ok := raw.(map[string]any)
	if !ok {
		return appliedRecord{}
	}
	return appliedRecord{
		UID:          types.UID(stringValue(values, "uid")),
		Value:        stringValue(values, "value"),
		PendingUID:   types.UID(stringValue(values, "pendingUID")),
		PendingValue: stringValue(values, "pendingValue"),
	}
}

func stringValue(values map[string]any, key string) string {
	value, _ := values[key].(string)
	return value
}

func encodeRecord(record appliedRecord) map[string]any {
	values := map[string]any{}
	if record.UID != "" {
		values["uid"] = string(record.UID)
	}
	if record.Value != "" {
		values["value"] = record.Value
	}
	if record.PendingUID != "" {
		values["pendingUID"] = string(record.PendingUID)
	}
	if record.PendingValue != "" {
		values["pendingValue"] = record.PendingValue
	}
	return values
}

func pruneUnconfigured(state map[string]any, desired map[string]string) {
	for name := range state {
		if _, found := desired[name]; !found {
			delete(state, name)
		}
	}
}

func failed(reason string, err error) model.Result {
	return model.Result{Reason: reason, Message: err.Error()}
}
