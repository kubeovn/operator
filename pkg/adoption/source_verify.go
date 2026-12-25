package adoption

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// normalizeImportedSource validates a Helm import and converts it into the
// source-side inputs the adoption journal records. It does not read or mutate
// live database state.
func normalizeImportedSource(source *helmimport.Source) (map[string]any, []model.Binding, string, error) {
	if source == nil {
		return nil, nil, "", errors.New("helm import returned no source")
	}
	if source.Namespace == "" || source.Config == nil || source.Shared == nil {
		return nil, nil, "", errors.New("helm source is missing namespace, configuration or shared ovn-central Deployment")
	}
	if source.Shared.UID == "" {
		return nil, nil, "", errors.New("shared ovn-central Deployment has no UID")
	}
	sharedKey := model.Key("Deployment", source.Namespace, sharedDeploymentName)
	if uid := source.Resources[sharedKey]; uid == "" || uid != source.Shared.UID {
		return nil, nil, "", errors.New("shared ovn-central Deployment UID does not match verified source inventory")
	}
	if len(source.Bindings) != 1 && len(source.Bindings) != 3 {
		return nil, nil, "", fmt.Errorf("unsupported Central voter count %d", len(source.Bindings))
	}
	if source.Revision < 1 {
		return nil, nil, "", fmt.Errorf("helm source revision %d is invalid", source.Revision)
	}
	if strings.TrimSpace(source.Hash) == "" {
		return nil, nil, "", errors.New("helm source has no immutable release hash")
	}
	if len(source.Resources) == 0 {
		return nil, nil, "", errors.New("helm source has no verified resource inventory")
	}
	for key, uid := range source.Resources {
		if _, _, _, err := splitSourceKey(key); err != nil {
			return nil, nil, "", err
		}
		if uid == "" {
			return nil, nil, "", fmt.Errorf("source resource %s has no verified UID", key)
		}
	}
	resolved, err := resolveConfig(deepCopyMap(source.Config))
	if err != nil {
		return nil, nil, "", fmt.Errorf("resolve imported configuration: %w", err)
	}
	if source.Shared.Namespace != "" && source.Shared.Namespace != source.Namespace {
		return nil, nil, "", fmt.Errorf("shared ovn-central namespace %q does not match workload namespace %q", source.Shared.Namespace, source.Namespace)
	}
	namespace := mapString(resolved, "namespace")
	if namespace == "" {
		namespace = source.Namespace
	}
	if namespace != source.Namespace {
		return nil, nil, "", fmt.Errorf("imported configuration namespace %q does not match deployed workload namespace %q", namespace, source.Namespace)
	}
	resolved["namespace"] = namespace
	bindings, err := adoptionBindings(source.Bindings)
	if err != nil {
		return nil, nil, "", err
	}
	sharedCount, err := sharedReplicas(source.Shared)
	if err != nil {
		return nil, nil, "", err
	}
	if sharedCount != len(bindings) {
		return nil, nil, "", fmt.Errorf("shared ovn-central has %d replicas but import found %d voters", sharedCount, len(bindings))
	}
	return resolved, bindings, namespace, nil
}

// verifySourceBeforeTransfer rechecks the source evidence that authorizes the
// first network write. Once a live write has started, Helm annotations may be
// changing, so only cheap identity checks remain; per-object ownership is
// verified by the metadata transfer itself.
func verifySourceBeforeTransfer(ctx context.Context, p *model.Pass) error {
	if transferStarted(p) {
		return nil
	}
	if err := verifySourceSnapshot(ctx, p); err != nil {
		return err
	}
	if mapBool(adoptionState(p), adoptionNetworkWriteStarted) {
		return nil
	}
	return verifyImportedSource(ctx, p)
}

func verifySourceSnapshot(ctx context.Context, p *model.Pass) error {
	return verifySourceUIDs(ctx, p)
}

// verifyImportedSource re-reads the deployed Helm release without mutating the
// Installation, journal or network. Target-only changes are excluded from the
// recorded source hash and therefore do not invalidate import evidence.
func verifyImportedSource(ctx context.Context, p *model.Pass) error {
	state := adoptionState(p)
	name := mapString(state, "releaseName")
	releaseNamespace := mapString(state, "releaseNamespace")
	if name == "" || releaseNamespace == "" {
		return errors.New("adoption journal is missing release coordinates")
	}
	source, err := importRelease(ctx, p.Client, name, releaseNamespace)
	if err != nil {
		return fmt.Errorf("recheck Helm release %s/%s: %w", releaseNamespace, name, err)
	}
	resolved, bindings, namespace, err := normalizeImportedSource(source)
	if err != nil {
		return fmt.Errorf("recheck Helm source: %w", err)
	}
	recordedNamespace := mapString(state, "workloadNamespace")
	if recordedNamespace == "" {
		recordedNamespace = mapString(nestedMap(state, adoptionImportedConfig), "namespace")
	}
	if namespace != recordedNamespace {
		return fmt.Errorf("helm source workload namespace changed from %q to %q", recordedNamespace, namespace)
	}
	importState := nestedMap(state, adoptionConfigImport)
	recordedRevision, ok := mapInt64(state, "helmRevision")
	if !ok {
		recordedRevision, ok = mapInt64(importState, "helmRevision")
	}
	if !ok {
		return errors.New("adoption journal has no recorded Helm revision")
	}
	if source.Revision != recordedRevision {
		return fmt.Errorf("helm source revision changed from %d to %d since verified import", recordedRevision, source.Revision)
	}
	if recorded := mapString(state, "detectedVersion"); recorded != "" && recorded != source.Version {
		return fmt.Errorf("helm source component version changed from %s to %s since verified import", recorded, source.Version)
	}
	if recorded := mapString(state, "sourceImageDigest"); recorded != source.ImageDigest {
		return errors.New("helm source image digest changed since verified import")
	}
	if err := verifyImportedResources(p, source); err != nil {
		return err
	}
	if recorded := adoptString(p, "sharedUID"); recorded != "" && recorded != string(source.Shared.UID) {
		return errors.New("shared ovn-central Deployment UID changed since verified import")
	}
	if err := verifySharedTemplate(p, source.Shared); err != nil {
		return err
	}
	if err := verifyImportedBindings(p.State.Bindings, bindings); err != nil {
		return err
	}
	verifiedBindings := cloneBindings(p.State.Bindings)
	if err := observeImportedBindings(ctx, p, source.Shared.UID, namespace, verifiedBindings); err != nil {
		return fmt.Errorf("verify live source database identity: %w", err)
	}
	if !sameAccountPullSecrets(accountPullSecrets(p), source.AccountPullSecrets) {
		return errors.New("helm source ServiceAccount pull-secret mapping changed since verified import")
	}
	importedConfig := nestedMap(state, adoptionImportedConfig)
	if importedConfig == nil {
		return errors.New("adoption journal is missing imported configuration")
	}
	recordedConfigHash, err := canonicalHash(importedConfig)
	if err != nil {
		return err
	}
	freshConfigHash, err := canonicalHash(resolved)
	if err != nil {
		return err
	}
	if recordedConfigHash != freshConfigHash {
		return errors.New("deployed Helm source settings changed since verified import")
	}
	expectedSourceHash, err := importedSourceHash(p, source, resolved, verifiedBindings, recordedNamespace)
	if err != nil {
		return err
	}
	if expectedSourceHash != mapString(state, "sourceHash") {
		return errors.New("deployed Helm source evidence changed since verified import")
	}
	if importState != nil {
		if recorded := mapString(importState, "sourceHash"); recorded != "" && recorded != expectedSourceHash {
			return errors.New("recorded Helm import hashes disagree")
		}
		if revision, ok := mapInt64(importState, "helmRevision"); ok && revision != source.Revision {
			return errors.New("recorded Helm configuration import revision disagrees with the source")
		}
	}
	return nil
}

func verifyImportedResources(p *model.Pass, source *helmimport.Source) error {
	if len(p.State.Source) != len(source.Resources) {
		return fmt.Errorf("helm source resource inventory changed from %d to %d resources since verified import", len(p.State.Source), len(source.Resources))
	}
	keys := make([]string, 0, len(source.Resources))
	for key := range source.Resources {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		recorded, ok := p.State.Source[key]
		if !ok || recorded != source.Resources[key] {
			return fmt.Errorf("helm source resource %s identity changed since verified import", key)
		}
	}
	return nil
}

func verifyImportedBindings(recorded, imported []model.Binding) error {
	if len(recorded) != len(imported) {
		return fmt.Errorf("helm source Central binding count changed from %d to %d since verified import", len(recorded), len(imported))
	}
	for i := range recorded {
		old, next := recorded[i], imported[i]
		slot := model.SlotName(i)
		if old.Node != next.Node || old.NodeUID != next.NodeUID || old.Address != next.Address ||
			old.StoragePath != next.StoragePath || !slices.Equal(old.StartupIPs, next.StartupIPs) || old.Mode != next.Mode {
			return fmt.Errorf("central placement for %s changed since verified import", slot)
		}
		if next.NBCID != "" && !strings.EqualFold(old.NBCID, next.NBCID) {
			return fmt.Errorf("northbound cluster ID for %s changed since verified import", slot)
		}
		if next.NBSID != "" && !strings.EqualFold(old.NBSID, next.NBSID) {
			return fmt.Errorf("northbound server ID for %s changed since verified import", slot)
		}
		if next.SBCID != "" && !strings.EqualFold(old.SBCID, next.SBCID) {
			return fmt.Errorf("southbound cluster ID for %s changed since verified import", slot)
		}
		if next.SBSID != "" && !strings.EqualFold(old.SBSID, next.SBSID) {
			return fmt.Errorf("southbound server ID for %s changed since verified import", slot)
		}
		if next.StorageID != "" && old.StorageID != next.StorageID {
			return fmt.Errorf("storage identity for %s changed since verified import", slot)
		}
	}
	return nil
}

func sameAccountPullSecrets(recorded, imported map[string]bool) bool {
	if len(recorded) != len(imported) {
		return false
	}
	for account, enabled := range recorded {
		if imported[account] != enabled {
			return false
		}
	}
	return true
}

type sourceOwnership struct {
	helm     bool
	operator bool
}

func inspectSourceOwnership(live *unstructured.Unstructured, releaseName, releaseNamespace string) sourceOwnership {
	annotations := live.GetAnnotations()
	labels := live.GetLabels()
	_, hasReleaseName := annotations[helmReleaseNameAnnotation]
	_, hasReleaseNamespace := annotations[helmReleaseNamespaceAnnotation]
	return sourceOwnership{
		helm: hasReleaseName && hasReleaseNamespace &&
			annotations[helmReleaseNameAnnotation] == releaseName &&
			annotations[helmReleaseNamespaceAnnotation] == releaseNamespace &&
			labels[managedByLabel] == "Helm",
		operator: !hasReleaseName && !hasReleaseNamespace &&
			labels[managedByLabel] == adoptionManagedBy,
	}
}
