package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/helmimport"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

var importRelease = helmimport.Import

var resolveConfig = config.Resolve

// Prepare imports the deployed Helm configuration into the Installation and
// stores a single sanitized preview in reconciliation state. Import and
// preview are management records, so they remain available while
// upgrade.paused is true. Network resources are not changed until transfer
// starts.
func Prepare(ctx context.Context, p *model.Pass) (model.Result, error) {
	if p == nil || p.State == nil || p.Installation == nil || p.Client == nil || p.Writer == nil {
		return model.Result{}, errors.New("adoption pass is incomplete")
	}
	state := adoptionState(p)
	name, namespace, err := verifyAdoptionRequest(p)
	if err != nil {
		setPhase(p, checkpointState{phase: phaseRecoveryRequired, reason: "RecoveryRequired", message: err.Error()})
		return recoveryResult(err), nil
	}
	state["releaseName"] = name
	state["releaseNamespace"] = namespace
	if !hasImportEvidence(p) {
		return startImport(ctx, p, name, namespace)
	}
	return continueImport(ctx, p)
}

func startImport(ctx context.Context, p *model.Pass, name, namespace string) (model.Result, error) {
	if _, found, err := unstructured.NestedFieldNoCopy(p.Installation.Object, "spec", "config"); err != nil {
		return model.Result{}, err
	} else if found {
		return configImportRequired(p, "spec.config is present without verified Helm import evidence"), nil
	}
	state := adoptionState(p)
	state["phase"] = phaseImporting
	state[adoptionConfigImport] = map[string]any{"phase": "Pending"}
	state["reason"] = "ImportingHelmConfiguration"
	state["message"] = fmt.Sprintf("Importing Helm release %s/%s", namespace, name)
	syncAdoptionStatus(p)

	source, err := importRelease(ctx, p.Client, name, namespace)
	if err != nil {
		return importFailed(p, err), nil
	}
	if err := installImportedSource(ctx, p, source); err != nil {
		return importFailed(p, err), nil
	}
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	if res, err := finishConfigImport(ctx, p); err != nil || !res.Done {
		return res, err
	}
	return finishPrepare(ctx, p)
}

func installImportedSource(ctx context.Context, p *model.Pass, source *helmimport.Source) error {
	resolved, bindings, namespace, err := normalizeImportedSource(source)
	if err != nil {
		return err
	}
	if err := observeImportedBindings(ctx, p, source.Shared.UID, namespace, bindings); err != nil {
		return err
	}
	configHash, err := canonicalHash(resolved)
	if err != nil {
		return err
	}
	sourceHash, err := importedSourceHash(p, source, resolved, bindings, namespace)
	if err != nil {
		return err
	}
	template, err := json.Marshal(source.Shared)
	if err != nil {
		return fmt.Errorf("encode shared ovn-central template: %w", err)
	}

	state := adoptionState(p)
	state["workloadNamespace"] = namespace
	state["helmRevision"] = source.Revision
	state["sourceHash"] = sourceHash
	state["configHash"] = configHash
	state["detectedVersion"] = source.Version
	if source.ImageDigest != "" {
		state["sourceImageDigest"] = source.ImageDigest
	} else {
		delete(state, "sourceImageDigest")
	}
	state["targetVersion"] = p.Bundle.Version
	state[adoptionImportedConfig] = deepCopyMap(resolved)
	state[adoptionConfigImport] = map[string]any{
		"phase":        "Pending",
		"helmRevision": source.Revision,
		"sourceHash":   sourceHash,
		"configHash":   configHash,
	}
	state[adoptionOriginalCount] = int64(len(bindings))
	state["sharedUID"] = string(source.Shared.UID)
	for _, key := range []string{
		adoptionPlan,
		adoptionPlanHash,
		"lastCheckpoint",
		"currentMember",
		adoptionCurrentPodUID,
		adoptionCurrentDeploymentUID,
		adoptionSharedReplicasTarget,
		adoptionScaleWriteStarted,
		adoptionTransferStarted,
		adoptionMetadataTransferDone,
		adoptionPendingPodPatch,
		adoptionPendingMetadataObject,
		adoptionSharedReplicaSetUIDs,
		adoptionSharedReplicaSetNames,
		"reason",
		"message",
	} {
		delete(state, key)
	}
	state[adoptionSourcePodUIDs] = map[string]any{}
	state[adoptionOriginalSourcePodUIDs] = map[string]any{}
	state[adoptionDedicatedUIDs] = map[string]any{}
	state[adoptionServiceUIDs] = map[string]any{}
	state[adoptionServiceIPs] = map[string]any{}
	state[adoptionCompletedMembers] = []any{}
	state[adoptionNetworkWriteStarted] = false
	state[adoptionMetadataTransferDone] = false
	state["phase"] = phaseImporting
	state["driftSummary"] = driftSummary(source.Drift)
	secrets := make(map[string]any, len(source.AccountPullSecrets))
	for account, enabled := range source.AccountPullSecrets {
		secrets[account] = enabled
	}
	state["accountPullSecrets"] = secrets

	for i := range bindings {
		slot := model.SlotName(i)
		if pod := p.Pods[i]; pod != nil {
			sourcePodUIDMap(p)[slot] = string(pod.UID)
			originalSourcePodUIDMap(p)[slot] = string(pod.UID)
		}
	}

	p.Config = resolved
	p.Namespace = namespace
	p.Bindings = cloneBindings(bindings)
	p.State.Bindings = cloneBindings(bindings)
	p.State.Source = copyUIDMap(source.Resources)
	p.State.SharedTemplate = template
	p.AccountPullSecrets = copyBoolMap(source.AccountPullSecrets)
	return nil
}

// observeImportedBindings binds Helm-derived placement to the live Central
// processes. Helm storage alone cannot prove which NB/SB voters or host disk
// are actually running in each original slot.
func observeImportedBindings(
	ctx context.Context,
	p *model.Pass,
	sharedUID types.UID,
	namespace string,
	bindings []model.Binding,
) error {
	if p.Client == nil {
		return errors.New("observe imported Central voters: missing Kubernetes client")
	}
	if p.DB == nil {
		return errors.New("observe imported Central voters: database client is unavailable")
	}
	if sharedUID == "" {
		return errors.New("observe imported Central voters: shared ovn-central Deployment has no UID")
	}
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("list imported Central Pods: %w", err)
	}
	byNode := make(map[string]*corev1.Pod, len(bindings))
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podOwnedByDeployment(ctx, p.Client, pod, sharedUID) {
			continue
		}
		if pod.DeletionTimestamp != nil {
			return fmt.Errorf("imported Central Pod %s/%s is terminating", pod.Namespace, pod.Name)
		}
		if pod.Spec.NodeName == "" {
			return fmt.Errorf("imported Central Pod %s/%s is not bound to a Node", pod.Namespace, pod.Name)
		}
		if previous := byNode[pod.Spec.NodeName]; previous != nil {
			return fmt.Errorf("imported Central Pods %s and %s both occupy Node %s", previous.Name, pod.Name, pod.Spec.NodeName)
		}
		byNode[pod.Spec.NodeName] = pod
	}
	if len(byNode) != len(bindings) {
		return fmt.Errorf("shared ovn-central has %d active Pods on Nodes, import found %d verified voters", len(byNode), len(bindings))
	}

	addresses := bindingAddresses(bindings)
	if p.Observations == nil {
		p.Observations = map[int]model.Observation{}
	}
	if p.Pods == nil {
		p.Pods = map[int]*corev1.Pod{}
	}
	for i := range bindings {
		slot := model.SlotName(i)
		binding := &bindings[i]
		pod := byNode[binding.Node]
		if pod == nil {
			return fmt.Errorf("shared ovn-central has no verified source Pod for %s on Node %s", slot, binding.Node)
		}
		node := &corev1.Node{}
		if err := p.Client.Get(ctx, client.ObjectKey{Name: binding.Node}, node); err != nil {
			return fmt.Errorf("read Node %s for %s: %w", binding.Node, slot, err)
		}
		if node.UID == "" {
			return fmt.Errorf("node %s for %s has no UID", binding.Node, slot)
		}
		if binding.NodeUID != "" && binding.NodeUID != node.UID {
			return fmt.Errorf("%s Node %s UID changed from %q to %q", slot, binding.Node, binding.NodeUID, node.UID)
		}
		binding.NodeUID = node.UID
		present, matches := podAddressMatch(pod, binding.Address)
		if !present || !matches {
			return fmt.Errorf("source Pod %s for %s does not have bound address %s", pod.Name, slot, binding.Address)
		}
		if binding.StoragePath != "" && !podMountsPath(pod, binding.StoragePath) {
			return fmt.Errorf("source Pod %s for %s does not mount recorded path %s", pod.Name, slot, binding.StoragePath)
		}
		observation, err := p.DB.Observe(ctx, pod, "")
		if err != nil {
			return fmt.Errorf("observe imported OVN databases on %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		if observation.PodUID != "" && observation.PodUID != pod.UID {
			return fmt.Errorf("database observation for %s points to Pod UID %s instead of %s", slot, observation.PodUID, pod.UID)
		}
		observation.PodUID = pod.UID
		if observation.Standalone {
			if len(bindings) != 1 || binding.HasRaftIDs() {
				return fmt.Errorf("standalone database on %s conflicts with the Raft topology", slot)
			}
			binding.Standalone = true
		} else if observation.NB.CID == "" || observation.NB.SID == "" || observation.SB.CID == "" || observation.SB.SID == "" {
			return fmt.Errorf("database observation for %s is missing NB or SB cluster/server identity", slot)
		}
		if observation.StorageID == "" {
			return fmt.Errorf("database observation for %s has no host storage identity", slot)
		}
		if _, err := recordBindingIdentity(binding, observation, slot, addresses); err != nil {
			return err
		}
		p.Pods[i] = pod.DeepCopy()
		p.Observations[i] = observation
	}
	return nil
}

func adoptionBindings(source []model.Binding) ([]model.Binding, error) {
	bindings := cloneBindings(source)
	addresses := make([]string, len(bindings))
	nodes := map[string]bool{}
	for i := range bindings {
		if bindings[i].Node == "" || bindings[i].Address == "" {
			return nil, fmt.Errorf("central binding %s is missing Node or address", model.SlotName(i))
		}
		if nodes[bindings[i].Node] {
			return nil, fmt.Errorf("central binding repeats Node %s", bindings[i].Node)
		}
		for j := range i {
			if sameIP(bindings[i].Address, bindings[j].Address) {
				return nil, fmt.Errorf("central binding repeats address %s", bindings[i].Address)
			}
		}
		nodes[bindings[i].Node] = true
		bindings[i].Mode = "restart"
		addresses[i] = bindings[i].Address
	}
	for i := range bindings {
		if len(bindings[i].StartupIPs) == 0 {
			bindings[i].StartupIPs = slices.Clone(addresses)
		} else if !sameAddressList(bindings[i].StartupIPs, addresses) {
			return nil, fmt.Errorf("central binding %s startup addresses do not match the ordered bindings", model.SlotName(i))
		}
	}
	return bindings, nil
}

func importedSourceHash(
	p *model.Pass,
	source *helmimport.Source,
	resolved map[string]any,
	bindings []model.Binding,
	namespace string,
) (string, error) {
	resources := make(map[string]string, len(source.Resources))
	for key, uid := range source.Resources {
		resources[key] = string(uid)
	}
	return canonicalHash(map[string]any{
		"installationUID":    string(p.UID),
		"releaseName":        mapString(adoptionState(p), "releaseName"),
		"releaseNamespace":   mapString(adoptionState(p), "releaseNamespace"),
		"workloadNamespace":  namespace,
		"helmRevision":       source.Revision,
		"releaseHash":        source.Hash,
		"version":            source.Version,
		"imageDigest":        source.ImageDigest,
		"config":             resolved,
		"bindings":           bindings,
		"resources":          resources,
		"sharedUID":          string(source.Shared.UID),
		"accountPullSecrets": source.AccountPullSecrets,
	})
}

func continueImport(ctx context.Context, p *model.Pass) (model.Result, error) {
	state := adoptionState(p)
	namespace := mapString(state, "workloadNamespace")
	if namespace == "" {
		namespace = mapString(nestedMap(state, adoptionImportedConfig), "namespace")
	}
	if namespace == "" {
		return recoveryFailure(p, errors.New("adoption journal has no workload namespace")), nil
	}
	bindings := cloneBindings(p.State.Bindings)
	if len(bindings) == 0 {
		return recoveryFailure(p, errors.New("adoption journal has no Central bindings")), nil
	}
	for i := range bindings {
		bindings[i].Mode = "restart"
	}
	p.State.Bindings = bindings
	p.Bindings = cloneBindings(bindings)
	p.Namespace = namespace
	p.AccountPullSecrets = accountPullSecrets(p)
	if p.Bundle.Version != "" {
		state["targetVersion"] = p.Bundle.Version
	}
	if transferStarted(p) && !requestCoordinatesMatch(p) {
		state["message"] = fmt.Sprintf("Continuing recorded source %s/%s; edits to spec.adoption do not redirect an active transfer",
			mapString(state, "releaseNamespace"), mapString(state, "releaseName"))
	}
	if res, err := finishConfigImport(ctx, p); err != nil || !res.Done {
		return res, err
	}
	return finishPrepare(ctx, p)
}

func finishConfigImport(ctx context.Context, p *model.Pass) (model.Result, error) {
	live := model.Installation()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: model.Name}, live); err != nil {
		return model.Result{}, fmt.Errorf("read installation for configuration import: %w", err)
	}
	if err := verifyLiveInstallation(p, live); err != nil {
		return recoveryFailure(p, err), nil
	}
	liveConfig, found, err := unstructured.NestedMap(live.Object, "spec", "config")
	if err != nil {
		return model.Result{}, err
	}
	importState := nestedMap(adoptionState(p), adoptionConfigImport)
	if found {
		return verifyExistingImport(ctx, p, live, liveConfig, importState)
	}
	if mapString(importState, "phase") == "Succeeded" {
		return configImportRequired(p, "imported spec.config is absent after verified write"), nil
	}
	if mapBool(adoptionState(p), adoptionNetworkWriteStarted) {
		return configImportRequired(p, "spec.config disappeared during an active adoption; refusing to rewrite it"), nil
	}
	return writeImportedConfig(ctx, p, live)
}

func verifyExistingImport(
	ctx context.Context,
	p *model.Pass,
	live *unstructured.Unstructured,
	liveConfig map[string]any,
	importState map[string]any,
) (model.Result, error) {
	resolved, err := resolveConfig(deepCopyMap(liveConfig))
	if err != nil {
		message := fmt.Sprintf("live imported configuration is invalid: %v", err)
		if mapString(importState, "phase") != "Succeeded" {
			return configImportRequired(p, message), nil
		}
		return invalidImportedTarget(p, message), nil
	}
	hash, err := canonicalHash(resolved)
	if err != nil {
		return model.Result{}, err
	}
	if mapString(importState, "phase") != "Succeeded" && hash != mapString(importState, "configHash") {
		return configImportRequired(p, "spec.config does not match the recorded Helm import"), nil
	}
	if mapString(importState, "phase") == "Succeeded" && mapString(adoptionState(p), "reason") == "InvalidConfiguration" {
		delete(adoptionState(p), "reason")
		delete(adoptionState(p), "message")
	}
	if err := verifySourceBeforeTransfer(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	}
	p.Config = resolved
	*p.Installation = *live.DeepCopy()
	if mapString(importState, "phase") != "Succeeded" {
		adoptionState(p)[adoptionImportedConfig] = deepCopyMap(resolved)
		importState["phase"] = "Succeeded"
		adoptionState(p)[adoptionConfigImport] = importState
		syncAdoptionStatus(p)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
	}
	return model.Result{Done: true}, nil
}

// invalidImportedTarget reports an invalid edit to an already verified import
// without discarding immutable import evidence. Before transfer starts the
// stale preview is hidden so a corrected target rebuilds it automatically; an
// actual transfer keeps its frozen preview.
func invalidImportedTarget(p *model.Pass, message string) model.Result {
	state := adoptionState(p)
	if !transferStarted(p) {
		delete(state, adoptionPlan)
		delete(state, adoptionPlanHash)
	}
	setPhase(p, checkpointState{reason: "InvalidConfiguration", message: message})
	return model.Result{Reason: "InvalidConfiguration", Message: message}
}

func writeImportedConfig(ctx context.Context, p *model.Pass, live *unstructured.Unstructured) (model.Result, error) {
	imported := nestedMap(adoptionState(p), adoptionImportedConfig)
	if imported == nil {
		return recoveryFailure(p, errors.New("missing imported configuration for pending write")), nil
	}
	if !requestMatchesLive(p, live) {
		return recoveryFailure(p, errors.New("adoption request changed before configuration write")), nil
	}
	if live.GetDeletionTimestamp() != nil {
		return recoveryFailure(p, errors.New("installation is being deleted before configuration write")), nil
	}
	if err := verifySourceSnapshot(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	}
	if err := p.Writer.Check(ctx); err != nil {
		return model.Result{}, err
	}
	next := live.DeepCopy()
	if err := unstructured.SetNestedMap(next.Object, deepCopyMap(imported), "spec", "config"); err != nil {
		return model.Result{}, err
	}
	if err := p.Client.Update(ctx, next); err != nil {
		return model.Result{}, fmt.Errorf("write imported spec.config: %w", err)
	}
	readBack := model.Installation()
	if err := p.Client.Get(ctx, client.ObjectKey{Name: model.Name}, readBack); err != nil {
		return model.Result{}, fmt.Errorf("read imported configuration: %w", err)
	}
	if readBack.GetUID() != p.UID || !requestMatchesLive(p, readBack) {
		return configImportRequired(p, "Installation changed while writing imported configuration"), nil
	}
	readConfig, found, err := unstructured.NestedMap(readBack.Object, "spec", "config")
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return configImportRequired(p, "imported spec.config was pruned by the API server"), nil
	}
	resolved, err := resolveConfig(deepCopyMap(readConfig))
	if err != nil {
		return configImportRequired(p, fmt.Sprintf("imported configuration failed read-back validation: %v", err)), nil
	}
	hash, err := canonicalHash(resolved)
	if err != nil {
		return model.Result{}, err
	}
	if hash != mapString(adoptionState(p), "configHash") {
		return configImportRequired(p, "imported configuration changed during API read-back"), nil
	}
	if err := verifySourceBeforeTransfer(ctx, p); err != nil {
		return recoveryFailure(p, fmt.Errorf("recheck verified source after configuration write: %w", err)), nil
	}
	p.Config = resolved
	*p.Installation = *readBack.DeepCopy()
	adoptionState(p)[adoptionImportedConfig] = deepCopyMap(resolved)
	importState := nestedMap(adoptionState(p), adoptionConfigImport)
	importState["phase"] = "Succeeded"
	adoptionState(p)[adoptionConfigImport] = importState
	syncAdoptionStatus(p)
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true, Changed: true}, nil
}

func finishPrepare(ctx context.Context, p *model.Pass) (model.Result, error) {
	if !transferStarted(p) {
		source := adoptString(p, "detectedVersion")
		var err error
		if source == "" {
			err = &release.ProfileError{Field: "source.version", Message: "adopted source version is required"}
		} else {
			nodes := &corev1.NodeList{}
			if err = p.Client.List(ctx, nodes); err == nil {
				err = release.Validate(p.Bundle, source, nodes.Items)
			}
			if err == nil {
				err = release.ValidateDPDK(p.Config, nodes.Items)
			}
			if err == nil {
				_, err = release.Images(p.Bundle, p.Config)
			}
		}
		if err != nil {
			if errors.Is(err, release.ErrUnsupportedReleaseProfile) {
				setPhase(p, checkpointState{
					phase:   phasePreparingTarget,
					reason:  "UnsupportedReleaseProfile",
					message: err.Error(),
				})
				return model.Result{Reason: "UnsupportedReleaseProfile", Message: err.Error()}, nil
			}
			return model.Result{}, fmt.Errorf("validate adoption preview target: %w", err)
		}
	}
	if err := publishPreview(ctx, p); err != nil {
		return recoveryFailure(p, err), nil
	}
	state := adoptionState(p)
	if transferStarted(p) {
		syncAdoptionStatus(p)
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return model.Result{Done: true}, nil
	}
	if p.Paused {
		setPhase(p, checkpointState{
			phase:   phasePaused,
			reason:  "UpgradePaused",
			message: "Helm configuration imported and previewed; network transfer is paused",
		})
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return model.Result{
			Reason:  "UpgradePaused",
			Message: "Helm configuration imported and previewed; set spec.upgrade.paused=false to start transfer",
		}, nil
	}
	if detected, target := mapString(state, "detectedVersion"), p.Bundle.Version; detected != "" && target != "" && detected != target {
		setPhase(p, checkpointState{
			phase:      phasePreparingTarget,
			checkpoint: checkpointVersionPinning,
			reason:     "PreparingTarget",
			message:    fmt.Sprintf("Preparing version controls for conversion from %s to %s", detected, target),
		})
		if err := p.Writer.Save(ctx); err != nil {
			return model.Result{}, err
		}
		return model.Result{Done: true, Changed: true}, nil
	}
	delete(state, "lastCheckpoint")
	setPhase(p, checkpointState{phase: phasePreviewed})
	if err := p.Writer.Save(ctx); err != nil {
		return model.Result{}, err
	}
	return model.Result{Done: true}, nil
}

func verifyAdoptionRequest(p *model.Pass) (string, string, error) {
	if !p.Managed {
		return "", "", errors.New("adoption requires managementState=Managed")
	}
	state := adoptionState(p)
	mode := installationString(p.Installation, "spec", "adoption", "mode")
	name := installationString(p.Installation, "spec", "adoption", "releaseName")
	namespace := installationString(p.Installation, "spec", "adoption", "releaseNamespace")
	recordedName := mapString(state, "releaseName")
	recordedNamespace := mapString(state, "releaseNamespace")
	if transferStarted(p) {
		if recordedName == "" || recordedNamespace == "" {
			return "", "", errors.New("active adoption has no recorded release coordinates")
		}
		return recordedName, recordedNamespace, nil
	}
	if recordedName != "" || recordedNamespace != "" {
		if mode != "Adopt" || name != recordedName || namespace != recordedNamespace {
			return "", "", fmt.Errorf("spec.adoption changed before network transfer; restore Adopt for Helm release %s/%s to resume", recordedNamespace, recordedName)
		}
		return recordedName, recordedNamespace, nil
	}
	if mode != "Adopt" || name == "" || namespace == "" {
		return "", "", errors.New("adoption requires spec.adoption.mode=Adopt with releaseName and releaseNamespace")
	}
	return name, namespace, nil
}

func verifyLiveInstallation(p *model.Pass, live *unstructured.Unstructured) error {
	if live.GetUID() != p.UID {
		return errors.New("installation UID changed during adoption")
	}
	if live.GetDeletionTimestamp() != nil {
		return errors.New("installation is being deleted during adoption")
	}
	if !transferStarted(p) && !requestMatchesLive(p, live) {
		return errors.New("adoption request no longer matches the recorded import")
	}
	return nil
}

func requestMatchesLive(p *model.Pass, live *unstructured.Unstructured) bool {
	state := adoptionState(p)
	return installationString(live, "spec", "adoption", "mode") == "Adopt" &&
		installationString(live, "spec", "adoption", "releaseName") == mapString(state, "releaseName") &&
		installationString(live, "spec", "adoption", "releaseNamespace") == mapString(state, "releaseNamespace")
}

func requestCoordinatesMatch(p *model.Pass) bool {
	return installationString(p.Installation, "spec", "adoption", "mode") == "Adopt" &&
		installationString(p.Installation, "spec", "adoption", "releaseName") == adoptString(p, "releaseName") &&
		installationString(p.Installation, "spec", "adoption", "releaseNamespace") == adoptString(p, "releaseNamespace")
}

func verifySourceUIDs(ctx context.Context, p *model.Pass) error {
	keys := make([]string, 0, len(p.State.Source))
	for key := range p.State.Source {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	releaseName := adoptString(p, "releaseName")
	releaseNamespace := adoptString(p, "releaseNamespace")
	for _, key := range keys {
		expected := p.State.Source[key]
		if expected == "" {
			return fmt.Errorf("source resource %s has no verified UID", key)
		}
		kind, namespace, name, err := splitSourceKey(key)
		if err != nil {
			return err
		}
		apiVersion := sourceAPIVersion(kind)
		if apiVersion == "" {
			return fmt.Errorf("source resource %s has unsupported kind %q", key, kind)
		}
		live := &unstructured.Unstructured{}
		live.SetAPIVersion(apiVersion)
		live.SetKind(kind)
		live.SetNamespace(namespace)
		live.SetName(name)
		retiredShared := retiredCheckpoint(currentCheckpoint(p)) &&
			kind == "Deployment" && namespace == p.Namespace && name == sharedDeploymentName
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, live); err != nil {
			if retiredShared && apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("verify source resource %s: %w", key, err)
		}
		if live.GetDeletionTimestamp() != nil {
			if retiredShared {
				continue
			}
			return fmt.Errorf("source resource %s is terminating", key)
		}
		if live.GetUID() != expected {
			return fmt.Errorf("source resource %s UID changed from %q to %q", key, expected, live.GetUID())
		}
		if retiredShared {
			continue
		}
		if controller := metav1.GetControllerOf(live); controller != nil {
			return fmt.Errorf("source resource %s has controller owner %s/%s before metadata handover", key, controller.Kind, controller.Name)
		}
		if !inspectSourceOwnership(live, releaseName, releaseNamespace).helm {
			return fmt.Errorf("source resource %s is no longer owned exclusively by Helm release %s/%s", key, releaseNamespace, releaseName)
		}
	}
	return nil
}

func splitSourceKey(key string) (string, string, string, error) {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("invalid source resource key %q", key)
	}
	if sourceAPIVersion(parts[0]) == "" {
		return "", "", "", fmt.Errorf("source resource %q has unsupported kind %q", key, parts[0])
	}
	if clusterScopedSourceKind(parts[0]) {
		if parts[1] != "" {
			return "", "", "", fmt.Errorf("cluster-scoped source resource %q has namespace %q", key, parts[1])
		}
	} else if parts[1] == "" {
		return "", "", "", fmt.Errorf("namespaced source resource %q has no namespace", key)
	}
	return parts[0], parts[1], parts[2], nil
}

func clusterScopedSourceKind(kind string) bool {
	switch kind {
	case "Namespace", "ClusterRole", "ClusterRoleBinding", "CustomResourceDefinition", "PriorityClass",
		"ValidatingWebhookConfiguration", "MutatingWebhookConfiguration", "StorageClass", "CSIDriver", "CSINode":
		return true
	default:
		return false
	}
}

func sourceAPIVersion(kind string) string {
	switch kind {
	case "Deployment", "DaemonSet", "StatefulSet", "ReplicaSet":
		return "apps/v1"
	case "Job", "CronJob":
		return "batch/v1"
	case "Service", "ConfigMap", "Secret", "ServiceAccount", "Namespace", "Pod", "PersistentVolumeClaim", "Endpoints":
		return "v1"
	case "Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding":
		return "rbac.authorization.k8s.io/v1"
	case "CustomResourceDefinition":
		return "apiextensions.k8s.io/v1"
	case "PriorityClass":
		return "scheduling.k8s.io/v1"
	case "ValidatingWebhookConfiguration", "MutatingWebhookConfiguration":
		return "admissionregistration.k8s.io/v1"
	case "PodDisruptionBudget":
		return "policy/v1"
	case "NetworkPolicy", "Ingress":
		return "networking.k8s.io/v1"
	case "StorageClass", "CSIDriver", "CSINode":
		return "storage.k8s.io/v1"
	case "HorizontalPodAutoscaler":
		return "autoscaling/v2"
	default:
		return ""
	}
}

func hasImportEvidence(p *model.Pass) bool {
	state := adoptionState(p)
	return mapString(state, "sourceHash") != "" && nestedMap(state, adoptionImportedConfig) != nil &&
		len(p.State.Bindings) > 0 && len(p.State.Source) > 0
}

func importFailed(p *model.Pass, err error) model.Result {
	state := adoptionState(p)
	state["phase"] = phaseImportFailed
	state[adoptionConfigImport] = map[string]any{"phase": "Failed"}
	state["reason"] = "ConfigImportFailed"
	state["message"] = err.Error()
	syncAdoptionStatus(p)
	return model.Result{
		Reason:  "ConfigImportFailed",
		Message: err.Error(),
		After:   10 * time.Second,
	}
}

func configImportRequired(p *model.Pass, message string) model.Result {
	state := adoptionState(p)
	state["phase"] = phaseImportFailed
	importState := nestedMap(state, adoptionConfigImport)
	if importState == nil {
		importState = map[string]any{}
	}
	importState["phase"] = "Failed"
	state[adoptionConfigImport] = importState
	state["reason"] = "ConfigImportRequired"
	state["message"] = message
	syncAdoptionStatus(p)
	return model.Result{Reason: "ConfigImportRequired", Message: message}
}

func recoveryFailure(p *model.Pass, err error) model.Result {
	setPhase(p, checkpointState{phase: phaseRecoveryRequired, reason: "RecoveryRequired", message: err.Error()})
	return recoveryResult(err)
}

func accountPullSecrets(p *model.Pass) map[string]bool {
	out := map[string]bool{}
	for account, value := range nestedMap(adoptionState(p), "accountPullSecrets") {
		enabled, _ := value.(bool)
		out[account] = enabled
	}
	return out
}

func cloneBindings(source []model.Binding) []model.Binding {
	if source == nil {
		return nil
	}
	out := make([]model.Binding, len(source))
	for i, binding := range source {
		out[i] = binding
		out[i].StartupIPs = slices.Clone(binding.StartupIPs)
	}
	return out
}

func copyUIDMap(source map[string]types.UID) map[string]types.UID {
	out := make(map[string]types.UID, len(source))
	for key, value := range source {
		out[key] = value
	}
	return out
}

func copyBoolMap(source map[string]bool) map[string]bool {
	out := make(map[string]bool, len(source))
	for key, value := range source {
		out[key] = value
	}
	return out
}

func installationString(obj *unstructured.Unstructured, fields ...string) string {
	value, _, _ := unstructured.NestedString(obj.Object, fields...)
	return value
}
