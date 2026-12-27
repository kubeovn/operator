package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

const previewMaxChanges = 64

type previewPlan struct {
	SchemaVersion     int                  `json:"schemaVersion"`
	InstallationUID   string               `json:"installationUID"`
	ReleaseName       string               `json:"releaseName"`
	ReleaseNamespace  string               `json:"releaseNamespace"`
	HelmRevision      int64                `json:"helmRevision"`
	SourceHash        string               `json:"sourceHash"`
	ConfigHash        string               `json:"configHash"`
	SourceVersion     string               `json:"sourceVersion"`
	TargetVersion     string               `json:"targetVersion"`
	VersionChanged    bool                 `json:"versionChanged"`
	SourceImageDigest string               `json:"sourceImageDigest"`
	TargetImageDigest string               `json:"targetImageDigest"`
	SourceImages      map[string]string    `json:"sourceImages,omitempty"`
	TargetImages      map[string]string    `json:"targetImages,omitempty"`
	ImageChanges      []previewImageChange `json:"imageChanges,omitempty"`
	Bindings          []previewBinding     `json:"bindings"`
	Resources         []previewResource    `json:"resources"`
	MemberServices    []previewService     `json:"memberServices"`
	Create            []previewResource    `json:"create"`
	Config            map[string]any       `json:"config"`
	DriftSummary      string               `json:"driftSummary,omitempty"`
	RestartPolicy     map[string]any       `json:"restartPolicy"`
}

type previewImageChange struct {
	Component string `json:"component"`
	Source    string `json:"source,omitempty"`
	Target    string `json:"target,omitempty"`
}

type previewBinding struct {
	Member      string `json:"member"`
	Node        string `json:"node"`
	Address     string `json:"address"`
	StoragePath string `json:"storagePath,omitempty"`
	NBCID       string `json:"northboundCID,omitempty"`
	NBSID       string `json:"northboundSID,omitempty"`
	SBCID       string `json:"southboundCID,omitempty"`
	SBSID       string `json:"southboundSID,omitempty"`
}

type previewResource struct {
	Action          string                `json:"action"`
	APIVersion      string                `json:"apiVersion,omitempty"`
	Kind            string                `json:"kind"`
	Namespace       string                `json:"namespace,omitempty"`
	Name            string                `json:"name"`
	UID             string                `json:"uid,omitempty"`
	SourceRelease   *previewSourceRelease `json:"sourceRelease,omitempty"`
	ControllerOwner *previewOwner         `json:"controllerOwner,omitempty"`
	ManagedWorkload bool                  `json:"managedWorkload,omitempty"`
	Selector        map[string]string     `json:"selector,omitempty"`
	PodLabels       map[string]string     `json:"podLabels,omitempty"`
	Changes         []previewChange       `json:"changes,omitempty"`
	Desired         map[string]any        `json:"desired,omitempty"`
}

type previewSourceRelease struct {
	Name      string `json:"name,omitempty"`
	Namespace string `json:"namespace,omitempty"`
}

type previewOwner struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Name       string `json:"name,omitempty"`
}

type previewChange struct {
	Path   string `json:"path"`
	Source any    `json:"source,omitempty"`
	Target any    `json:"target,omitempty"`
}

type previewService struct {
	Member     string            `json:"member"`
	Namespace  string            `json:"namespace"`
	Name       string            `json:"name"`
	ClusterIP  string            `json:"clusterIP,omitempty"`
	UID        string            `json:"uid,omitempty"`
	Type       string            `json:"type,omitempty"`
	Selector   map[string]string `json:"selector,omitempty"`
	SourcePort string            `json:"ports"`
}

func publishPreview(ctx context.Context, p *model.Pass) error {
	if transferStarted(p) {
		return verifyFrozenPreview(ctx, p)
	}
	plan, err := buildPreview(ctx, p)
	if err != nil {
		return err
	}
	hash, err := canonicalHash(plan)
	if err != nil {
		return err
	}
	payload, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return fmt.Errorf("encode adoption preview: %w", err)
	}
	name := adoptionPlanPrefix + hash[:12]
	configMap, err := ensurePreviewConfigMap(ctx, p, name, string(payload), hash)
	if err != nil {
		return err
	}
	state := adoptionState(p)
	state["planHash"] = hash
	state["planRef"] = map[string]any{
		"namespace": configMap.Namespace,
		"name":      configMap.Name,
		"uid":       string(configMap.UID),
	}
	if configMap.Namespace == "" || configMap.Name == "" || configMap.UID == "" {
		return errors.New("adoption preview has incomplete reference metadata")
	}
	return nil
}

// verifyFrozenPreview validates the immutable plan once adoption has started.
// Recording Service UIDs, ClusterIPs or equivalent source Pods must not
// rediscover the same event as a different plan and change the plan hash.
func verifyFrozenPreview(ctx context.Context, p *model.Pass) error {
	ref := nestedMap(adoptionState(p), "planRef")
	namespace, name, uid := mapString(ref, "namespace"), mapString(ref, "name"), mapString(ref, "uid")
	if namespace == "" || name == "" || uid == "" {
		return errors.New("active adoption has no complete preview reference")
	}
	configMap := &corev1.ConfigMap{}
	if err := p.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, configMap); err != nil {
		return fmt.Errorf("read frozen adoption preview %s/%s: %w", namespace, name, err)
	}
	if string(configMap.UID) != uid {
		return fmt.Errorf("frozen adoption preview %s/%s UID changed from %s to %s", namespace, name, uid, configMap.UID)
	}
	payload := configMap.Data["plan.json"]
	plan := previewPlan{}
	if err := json.Unmarshal([]byte(payload), &plan); err != nil {
		return fmt.Errorf("decode frozen adoption preview %s/%s: %w", namespace, name, err)
	}
	hash, err := canonicalHash(plan)
	if err != nil {
		return err
	}
	recorded := adoptString(p, "planHash")
	if recorded == "" || recorded != hash {
		return fmt.Errorf("frozen adoption preview %s/%s content changed", namespace, name)
	}
	if name != adoptionPlanPrefix+hash[:12] {
		return fmt.Errorf("frozen adoption preview %s does not match plan hash %s", name, hash)
	}
	if err := verifyPreviewConfigMap(p, configMap, payload, hash); err != nil {
		return err
	}
	if plan.SchemaVersion != 1 || plan.InstallationUID != string(p.UID) {
		return fmt.Errorf("frozen adoption preview %s/%s does not belong to this Installation", namespace, name)
	}
	if plan.ReleaseName != adoptString(p, "releaseName") || plan.ReleaseNamespace != adoptString(p, "releaseNamespace") {
		return fmt.Errorf("frozen adoption preview %s/%s does not match the adopted release", namespace, name)
	}
	// The plan hash pins the target, which an administrator may have edited
	// while paused. The import hash pins the original Helm configuration.
	importedHash, err := canonicalHash(nestedMap(adoptionState(p), adoptionImportedConfig))
	if err != nil {
		return err
	}
	if plan.SourceHash != adoptString(p, "sourceHash") || importedHash != adoptString(p, "configHash") {
		return fmt.Errorf("frozen adoption preview %s/%s does not match imported evidence", namespace, name)
	}
	return nil
}

func buildPreview(ctx context.Context, p *model.Pass) (previewPlan, error) {
	configHash, err := canonicalHash(p.Config)
	if err != nil {
		return previewPlan{}, err
	}
	targetImages, err := release.Images(p.Bundle, p.Config)
	if err != nil {
		return previewPlan{}, fmt.Errorf("resolve adoption preview images: %w", err)
	}
	input, previewPlaceholders := previewRenderInput(p, targetImages)
	targets, err := renderPreviewTargets(input)
	if err != nil {
		return previewPlan{}, err
	}
	liveSources, err := previewLiveSources(ctx, p)
	if err != nil {
		return previewPlan{}, err
	}
	if err := preservePreviewSelectors(targets, liveSources); err != nil {
		return previewPlan{}, err
	}
	sourceImages := previewSourceImages(liveSources)
	imageChanges := previewImageChanges(sourceImages, targetImages)
	bindings := make([]previewBinding, len(p.State.Bindings))
	services := make([]previewService, len(p.State.Bindings))
	for i, binding := range p.State.Bindings {
		bindings[i] = previewBinding{
			Member:      model.SlotName(i),
			Node:        binding.Node,
			Address:     binding.Address,
			StoragePath: binding.StoragePath,
			NBCID:       binding.NBCID,
			NBSID:       binding.NBSID,
			SBCID:       binding.SBCID,
			SBSID:       binding.SBSID,
		}
		services[i] = previewMemberService(p, targets, i)
	}
	resources, creates, err := previewResources(p, targets, liveSources, previewPlaceholders)
	if err != nil {
		return previewPlan{}, err
	}
	sourceVersion, targetVersion := adoptString(p, "detectedVersion"), p.Bundle.Version
	return previewPlan{
		SchemaVersion:     1,
		InstallationUID:   string(p.UID),
		ReleaseName:       adoptString(p, "releaseName"),
		ReleaseNamespace:  adoptString(p, "releaseNamespace"),
		HelmRevision:      mapInt64Value(adoptionState(p), "helmRevision"),
		SourceHash:        adoptString(p, "sourceHash"),
		ConfigHash:        configHash,
		SourceVersion:     sourceVersion,
		TargetVersion:     targetVersion,
		VersionChanged:    sourceVersion != "" && targetVersion != "" && sourceVersion != targetVersion,
		SourceImageDigest: adoptString(p, "sourceImageDigest"),
		TargetImageDigest: p.Bundle.Digests["kubeovn"],
		SourceImages:      sourceImages,
		TargetImages:      targetImages,
		ImageChanges:      imageChanges,
		Bindings:          bindings,
		Resources:         resources,
		MemberServices:    services,
		Create:            creates,
		Config:            deepCopyMap(p.Config),
		DriftSummary:      adoptString(p, "driftSummary"),
		RestartPolicy: map[string]any{
			"sharedReplicas":      int64(len(p.State.Bindings)),
			"dedicatedReplicas":   int64(1),
			"restartMode":         "in-place-original-storage",
			"sequence":            "serial-per-member",
			"retainSharedRelease": true,
		},
	}, nil
}

func ensurePreviewConfigMap(ctx context.Context, p *model.Pass, name, payload, hash string) (*corev1.ConfigMap, error) {
	configMap := &corev1.ConfigMap{}
	err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, configMap)
	if err == nil {
		if err := verifyPreviewConfigMap(p, configMap, payload, hash); err != nil {
			return nil, err
		}
		return configMap, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("read adoption preview %s/%s: %w", p.Namespace, name, err)
	}
	immutable := true
	configMap = &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: p.Namespace,
			Name:      name,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":         adoptionManagedBy,
				"operator.kubeovn.io/adoption-plan":    "true",
				"operator.kubeovn.io/installation-uid": string(p.UID),
			},
			OwnerReferences: []metav1.OwnerReference{model.Owner(p.UID)},
		},
		Immutable: &immutable,
		Data: map[string]string{
			"plan.json": payload,
		},
	}
	if err := p.Client.Create(ctx, configMap); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create adoption preview %s/%s: %w", p.Namespace, name, err)
		}
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, configMap); err != nil {
			return nil, fmt.Errorf("read concurrent adoption preview %s/%s: %w", p.Namespace, name, err)
		}
	}
	if err := verifyPreviewConfigMap(p, configMap, payload, hash); err != nil {
		return nil, err
	}
	return configMap, nil
}

func verifyPreviewConfigMap(p *model.Pass, configMap *corev1.ConfigMap, payload, hash string) error {
	if configMap.Labels["app.kubernetes.io/managed-by"] != adoptionManagedBy ||
		configMap.Labels["operator.kubeovn.io/installation-uid"] != string(p.UID) {
		return errors.New("adoption preview ConfigMap has foreign ownership")
	}
	if !installationControllerOwner(configMap.OwnerReferences, p.UID) {
		return errors.New("adoption preview ConfigMap is not controlled by this Installation")
	}
	if configMap.Immutable == nil || !*configMap.Immutable {
		return errors.New("adoption preview ConfigMap is not immutable")
	}
	if configMap.Data["plan.json"] != payload {
		return fmt.Errorf("adoption preview %s already exists with different content for %s", configMap.Name, hash)
	}
	return nil
}

func mapInt64Value(m map[string]any, key string) int64 {
	value, _ := mapInt64(m, key)
	return value
}

func installationControllerOwner(refs []metav1.OwnerReference, uid types.UID) bool {
	for i := range refs {
		ref := &refs[i]
		if ref.Controller != nil && *ref.Controller && ref.UID == uid &&
			ref.APIVersion == model.APIVersion && ref.Kind == "KubeOVNInstallation" && ref.Name == model.Name {
			return true
		}
	}
	return false
}
