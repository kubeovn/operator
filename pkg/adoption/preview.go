package adoption

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sigsjson "sigs.k8s.io/json"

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
		return verifyFrozenPreview(p)
	}
	plan, err := buildPreview(ctx, p)
	if err != nil {
		return err
	}
	planMap, err := encodePreviewPlan(plan)
	if err != nil {
		return err
	}
	sanitized, ok := sanitizePreviewValue(planMap).(map[string]any)
	if !ok || sanitized == nil {
		return errors.New("sanitize adoption preview: expected an object")
	}
	hash, err := validatePreviewPlan(p, sanitized)
	if err != nil {
		return err
	}
	state := adoptionState(p)
	state[adoptionPlan] = sanitized
	state[adoptionPlanHash] = hash
	return nil
}

// verifyFrozenPreview validates the immutable plan stored in reconciliation
// state once adoption has started.
// Recording Service UIDs, ClusterIPs or equivalent source Pods must not
// rediscover the same event as a different plan and change the plan hash.
func verifyFrozenPreview(p *model.Pass) error {
	state := adoptionState(p)
	planMap := nestedMap(state, adoptionPlan)
	if len(planMap) == 0 {
		return errors.New("active adoption has no frozen preview plan")
	}
	recorded := mapString(state, adoptionPlanHash)
	if recorded == "" {
		return errors.New("active adoption has no frozen preview plan hash")
	}
	hash, err := validatePreviewPlan(p, planMap)
	if err != nil {
		return fmt.Errorf("frozen adoption preview is invalid: %w", err)
	}
	if hash != recorded {
		return fmt.Errorf("frozen adoption preview content changed: hash %s does not match recorded %s", hash, recorded)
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
	plan := previewPlan{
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
	}
	return sanitizePreviewPlan(plan)
}

func sanitizePreviewPlan(plan previewPlan) (previewPlan, error) {
	planMap, err := encodePreviewPlan(plan)
	if err != nil {
		return previewPlan{}, err
	}
	sanitized, ok := sanitizePreviewValue(planMap).(map[string]any)
	if !ok || sanitized == nil {
		return previewPlan{}, errors.New("sanitize adoption preview: expected an object")
	}
	return decodePreviewPlan(sanitized)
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

func encodePreviewPlan(plan previewPlan) (map[string]any, error) {
	encoded, err := json.Marshal(plan)
	if err != nil {
		return nil, fmt.Errorf("encode adoption preview: %w", err)
	}
	out := map[string]any{}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(encoded, &out); err != nil {
		return nil, fmt.Errorf("decode adoption preview: %w", err)
	}
	return out, nil
}

func decodePreviewPlan(planMap map[string]any) (previewPlan, error) {
	encoded, err := json.Marshal(planMap)
	if err != nil {
		return previewPlan{}, fmt.Errorf("encode adoption preview: %w", err)
	}
	var plan previewPlan
	strict, err := sigsjson.UnmarshalStrict(encoded, &plan,
		sigsjson.DisallowDuplicateFields, sigsjson.DisallowUnknownFields)
	if err != nil {
		return previewPlan{}, fmt.Errorf("decode adoption preview: %w", err)
	}
	if len(strict) > 0 {
		return previewPlan{}, fmt.Errorf("decode adoption preview: %w", errors.Join(strict...))
	}
	return plan, nil
}

func validatePreviewPlan(p *model.Pass, planMap map[string]any) (string, error) {
	if err := validatePreviewRoundTrip(planMap); err != nil {
		return "", err
	}
	plan, err := decodePreviewPlan(planMap)
	if err != nil {
		return "", err
	}
	if plan.SchemaVersion != 1 {
		return "", fmt.Errorf("adoption preview schema version %d is unsupported", plan.SchemaVersion)
	}
	if err := validatePreviewIdentity(p, plan); err != nil {
		return "", err
	}
	normalized, err := encodePreviewPlan(plan)
	if err != nil {
		return "", err
	}
	if !reflect.DeepEqual(planMap, normalized) {
		return "", errors.New("adoption preview is not canonical JSON")
	}
	return canonicalHash(planMap)
}

func validatePreviewRoundTrip(planMap map[string]any) error {
	encoded, err := json.Marshal(planMap)
	if err != nil {
		return fmt.Errorf("encode adoption preview: %w", err)
	}
	roundTrip := map[string]any{}
	if err := sigsjson.UnmarshalCaseSensitivePreserveInts(encoded, &roundTrip); err != nil {
		return fmt.Errorf("decode adoption preview: %w", err)
	}
	if !reflect.DeepEqual(planMap, roundTrip) {
		return errors.New("adoption preview does not preserve JSON numeric types")
	}
	return nil
}

func validatePreviewIdentity(p *model.Pass, plan previewPlan) error {
	state := adoptionState(p)
	if plan.InstallationUID != string(p.UID) {
		return fmt.Errorf("adoption preview belongs to Installation %q, not %q", plan.InstallationUID, p.UID)
	}
	releaseName, releaseNamespace := mapString(state, "releaseName"), mapString(state, "releaseNamespace")
	if releaseName == "" || releaseNamespace == "" ||
		plan.ReleaseName != releaseName || plan.ReleaseNamespace != releaseNamespace {
		return errors.New("adoption preview does not match the adopted release")
	}
	if plan.SourceHash != mapString(state, "sourceHash") {
		return errors.New("adoption preview does not match recorded Helm source evidence")
	}
	if plan.SourceVersion != mapString(state, "detectedVersion") ||
		plan.SourceImageDigest != mapString(state, "sourceImageDigest") {
		return errors.New("adoption preview does not match recorded source version evidence")
	}
	importedHash, err := canonicalHash(nestedMap(state, adoptionImportedConfig))
	if err != nil {
		return err
	}
	if importedHash != mapString(state, "configHash") {
		return errors.New("adoption preview does not match imported Helm configuration")
	}
	if revision, ok := mapInt64(state, "helmRevision"); ok && plan.HelmRevision != revision {
		return errors.New("adoption preview does not match the recorded Helm revision")
	}
	return nil
}

func sanitizePreviewValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return sanitizePreviewMap(typed)
	case []any:
		out := make([]any, len(typed))
		for i := range typed {
			out[i] = sanitizePreviewValue(typed[i])
		}
		return out
	case string:
		if strings.Contains(typed, "-----BEGIN ") {
			return "<redacted>"
		}
		return typed
	default:
		return value
	}
}

func sanitizePreviewMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	name, _ := source["name"].(string)
	out := make(map[string]any, len(source))
	for key, value := range source {
		switch {
		case key == "data" || key == "stringData":
			out[key] = redactPreviewData(value)
		case key == "value" && previewSensitiveName(name):
			out[key] = "<redacted>"
		case previewSensitiveKey(key):
			switch value.(type) {
			case map[string]any:
				out[key] = sanitizePreviewValue(value)
			case []any, []string:
				out[key] = redactPreviewData(value)
			default:
				out[key] = "<redacted>"
			}
		default:
			out[key] = sanitizePreviewValue(value)
		}
	}
	return out
}

func redactPreviewData(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = redactPreviewData(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i := range typed {
			out[i] = redactPreviewData(typed[i])
		}
		return out
	case nil:
		return nil
	default:
		return "<redacted>"
	}
}

func previewSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	switch lower {
	case "pullsecrets", "imagepullsecrets":
		return false
	}
	if strings.HasSuffix(lower, "secretname") || strings.HasSuffix(lower, "secretnames") {
		return false
	}
	return previewSensitiveName(key)
}
