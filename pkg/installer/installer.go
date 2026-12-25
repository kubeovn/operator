// Package installer creates the KubeOVNInstallation singleton from a bundled
// manifest without taking ownership of an existing request.
package installer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	maxManifestBytes = 4 << 20
	defaultTimeout   = int64(600)
)

var (
	// ErrConflictingInstallation reports an existing singleton whose declared
	// intent differs from the installer manifest.
	ErrConflictingInstallation = errors.New("conflicting KubeOVNInstallation/cluster")
	// ErrInvalidManifest reports a manifest that cannot safely seed the singleton.
	ErrInvalidManifest = errors.New("invalid KubeOVNInstallation manifest")
)

// Create installs KubeOVNInstallation/cluster once from a complete YAML or JSON
// manifest. A retry after a lost response verifies the existing object and
// returns without updating it; a different existing request returns
// ErrConflictingInstallation.
func Create(ctx context.Context, c client.Client, path string) error {
	if c == nil {
		return errors.New("installer client is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	desired, err := readManifest(path)
	if err != nil {
		return err
	}
	if err := validateManifest(desired); err != nil {
		return err
	}

	current := model.Installation()
	err = c.Get(ctx, client.ObjectKey{Name: model.Name}, current)
	if err == nil {
		return verifyExisting(desired, current)
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("read KubeOVNInstallation/%s: %w", model.Name, err)
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	created := createObject(desired)
	if err := c.Create(ctx, created); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create KubeOVNInstallation/%s: %w", model.Name, err)
		}
		// A concurrent or retried request won the create race. Verify its
		// original intent and never overwrite it.
		if getErr := c.Get(ctx, client.ObjectKey{Name: model.Name}, current); getErr != nil {
			return fmt.Errorf("verify existing KubeOVNInstallation/%s after AlreadyExists: %w", model.Name, getErr)
		}
		return verifyExisting(desired, current)
	}
	return nil
}

func readManifest(path string) (*unstructured.Unstructured, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: manifest path is empty", ErrInvalidManifest)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open installation manifest %q: %w", path, err)
	}
	defer file.Close()

	reader := utilyaml.NewYAMLReader(bufio.NewReader(io.LimitReader(file, maxManifestBytes+1)))
	var (
		decoded *unstructured.Unstructured
		total   int
	)
	for {
		doc, readErr := reader.Read()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, fmt.Errorf("read installation manifest %q: %w", path, readErr)
		}
		if len(bytes.TrimSpace(doc)) > 0 {
			total += len(doc)
			if total > maxManifestBytes {
				return nil, fmt.Errorf("%w: manifest exceeds %d bytes", ErrInvalidManifest, maxManifestBytes)
			}
			if decoded != nil {
				return nil, fmt.Errorf("%w: expected exactly one YAML or JSON document", ErrInvalidManifest)
			}
			decoded, err = decodeDocument(doc)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrInvalidManifest, err)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	if decoded == nil {
		return nil, fmt.Errorf("%w: manifest is empty", ErrInvalidManifest)
	}
	return decoded, nil
}

func decodeDocument(doc []byte) (*unstructured.Unstructured, error) {
	jsonBytes, err := utilyaml.ToJSON(doc)
	if err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(jsonBytes); err != nil {
		return nil, fmt.Errorf("decode manifest object: %w", err)
	}
	if len(obj.Object) == 0 {
		return nil, errors.New("manifest document is not an object")
	}
	return obj, nil
}

func validateManifest(obj *unstructured.Unstructured) error {
	if obj.GetAPIVersion() != model.APIVersion || obj.GetKind() != "KubeOVNInstallation" {
		return fmt.Errorf("%w: expected apiVersion %s and kind KubeOVNInstallation, got %q %q",
			ErrInvalidManifest, model.APIVersion, obj.GetAPIVersion(), obj.GetKind())
	}
	if obj.GetName() != model.Name {
		return fmt.Errorf("%w: NonSingletonInstallation: KubeOVNInstallation must be named %s", ErrInvalidManifest, model.Name)
	}
	if obj.GetNamespace() != "" {
		return fmt.Errorf("%w: KubeOVNInstallation is cluster-scoped and must not set metadata.namespace", ErrInvalidManifest)
	}
	if refs := obj.GetOwnerReferences(); len(refs) != 0 {
		return fmt.Errorf("%w: the singleton must not have ownerReferences", ErrInvalidManifest)
	}
	if len(obj.GetFinalizers()) != 0 {
		return fmt.Errorf("%w: the singleton must not declare finalizers in the installer manifest", ErrInvalidManifest)
	}

	spec, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil || !found {
		return fmt.Errorf("%w: spec object is required", ErrInvalidManifest)
	}
	adoption, _, err := unstructured.NestedMap(spec, "adoption")
	if err != nil {
		return fmt.Errorf("%w: decode spec.adoption: %w", ErrInvalidManifest, err)
	}
	mode, _, err := unstructured.NestedString(adoption, "mode")
	if err != nil {
		return fmt.Errorf("%w: decode spec.adoption.mode: %w", ErrInvalidManifest, err)
	}
	_, hasConfig := spec["config"]
	if mode == "" {
		mode = "Disabled"
	}
	switch mode {
	case "Adopt":
		_, hasReleaseName := adoption["releaseName"]
		_, hasReleaseNamespace := adoption["releaseNamespace"]
		releaseName, nameOK := adoption["releaseName"].(string)
		releaseNamespace, namespaceOK := adoption["releaseNamespace"].(string)
		if !hasReleaseName || !hasReleaseNamespace || !nameOK || !namespaceOK || releaseName == "" || releaseNamespace == "" {
			return fmt.Errorf("%w: Adopt requires spec.adoption.releaseName and releaseNamespace", ErrInvalidManifest)
		}
		if hasConfig {
			return fmt.Errorf("%w: ConfigImportRequired: Adopt CREATE must omit spec.config", ErrInvalidManifest)
		}
	case "Disabled":
		if !hasConfig {
			return fmt.Errorf("%w: spec.config is required for a fresh installation", ErrInvalidManifest)
		}
		if _, ok := spec["config"].(map[string]any); !ok {
			return fmt.Errorf("%w: spec.config must be an object", ErrInvalidManifest)
		}
	default:
		return fmt.Errorf("%w: unsupported spec.adoption.mode %q", ErrInvalidManifest, mode)
	}
	return nil
}

func createObject(desired *unstructured.Unstructured) *unstructured.Unstructured {
	obj := desired.DeepCopy()
	obj.SetNamespace("")
	obj.SetUID("")
	obj.SetResourceVersion("")
	obj.SetGeneration(0)
	obj.SetCreationTimestamp(metav1.Time{})
	obj.SetDeletionTimestamp(nil)
	obj.SetDeletionGracePeriodSeconds(nil)
	obj.SetManagedFields(nil)
	delete(obj.Object, "status")
	return obj
}

func verifyExisting(desired, current *unstructured.Unstructured) error {
	if current.GetAPIVersion() != model.APIVersion || current.GetKind() != "KubeOVNInstallation" || current.GetName() != model.Name {
		return fmt.Errorf("%w: existing object has unexpected identity %s %s/%s",
			ErrConflictingInstallation, current.GetAPIVersion(), current.GetNamespace(), current.GetName())
	}
	desiredSpec, found, err := unstructured.NestedMap(desired.Object, "spec")
	if err != nil || !found {
		return fmt.Errorf("%w: desired manifest has no readable spec", ErrConflictingInstallation)
	}
	currentSpec, found, err := unstructured.NestedMap(current.Object, "spec")
	if err != nil || !found {
		return fmt.Errorf("%w: existing KubeOVNInstallation/%s has no spec", ErrConflictingInstallation, model.Name)
	}
	if !specsMatch(currentSpec, desiredSpec) {
		return fmt.Errorf("%w: existing spec differs from the installer manifest; refusing to overwrite it", ErrConflictingInstallation)
	}
	return nil
}

func specsMatch(current, desired map[string]any) bool {
	left := normalizeInstallationSpec(current)
	right := normalizeInstallationSpec(desired)
	return equality.Semantic.DeepEqual(left, right)
}

func normalizeInstallationSpec(in map[string]any) map[string]any {
	spec, _ := runtime.DeepCopyJSONValue(in).(map[string]any)
	if spec == nil {
		return nil
	}
	removeStringDefault(spec, "managementState", "Managed")
	removeIntDefault(spec, "rolloutProgressTimeoutSeconds", defaultTimeout)
	normalizeAdoptionSpec(spec)
	normalizeUpgradeSpec(spec)

	config, ok := spec["config"].(map[string]any)
	if !ok {
		return spec
	}
	normalizeControllerDefaults(config)
	normalizeCentralDefaults(config)
	normalizeStrategyDefaults(config, "controller")
	normalizeStrategyDefaults(config, "monitor")
	return spec
}

func normalizeAdoptionSpec(spec map[string]any) {
	adoption, ok := spec["adoption"].(map[string]any)
	if !ok {
		return
	}
	removeStringDefault(adoption, "mode", "Disabled")
	if len(adoption) == 0 {
		delete(spec, "adoption")
	}
}

func normalizeUpgradeSpec(spec map[string]any) {
	upgrade, ok := spec["upgrade"].(map[string]any)
	if !ok {
		return
	}
	if paused, exists := upgrade["paused"]; exists {
		if value, isBool := paused.(bool); isBool && !value {
			delete(upgrade, "paused")
		}
	}
	if len(upgrade) == 0 {
		delete(spec, "upgrade")
	}
}

func normalizeControllerDefaults(config map[string]any) {
	controller, ok := config["controller"].(map[string]any)
	if !ok {
		return
	}
	if len(controller) == 0 {
		delete(config, "controller")
	}
}

func normalizeCentralDefaults(config map[string]any) {
	central, ok := config["central"].(map[string]any)
	if !ok {
		return
	}
	removeIntDefault(central, "replicas", 3)
	if len(central) == 0 {
		delete(config, "central")
	}
}

func normalizeStrategyDefaults(config map[string]any, component string) {
	group, ok := config[component].(map[string]any)
	if !ok {
		return
	}
	strategy, ok := group["strategy"].(map[string]any)
	if !ok {
		return
	}
	removeStringDefault(strategy, "type", "RollingUpdate")
	rolling, ok := strategy["rollingUpdate"].(map[string]any)
	if ok {
		removeStringDefault(rolling, "maxUnavailable", "25%")
		removeStringDefault(rolling, "maxSurge", "25%")
		if len(rolling) == 0 {
			delete(strategy, "rollingUpdate")
		}
	}
	if len(strategy) == 0 {
		delete(group, "strategy")
	}
}

func removeStringDefault(obj map[string]any, key, value string) {
	if current, ok := obj[key].(string); ok && current == value {
		delete(obj, key)
	}
}

func removeIntDefault(obj map[string]any, key string, value int64) {
	switch current := obj[key].(type) {
	case int64:
		if current == value {
			delete(obj, key)
		}
	case int:
		if int64(current) == value {
			delete(obj, key)
		}
	case float64:
		if current == float64(value) {
			delete(obj, key)
		}
	case json.Number:
		if current.String() == strconv.FormatInt(value, 10) {
			delete(obj, key)
		}
	}
}
