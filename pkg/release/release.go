// Package release validates immutable Kube-OVN component release bundles and
// resolves the image references rendered by the Operator.
package release

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	yamlv3 "go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/yaml"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	// ComponentKubeOVN identifies the main Kube-OVN image.
	ComponentKubeOVN = "kubeovn"
	// ComponentNatGateway identifies the VPC NAT gateway image.
	ComponentNatGateway = "natGw"
	// ComponentDPDK identifies the hybrid DPDK datapath image.
	ComponentDPDK = "dpdk"
)

var (
	// ErrUnsupportedReleaseProfile marks a bundle or transition that has not
	// been explicitly qualified for this Operator build.
	ErrUnsupportedReleaseProfile = errors.New("unsupported release profile")

	requiredDigests = []string{ComponentKubeOVN, ComponentNatGateway, ComponentDPDK}
	digestPattern   = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// ProfileError identifies the conflicting release input without exposing any
// secret material.
type ProfileError struct {
	Field   string
	Value   string
	Message string
}

func (e *ProfileError) Error() string {
	if e.Value == "" {
		return fmt.Sprintf("%s: %s: %s", ErrUnsupportedReleaseProfile, e.Field, e.Message)
	}
	return fmt.Sprintf("%s: %s=%q: %s", ErrUnsupportedReleaseProfile, e.Field, e.Value, e.Message)
}

// Unwrap lets callers classify every profile failure with errors.Is.
func (e *ProfileError) Unwrap() error {
	return ErrUnsupportedReleaseProfile
}

// Load reads one immutable release bundle from JSON or YAML.
func Load(path string) (model.Bundle, error) {
	if strings.TrimSpace(path) == "" {
		return model.Bundle{}, errors.New("load release bundle: path is empty")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return model.Bundle{}, fmt.Errorf("load release bundle %q: %w", path, err)
	}
	return Decode(raw)
}

// Decode parses and normalizes one release bundle. Unknown fields are rejected
// so a misspelled digest or compatibility entry cannot silently disappear.
func Decode(raw []byte) (model.Bundle, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return model.Bundle{}, errors.New("decode release bundle: content is empty")
	}
	if err := ensureSingleYAMLDocument(raw); err != nil {
		return model.Bundle{}, fmt.Errorf("decode release bundle: %w", err)
	}
	jsonData, err := yaml.YAMLToJSONStrict(raw)
	if err != nil {
		return model.Bundle{}, fmt.Errorf("decode release bundle: %w", err)
	}
	var bundle model.Bundle
	decoder := json.NewDecoder(bytes.NewReader(jsonData))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&bundle); err != nil {
		return model.Bundle{}, fmt.Errorf("decode release bundle: %w", err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return model.Bundle{}, fmt.Errorf("decode release bundle: %w", err)
	}
	return Normalize(bundle)
}

func ensureSingleYAMLDocument(raw []byte) error {
	decoder := yamlv3.NewDecoder(bytes.NewReader(raw))
	var document yamlv3.Node
	if err := decoder.Decode(&document); err != nil {
		return err
	}
	var extra yamlv3.Node
	switch err := decoder.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return err
	default:
		return errors.New("multiple YAML events are not allowed")
	}
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); errors.Is(err, io.EOF) {
		return nil
	} else if err != nil {
		return err
	}
	return errors.New("multiple JSON documents are not allowed")
}

// Marshal returns the canonical JSON form of a validated bundle.
func Marshal(bundle model.Bundle) ([]byte, error) {
	normalized, err := Normalize(bundle)
	if err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode release bundle: %w", err)
	}
	return append(data, '\n'), nil
}

// WriteFile atomically installs a validated bundle at path for image packaging.
func WriteFile(path string, bundle model.Bundle) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("write release bundle: path is empty")
	}
	data, err := Marshal(bundle)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".release-bundle-*")
	if err != nil {
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	tmp := file.Name()
	defer func() { _ = os.Remove(tmp) }()
	if err := file.Chmod(0o644); err != nil {
		_ = file.Close()
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("write release bundle %q: %w", path, err)
	}
	return nil
}

// Normalize validates a bundle and returns its canonical immutable copy.
func Normalize(bundle model.Bundle) (model.Bundle, error) {
	return normalize(bundle, "")
}

func normalize(bundle model.Bundle, source string) (model.Bundle, error) {
	out := model.Bundle{
		OperatorVersion:     strings.TrimSpace(bundle.OperatorVersion),
		Version:             strings.TrimSpace(bundle.Version),
		TemplateRevision:    strings.TrimSpace(bundle.TemplateRevision),
		ProfileID:           strings.TrimSpace(bundle.ProfileID),
		MinimumAdoptVersion: strings.TrimSpace(bundle.MinimumAdoptVersion),
		Digests:             maps.Clone(bundle.Digests),
	}
	for _, field := range []struct {
		path  string
		value string
	}{
		{"operatorVersion", out.OperatorVersion},
		{"version", out.Version},
		{"templateRevision", out.TemplateRevision},
		{"profileID", out.ProfileID},
	} {
		if field.value == "" {
			return model.Bundle{}, profileError(field.path, "", "must not be empty")
		}
		if hasControlOrSpace(field.value) {
			return model.Bundle{}, profileError(field.path, field.value, "must not contain whitespace or control characters")
		}
	}
	if err := normalizeDigests(&out); err != nil {
		return model.Bundle{}, err
	}
	var err error
	if out.Architectures, err = cleanValues("architectures", bundle.Architectures, true); err != nil {
		return model.Bundle{}, err
	}
	if len(out.Architectures) == 0 {
		return model.Bundle{}, profileError("architectures", "", "at least one supported architecture is required")
	}
	if out.UpgradeFrom, err = cleanValues("upgradeFrom", bundle.UpgradeFrom, false); err != nil {
		return model.Bundle{}, err
	}
	if err := validateAdoption(out, source); err != nil {
		return model.Bundle{}, err
	}
	return out, nil
}

func validateAdoption(bundle model.Bundle, source string) error {
	minimum, target := bundle.MinimumAdoptVersion, bundle.Version
	if minimum == "" {
		if source != "" {
			return profileError("source.version", source, "adoption is disabled because minimumAdoptVersion is unset")
		}
		return nil
	}
	if hasControlOrSpace(minimum) {
		return profileError("minimumAdoptVersion", minimum, "must not contain whitespace or control characters")
	}
	minimumVersion, err := utilversion.ParseSemantic(minimum)
	if err != nil || minimumVersion.PreRelease() != "" {
		return profileError("minimumAdoptVersion", minimum, "must be a stable semantic version")
	}
	targetVersion, err := utilversion.ParseSemantic(target)
	if err != nil {
		return profileError("version", target, "must be a semantic version when minimumAdoptVersion is set")
	}
	if targetVersion.LessThan(minimumVersion) {
		return profileError("minimumAdoptVersion", minimum, fmt.Sprintf("must not be newer than version=%q", target))
	}
	if source == "" {
		return nil
	}
	sourceVersion, err := utilversion.ParseSemantic(source)
	if err != nil || sourceVersion.PreRelease() != "" {
		return profileError("source.version", source, "must be a stable semantic version")
	}
	if sourceVersion.LessThan(minimumVersion) {
		return profileError("source.version", source, fmt.Sprintf("older than minimumAdoptVersion=%q", minimum))
	}
	if targetVersion.LessThan(sourceVersion) {
		return profileError("source.version", source, fmt.Sprintf("component downgrade to %q is not allowed", target))
	}
	return nil
}

func normalizeDigests(bundle *model.Bundle) error {
	if len(bundle.Digests) == 0 {
		return profileError("digests", "", "immutable component digests are required")
	}
	for key := range bundle.Digests {
		if !slices.Contains(requiredDigests, key) {
			return profileError("digests."+key, "", "unknown component digest")
		}
	}
	for _, key := range requiredDigests {
		value := strings.TrimSpace(bundle.Digests[key])
		if value == "" {
			return profileError("digests."+key, "", "digest is required")
		}
		if !digestPattern.MatchString(value) {
			return profileError("digests."+key, value, "must be a lowercase sha256 digest")
		}
		bundle.Digests[key] = value
	}
	return nil
}

func cleanValues(path string, values []string, lower bool) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	cleaned := make([]string, 0, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			return nil, profileError(path, "", "entries must not be empty")
		}
		if hasControlOrSpace(value) {
			return nil, profileError(path, value, "must not contain whitespace or control characters")
		}
		if lower {
			value = strings.ToLower(value)
		}
		cleaned = append(cleaned, value)
	}
	slices.Sort(cleaned)
	cleaned = slices.Compact(cleaned)
	return cleaned, nil
}

func hasControlOrSpace(value string) bool {
	return strings.IndexFunc(value, func(r rune) bool {
		return r <= ' ' || r == 0x7f
	}) >= 0
}

// Images resolves every component image from the configured locations and the
// immutable bundle digests. It never contacts a registry.
func Images(bundle model.Bundle, cfg map[string]any) (map[string]string, error) {
	normalized, err := Normalize(bundle)
	if err != nil {
		return nil, err
	}
	registry, err := nestedString(cfg, "image", "registry")
	if err != nil {
		return nil, err
	}
	if err := validateRegistry("spec.config.image.registry", registry); err != nil {
		return nil, err
	}
	repositories := map[string]string{}
	for _, component := range []string{ComponentKubeOVN, ComponentNatGateway} {
		path, getErr := nestedString(cfg, "image", "repositories", component)
		if getErr != nil {
			return nil, getErr
		}
		if path == "" {
			return nil, imageError("spec.config.image.repositories."+component, "", "repository is required")
		}
		if err := validateRepository("spec.config.image.repositories."+component, path); err != nil {
			return nil, err
		}
		repositories[component] = path
	}
	// The DPDK datapath uses the main Kube-OVN repository with its own
	// qualified digest; the public configuration has no separate repository.
	repositories[ComponentDPDK] = repositories[ComponentKubeOVN]
	images := make(map[string]string, len(requiredDigests))
	for _, component := range requiredDigests {
		images[component] = joinImageReference(registry, repositories[component], normalized.Digests[component])
	}
	return images, nil
}

func nestedString(cfg map[string]any, path ...string) (string, error) {
	var current any = cfg
	for _, part := range path {
		object, ok := current.(map[string]any)
		if !ok {
			if current == nil {
				return "", nil
			}
			return "", imageError("spec.config"+renderPath(path), "", "must be an object")
		}
		current, ok = object[part]
		if !ok || current == nil {
			return "", nil
		}
	}
	value, ok := current.(string)
	if !ok {
		return "", imageError("spec.config"+renderPath(path), "", "must be a string")
	}
	return strings.TrimSpace(value), nil
}

func renderPath(path []string) string {
	var builder strings.Builder
	for _, part := range path {
		builder.WriteByte('.')
		builder.WriteString(part)
	}
	return builder.String()
}

func validateRegistry(field, value string) error {
	if value == "" {
		return imageError(field, "", "must not be empty")
	}
	if strings.Contains(value, "://") || strings.ContainsAny(value, "@?#") {
		return imageError(field, value, "must be a plain image location")
	}
	if strings.ContainsAny(value, " \t\r\n") || strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") || strings.Contains(value, "//") {
		return imageError(field, value, "must be a valid registry path")
	}
	return nil
}

func validateRepository(field, value string) error {
	if value == "" {
		return imageError(field, "", "must not be empty")
	}
	if strings.ContainsAny(value, " \t\r\n:@?#") {
		return imageError(field, value, "must be a repository path without a tag or digest")
	}
	if strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") || strings.Contains(value, "//") {
		return imageError(field, value, "must be a relative repository path")
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return imageError(field, value, "must contain valid path segments")
		}
	}
	return nil
}

func joinImageReference(registry, repository, digest string) string {
	return registry + "/" + repository + "@" + digest
}

func imageError(field, value, message string) error {
	return &ProfileError{Field: field, Value: value, Message: message}
}

// Validate checks the release profile against all supplied Nodes, the last
// committed snapshot and, during adoption, the detected source version.
func Validate(bundle model.Bundle, previous *model.Snapshot, source string, nodes []corev1.Node) error {
	source = strings.TrimSpace(source)
	current, err := normalize(bundle, source)
	if err != nil {
		return err
	}
	if err := validateNodeArchitectures(current, nodes); err != nil {
		return err
	}
	if previous != nil {
		if err := validatePreviousBundle(previous.Bundle); err != nil {
			return err
		}
		if source == "" {
			return validateTransition(previous.Bundle, current)
		}
	}
	return nil
}

func validatePreviousBundle(previous model.Bundle) error {
	if strings.TrimSpace(previous.Version) == "" {
		return profileError("previous.version", "", "committed release has no component version")
	}
	if strings.TrimSpace(previous.TemplateRevision) == "" {
		return profileError("previous.templateRevision", "", "committed release has no template revision")
	}
	if len(previous.Digests) == 0 {
		return profileError("previous.digests", "", "committed release has no digest evidence")
	}
	return nil
}

func validateNodeArchitectures(bundle model.Bundle, nodes []corev1.Node) error {
	supported := make(map[string]struct{}, len(bundle.Architectures))
	for _, architecture := range bundle.Architectures {
		supported[architecture] = struct{}{}
	}
	for i := range nodes {
		architecture := strings.ToLower(strings.TrimSpace(nodes[i].Status.NodeInfo.Architecture))
		path := fmt.Sprintf("nodes[%d].status.nodeInfo.architecture", i)
		if architecture == "" {
			return profileError(path, nodes[i].Name, "node architecture is unknown")
		}
		if _, ok := supported[architecture]; !ok {
			return profileError(path, nodes[i].Name+"="+architecture, "architecture is not qualified by this bundle")
		}
	}
	return nil
}

func validateTransition(previous, current model.Bundle) error {
	if sameAppliedRelease(previous, current) {
		return nil
	}
	if previous.Version != current.Version {
		if err := ensureForwardVersion("upgradeFrom", previous.Version, current.Version); err != nil {
			return err
		}
	}
	if !slices.Contains(current.UpgradeFrom, previous.Version) {
		return profileError("upgradeFrom", previous.Version, "transition from the committed release is not qualified")
	}
	return nil
}

func sameAppliedRelease(previous, current model.Bundle) bool {
	return previous.Version == current.Version &&
		previous.TemplateRevision == current.TemplateRevision &&
		maps.Equal(previous.Digests, current.Digests)
}

func ensureForwardVersion(field, from, to string) error {
	fromVersion, err := utilversion.ParseSemantic(from)
	if err != nil {
		return profileError(field, from, "source version is not semantic")
	}
	toVersion, err := utilversion.ParseSemantic(to)
	if err != nil {
		return profileError(field, to, "target version is not semantic")
	}
	if toVersion.LessThan(fromVersion) {
		return profileError(field, from+" -> "+to, "component downgrade is not allowed")
	}
	return nil
}

func profileError(field, value, message string) error {
	return &ProfileError{Field: field, Value: value, Message: message}
}
