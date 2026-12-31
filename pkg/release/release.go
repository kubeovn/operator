// Package release validates immutable Kube-OVN component release bundles and
// resolves the image references rendered by the Operator.
package release

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	yamlv3 "go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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

	// DPDKTagSuffix selects the upstream amd64 DPDK image in the Kube-OVN repository.
	DPDKTagSuffix = "-dpdk-x86"
)

// ErrUnsupportedReleaseProfile marks a bundle or transition that has not
// been explicitly qualified for this Operator build.
var ErrUnsupportedReleaseProfile = errors.New("unsupported release profile")

// ErrDowngradeNotSupported identifies a lower target without administrator approval.
var ErrDowngradeNotSupported = errors.New("component downgrade requires spec.upgrade.allowDowngrade=true")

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

// Decode parses and normalizes one release manifest, rejecting unknown fields.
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
		UpgradeFrom:         strings.TrimSpace(bundle.UpgradeFrom),
		MinimumAdoptVersion: strings.TrimSpace(bundle.MinimumAdoptVersion),
	}
	if out.OperatorVersion == "" || hasControlOrSpace(out.OperatorVersion) {
		return model.Bundle{}, profileError("operatorVersion", out.OperatorVersion, "must be nonempty and contain no whitespace or control characters")
	}
	// A nonempty Kubernetes label value also fits the image tag syntax and
	// leaves room for the DPDK suffix within the 128-character tag limit.
	if out.Version == "" {
		return model.Bundle{}, profileError("version", "", "must be a nonempty image tag")
	}
	if issues := content.IsLabelValue(out.Version); len(issues) != 0 {
		return model.Bundle{}, profileError("version", out.Version, "invalid app.kubernetes.io/version label: "+strings.Join(issues, ", "))
	}
	var err error
	if out.Architectures, err = cleanArchitectures(bundle.Architectures); err != nil {
		return model.Bundle{}, err
	}
	if len(out.Architectures) == 0 {
		return model.Bundle{}, profileError("architectures", "", "at least one supported architecture is required")
	}
	if err := validateVersionBounds(out, source); err != nil {
		return model.Bundle{}, err
	}
	return out, nil
}

func validateVersionBounds(bundle model.Bundle, source string) error {
	if source != "" && bundle.MinimumAdoptVersion == "" {
		return profileError("source.version", source, "adoption is disabled because minimumAdoptVersion is unset")
	}
	targetVersion, err := utilversion.ParseSemantic(bundle.Version)
	if err != nil {
		if bundle.MinimumAdoptVersion == "" && bundle.UpgradeFrom == "" {
			return nil
		}
		return profileError("version", bundle.Version, "must be a semantic version when upgradeFrom or minimumAdoptVersion is set")
	}
	if !strings.HasPrefix(bundle.Version, "v") {
		return profileError("version", bundle.Version, "semantic version tags must start with v")
	}
	if _, err := parseMinimum("upgradeFrom", bundle.UpgradeFrom, model.ComponentVersion(bundle.Version)); err != nil {
		return err
	}
	minimumVersion, err := parseMinimum("minimumAdoptVersion", bundle.MinimumAdoptVersion, targetVersion)
	if err != nil {
		return err
	}
	if source == "" {
		return nil
	}
	sourceVersion, err := utilversion.ParseSemantic(source)
	if err != nil || sourceVersion.PreRelease() != "" {
		return profileError("source.version", source, "must be a stable semantic version")
	}
	if sourceVersion.LessThan(minimumVersion) {
		return profileError("source.version", source, fmt.Sprintf("older than minimumAdoptVersion=%q", bundle.MinimumAdoptVersion))
	}
	if targetVersion.LessThan(sourceVersion) {
		return profileError("source.version", source, fmt.Sprintf("component downgrade to %q is not allowed", bundle.Version))
	}
	return nil
}

func parseMinimum(field, value string, target *utilversion.Version) (*utilversion.Version, error) {
	if value == "" {
		return nil, nil
	}
	minimum, err := utilversion.ParseSemantic(value)
	if err != nil || !strings.HasPrefix(value, "v") || minimum.PreRelease() != "" || minimum.BuildMetadata() != "" {
		return nil, profileError(field, value, "must be a stable semantic version in vMAJOR.MINOR.PATCH format")
	}
	if target.LessThan(minimum) {
		return nil, profileError(field, value, fmt.Sprintf("must not be newer than version=%q", target))
	}
	return minimum, nil
}

func cleanArchitectures(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	cleaned := make([]string, 0, len(values))
	for _, raw := range values {
		value := strings.TrimSpace(raw)
		if value == "" {
			return nil, profileError("architectures", "", "entries must not be empty")
		}
		if hasControlOrSpace(value) {
			return nil, profileError("architectures", value, "must not contain whitespace or control characters")
		}
		cleaned = append(cleaned, strings.ToLower(value))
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

// Images combines the configured repositories with the Kube-OVN version tag.
// It never contacts a registry.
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
	images := make(map[string]string, 3)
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
		images[component] = registry + "/" + path + ":" + normalized.Version
	}
	images[ComponentDPDK] = images[ComponentKubeOVN] + DPDKTagSuffix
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

func imageError(field, value, message string) error {
	return &ProfileError{Field: field, Value: value, Message: message}
}

// Validate checks the release profile against all supplied Nodes and, during
// adoption, the detected Helm source version.
func Validate(bundle model.Bundle, source string, nodes []corev1.Node) error {
	source = strings.TrimSpace(source)
	current, err := normalize(bundle, source)
	if err != nil {
		return err
	}
	return validateNodeArchitectures(current, nodes)
}

// ValidateDPDK checks the resolved OVS selector and userspace nodes against
// the architecture of the upstream DPDK image.
func ValidateDPDK(cfg map[string]any, nodes []corev1.Node) error {
	enabled, _, err := unstructured.NestedBool(cfg, "ovsOvn", "dpdkHybrid", "enabled")
	if err != nil || !enabled {
		return err
	}
	arch, selected, err := unstructured.NestedString(cfg, "ovsOvn", "nodeSelector", corev1.LabelArchStable)
	if err != nil {
		return err
	}
	if selected && arch != "amd64" {
		return profileError("spec.config.ovsOvn.nodeSelector."+corev1.LabelArchStable, arch, "the DPDK image requires amd64")
	}
	// The common selector applies to both DaemonSets. Fixing the datapath
	// here would exclude either the kernel or the userspace workload.
	const datapath = "ovn.kubernetes.io/ovs_dp_type"
	if value, set, err := unstructured.NestedString(cfg, "ovsOvn", "nodeSelector", datapath); err != nil {
		return err
	} else if set {
		return profileError("spec.config.ovsOvn.nodeSelector."+datapath, value, "hybrid mode selects the datapath separately for each DaemonSet")
	}
	for i := range nodes {
		node := &nodes[i]
		if node.Labels[datapath] == "userspace" && node.Status.NodeInfo.Architecture != "amd64" {
			return profileError("spec.config.ovsOvn.dpdkHybrid.enabled", node.Name, "the DPDK image requires amd64 userspace nodes")
		}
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

// ValidateTransition compares a managed target with the last committed version.
// upgradeFrom only describes forward paths. A lower target requires explicit consent.
func ValidateTransition(previous string, target model.Bundle, allowDowngrade bool) error {
	if strings.TrimSpace(previous) == "" {
		return profileError("previous.version", "", "committed release has no component version")
	}
	if previous == target.Version {
		return nil
	}
	from := model.ComponentVersion(previous)
	if from == nil {
		return profileError("previous.version", previous, "source must be a semantic version starting with v")
	}
	to := model.ComponentVersion(target.Version)
	if to == nil {
		return profileError("version", target.Version, "target must be a semantic version starting with v")
	}
	if from.EqualTo(to) {
		return nil
	}
	if to.LessThan(from) {
		if !allowDowngrade {
			return fmt.Errorf("%w (committed %s, target %s)", ErrDowngradeNotSupported, previous, target.Version)
		}
		return nil
	}
	minimum, err := parseMinimum("upgradeFrom", target.UpgradeFrom, to)
	if err != nil {
		return err
	}
	if minimum == nil {
		return profileError("previous.version", previous, "forward upgrades are disabled because upgradeFrom is unset")
	}
	if from.LessThan(minimum) {
		return profileError("previous.version", previous, fmt.Sprintf("older than upgradeFrom=%q", target.UpgradeFrom))
	}
	return nil
}

func profileError(field, value, message string) error {
	return &ProfileError{Field: field, Value: value, Message: message}
}
