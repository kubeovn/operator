package release

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func testDigest(character string) string {
	return "sha256:" + strings.Repeat(character, 64)
}

func testBundle() model.Bundle {
	return model.Bundle{
		OperatorVersion:  "v0.1.0",
		Version:          "v1.18.0",
		TemplateRevision: "rev-2026-12",
		ProfileID:        "kube-ovn-v1.18-hostpath-geneve",
		Digests: map[string]string{
			ComponentKubeOVN:    testDigest("a"),
			ComponentNatGateway: testDigest("b"),
			ComponentDPDK:       testDigest("c"),
		},
		Architectures: []string{"amd64", "arm64"},
		UpgradeFrom:   []string{"v1.17.2"},
		AdoptFrom:     []string{"v1.16.21", "v1.18.0"},
	}
}

func testNodes(architectures ...string) []corev1.Node {
	nodes := make([]corev1.Node, len(architectures))
	for i, architecture := range architectures {
		nodes[i] = corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-" + string(rune('a'+i))},
			Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{
				Architecture: architecture,
			}},
		}
	}
	return nodes
}

func TestLoadNormalizesJSONAndYAML(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "bundle.json")
	raw := `{
  "operatorVersion": " v0.1.0 ",
  "version": "v1.18.0",
  "templateRevision": "rev-2026-12",
  "profileID": "kube-ovn-v1.18-hostpath-geneve",
  "digests": {
    "kubeovn": "` + testDigest("a") + `",
    "natGw": "` + testDigest("b") + `",
    "dpdk": "` + testDigest("c") + `"
  },
  "architectures": ["ARM64", "amd64", "amd64"],
  "upgradeFrom": ["v1.17.2", "v1.17.2"],
  "adoptFrom": ["v1.18.0", "v1.16.21"]
}`
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	bundle, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if bundle.OperatorVersion != "v0.1.0" || bundle.ProfileID != "kube-ovn-v1.18-hostpath-geneve" {
		t.Fatalf("bundle metadata = %#v", bundle)
	}
	if !slices.Equal(bundle.Architectures, []string{"amd64", "arm64"}) {
		t.Fatalf("architectures = %v", bundle.Architectures)
	}
	if !slices.Equal(bundle.UpgradeFrom, []string{"v1.17.2"}) {
		t.Fatalf("upgradeFrom = %v", bundle.UpgradeFrom)
	}
	if !slices.Equal(bundle.AdoptFrom, []string{"v1.16.21", "v1.18.0"}) {
		t.Fatalf("adoptFrom = %v", bundle.AdoptFrom)
	}

	yamlPath := filepath.Join(directory, "bundle.yaml")
	data, err := Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(yamlPath, data, 0o644); err != nil {
		t.Fatal(err)
	}
	fromJSON, err := Load(yamlPath)
	if err != nil {
		t.Fatalf("Load(canonical JSON as YAML) error = %v", err)
	}
	if fromJSON.Version != bundle.Version || fromJSON.Digests[ComponentDPDK] != testDigest("c") {
		t.Fatalf("round trip = %#v", fromJSON)
	}
}

func TestDecodeRejectsUnsafeBundleInputs(t *testing.T) {
	base := testBundle()
	validJSON, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: " \n"},
		{name: "unknown field", raw: strings.Replace(string(validJSON), `{`, `{"unexpected":true,`, 1)},
		{name: "trailing document", raw: string(validJSON) + "\n" + string(validJSON)},
		{name: "missing version", raw: strings.Replace(string(validJSON), `"version":"v1.18.0",`, ``, 1)},
		{name: "missing digest", raw: strings.Replace(string(validJSON), `"dpdk":"`+testDigest("c")+`"`, `"dpdk":""`, 1)},
		{name: "uppercase digest", raw: strings.Replace(string(validJSON), `"kubeovn":"`+testDigest("a")+`"`, `"kubeovn":"sha256:`+strings.Repeat("A", 64)+`"`, 1)},
		{name: "unknown digest", raw: strings.Replace(string(validJSON), `"dpdk":`, `"unknown":`, 1)},
		{name: "empty architectures", raw: strings.Replace(string(validJSON), `"architectures":["amd64","arm64"]`, `"architectures":[]`, 1)},
		{name: "whitespace version", raw: strings.Replace(string(validJSON), `"version":"v1.18.0"`, `"version":"v1.18.0 bad"`, 1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Decode([]byte(test.raw)); err == nil {
				t.Fatalf("Decode(%s) succeeded, want error", test.name)
			}
		})
	}
}

func TestWriteFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bundle.json")
	bundle := testBundle()
	if err := WriteFile(path, bundle); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if loaded.Version != bundle.Version || loaded.Digests[ComponentKubeOVN] != bundle.Digests[ComponentKubeOVN] {
		t.Fatalf("loaded = %#v, want %#v", loaded, bundle)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "bundle.json" {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}

func TestImagesResolvesImmutableReferences(t *testing.T) {
	bundle := testBundle()
	cfg := map[string]any{
		"image": map[string]any{
			"registry": "registry.example:5000/kubeovn",
			"repositories": map[string]any{
				"kubeovn": "kube-ovn",
				"natGw":   "vpc-nat-gateway",
			},
			"pullPolicy": "IfNotPresent",
		},
	}
	images, err := Images(bundle, cfg)
	if err != nil {
		t.Fatalf("Images() error = %v", err)
	}
	wants := map[string]string{
		ComponentKubeOVN:    "registry.example:5000/kubeovn/kube-ovn@" + testDigest("a"),
		ComponentNatGateway: "registry.example:5000/kubeovn/vpc-nat-gateway@" + testDigest("b"),
		ComponentDPDK:       "registry.example:5000/kubeovn/kube-ovn@" + testDigest("c"),
	}
	for name, want := range wants {
		if images[name] != want {
			t.Errorf("images[%q] = %q, want %q", name, images[name], want)
		}
	}
	if got := bundle.Digests[ComponentKubeOVN]; got != testDigest("a") {
		t.Fatalf("Images mutated bundle digests: %q", got)
	}
}

func TestImagesRejectsInvalidLocations(t *testing.T) {
	tests := []struct {
		name string
		cfg  map[string]any
		path string
	}{
		{name: "missing image config", cfg: map[string]any{}, path: "spec.config.image.registry"},
		{name: "registry with scheme", cfg: imageConfig("https://registry.example", "kube-ovn", "vpc-nat-gateway"), path: "spec.config.image.registry"},
		{name: "missing main repository", cfg: imageConfig("registry.example", "", "vpc-nat-gateway"), path: "spec.config.image.repositories.kubeovn"},
		{name: "missing nat repository", cfg: imageConfig("registry.example", "kube-ovn", ""), path: "spec.config.image.repositories.natGw"},
		{name: "repository with tag", cfg: imageConfig("registry.example", "kube-ovn:v1", "vpc-nat-gateway"), path: "spec.config.image.repositories.kubeovn"},
		{name: "repository with digest", cfg: imageConfig("registry.example", "kube-ovn@"+testDigest("a"), "vpc-nat-gateway"), path: "spec.config.image.repositories.kubeovn"},
		{name: "non-string registry", cfg: map[string]any{"image": map[string]any{"registry": int64(1)}}, path: "spec.config.image.registry"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Images(testBundle(), test.cfg)
			if err == nil {
				t.Fatal("Images() succeeded, want error")
			}
			var profileErr *ProfileError
			if !errors.As(err, &profileErr) || profileErr.Field != test.path {
				t.Fatalf("error = %v, want ProfileError field %q", err, test.path)
			}
			if !errors.Is(err, ErrUnsupportedReleaseProfile) {
				t.Fatalf("error = %v, want ErrUnsupportedReleaseProfile", err)
			}
		})
	}
}

func imageConfig(registry, mainRepo, natRepo string) map[string]any {
	return map[string]any{"image": map[string]any{
		"registry":     registry,
		"repositories": map[string]any{"kubeovn": mainRepo, "natGw": natRepo},
	}}
}

func TestValidateChecksNodeArchitectures(t *testing.T) {
	bundle := testBundle()
	if err := Validate(bundle, nil, "", testNodes("amd64", "arm64")); err != nil {
		t.Fatalf("Validate() matching nodes error = %v", err)
	}
	if err := Validate(bundle, nil, "", nil); err != nil {
		t.Fatalf("Validate() without nodes error = %v", err)
	}
	err := Validate(bundle, nil, "", testNodes("amd64", "ppc64le"))
	if !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Validate() unsupported architecture error = %v", err)
	}
	err = Validate(bundle, nil, "", testNodes(""))
	if err == nil || !strings.Contains(err.Error(), "architecture is unknown") {
		t.Fatalf("Validate() unknown architecture error = %v", err)
	}
}

func TestValidateAdoptionQualification(t *testing.T) {
	bundle := testBundle()
	nodes := testNodes("amd64")
	for _, source := range []string{"v1.16.21", "v1.18.0"} {
		if err := Validate(bundle, nil, source, nodes); err != nil {
			t.Fatalf("Validate(adopt %s) error = %v", source, err)
		}
	}
	if err := Validate(bundle, nil, "v1.16.20", nodes); !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Validate(unqualified adoption) error = %v", err)
	}

	downgrade := bundle
	downgrade.AdoptFrom = []string{"v1.19.0"}
	if err := Validate(downgrade, nil, "v1.19.0", nodes); err == nil || !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("Validate(adoption downgrade) error = %v", err)
	}
}

func TestValidateManagedTransitions(t *testing.T) {
	previous := &model.Snapshot{Bundle: testBundle()}
	previous.Bundle.Version = "v1.17.2"
	previous.Bundle.TemplateRevision = "rev-previous"
	previous.Bundle.Digests = map[string]string{
		ComponentKubeOVN:    testDigest("1"),
		ComponentNatGateway: testDigest("2"),
		ComponentDPDK:       testDigest("3"),
	}
	nodes := testNodes("amd64")
	if err := Validate(testBundle(), previous, "", nodes); err != nil {
		t.Fatalf("Validate(qualified upgrade) error = %v", err)
	}

	unqualified := testBundle()
	unqualified.UpgradeFrom = nil
	err := Validate(unqualified, previous, "", nodes)
	if !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Validate(unqualified upgrade) error = %v", err)
	}

	previousHigh := &model.Snapshot{Bundle: testBundle()}
	targetLow := testBundle()
	targetLow.Version = "v1.17.2"
	targetLow.UpgradeFrom = []string{"v1.18.0"}
	if err := Validate(targetLow, previousHigh, "", nodes); err == nil || !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("Validate(downgrade) error = %v", err)
	}

	sameVersion := testBundle()
	sameVersion.TemplateRevision = "rev-next"
	sameVersion.UpgradeFrom = []string{"v1.18.0"}
	if err := Validate(sameVersion, previousHigh, "", nodes); err != nil {
		t.Fatalf("Validate(same-version qualified template transition) error = %v", err)
	}
	sameVersion.UpgradeFrom = nil
	if err := Validate(sameVersion, previousHigh, "", nodes); !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Validate(same-version unqualified template transition) error = %v", err)
	}

	equivalent := testBundle()
	equivalent.OperatorVersion = "v0.2.0"
	equivalent.ProfileID = "rebuilt-profile"
	equivalent.UpgradeFrom = nil
	if err := Validate(equivalent, previousHigh, "", nodes); err != nil {
		t.Fatalf("Validate(equivalent effective release) error = %v", err)
	}
}
