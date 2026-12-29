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
		Architectures:       []string{"amd64", "arm64"},
		UpgradeFrom:         []string{"v1.17.2"},
		MinimumAdoptVersion: "v1.16.23",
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
	path := filepath.Join(directory, "release.json")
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
  "minimumAdoptVersion": " v1.16.23 "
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
	if bundle.MinimumAdoptVersion != "v1.16.23" {
		t.Fatalf("minimumAdoptVersion = %q", bundle.MinimumAdoptVersion)
	}

	yamlPath := filepath.Join(directory, "release.yaml")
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
		{name: "obsolete adoption list", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"adoptFrom":["v1.16.23"]`, 1)},
		{name: "trailing document", raw: string(validJSON) + "\n" + string(validJSON)},
		{name: "missing version", raw: strings.Replace(string(validJSON), `"version":"v1.18.0",`, ``, 1)},
		{name: "missing digest", raw: strings.Replace(string(validJSON), `"dpdk":"`+testDigest("c")+`"`, `"dpdk":""`, 1)},
		{name: "uppercase digest", raw: strings.Replace(string(validJSON), `"kubeovn":"`+testDigest("a")+`"`, `"kubeovn":"sha256:`+strings.Repeat("A", 64)+`"`, 1)},
		{name: "unknown digest", raw: strings.Replace(string(validJSON), `"dpdk":`, `"unknown":`, 1)},
		{name: "empty architectures", raw: strings.Replace(string(validJSON), `"architectures":["amd64","arm64"]`, `"architectures":[]`, 1)},
		{name: "whitespace version", raw: strings.Replace(string(validJSON), `"version":"v1.18.0"`, `"version":"v1.18.0 bad"`, 1)},
		{name: "non-semantic minimum adoption version", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"minimumAdoptVersion":"v1.16"`, 1)},
		{name: "prerelease minimum adoption version", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"minimumAdoptVersion":"v1.16.23-rc.1"`, 1)},
		{name: "minimum adoption version newer than target", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"minimumAdoptVersion":"v1.19.0"`, 1)},
		{name: "non-semantic adoption target", raw: strings.Replace(string(validJSON), `"version":"v1.18.0"`, `"version":"dev"`, 1)},
		{name: "whitespace minimum adoption version", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"minimumAdoptVersion":"v1.16.23 bad"`, 1)},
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
	path := filepath.Join(t.TempDir(), "release.json")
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
	if len(entries) != 1 || entries[0].Name() != "release.json" {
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
	for _, source := range []string{"v1.16.23", "v1.17.5", "v1.18.0"} {
		if err := Validate(bundle, nil, source, nodes); err != nil {
			t.Fatalf("Validate(adopt %s) error = %v", source, err)
		}
	}
	for _, tc := range []struct{ source, reason string }{
		{"v1.16.22", `older than minimumAdoptVersion="v1.16.23"`},
		{"v1.17.5-rc.1", "stable semantic version"},
		{"unknown", "stable semantic version"},
		{"v1.19.0", `downgrade to "v1.18.0"`},
	} {
		err := Validate(bundle, nil, tc.source, nodes)
		var profile *ProfileError
		if !errors.Is(err, ErrUnsupportedReleaseProfile) || !errors.As(err, &profile) ||
			profile.Field != "source.version" || profile.Value != tc.source || !strings.Contains(profile.Message, tc.reason) {
			t.Errorf("Validate(adopt %q) = %v, want source.version error containing %q", tc.source, err, tc.reason)
		}
	}

	noAdoption := bundle
	noAdoption.MinimumAdoptVersion = ""
	if err := Validate(noAdoption, nil, "", nodes); err != nil {
		t.Fatalf("Validate(install without minimum) error = %v", err)
	}
	if err := Validate(noAdoption, nil, "v1.18.0", nodes); !errors.Is(err, ErrUnsupportedReleaseProfile) ||
		!strings.Contains(err.Error(), "minimumAdoptVersion is unset") {
		t.Fatalf("Validate(adoption without minimum) error = %v", err)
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
