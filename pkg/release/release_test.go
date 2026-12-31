package release

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func testBundle() model.Bundle {
	return model.Bundle{
		OperatorVersion:     "v0.1.0",
		Version:             "v1.18.0",
		Architectures:       []string{"amd64", "arm64"},
		UpgradeFrom:         "v1.17.5",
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
  "architectures": ["ARM64", "amd64", "amd64"],
  "upgradeFrom": " v1.17.5 ",
  "minimumAdoptVersion": " v1.16.23 "
}`
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	bundle, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if bundle.OperatorVersion != "v0.1.0" || bundle.Version != "v1.18.0" {
		t.Fatalf("bundle metadata = %#v", bundle)
	}
	if !slices.Equal(bundle.Architectures, []string{"amd64", "arm64"}) {
		t.Fatalf("architectures = %v", bundle.Architectures)
	}
	if bundle.UpgradeFrom != "v1.17.5" {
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
	if !reflect.DeepEqual(fromJSON, bundle) {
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
		{name: "missing operator version", raw: strings.Replace(string(validJSON), `"operatorVersion":"v0.1.0",`, ``, 1)},
		{name: "empty architectures", raw: strings.Replace(string(validJSON), `"architectures":["amd64","arm64"]`, `"architectures":[]`, 1)},
		{name: "upgrade list", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `["v1.17.5"]`, 1)},
		{name: "target without v prefix", raw: strings.Replace(string(validJSON), `"v1.18.0"`, `"1.18.0"`, 1)},
		{name: "upgrade minimum without v prefix", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `"1.17.5"`, 1)},
		{name: "upgrade minimum with build metadata", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `"v1.17.5+build"`, 1)},
		{name: "non-semantic upgrade minimum", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `"v1.17"`, 1)},
		{name: "prerelease upgrade minimum", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `"v1.17.5-rc.1"`, 1)},
		{name: "upgrade minimum newer than target", raw: strings.Replace(string(validJSON), `"v1.17.5"`, `"v1.18.1"`, 1)},
		{name: "whitespace version", raw: strings.Replace(string(validJSON), `"version":"v1.18.0"`, `"version":"v1.18.0 bad"`, 1)},
		{name: "non-semantic minimum adoption version", raw: strings.Replace(string(validJSON), `"minimumAdoptVersion":"v1.16.23"`, `"minimumAdoptVersion":"v1.16"`, 1)},
		{name: "adoption minimum without v prefix", raw: strings.Replace(string(validJSON), `"v1.16.23"`, `"1.16.23"`, 1)},
		{name: "adoption minimum with build metadata", raw: strings.Replace(string(validJSON), `"v1.16.23"`, `"v1.16.23+build"`, 1)},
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
	if !reflect.DeepEqual(loaded, bundle) {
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

func TestImagesResolvesVersionTags(t *testing.T) {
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
		ComponentKubeOVN:    "registry.example:5000/kubeovn/kube-ovn:v1.18.0",
		ComponentNatGateway: "registry.example:5000/kubeovn/vpc-nat-gateway:v1.18.0",
		ComponentDPDK:       "registry.example:5000/kubeovn/kube-ovn:v1.18.0-dpdk-x86",
	}
	for name, want := range wants {
		if images[name] != want {
			t.Errorf("images[%q] = %q, want %q", name, images[name], want)
		}
	}
}

func TestVersionIsValidForWorkloadLabelsAndImageTags(t *testing.T) {
	bundle := testBundle()
	bundle.MinimumAdoptVersion = ""
	cfg := imageConfig("docker.io", "kubeovn/kube-ovn", "kubeovn/vpc-nat-gateway")
	for _, v := range []string{"-dev", ".test", "a/b", "v1.18.0+build", "a@b", "a:b", "_dev", "dev.", "dev-", "dev_"} {
		bundle.Version = v
		var profile *ProfileError
		if _, err := Normalize(bundle); !errors.As(err, &profile) || profile.Field != "version" {
			t.Errorf("Normalize(version=%q) = %v, want version error", v, err)
		}
	}
	bundle = testBundle()
	const prefix = "v1.18.1-"
	bundle.Version = prefix + strings.Repeat("x", 63-len(prefix))
	images, err := Images(bundle, cfg)
	if err != nil || images[ComponentDPDK] != "docker.io/kubeovn/kube-ovn:"+bundle.Version+"-dpdk-x86" {
		t.Fatalf("Images(longest version) = %v, %v", images, err)
	}
	bundle.Version += "x"
	if _, err := Normalize(bundle); !errors.Is(err, ErrUnsupportedReleaseProfile) || !strings.Contains(err.Error(), "app.kubernetes.io/version") {
		t.Fatalf("Normalize(64-character version) = %v, want version label error", err)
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
		{name: "repository with digest", cfg: imageConfig("registry.example", "kube-ovn@sha256:"+strings.Repeat("a", 64), "vpc-nat-gateway"), path: "spec.config.image.repositories.kubeovn"},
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
	if err := Validate(bundle, "", testNodes("amd64", "arm64")); err != nil {
		t.Fatalf("Validate() matching nodes error = %v", err)
	}
	if err := Validate(bundle, "", nil); err != nil {
		t.Fatalf("Validate() without nodes error = %v", err)
	}
	err := Validate(bundle, "", testNodes("amd64", "ppc64le"))
	if !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Validate() unsupported architecture error = %v", err)
	}
	err = Validate(bundle, "", testNodes(""))
	if err == nil || !strings.Contains(err.Error(), "architecture is unknown") {
		t.Fatalf("Validate() unknown architecture error = %v", err)
	}
}

func TestValidateDPDKOnMixedArchitectures(t *testing.T) {
	nodes := testNodes("amd64", "arm64")
	nodes[0].Labels = map[string]string{"ovn.kubernetes.io/ovs_dp_type": "userspace"}
	cfg := map[string]any{"ovsOvn": map[string]any{"dpdkHybrid": map[string]any{"enabled": true}}}
	if err := ValidateDPDK(cfg, nodes); err != nil {
		t.Fatalf("arm64 kernel datapath should remain available: %v", err)
	}
	nodes[1].Labels = nodes[0].Labels
	if err := ValidateDPDK(cfg, nodes); !errors.Is(err, ErrUnsupportedReleaseProfile) || !strings.Contains(err.Error(), nodes[1].Name) {
		t.Fatalf("expected an unsupported DPDK node, got %v", err)
	}
	if err := ValidateDPDK(nil, nodes); err != nil {
		t.Fatalf("DPDK disabled: %v", err)
	}
}

func TestValidateDPDKEffectiveSelector(t *testing.T) {
	const datapath = "ovn.kubernetes.io/ovs_dp_type"
	arm := map[string]any{corev1.LabelArchStable: "arm64"}
	x86 := map[string]any{corev1.LabelArchStable: "amd64"}
	for _, tc := range []struct {
		name             string
		global, selector map[string]any
		enabled          bool
		invalidKey       string
	}{
		{"explicit arm64", nil, arm, true, corev1.LabelArchStable},
		{"inherited arm64", arm, nil, true, corev1.LabelArchStable},
		{"explicit amd64 overrides global", arm, x86, true, ""},
		{"empty selector overrides global", arm, map[string]any{}, true, ""},
		{"kernel only", nil, arm, false, ""},
		{"userspace selector excludes kernel", nil, map[string]any{datapath: "userspace"}, true, datapath},
		{"inherited kernel selector excludes userspace", map[string]any{datapath: "kernel"}, nil, true, datapath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.Resolve(map[string]any{
				"global": map[string]any{"nodeSelector": tc.global},
				"ovsOvn": map[string]any{"nodeSelector": tc.selector, "dpdkHybrid": map[string]any{"enabled": tc.enabled}},
			})
			if err != nil {
				t.Fatal(err)
			}
			err = ValidateDPDK(cfg, testNodes("amd64"))
			if tc.invalidKey != "" {
				var profile *ProfileError
				if !errors.As(err, &profile) || profile.Field != "spec.config.ovsOvn.nodeSelector."+tc.invalidKey {
					t.Fatalf("ValidateDPDK() = %v, want selector error for %s", err, tc.invalidKey)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestValidateAdoptionQualification(t *testing.T) {
	bundle := testBundle()
	nodes := testNodes("amd64")
	for _, source := range []string{"v1.16.23", "v1.17.5", "v1.18.0"} {
		if err := Validate(bundle, source, nodes); err != nil {
			t.Fatalf("Validate(adopt %s) error = %v", source, err)
		}
	}
	for _, tc := range []struct{ source, reason string }{
		{"v1.16.22", `older than minimumAdoptVersion="v1.16.23"`},
		{"v1.17.5-rc.1", "stable semantic version"},
		{"unknown", "stable semantic version"},
		{"v1.19.0", `downgrade to "v1.18.0"`},
	} {
		err := Validate(bundle, tc.source, nodes)
		var profile *ProfileError
		if !errors.Is(err, ErrUnsupportedReleaseProfile) || !errors.As(err, &profile) ||
			profile.Field != "source.version" || profile.Value != tc.source || !strings.Contains(profile.Message, tc.reason) {
			t.Errorf("Validate(adopt %q) = %v, want source.version error containing %q", tc.source, err, tc.reason)
		}
	}

	noAdoption := bundle
	noAdoption.MinimumAdoptVersion = ""
	if err := Validate(noAdoption, "", nodes); err != nil {
		t.Fatalf("Validate(install without minimum) error = %v", err)
	}
	if err := Validate(noAdoption, "v1.18.0", nodes); !errors.Is(err, ErrUnsupportedReleaseProfile) ||
		!strings.Contains(err.Error(), "minimumAdoptVersion is unset") {
		t.Fatalf("Validate(adoption without minimum) error = %v", err)
	}
}

func TestUpgradeAndAdoptionHaveIndependentMinimums(t *testing.T) {
	target := testBundle()
	target.UpgradeFrom = ""
	if err := Validate(target, "v1.16.23", nil); err != nil {
		t.Fatal(err)
	}
	if err := ValidateTransition("v1.17.6", target, false); !errors.Is(err, ErrUnsupportedReleaseProfile) || !strings.Contains(err.Error(), "upgradeFrom is unset") {
		t.Fatalf("upgrade without a minimum: %v", err)
	}
	if err := ValidateTransition(target.Version, target, false); err != nil {
		t.Fatalf("same version: %v", err)
	}
	if err := ValidateTransition("v1.18.0-rc.1", target, false); err != nil {
		t.Fatalf("tag change without an upgrade minimum: %v", err)
	}
	if err := ValidateTransition("1.18.0", target, false); !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("distinct tags with the same semantic version: %v", err)
	}
	if err := ValidateTransition("v1.18.1", target, true); err != nil {
		t.Fatalf("authorized downgrade: %v", err)
	}
	target = testBundle()
	target.MinimumAdoptVersion = ""
	if err := ValidateTransition("v1.17.6", target, false); err != nil {
		t.Fatalf("managed upgrade with adoption disabled: %v", err)
	}
	target.Version = "dev"
	if _, err := Normalize(target); !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("non-semantic target with upgradeFrom: %v", err)
	}
	target.UpgradeFrom = ""
	if err := ValidateTransition("dev", target, false); err != nil {
		t.Fatalf("same development tag: %v", err)
	}
}

func TestUpgradeMinimumUsesNumericTarget(t *testing.T) {
	bundle := testBundle()
	bundle.Version = "v1.18.0-rc.1"
	bundle.UpgradeFrom = "v1.18.0"
	if got, err := Normalize(bundle); err != nil || got.Version != bundle.Version {
		t.Fatalf("suffix changed the upgrade boundary or image tag: %+v, %v", got, err)
	}
	bundle.MinimumAdoptVersion = "v1.18.0"
	if _, err := Normalize(bundle); !errors.Is(err, ErrUnsupportedReleaseProfile) {
		t.Fatalf("Helm adoption must retain its full semantic version check: %v", err)
	}
}

func TestValidateManagedTransitions(t *testing.T) {
	for _, tc := range []struct {
		name, from, to string
		allowDowngrade bool
		wantErr        error
	}{
		{"missing applied version", "", "v1.18.0", true, ErrUnsupportedReleaseProfile},
		{"below minimum", "v1.17.4", "v1.18.0", false, ErrUnsupportedReleaseProfile},
		{"below minimum with suffix", "v1.17.4-rc.1", "v1.18.0", false, ErrUnsupportedReleaseProfile},
		{"minimum with suffix", "v1.17.5-rc.1", "v1.18.0", false, nil},
		{"minimum included", "v1.17.5", "v1.18.0", false, nil},
		{"intermediate patch", "v1.17.6", "v1.18.0", false, nil},
		{"numeric patch comparison", "v1.17.10", "v1.18.0", false, nil},
		{"new patch in target series", "v1.18.0", "v1.18.1", false, nil},
		{"downgrade permission cannot authorize an upgrade", "v1.17.4", "v1.18.0", true, ErrUnsupportedReleaseProfile},
		{"same version", "v1.18.0", "v1.18.0", false, nil},
		{"different tags for same version", "v1.18.0", "1.18.0", true, ErrUnsupportedReleaseProfile},
		{"same version with permission", "v1.18.0", "v1.18.0", true, nil},
		{"upgradeFrom cannot authorize downgrade", "v1.17.6", "v1.17.5", false, ErrDowngradeNotSupported},
		{"authorized downgrade", "v1.18.0", "v1.17.5", true, nil},
		{"add suffix", "v1.18.0", "v1.18.0-rc.1", false, nil},
		{"remove suffix", "v1.18.0-rc.1", "v1.18.0", false, nil},
		{"numeric to mixed suffix", "v1.18.0-2", "v1.18.0-1a", false, nil},
		{"mixed to numeric suffix", "v1.18.0-1a", "v1.18.0-2", false, nil},
		{"lower patch with suffix", "v1.18.1-rc.1", "v1.18.0-2", false, ErrDowngradeNotSupported},
		{"different development tags", "dev-a", "dev-b", false, ErrUnsupportedReleaseProfile},
		{"unknown target", "v1.18.0", "master", true, ErrUnsupportedReleaseProfile},
		{"unknown source", "master", "v1.17.5", true, ErrUnsupportedReleaseProfile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := testBundle()
			target.Version = tc.to
			if err := ValidateTransition(tc.from, target, tc.allowDowngrade); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateTransition() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
