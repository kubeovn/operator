package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func TestCrossVersionSources(t *testing.T) {
	tests := []struct {
		name    string
		bundle  model.Bundle
		want    []string
		wantErr bool
	}{
		{
			name: "minimum adoption boundary and upgrade sources",
			bundle: model.Bundle{
				Version:             "v1.18.0",
				UpgradeFrom:         []string{"v1.17.5", "v1.18.0", "v1.17.5"},
				MinimumAdoptVersion: "v1.16.23",
			},
			want: []string{"v1.16.23", "v1.17.5"},
		},
		{
			name: "same version only",
			bundle: model.Bundle{
				Version:             "v1.18.0",
				UpgradeFrom:         []string{"v1.18.0"},
				MinimumAdoptVersion: "v1.18.0",
			},
		},
		{name: "no declarations", bundle: model.Bundle{Version: "v1.18.0"}},
		{name: "opaque target without cross-version declarations", bundle: model.Bundle{Version: "dev"}},
		{
			name: "opaque target with identical declarations",
			bundle: model.Bundle{
				Version:             "dev",
				UpgradeFrom:         []string{"dev"},
				MinimumAdoptVersion: "dev",
			},
		},
		{
			name:    "non-semantic source",
			bundle:  model.Bundle{Version: "v1.18.0", MinimumAdoptVersion: "v1.16"},
			wantErr: true,
		},
		{
			name:    "path-like source",
			bundle:  model.Bundle{Version: "v1.18.0", MinimumAdoptVersion: "../v1.16.23"},
			wantErr: true,
		},
		{
			name:    "non-semantic target",
			bundle:  model.Bundle{Version: "development", MinimumAdoptVersion: "v1.16.23"},
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := crossVersionSources(test.bundle)
			if (err != nil) != test.wantErr {
				t.Fatalf("crossVersionSources() error = %v, wantErr %t", err, test.wantErr)
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("crossVersionSources() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestRun(t *testing.T) {
	t.Run("syntax only", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0", []string{"v1.17.5"}, "v1.16.23")
		called := false
		execute := func(context.Context, string, []string, io.Writer, io.Writer) error {
			called = true
			return nil
		}
		var stdout, stderr bytes.Buffer
		if code := run([]string{releasePath}, &stdout, &stderr, execute); code != 0 {
			t.Fatalf("run() exit code = %d, stderr = %q", code, stderr.String())
		}
		if called {
			t.Fatal("syntax-only mode invoked the schema helper")
		}
		if stdout.String() != "Operator v0.1.0, Kube-OVN v1.18.0, profile test-profile\n" || stderr.Len() != 0 {
			t.Fatalf("stdout = %q, stderr = %q", stdout.String(), stderr.String())
		}
	})

	t.Run("opaque version without cross-version sources skips schema inputs", func(t *testing.T) {
		releasePath := writeTestRelease(t, "dev", nil, "")
		called := false
		execute := func(context.Context, string, []string, io.Writer, io.Writer) error {
			called = true
			return nil
		}
		var stdout, stderr bytes.Buffer
		args := []string{"-verify-schema", "-kube-ovn-dir", "missing", "-schema-dir", "missing", releasePath}
		if code := run(args, &stdout, &stderr, execute); code != 0 {
			t.Fatalf("run() exit code = %d, stderr = %q", code, stderr.String())
		}
		if called || stderr.Len() != 0 {
			t.Fatalf("called = %t, stderr = %q", called, stderr.String())
		}
		if stdout.String() != "Operator v0.1.0, Kube-OVN dev, profile test-profile\n" {
			t.Fatalf("stdout = %q", stdout.String())
		}
	})

	t.Run("same version skips schema inputs", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0", []string{"v1.18.0"}, "v1.18.0")
		called := false
		execute := func(context.Context, string, []string, io.Writer, io.Writer) error {
			called = true
			return nil
		}
		var stdout, stderr bytes.Buffer
		args := []string{"-verify-schema", "-kube-ovn-dir", "missing", "-schema-dir", "missing", releasePath}
		if code := run(args, &stdout, &stderr, execute); code != 0 {
			t.Fatalf("run() exit code = %d, stderr = %q", code, stderr.String())
		}
		if called || stderr.Len() != 0 {
			t.Fatalf("called = %t, stderr = %q", called, stderr.String())
		}
	})

	t.Run("cross version invokes helper with sorted distinct sources", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0", []string{"v1.17.5", "v1.18.0", "v1.17.5"}, "v1.16.23")
		schemaDir := filepath.Join(t.TempDir(), "schemas with space")
		helperPath, err := filepath.Abs("hack/verify-ovn-schema.go")
		if err != nil {
			t.Fatal(err)
		}
		var gotDir string
		var gotArgs []string
		execute := func(_ context.Context, dir string, args []string, _, _ io.Writer) error {
			gotDir = dir
			gotArgs = slices.Clone(args)
			return nil
		}
		var stdout, stderr bytes.Buffer
		args := []string{"-verify-schema", "-kube-ovn-dir", "target with space", "-schema-dir", schemaDir, releasePath}
		if code := run(args, &stdout, &stderr, execute); code != 0 {
			t.Fatalf("run() exit code = %d, stderr = %q", code, stderr.String())
		}
		if gotDir != "target with space" {
			t.Fatalf("helper directory = %q, want relative path unchanged", gotDir)
		}
		wantArgs := []string{
			"run", "-mod=readonly", helperPath, schemaDir,
			"v1.18.0", "v1.16.23", "v1.17.5",
		}
		if !slices.Equal(gotArgs, wantArgs) {
			t.Fatalf("helper args = %v, want %v", gotArgs, wantArgs)
		}
	})

	t.Run("helper failure is propagated", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0", []string{"v1.17.5"}, "v1.16.23")
		sentinel := errors.New("schema helper rejected source")
		execute := func(context.Context, string, []string, io.Writer, io.Writer) error {
			return sentinel
		}
		var stdout, stderr bytes.Buffer
		args := []string{"-verify-schema", releasePath}
		if code := run(args, &stdout, &stderr, execute); code != 1 {
			t.Fatalf("run() exit code = %d, want 1", code)
		}
		if stdout.Len() != 0 || !strings.Contains(stderr.String(), sentinel.Error()) {
			t.Fatalf("stdout = %q, stderr = %q", stdout.String(), stderr.String())
		}
	})
}

func writeTestRelease(t *testing.T, version string, upgradeFrom []string, minimumAdoptVersion string) string {
	t.Helper()
	raw, err := json.Marshal(model.Bundle{
		OperatorVersion:  "v0.1.0",
		Version:          version,
		TemplateRevision: "rev-test",
		ProfileID:        "test-profile",
		Digests: map[string]string{
			"kubeovn": "sha256:" + strings.Repeat("a", 64),
			"natGw":   "sha256:" + strings.Repeat("b", 64),
			"dpdk":    "sha256:" + strings.Repeat("c", 64),
		},
		Architectures:       []string{"amd64"},
		UpgradeFrom:         upgradeFrom,
		MinimumAdoptVersion: minimumAdoptVersion,
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "release.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}
