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
	for _, tc := range []struct {
		name, upgradeFrom, minimumAdoptVersion string
		want                                   []string
	}{
		{"distinct minimum versions", "v1.17.5", "v1.16.23", []string{"v1.16.23", "v1.17.5"}},
		{"shared minimum version", "v1.17.5", "v1.17.5", []string{"v1.17.5"}},
		{"upgrade only", "v1.17.5", "", []string{"v1.17.5"}},
		{"adoption only", "", "v1.16.23", []string{"v1.16.23"}},
		{"upgrade minimum matches target", "v1.18.0", "v1.16.23", []string{"v1.16.23"}},
		{"same version only", "v1.18.0", "v1.18.0", nil},
		{"no declarations", "", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := model.Bundle{
				Version:             "v1.18.0",
				UpgradeFrom:         tc.upgradeFrom,
				MinimumAdoptVersion: tc.minimumAdoptVersion,
			}
			if got := crossVersionSources(bundle); !slices.Equal(got, tc.want) {
				t.Fatalf("crossVersionSources() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestInvalidSchemaVersionsFailBeforeInvokingHelper(t *testing.T) {
	for _, tc := range []struct {
		name, version, upgradeFrom, minimumAdoptVersion string
	}{
		{"target without v prefix or minimums", "1.18.0", "", ""},
		{"upgrade minimum without v prefix", "v1.18.0", "1.17.5", ""},
		{"non-semantic upgrade minimum", "v1.18.0", "v1.17", ""},
		{"non-semantic adoption minimum", "v1.18.0", "", "v1.16"},
		{"path-like source", "v1.18.0", "", "../v1.16.23"},
		{"non-semantic target", "development", "v1.17.5", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTestRelease(t, tc.version, tc.upgradeFrom, tc.minimumAdoptVersion)
			execute := func(context.Context, string, []string, io.Writer, io.Writer) error {
				t.Fatal("invalid release invoked the schema helper")
				return nil
			}
			var stderr bytes.Buffer
			if code := run([]string{"-verify-schema", path}, io.Discard, &stderr, execute); code != 1 || stderr.Len() == 0 {
				t.Fatalf("run() exit code = %d, stderr = %q", code, stderr.String())
			}
		})
	}
}

func TestRun(t *testing.T) {
	t.Run("syntax only", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0", "v1.17.5", "v1.16.23")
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
		if stdout.String() != "Operator v0.1.0, Kube-OVN v1.18.0\n" || stderr.Len() != 0 {
			t.Fatalf("stdout = %q, stderr = %q", stdout.String(), stderr.String())
		}
	})

	t.Run("opaque version without cross-version sources skips schema inputs", func(t *testing.T) {
		releasePath := writeTestRelease(t, "dev", "", "")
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
		if stdout.String() != "Operator v0.1.0, Kube-OVN dev\n" {
			t.Fatalf("stdout = %q", stdout.String())
		}
	})

	t.Run("same version skips schema inputs", func(t *testing.T) {
		releasePath := writeTestRelease(t, "v1.18.0-rc.1", "v1.18.0", "")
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
		releasePath := writeTestRelease(t, "v1.18.0", "v1.17.5", "v1.16.23")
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
		releasePath := writeTestRelease(t, "v1.18.0", "v1.17.5", "v1.16.23")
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

func writeTestRelease(t *testing.T, version, upgradeFrom, minimumAdoptVersion string) string {
	t.Helper()
	raw, err := json.Marshal(model.Bundle{
		OperatorVersion:     "v0.1.0",
		Version:             version,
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
