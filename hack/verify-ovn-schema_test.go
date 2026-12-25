//go:build ignore

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnsb"
	"github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
)

func TestRunValidCurrentSchemas(t *testing.T) {
	schemaDir := t.TempDir()
	writeVersionSchemas(t, schemaDir, "v1.18.0", ovnnb.Schema(), ovnsb.Schema())

	stderr := requireRun(t, 0, schemaDir, "v1.18.0")
	if stderr != "" {
		t.Fatalf("unexpected stderr:\n%s", stderr)
	}
}

func TestTargetNBClientIndexesMatchOvnClient(t *testing.T) {
	targets, err := databaseTargets()
	if err != nil {
		t.Fatal(err)
	}

	want := []model.ClientIndex{
		{Columns: []model.ColumnKey{{Column: "match"}, {Column: "priority"}}},
		{Columns: []model.ColumnKey{{Column: "priority"}}},
		{Columns: []model.ColumnKey{{Column: "match"}}},
	}
	if got := targets[0].client.Indexes(ovnnb.LogicalRouterPolicyTable); !reflect.DeepEqual(got, want) {
		t.Fatalf("NB client indexes = %#v, want %#v", got, want)
	}
}

func TestRunRejectsInvalidArguments(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "missing arguments", want: "usage:"},
		{name: "empty schema directory", args: []string{"", "v1.18.0"}, want: "usage:"},
		{name: "empty version", args: []string{"schemas", ""}, want: "invalid version argument"},
		{name: "invalid semantic version", args: []string{"schemas", "not-a-version"}, want: "invalid version argument"},
		{name: "path traversal", args: []string{"schemas", "../v1.18.0"}, want: "invalid version argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stderr := requireRun(t, 2, tc.args...)
			requireDiagnostics(t, stderr, tc.want)
		})
	}
}

func TestRunReportsFileAndSchemaStructureFailures(t *testing.T) {
	t.Run("unreadable schemas", func(t *testing.T) {
		schemaDir := t.TempDir()
		versionDir := filepath.Join(schemaDir, "v1.16.21")
		if err := os.MkdirAll(versionDir, 0o755); err != nil {
			t.Fatal(err)
		}

		stderr := requireRun(t, 1, schemaDir, "v1.16.21")
		requireDiagnostics(t, stderr,
			`version="v1.16.21" database="OVN_Northbound"`,
			filepath.Join(versionDir, nbSchemaFilename),
			`version="v1.16.21" database="OVN_Southbound"`,
			filepath.Join(versionDir, sbSchemaFilename),
			"read schema:",
		)
	})

	t.Run("invalid JSON", func(t *testing.T) {
		schemaDir := t.TempDir()
		writeRawSchemas(t, schemaDir, "v1.16.21",
			`{"name":"OVN_Northbound","version":"7.11.0","tables":{`,
			`{"name":"OVN_Southbound","version":"20.41.0"`)

		stderr := requireRun(t, 1, schemaDir, "v1.16.21")
		requireDiagnostics(t, stderr, `database="OVN_Northbound"`, `database="OVN_Southbound"`, "parse schema JSON:")
		if got := strings.Count(stderr, "parse schema JSON:"); got != 2 {
			t.Errorf("parse failure count = %d, want 2:\n%s", got, stderr)
		}
	})

	t.Run("malformed column definition", func(t *testing.T) {
		badSB := ovnsb.Schema()
		delete(badSB.Tables, "Chassis")
		schemaDir := t.TempDir()
		writeRawSchemas(t, schemaDir, "v1.16.21",
			`{"name":"OVN_Northbound","version":"7.11.0","tables":{"ACL":{"columns":{"action":{"type":null}}}}}`,
			marshalSchema(t, badSB),
		)

		stderr := requireRun(t, 1, schemaDir, "v1.16.21")
		requireDiagnostics(t, stderr,
			`database="OVN_Northbound"`,
			"validate schema:",
			`database="OVN_Southbound"`,
			"model for table Chassis that does not exist in schema",
		)
	})
}

func TestRunReportsMetadataAndModelMismatches(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mutate       func(*ovsdb.DatabaseSchema, *ovsdb.DatabaseSchema)
		want         []string
		rejectOutput string
	}{
		{
			name: "wrong database name and empty version",
			mutate: func(nb, sb *ovsdb.DatabaseSchema) {
				nb.Name = ovnsb.DatabaseName
				sb.Version = ""
			},
			want: []string{
				`database="OVN_Northbound"`,
				`schema name is "OVN_Southbound", want "OVN_Northbound"`,
				`database="OVN_Southbound"`,
				"schema version is empty",
			},
		},
		{
			name: "missing required NB column",
			mutate: func(nb, _ *ovsdb.DatabaseSchema) {
				acl := nb.Tables["ACL"]
				delete(acl.Columns, "action")
				nb.Tables["ACL"] = acl
			},
			want: []string{
				`database="OVN_Northbound"`,
				"ovs tag action: Column does not exist in schema",
			},
			rejectOutput: `database="OVN_Southbound"`,
		},
		{
			name: "missing SB table",
			mutate: func(_, sb *ovsdb.DatabaseSchema) {
				delete(sb.Tables, "Chassis")
			},
			want: []string{
				`database="OVN_Southbound"`,
				"model for table Chassis that does not exist in schema",
			},
			rejectOutput: `database="OVN_Northbound"`,
		},
		{
			name: "missing tables object",
			mutate: func(nb, _ *ovsdb.DatabaseSchema) {
				nb.Tables = nil
			},
			want: []string{
				`database="OVN_Northbound"`,
				"schema tables are missing",
			},
			rejectOutput: `database="OVN_Southbound"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nb, sb := ovnnb.Schema(), ovnsb.Schema()
			tc.mutate(&nb, &sb)
			schemaDir := t.TempDir()
			writeVersionSchemas(t, schemaDir, "v1.16.21", nb, sb)

			stderr := requireRun(t, 1, schemaDir, "v1.16.21")
			requireDiagnostics(t, stderr, tc.want...)
			if tc.rejectOutput != "" && strings.Contains(stderr, tc.rejectOutput) {
				t.Fatalf("unexpected %q in stderr:\n%s", tc.rejectOutput, stderr)
			}
		})
	}
}

func TestRunChecksEveryVersionAndSortsModelErrors(t *testing.T) {
	schemaDir := t.TempDir()
	writeVersionSchemas(t, schemaDir, "v1.18.0", ovnnb.Schema(), ovnsb.Schema())

	badNB := ovnnb.Schema()
	acl := badNB.Tables["ACL"]
	delete(acl.Columns, "action")
	badNB.Tables["ACL"] = acl
	lrp := badNB.Tables[ovnnb.LogicalRouterPolicyTable]
	delete(lrp.Columns, "match")
	badNB.Tables[ovnnb.LogicalRouterPolicyTable] = lrp
	writeVersionSchemas(t, schemaDir, "v1.16.21", badNB, ovnsb.Schema())

	badSB := ovnsb.Schema()
	chassis := badSB.Tables["Chassis"]
	delete(chassis.Columns, "name")
	badSB.Tables["Chassis"] = chassis
	writeVersionSchemas(t, schemaDir, "v1.17.5", ovnnb.Schema(), badSB)

	stderr := requireRun(t, 1, schemaDir, "v1.18.0", "v1.16.21", "v1.17.5")
	requireDiagnostics(t, stderr,
		`version="v1.16.21" database="OVN_Northbound"`,
		"ovs tag action: Column does not exist in schema",
		`version="v1.17.5" database="OVN_Southbound"`,
		"ovs tag name: Column does not exist in schema",
	)
	if strings.Contains(stderr, `version="v1.18.0"`) {
		t.Fatalf("unexpected failure for valid version:\n%s", stderr)
	}

	prefix := fmt.Sprintf(
		"version=%q database=%q source=%q: ",
		"v1.16.21",
		"OVN_Northbound",
		filepath.Join(schemaDir, "v1.16.21", nbSchemaFilename),
	)
	var messages []string
	for _, line := range strings.Split(stderr, "\n") {
		if message, ok := strings.CutPrefix(line, prefix); ok {
			messages = append(messages, message)
		}
	}
	if len(messages) < 2 || !slices.IsSorted(messages) {
		t.Fatalf("model errors are not sorted: %#v\nstderr:\n%s", messages, stderr)
	}
}

func runVerify(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var stderr bytes.Buffer
	code := run(args, &stderr)
	return code, stderr.String()
}

func requireDiagnostics(t *testing.T, output string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(output, want) {
			t.Errorf("output does not contain %q:\n%s", want, output)
		}
	}
}

func writeVersionSchemas(t *testing.T, root, version string, nb, sb any) {
	t.Helper()
	writeRawSchemas(t, root, version, marshalSchema(t, nb), marshalSchema(t, sb))
}

func marshalSchema(t *testing.T, schema any) string {
	t.Helper()
	data, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func writeRawSchemas(t *testing.T, root, version, nb, sb string) {
	t.Helper()
	versionDir := filepath.Join(root, version)
	if err := os.MkdirAll(versionDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for filename, data := range map[string]string{
		nbSchemaFilename: nb,
		sbSchemaFilename: sb,
	} {
		if err := os.WriteFile(filepath.Join(versionDir, filename), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func requireRun(t *testing.T, wantCode int, args ...string) string {
	t.Helper()
	code, stderr := runVerify(t, args...)
	if code != wantCode {
		t.Fatalf("run returned %d, want %d; stderr:\n%s", code, wantCode, stderr)
	}
	return stderr
}
