//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnsb"
	"github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	utilversion "k8s.io/apimachinery/pkg/util/version"
)

const (
	nbSchemaFilename = "ovn-nb.ovsschema"
	sbSchemaFilename = "ovn-sb.ovsschema"
)

type databaseTarget struct {
	filename string
	client   model.ClientDBModel
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	if len(args) < 2 || args[0] == "" {
		fmt.Fprintln(stderr, "usage: verify-ovn-schema <SCHEMA_DIR> <VERSION> [<VERSION>...]")
		return 2
	}

	schemaDir, versions := args[0], args[1:]
	for _, version := range versions {
		if _, err := utilversion.ParseSemantic(version); err != nil {
			fmt.Fprintf(stderr, "invalid version argument %q: %v\n", version, err)
			return 2
		}
	}

	targets, err := databaseTargets()
	if err != nil {
		fmt.Fprintf(stderr, "load target database models: %v\n", err)
		return 2
	}

	failed := false
	for _, version := range versions {
		for _, target := range targets {
			source := filepath.Join(schemaDir, version, target.filename)
			failures := verifySchemaFile(source, target)
			if len(failures) == 0 {
				continue
			}

			failed = true
			for _, failure := range failures {
				fmt.Fprintf(
					stderr,
					"version=%q database=%q source=%q: %s\n",
					version,
					target.client.Name(),
					source,
					failure,
				)
			}
		}
	}
	if failed {
		return 1
	}
	return 0
}

func databaseTargets() ([]databaseTarget, error) {
	nbClient, err := ovnnb.FullDatabaseModel()
	if err != nil {
		return nil, fmt.Errorf("load OVN Northbound model: %w", err)
	}
	// Keep these indexes in sync with NewOvnNbClient in kube-ovn/pkg/ovs/ovn.go.
	nbClient.SetIndexes(map[string][]model.ClientIndex{
		ovnnb.LogicalRouterPolicyTable: {
			{Columns: []model.ColumnKey{{Column: "match"}, {Column: "priority"}}},
			{Columns: []model.ColumnKey{{Column: "priority"}}},
			{Columns: []model.ColumnKey{{Column: "match"}}},
		},
	})

	sbClient, err := ovnsb.FullDatabaseModel()
	if err != nil {
		return nil, fmt.Errorf("load OVN Southbound model: %w", err)
	}
	return []databaseTarget{
		{filename: nbSchemaFilename, client: nbClient},
		{filename: sbSchemaFilename, client: sbClient},
	}, nil
}

func verifySchemaFile(source string, target databaseTarget) (failures []string) {
	// libovsdb assumes structurally valid schemas in several decoding paths.
	defer func() {
		if recovered := recover(); recovered != nil {
			failures = []string{fmt.Sprintf("validate schema: %v", recovered)}
		}
	}()

	data, err := os.ReadFile(source)
	if err != nil {
		return []string{fmt.Sprintf("read schema: %v", err)}
	}

	var schema ovsdb.DatabaseSchema
	if err := json.Unmarshal(data, &schema); err != nil {
		return []string{fmt.Sprintf("parse schema JSON: %v", err)}
	}

	if schema.Name != target.client.Name() {
		failures = append(
			failures,
			fmt.Sprintf("schema name is %q, want %q", schema.Name, target.client.Name()),
		)
	}
	if strings.TrimSpace(schema.Version) == "" {
		failures = append(failures, "schema version is empty")
	}
	if schema.Tables == nil {
		failures = append(failures, "schema tables are missing")
	}
	if len(failures) > 0 {
		return failures
	}

	_, modelErrors := model.NewDatabaseModel(schema, target.client)
	for _, err := range modelErrors {
		failures = append(failures, err.Error())
	}
	slices.Sort(failures)
	return slices.Compact(failures)
}
