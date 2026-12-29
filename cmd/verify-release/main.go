// Command verify-release validates a release profile before image assembly.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"

	utilversion "k8s.io/apimachinery/pkg/util/version"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

const (
	defaultKubeOVNDir = "../kube-ovn"
	defaultSchemaDir  = "ovn-schemas"
)

type options struct {
	verifySchema bool
	kubeOVNDir   string
	schemaDir    string
	releasePath  string
}

type commandExecutor func(context.Context, string, []string, io.Writer, io.Writer) error

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, executeCommand))
}

func run(args []string, stdout, stderr io.Writer, execute commandExecutor) int {
	opts, err := parseOptions(args)
	if errors.Is(err, flag.ErrHelp) {
		printUsage(stderr)
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		printUsage(stderr)
		return 2
	}

	bundle, err := release.Load(opts.releasePath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if opts.verifySchema {
		sources, err := crossVersionSources(bundle)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if err := verifySchemaSources(context.Background(), opts, bundle.Version, sources, execute, stdout, stderr); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	fmt.Fprintf(stdout, "Operator %s, Kube-OVN %s, profile %s\n", bundle.OperatorVersion, bundle.Version, bundle.ProfileID)
	return 0
}

func parseOptions(args []string) (options, error) {
	flags := flag.NewFlagSet("verify-release", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var opts options
	flags.BoolVar(&opts.verifySchema, "verify-schema", false, "validate cross-version sources against the target OVN models")
	flags.StringVar(&opts.kubeOVNDir, "kube-ovn-dir", defaultKubeOVNDir, "target Kube-OVN checkout")
	flags.StringVar(&opts.schemaDir, "schema-dir", defaultSchemaDir, "directory containing source OVN schemas")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if flags.NArg() != 1 {
		return options{}, errors.New("verify-release requires exactly one release manifest path")
	}
	opts.releasePath = flags.Arg(0)
	return opts, nil
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: verify-release PATH")
	fmt.Fprintln(w, "       verify-release -verify-schema [-kube-ovn-dir DIR] [-schema-dir DIR] PATH")
}

func crossVersionSources(bundle model.Bundle) ([]string, error) {
	versions := slices.Concat([]string{bundle.Version}, bundle.UpgradeFrom)
	if bundle.MinimumAdoptVersion != "" {
		versions = append(versions, bundle.MinimumAdoptVersion)
	}
	sources := slices.DeleteFunc(versions, func(version string) bool { return version == bundle.Version })
	if len(sources) == 0 {
		return nil, nil
	}
	for _, version := range slices.Concat([]string{bundle.Version}, sources) {
		if _, err := utilversion.ParseSemantic(version); err != nil {
			return nil, fmt.Errorf("version %q: %w", version, err)
		}
	}
	slices.Sort(sources)
	return slices.Compact(sources), nil
}

func verifySchemaSources(ctx context.Context, opts options, targetVersion string, sources []string, execute commandExecutor, stdout, stderr io.Writer) error {
	if len(sources) == 0 {
		return nil
	}
	helper, err := filepath.Abs("hack/verify-ovn-schema.go")
	if err != nil {
		return err
	}
	schemaDir, err := filepath.Abs(opts.schemaDir)
	if err != nil {
		return err
	}
	args := slices.Concat([]string{"run", "-mod=readonly", helper, schemaDir, targetVersion}, sources)
	return execute(ctx, opts.kubeOVNDir, args, stdout, stderr)
}

func executeCommand(ctx context.Context, dir string, args []string, stdout, stderr io.Writer) error {
	command := exec.CommandContext(ctx, "go", args...)
	command.Dir = dir
	command.Stdout = stdout
	command.Stderr = stderr
	return command.Run()
}
