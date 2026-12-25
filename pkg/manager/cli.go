package manager

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/installer"
)

type commandDependencies struct {
	runOperator func(context.Context, Options) error
	runInit     func(context.Context, string) error
	getenv      func(string) string
}

// Main implements the long-running Operator command and the one-shot init
// subcommand used by the management Chart hook Job.
func Main(ctx context.Context, args []string, stderr io.Writer) error {
	return execute(ctx, args, stderr, commandDependencies{
		runOperator: Run,
		runInit:     runInit,
		getenv:      defaultGetenv,
	})
}

func execute(ctx context.Context, args []string, stderr io.Writer, deps commandDependencies) error {
	if len(args) > 0 && args[0] == "init" {
		file, err := parseInitOptions(args[1:], stderr)
		if err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		return deps.runInit(ctx, file)
	}
	opts, err := parseRunOptions(args, stderr, deps.getenv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return deps.runOperator(ctx, opts)
}

func parseInitOptions(args []string, stderr io.Writer) (string, error) {
	flags := flag.NewFlagSet("kube-ovn-operator init", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var file string
	flags.StringVar(&file, "file", "", "Path to the singleton KubeOVNInstallation manifest")
	if err := flags.Parse(args); err != nil {
		return "", err
	}
	if flags.NArg() != 0 {
		return "", fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if strings.TrimSpace(file) == "" {
		return "", errors.New("--file is required")
	}
	return file, nil
}

func runInit(ctx context.Context, path string) error {
	restConfig, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	scheme, err := newScheme()
	if err != nil {
		return err
	}
	direct, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("create direct Kubernetes client: %w", err)
	}
	return initializeInstallation(ctx, direct, path)
}

// initializeInstallation waits until both management CRDs are established,
// then submits the bundled singleton request exactly once.
func initializeInstallation(ctx context.Context, c client.Client, path string) error {
	if err := waitForManagementCRDs(ctx, c); err != nil {
		return err
	}
	if err := installer.Create(ctx, c, path); err != nil {
		return fmt.Errorf("create KubeOVNInstallation from %s: %w", path, err)
	}
	return nil
}
