package manager

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	// LeaderElectionID names the Lease used by the elected Network Controller.
	LeaderElectionID = "kube-ovn-operator.operator.kubeovn.io"

	// DefaultHealthProbeBindAddr is the listen address for /healthz and /readyz.
	DefaultHealthProbeBindAddr = ":8081"
	// DefaultReleasePath is the component release manifest baked into the image.
	DefaultReleasePath = "/etc/kube-ovn-operator/release.json"
)

// Options configures the long-running Operator process.
type Options struct {
	Namespace              string
	HealthProbeBindAddress string
	LeaderElection         bool
	ReleasePath            string
}

func defaultOptions(getenv func(string) string) Options {
	return Options{
		Namespace:              getenv("POD_NAMESPACE"),
		HealthProbeBindAddress: DefaultHealthProbeBindAddr,
		LeaderElection:         true,
		ReleasePath:            DefaultReleasePath,
	}
}

func (o Options) validate() error {
	if strings.TrimSpace(o.Namespace) == "" {
		return errors.New("--namespace is required and must identify the Operator namespace")
	}
	if strings.TrimSpace(o.HealthProbeBindAddress) == "" {
		return errors.New("--health-probe-bind-address must not be empty")
	}
	if strings.TrimSpace(o.ReleasePath) == "" {
		return errors.New("--release must not be empty")
	}
	return nil
}

func parseRunOptions(args []string, stderr io.Writer, getenv func(string) string) (Options, error) {
	opts := defaultOptions(getenv)
	flags := flag.NewFlagSet("kube-ovn-operator", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&opts.Namespace, "namespace", opts.Namespace, "Namespace containing the Operator Deployment and leader Lease")
	flags.StringVar(&opts.HealthProbeBindAddress, "health-probe-bind-address", opts.HealthProbeBindAddress, "Address for the /healthz and /readyz endpoints")
	flags.BoolVar(&opts.LeaderElection, "leader-elect", opts.LeaderElection, "Elect one Network Controller before dispatching network changes")
	flags.StringVar(&opts.ReleasePath, "release", opts.ReleasePath, "Path to the component release manifest")
	flags.Func("bundle", "Deprecated alias for --release", func(path string) error {
		// Older Helm and OLM Deployments keep this argument during image-only upgrades.
		if path == "/etc/kube-ovn-operator/bundle.json" {
			path = DefaultReleasePath
		}
		opts.ReleasePath = path
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return Options{}, err
	}
	if flags.NArg() != 0 {
		return Options{}, fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := opts.validate(); err != nil {
		return Options{}, err
	}
	return opts, nil
}

func defaultGetenv(name string) string {
	return os.Getenv(name)
}
