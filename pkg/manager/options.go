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
	// DefaultBundlePath is the immutable component release bundle baked into the image.
	DefaultBundlePath = "/etc/kube-ovn-operator/bundle.json"
)

// Options configures the long-running Operator process.
type Options struct {
	Namespace              string
	HealthProbeBindAddress string
	LeaderElection         bool
	BundlePath             string
}

func defaultOptions(getenv func(string) string) Options {
	return Options{
		Namespace:              getenv("POD_NAMESPACE"),
		HealthProbeBindAddress: DefaultHealthProbeBindAddr,
		LeaderElection:         true,
		BundlePath:             DefaultBundlePath,
	}
}

func (o Options) validate() error {
	if strings.TrimSpace(o.Namespace) == "" {
		return errors.New("--namespace is required and must identify the Operator namespace")
	}
	if strings.TrimSpace(o.HealthProbeBindAddress) == "" {
		return errors.New("--health-probe-bind-address must not be empty")
	}
	if strings.TrimSpace(o.BundlePath) == "" {
		return errors.New("--bundle must not be empty")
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
	flags.StringVar(&opts.BundlePath, "bundle", opts.BundlePath, "Path to the release bundle bound to this Operator build")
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
