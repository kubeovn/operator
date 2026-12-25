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
	// ServiceAccountName is the identity admitted to the protected admission
	// operations. Keep it aligned with the management Chart ServiceAccount.
	ServiceAccountName = "kube-ovn-operator"
	// LeaderElectionID names the Lease used by the elected Network Controller.
	LeaderElectionID = "kube-ovn-operator.operator.kubeovn.io"

	// DefaultWebhookCertDir is the directory mounted with the admission TLS keypair.
	DefaultWebhookCertDir = "/etc/webhook"
	// DefaultWebhookPort is the admission HTTPS port exposed by the Operator.
	DefaultWebhookPort = 9443
	// DefaultHealthProbeBindAddr is the listen address for /healthz and /readyz.
	DefaultHealthProbeBindAddr = ":8081"
	// DefaultBundlePath is the immutable component release bundle baked into the image.
	DefaultBundlePath = "/etc/kube-ovn-operator/bundle.json"
)

// Options configures the long-running Operator process.
type Options struct {
	Namespace              string
	WebhookCertDir         string
	WebhookPort            int
	HealthProbeBindAddress string
	LeaderElection         bool
	BundlePath             string
}

func defaultOptions(getenv func(string) string) Options {
	return Options{
		Namespace:              getenv("POD_NAMESPACE"),
		WebhookCertDir:         DefaultWebhookCertDir,
		WebhookPort:            DefaultWebhookPort,
		HealthProbeBindAddress: DefaultHealthProbeBindAddr,
		LeaderElection:         true,
		BundlePath:             DefaultBundlePath,
	}
}

func (o Options) validate() error {
	if strings.TrimSpace(o.Namespace) == "" {
		return errors.New("--namespace is required and must identify the Operator namespace")
	}
	if strings.TrimSpace(o.WebhookCertDir) == "" {
		return errors.New("--webhook-cert-dir must not be empty")
	}
	if o.WebhookPort < 1 || o.WebhookPort > 65535 {
		return fmt.Errorf("--webhook-port %d is outside 1..65535", o.WebhookPort)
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
	flags.StringVar(&opts.WebhookCertDir, "webhook-cert-dir", opts.WebhookCertDir, "Directory containing the admission TLS certificate and key")
	flags.IntVar(&opts.WebhookPort, "webhook-port", opts.WebhookPort, "HTTPS port for the admission webhook server")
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

func serviceAccountUsername(namespace string) string {
	return fmt.Sprintf("system:serviceaccount:%s:%s", namespace, ServiceAccountName)
}

func defaultGetenv(name string) string {
	return os.Getenv(name)
}
