package manager

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"strings"
	"testing"
)

func TestParseRunOptionsDefaults(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseRunOptions(nil, &stderr, func(key string) string {
		if key == "POD_NAMESPACE" {
			return "operator-system"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("parseRunOptions() error = %v", err)
	}
	if opts.Namespace != "operator-system" {
		t.Fatalf("Namespace = %q, want operator-system", opts.Namespace)
	}
	if opts.WebhookCertDir != DefaultWebhookCertDir || opts.WebhookPort != DefaultWebhookPort {
		t.Fatalf("webhook defaults = %q:%d", opts.WebhookCertDir, opts.WebhookPort)
	}
	if opts.HealthProbeBindAddress != DefaultHealthProbeBindAddr || !opts.LeaderElection {
		t.Fatalf("probe/leader defaults = %q/%v", opts.HealthProbeBindAddress, opts.LeaderElection)
	}
	if opts.BundlePath != DefaultBundlePath {
		t.Fatalf("BundlePath = %q, want %q", opts.BundlePath, DefaultBundlePath)
	}
}

func TestParseRunOptionsOverrides(t *testing.T) {
	var stderr bytes.Buffer
	args := []string{
		"--namespace=ops",
		"--webhook-cert-dir=/certs",
		"--webhook-port=10443",
		"--health-probe-bind-address=127.0.0.1:9090",
		"--leader-elect=false",
		"--bundle=/tmp/bundle.json",
	}
	opts, err := parseRunOptions(args, &stderr, func(string) string { return "" })
	if err != nil {
		t.Fatalf("parseRunOptions() error = %v", err)
	}
	if opts.Namespace != "ops" || opts.WebhookCertDir != "/certs" || opts.WebhookPort != 10443 {
		t.Fatalf("unexpected options: %+v", opts)
	}
	if opts.HealthProbeBindAddress != "127.0.0.1:9090" || opts.LeaderElection || opts.BundlePath != "/tmp/bundle.json" {
		t.Fatalf("unexpected options: %+v", opts)
	}
}

func TestParseRunOptionsRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "missing namespace", args: []string{"--bundle=/bundle.json"}},
		{name: "port zero", args: []string{"--namespace=ops", "--webhook-port=0"}},
		{name: "port too large", args: []string{"--namespace=ops", "--webhook-port=65536"}},
		{name: "empty cert dir", args: []string{"--namespace=ops", "--webhook-cert-dir="}},
		{name: "empty health address", args: []string{"--namespace=ops", "--health-probe-bind-address="}},
		{name: "empty bundle", args: []string{"--namespace=ops", "--bundle="}},
		{name: "positional argument", args: []string{"--namespace=ops", "extra"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			if _, err := parseRunOptions(tt.args, &stderr, func(string) string { return "" }); err == nil {
				t.Fatalf("parseRunOptions(%v) succeeded, want error", tt.args)
			}
		})
	}
}

func TestParseRunOptionsHelp(t *testing.T) {
	var stderr bytes.Buffer
	_, err := parseRunOptions([]string{"--help"}, &stderr, func(string) string { return "ops" })
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("parseRunOptions(--help) error = %v, want flag.ErrHelp", err)
	}
	if !strings.Contains(stderr.String(), "-bundle") {
		t.Fatalf("help output does not list flags: %s", stderr.String())
	}
}

func TestParseInitOptions(t *testing.T) {
	var stderr bytes.Buffer
	path, err := parseInitOptions([]string{"--file=/etc/init.yaml"}, &stderr)
	if err != nil || path != "/etc/init.yaml" {
		t.Fatalf("parseInitOptions() = %q, %v", path, err)
	}
	if _, err := parseInitOptions(nil, &stderr); err == nil {
		t.Fatal("parseInitOptions() accepted a missing file")
	}
	if _, err := parseInitOptions([]string{"--file=a", "extra"}, &stderr); err == nil {
		t.Fatal("parseInitOptions() accepted a positional argument")
	}
}

func TestExecuteDispatch(t *testing.T) {
	var gotOperator Options
	var gotInit string
	deps := commandDependencies{
		runOperator: func(_ context.Context, opts Options) error {
			gotOperator = opts
			return nil
		},
		runInit: func(_ context.Context, file string) error {
			gotInit = file
			return nil
		},
		getenv: func(string) string { return "ops" },
	}

	if err := execute(context.Background(), []string{"--leader-elect=false"}, &bytes.Buffer{}, deps); err != nil {
		t.Fatalf("execute(run) error = %v", err)
	}
	if gotOperator.Namespace != "ops" || gotOperator.LeaderElection {
		t.Fatalf("run options = %+v", gotOperator)
	}

	if err := execute(context.Background(), []string{"init", "--file=/tmp/cluster.yaml"}, &bytes.Buffer{}, deps); err != nil {
		t.Fatalf("execute(init) error = %v", err)
	}
	if gotInit != "/tmp/cluster.yaml" {
		t.Fatalf("init file = %q", gotInit)
	}
}

func TestExecuteHelpSkipsCommands(t *testing.T) {
	called := false
	deps := commandDependencies{
		runOperator: func(context.Context, Options) error {
			called = true
			return nil
		},
		runInit: func(context.Context, string) error {
			called = true
			return nil
		},
		getenv: func(string) string { return "ops" },
	}
	if err := execute(context.Background(), []string{"--help"}, &bytes.Buffer{}, deps); err != nil {
		t.Fatalf("execute(--help) error = %v", err)
	}
	if called {
		t.Fatal("help invoked a command")
	}
}

func TestRunValidatesOptionsBeforeLoadingConfig(t *testing.T) {
	err := Run(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "--namespace") {
		t.Fatalf("Run() error = %v, want namespace validation error", err)
	}
}

func TestServiceAccountUsername(t *testing.T) {
	if got := serviceAccountUsername("ops"); got != "system:serviceaccount:ops:kube-ovn-operator" {
		t.Fatalf("serviceAccountUsername() = %q", got)
	}
}
