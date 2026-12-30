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
	defaults, err := parseRunOptions(nil, &stderr, func(string) string { return "" })
	if err != nil || defaults.Namespace != "kube-ovn-operator" {
		t.Fatalf("default namespace = %q, err = %v", defaults.Namespace, err)
	}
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
	if opts.HealthProbeBindAddress != DefaultHealthProbeBindAddr || !opts.LeaderElection {
		t.Fatalf("probe/leader defaults = %q/%v", opts.HealthProbeBindAddress, opts.LeaderElection)
	}
	if opts.ReleasePath != DefaultReleasePath {
		t.Fatalf("ReleasePath = %q, want %q", opts.ReleasePath, DefaultReleasePath)
	}
}

func TestParseRunOptionsOverrides(t *testing.T) {
	var stderr bytes.Buffer
	args := []string{
		"--namespace=ops",
		"--health-probe-bind-address=127.0.0.1:9090",
		"--leader-elect=false",
		"--release=/tmp/release.json",
	}
	opts, err := parseRunOptions(args, &stderr, func(string) string { return "" })
	if err != nil {
		t.Fatalf("parseRunOptions() error = %v", err)
	}
	if opts.Namespace != "ops" {
		t.Fatalf("Namespace = %q, want ops", opts.Namespace)
	}
	if opts.HealthProbeBindAddress != "127.0.0.1:9090" || opts.LeaderElection || opts.ReleasePath != "/tmp/release.json" {
		t.Fatalf("unexpected options: %+v", opts)
	}
}

func TestParseRunOptionsRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "empty namespace", args: []string{"--namespace="}},
		{name: "empty health address", args: []string{"--namespace=ops", "--health-probe-bind-address="}},
		{name: "empty release", args: []string{"--namespace=ops", "--release="}},
		{name: "positional argument", args: []string{"--namespace=ops", "extra"}},
		{name: "removed webhook port", args: []string{"--namespace=ops", "--webhook-port=9443"}},
		{name: "removed webhook cert dir", args: []string{"--namespace=ops", "--webhook-cert-dir=/etc/webhook"}},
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
	help := stderr.String()
	for _, flagName := range []string{"-release", "-health-probe-bind-address", "-leader-elect", "-namespace"} {
		if !strings.Contains(help, flagName) {
			t.Errorf("help output does not list %s: %s", flagName, help)
		}
	}
	if strings.Contains(help, "webhook") {
		t.Fatalf("help output lists removed webhook flags: %s", help)
	}
}

func TestRunValidatesOptionsBeforeLoadingConfig(t *testing.T) {
	err := Run(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "--namespace") {
		t.Fatalf("Run() error = %v, want namespace validation error", err)
	}
}
