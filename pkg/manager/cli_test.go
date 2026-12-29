package manager

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestExecuteDispatch(t *testing.T) {
	var got Options
	deps := commandDependencies{
		runOperator: func(_ context.Context, opts Options) error {
			got = opts
			return nil
		},
		getenv: func(string) string { return "ops" },
	}
	if err := execute(context.Background(), []string{"--leader-elect=false", "--release=/tmp/release.json"}, &bytes.Buffer{}, deps); err != nil {
		t.Fatalf("execute() error = %v", err)
	}
	if got.Namespace != "ops" || got.LeaderElection || got.ReleasePath != "/tmp/release.json" {
		t.Fatalf("run options = %+v", got)
	}
}

func TestExecuteRejectsInitCommand(t *testing.T) {
	called := false
	deps := commandDependencies{
		runOperator: func(context.Context, Options) error {
			called = true
			return nil
		},
		getenv: func(string) string { return "ops" },
	}
	err := execute(context.Background(), []string{"init", "--file=/tmp/cluster.yaml"}, &bytes.Buffer{}, deps)
	if err == nil || !strings.Contains(err.Error(), "unexpected arguments") {
		t.Fatalf("execute(init) error = %v, want unexpected arguments error", err)
	}
	if called {
		t.Fatal("init subcommand invoked the Operator")
	}
}

func TestExecuteHelpSkipsOperator(t *testing.T) {
	called := false
	deps := commandDependencies{
		runOperator: func(context.Context, Options) error {
			called = true
			return nil
		},
		getenv: func(string) string { return "ops" },
	}
	if err := execute(context.Background(), []string{"--help"}, &bytes.Buffer{}, deps); err != nil {
		t.Fatalf("execute(--help) error = %v", err)
	}
	if called {
		t.Fatal("help invoked the Operator")
	}
}

func TestMainRejectsRemovedWebhookFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--namespace=ops", "--webhook-port=9443"},
		{"--namespace=ops", "--webhook-cert-dir=/etc/webhook"},
	} {
		if err := Main(context.Background(), args, &bytes.Buffer{}); err == nil {
			t.Fatalf("Main(%v) succeeded, want removed flag error", args)
		}
	}
}

func TestMainValidatesOptionsBeforeLoadingConfig(t *testing.T) {
	err := Main(context.Background(), []string{"--namespace="}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "--namespace") {
		t.Fatalf("Main() error = %v, want namespace validation error", err)
	}
}
