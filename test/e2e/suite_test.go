//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

var e2eSuites = []string{
	"smoke",
	"management",
	"blocked",
	"install",
	"placement",
	"chart",
	"admission",
	"adopt",
	"adopt-edit",
	"adopt-failure",
	"reconcile",
	"upgrade",
	"rollout",
	"repair",
	"failover",
	"worker",
	"central-failure",
	"replace-offline",
	"central",
	"single",
	"replace",
	"uninstall",
	"network",
	"tls",
}

func TestE2E(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)

	suiteConfig, reporterConfig := ginkgo.GinkgoConfiguration()
	if suiteConfig.ParallelProcess != 1 || suiteConfig.ParallelTotal != 1 {
		t.Fatalf("Kube-OVN Operator E2E is serial-only: Ginkgo reported process %d of %d", suiteConfig.ParallelProcess, suiteConfig.ParallelTotal)
	}
	if strings.TrimSpace(suiteConfig.LabelFilter) != "" {
		t.Fatalf("-ginkgo.label-filter is not supported; select exactly one lifecycle with E2E_SUITE")
	}

	selected, err := selectE2ESuite(os.Getenv(envSuite), suiteConfig.DryRun)
	if err != nil {
		t.Fatal(err)
	}
	if !suiteConfig.DryRun {
		if selected != defaultE2ESuite && strings.TrimSpace(os.Getenv(envDisposable)) != "true" {
			t.Fatalf("%s=true is required for E2E_SUITE=%s on a disposable target cluster", envDisposable, selected)
		}
		configuredTimeout, err := frameworkLoadTimeout()
		if err != nil {
			t.Fatal(err)
		}
		timeout = configuredTimeout

		loaded, err := frameworkLoad()
		if err != nil {
			t.Fatal(err)
		}
		f = loaded
	}

	suiteConfig.LabelFilter = selected
	suiteConfig.FailOnEmpty = true
	ginkgo.RunSpecs(t, "Kube-OVN Operator E2E Suite", suiteConfig, reporterConfig)
}

func selectE2ESuite(rawSuite string, dryRun bool) (string, error) {
	suite := strings.TrimSpace(rawSuite)
	if suite == "" {
		if dryRun {
			return "", nil
		}
		suite = defaultE2ESuite
	}
	for _, candidate := range e2eSuites {
		if suite == candidate {
			return suite, nil
		}
	}
	return "", fmt.Errorf("%s must be exactly one of %s; got %q", envSuite, strings.Join(e2eSuites, ", "), suite)
}
