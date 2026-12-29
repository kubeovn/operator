//go:build integration

package raft

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

// SimulatedVersionPins uses real DaemonSet and Pod discovery in envtest.
// Only the OVS external ID is simulated because envtest has no kubelet.
type SimulatedVersionPins struct {
	model.DatabaseClient
	Client client.Client
	ByNode map[string]string
}

func (s *SimulatedVersionPins) listOVSTargets(ctx context.Context, namespace string) ([]ovsTarget, error) {
	return (&databaseClient{client: s.Client}).listOVSTargets(ctx, namespace)
}

func (s *SimulatedVersionPins) readVersionPin(_ context.Context, target ovsTarget) (string, error) {
	return s.ByNode[target.node], nil
}

func (s *SimulatedVersionPins) writeVersionPin(_ context.Context, target ovsTarget, value string) error {
	s.ByNode[target.node] = value
	return nil
}
