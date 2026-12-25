package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

var managementCRDNames = []string{
	"kubeovninstallations.operator.kubeovn.io",
	"ovncentralmembers.operator.kubeovn.io",
}

type readinessCheck struct {
	webhook healthz.Checker
	reader  client.Reader
	timeout time.Duration
}

func (r readinessCheck) Check(req *http.Request) error {
	if r.webhook == nil {
		return errors.New("admission webhook checker is not configured")
	}
	if err := r.webhook(req); err != nil {
		return fmt.Errorf("admission webhook is not ready: %w", err)
	}
	ctx := context.Background()
	if req != nil {
		ctx = req.Context()
	}
	timeout := r.timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return ensureManagementCRDs(ctx, r.reader)
}

func ensureManagementCRDs(ctx context.Context, reader client.Reader) error {
	if reader == nil {
		return errors.New("management CRD reader is not configured")
	}
	for _, name := range managementCRDNames {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := reader.Get(ctx, types.NamespacedName{Name: name}, crd); err != nil {
			return fmt.Errorf("read management CRD %s: %w", name, err)
		}
		established := false
		for _, condition := range crd.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				established = true
				break
			}
		}
		if !established {
			return fmt.Errorf("management CRD %s is not Established", name)
		}
	}
	return nil
}

// waitForManagementCRDs lets the one-shot installer wait for the API server to
// finish establishing the CRDs before it submits the singleton request.
func waitForManagementCRDs(ctx context.Context, reader client.Reader) error {
	const retry = 250 * time.Millisecond
	ticker := time.NewTicker(retry)
	defer ticker.Stop()

	var lastMessage string
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := ensureManagementCRDs(attemptCtx, reader)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("wait for management CRDs: %w", ctx.Err())
		}
		if err.Error() != lastMessage {
			klog.V(2).Info("waiting for management CRDs", "reason", err)
			lastMessage = err.Error()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for management CRDs: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
