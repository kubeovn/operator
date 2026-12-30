package raft

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

// A frozen kubelet can leave the API server waiting for the exec upgrade
// even though it accepted the request. The next observation must still run.
func TestExecCancellationDuringUpgrade(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("User-Agent") != "exec-cancellation-test" {
			t.Error("exec did not use the configured Kubernetes POST transport")
		}
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	executor, err := newSPDYExecutor(&rest.Config{
		Host: server.URL, UserAgent: "exec-cancellation-test",
		TLSClientConfig: rest.TLSClientConfig{CAData: ca},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := executor.exec(ctx, centralPod("ovn-central1"), "ovn-central", "ovsdb-client", "list-dbs")
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("exec returned before reaching the server: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("exec did not reach the server")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("exec returned %v, want cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("exec remained blocked waiting for an upgrade after cancellation")
	}
}
