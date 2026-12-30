package raft

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	transportspdy "k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream/spdy"
)

// podExecutor keeps remote command execution replaceable in unit tests. The
// production implementation uses the Kubernetes Pod exec subresource.
type podExecutor interface {
	exec(ctx context.Context, pod *corev1.Pod, container string, command ...string) (string, string, error)
}

type spdyExecutor struct {
	config *rest.Config
	core   kubernetes.Interface
}

func newSPDYExecutor(config *rest.Config) (*spdyExecutor, error) {
	if config == nil {
		return nil, errors.New("create Pod executor: missing Kubernetes REST config")
	}
	core, err := kubernetes.NewForConfig(rest.CopyConfig(config))
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client for Pod exec: %w", err)
	}
	return &spdyExecutor{config: rest.CopyConfig(config), core: core}, nil
}

func (e *spdyExecutor) exec(ctx context.Context, pod *corev1.Pod, container string, command ...string) (string, string, error) {
	if pod == nil {
		return "", "", errors.New("execute in Pod: missing Pod")
	}
	if len(command) == 0 {
		return "", "", fmt.Errorf("execute in Pod %s/%s: empty command", pod.Namespace, pod.Name)
	}
	request := e.core.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(pod.Name).
		Namespace(pod.Namespace).
		SubResource("exec")
	options := &corev1.PodExecOptions{
		Container: container,
		Command:   command,
		Stdout:    true,
		Stderr:    true,
	}
	request.VersionedParams(options, scheme.ParameterCodec)
	executor, err := e.commandExecutor(ctx, request.URL())
	if err != nil {
		return "", "", fmt.Errorf("create Pod exec for %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	var stdout, stderr bytes.Buffer
	if err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr}); err != nil {
		if ctx.Err() != nil {
			// The stream goroutine can still be unwinding after cancellation.
			return "", "", commandError(pod, container, command, ctx.Err(), "")
		}
		return stdout.String(), stderr.String(), commandError(pod, container, command, err, stderr.String())
	}
	return stdout.String(), stderr.String(), nil
}

// client-go waits for the SPDY upgrade response before StreamWithContext
// starts watching cancellation. A frozen kubelet can leave that read blocked
// indefinitely. Tie the dedicated API connection to the command context.
func (e *spdyExecutor) commandExecutor(ctx context.Context, target *url.URL) (remotecommand.Executor, error) {
	proxy := e.config.Proxy
	if proxy == nil {
		proxy = http.ProxyFromEnvironment
	}
	proxyURL, err := proxy(&http.Request{Method: http.MethodPost, URL: target})
	if err != nil {
		return nil, err
	}
	if proxyURL != nil {
		// A custom SPDY upgrade transport bypasses proxy negotiation.
		return remotecommand.NewSPDYExecutor(e.config, http.MethodPost, target)
	}
	tlsConfig, err := rest.TLSConfigFor(e.config)
	if err != nil {
		return nil, err
	}
	if tlsConfig == nil {
		// The streaming dialer needs an explicit config to verify public roots.
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	dial := e.config.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	upgrader, err := spdy.NewRoundTripperWithConfig(spdy.RoundTripperConfig{
		PingPeriod: 5 * time.Second,
		UpgradeTransport: &http.Transport{
			TLSClientConfig: tlsConfig,
			DialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
				conn, err := dial(dialCtx, network, addr)
				if err != nil {
					return nil, err
				}
				context.AfterFunc(ctx, func() { _ = conn.Close() })
				return conn, nil
			},
		},
	})
	if err != nil {
		return nil, err
	}
	transport, err := rest.HTTPWrappersForConfig(e.config, upgrader)
	if err != nil {
		return nil, err
	}
	return remotecommand.NewSPDYExecutorForTransports(transport, transportspdy.NewUpgraderForStreaming(upgrader), http.MethodPost, target)
}

func commandError(pod *corev1.Pod, container string, command []string, err error, stderr string) error {
	// For sh -c, report the script's $0 instead of copying its body into status.
	if len(command) >= 4 && command[0] == "/bin/sh" && command[1] == "-c" {
		command = command[3:]
	}
	message := strings.TrimSpace(stderr)
	if len(message) > 1024 {
		message = message[:1024] + "..."
	}
	if message == "" {
		return fmt.Errorf("execute %q in Pod %s/%s container %q: %w", strings.Join(command, " "), pod.Namespace, pod.Name, container, err)
	}
	return fmt.Errorf("execute %q in Pod %s/%s container %q: %w: %s", strings.Join(command, " "), pod.Namespace, pod.Name, container, err, message)
}

func selectContainer(pod *corev1.Pod, preferred ...string) string {
	if pod == nil {
		return ""
	}
	for _, name := range preferred {
		for i := range pod.Spec.Containers {
			if pod.Spec.Containers[i].Name == name {
				return name
			}
		}
	}
	for _, name := range preferred {
		for i := range pod.Spec.InitContainers {
			if pod.Spec.InitContainers[i].Name == name {
				return name
			}
		}
	}
	if len(pod.Spec.Containers) > 0 {
		return pod.Spec.Containers[0].Name
	}
	if len(pod.Spec.InitContainers) > 0 {
		return pod.Spec.InitContainers[0].Name
	}
	return ""
}

func containerEnv(pod *corev1.Pod, container, name string) string {
	if pod == nil {
		return ""
	}
	if container == "" {
		container = selectContainer(pod)
	}
	for i := range pod.Spec.Containers {
		current := &pod.Spec.Containers[i]
		if current.Name == container {
			return containerEnvValue(current.Env, name)
		}
	}
	for i := range pod.Spec.InitContainers {
		current := &pod.Spec.InitContainers[i]
		if current.Name == container {
			return containerEnvValue(current.Env, name)
		}
	}
	return ""
}

func containerEnvValue(env []corev1.EnvVar, name string) string {
	for i := range env {
		if env[i].Name == name {
			return env[i].Value
		}
	}
	return ""
}

func podRunning(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	return true
}
