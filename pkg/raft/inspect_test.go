package raft

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

func inspectScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func inspectClient(t *testing.T, objects ...ctrlclient.Object) ctrlclient.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(inspectScheme(t)).WithObjects(objects...).Build()
}

func helperPod(name, node string, labels map[string]string, hostPID bool, containerName, mountPath string) *corev1.Pod {
	return helperPodWithVolume(name, node, labels, hostPID, containerName, mountPath, mountPath)
}

func helperPodWithVolume(name, node string, labels map[string]string, hostPID bool, containerName, mountPath, hostPath string) *corev1.Pod {
	container := corev1.Container{Name: containerName}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name, Labels: labels},
		Spec: corev1.PodSpec{
			NodeName:   node,
			HostPID:    hostPID,
			Containers: []corev1.Container{container},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if mountPath != "" {
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "ovn-data", MountPath: mountPath}}
		pod.Spec.Volumes = []corev1.Volume{{
			Name:         "ovn-data",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: hostPath}},
		}}
	}
	return pod
}

func TestStorageInspectionReadFailure(t *testing.T) {
	// A root test runner could still read a chmod 000 directory.
	script := "findmnt() { echo test-disk; }\nfind() { echo 'permission denied' >&2; return 1; }\n" + storageInspectionScript
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", script, "storage-inspection", dir, dir, "")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "permission denied") || strings.Contains(string(out), "clean=true") {
		t.Fatalf("failed directory listing must stop inspection: %s (%v)", out, err)
	}
}

func TestStorageInspectionCommandError(t *testing.T) {
	pod := helperPod("ovs-ovn-1", "node-b", nil, true, "openvswitch", "/run/kube-ovn/central-inspection")
	cmd := []string{"/bin/sh", "-c", storageInspectionScript, "storage-inspection", "/run/kube-ovn/central-inspection", "/etc/origin/ovn", ""}
	cause := errors.New("exit code 1")
	err := commandError(pod, "openvswitch", cmd, cause, "permission denied\n")
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "filesystem_id") ||
		!strings.Contains(err.Error(), "storage-inspection") || !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("unexpected inspection error: %v", err)
	}
}

func TestInspectReadsMountedStorageFromHostPIDHelper(t *testing.T) {
	pod := helperPod("ovs-dpdk-node-b", "node-b",
		map[string]string{"app.kubernetes.io/name": "kube-ovn-ovs-dpdk"},
		true, "openvswitch", "/var/lib/ovn")
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		if call.pod.Name != pod.Name || call.container != "openvswitch" {
			t.Fatalf("exec target = %s/%s, want %s/openvswitch", call.pod.Name, call.container, pod.Name)
		}
		if call.command[0] != "/bin/sh" || call.command[4] != "/var/lib/ovn" || call.command[5] != "/var/lib/ovn" || call.command[6] != "" {
			t.Fatalf("inspection command = %v", call.command)
		}
		return "storage_id=fs-uuid:/var/lib/ovn\nclean=false\nidle=false\n", "", nil
	}}
	client := newDatabaseClient(inspectClient(t, pod), exec)

	host, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b", StoragePath: "/var/lib/ovn"})
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if host.StorageID != "fs-uuid:/var/lib/ovn" || host.Clean || host.Idle {
		t.Fatalf("host inspection = %#v, want storage id with clean=false idle=false", host)
	}
}

func TestInspectBoundStorageDoesNotReadDatabaseFiles(t *testing.T) {
	pod := helperPod("ovs-node-b", "node-b", map[string]string{"app": "ovs"}, true, "openvswitch", "")
	b := model.Binding{Node: "node-b", StorageID: "fs:/etc/origin/ovn", NBCID: "nc", NBSID: "ns", SBCID: "sc", SBSID: "ss"}
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		if strings.Contains(strings.Join(call.command, " "), "ovsdb-tool") {
			t.Fatal("bound storage inspection must not run offline database checks")
		}
		return "storage_id=" + b.StorageID + "\nclean=true\nidle=true\n", "", nil
	}}
	host, err := newDatabaseClient(inspectClient(t, pod), exec).Inspect(t.Context(), testNamespace, b)
	if err != nil || host.StorageID != b.StorageID || !host.Clean || !host.Idle {
		t.Fatalf("bound storage inspection: %+v, %v", host, err)
	}
}

func TestInspectUsesHostRootWhenHelperDoesNotMountStorage(t *testing.T) {
	pod := helperPod("ovs-node-b", "node-b", map[string]string{"app": "ovs"},
		true, "openvswitch", "")
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		if call.command[0] != "/bin/sh" || call.command[4] != "/etc/origin/ovn" || call.command[5] != "/etc/origin/ovn" || call.command[6] != "/proc/1/root" {
			t.Fatalf("inspection command = %v, want default storage with host root base", call.command)
		}
		return "storage_id=rootfs:/etc/origin/ovn\nclean=true\nidle=true\n", "", nil
	}}
	client := newDatabaseClient(inspectClient(t, pod), exec)

	host, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"})
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if host.StorageID != "rootfs:/etc/origin/ovn" || !host.Clean || !host.Idle {
		t.Fatalf("host inspection = %#v", host)
	}
}

func TestInspectPrefersHelperThatMountsStorage(t *testing.T) {
	classic := helperPod("a-classic", "node-b", map[string]string{"app": "ovs"},
		true, "openvswitch", "")
	mounted := helperPodWithVolume("z-dpdk", "node-b", map[string]string{"app.kubernetes.io/name": "kube-ovn-ovs-dpdk"},
		true, "openvswitch", "/etc/ovn", "/etc/origin/ovn")
	var chosen string
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		chosen = call.pod.Name
		return "storage_id=fs:/etc/ovn\nclean=true\nidle=true\n", "", nil
	}}
	client := newDatabaseClient(inspectClient(t, classic, mounted), exec)

	if _, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"}); err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if chosen != mounted.Name {
		t.Fatalf("Inspect() chose Pod %q, want mounted helper %q", chosen, mounted.Name)
	}
}

func TestInspectRejectsUnavailableOrUnsafeHelpers(t *testing.T) {
	cases := []struct {
		name    string
		objects []ctrlclient.Object
		wantErr string
	}{
		{name: "no Pods", wantErr: "no running hostPID"},
		{
			name: "different node",
			objects: []ctrlclient.Object{
				helperPod("ovs-other", "node-a", map[string]string{"app": "ovs"}, true, "openvswitch", "/etc/ovn"),
			},
			wantErr: "no running hostPID",
		},
		{
			name: "not hostPID",
			objects: []ctrlclient.Object{
				helperPod("ovs-no-pid", "node-b", map[string]string{"app": "ovs"}, false, "openvswitch", "/etc/ovn"),
			},
			wantErr: "no running hostPID",
		},
		{
			name: "unknown workload",
			objects: []ctrlclient.Object{
				helperPod("other", "node-b", map[string]string{"app": "other"}, true, "main", "/etc/ovn"),
			},
			wantErr: "no running hostPID",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := &scriptedExecutor{}
			client := newDatabaseClient(inspectClient(t, tc.objects...), exec)
			_, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Inspect() error = %v, want substring %q", err, tc.wantErr)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("executed commands without a hostPID helper: %#v", exec.calls)
			}
		})
	}

	notRunning := helperPod("ovs-pending", "node-b", map[string]string{"app": "ovs"}, true, "openvswitch", "/etc/ovn")
	notRunning.Status.Phase = corev1.PodPending
	client := newDatabaseClient(inspectClient(t, notRunning), &scriptedExecutor{})
	if _, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"}); err == nil {
		t.Fatal("Inspect() accepted a Pending helper Pod")
	}
}

func TestInspectRejectsInvalidStoragePaths(t *testing.T) {
	client := newDatabaseClient(inspectClient(t), &scriptedExecutor{})
	for _, storagePath := range []string{"relative/path", "/", "/etc/../ovn", "/etc/ovn;id", "/etc/ovn\n"} {
		t.Run(strings.ReplaceAll(storagePath, "/", "_"), func(t *testing.T) {
			_, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b", StoragePath: storagePath})
			if err == nil || !strings.Contains(err.Error(), "storage path") {
				t.Fatalf("Inspect(%q) error = %v", storagePath, err)
			}
		})
	}
}

func TestInspectPropagatesListExecAndParseFailures(t *testing.T) {
	t.Run("client list", func(t *testing.T) {
		client := newDatabaseClient(fake.NewClientBuilder().WithScheme(runtime.NewScheme()).Build(), &scriptedExecutor{})
		if _, err := client.Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"}); err == nil {
			t.Fatal("Inspect() succeeded without a core/v1 Pod scheme")
		}
	})

	t.Run("exec failure", func(t *testing.T) {
		pod := helperPod("ovs-node-b", "node-b", map[string]string{"app": "ovs"}, true, "openvswitch", "/etc/ovn")
		sentinel := errors.New("exec failed")
		exec := &scriptedExecutor{handle: func(execCall) (string, string, error) {
			return "", "permission denied", sentinel
		}}
		_, err := newDatabaseClient(inspectClient(t, pod), exec).Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"})
		if !errors.Is(err, sentinel) {
			t.Fatalf("Inspect() error = %v, want wrapped exec failure", err)
		}
	})

	outputs := []struct {
		name   string
		output string
	}{
		{name: "missing idle", output: "storage_id=fs:/etc/ovn\nclean=true\n"},
		{name: "invalid clean", output: "storage_id=fs:/etc/ovn\nclean=maybe\nidle=true\n"},
		{name: "empty storage id", output: "storage_id=\nclean=true\nidle=true\n"},
	}
	for _, tc := range outputs {
		t.Run(tc.name, func(t *testing.T) {
			pod := helperPod("ovs-node-b", "node-b", map[string]string{"app": "ovs"}, true, "openvswitch", "/etc/ovn")
			exec := &scriptedExecutor{handle: func(execCall) (string, string, error) {
				return tc.output, "", nil
			}}
			_, err := newDatabaseClient(inspectClient(t, pod), exec).Inspect(context.Background(), testNamespace, model.Binding{Node: "node-b"})
			if err == nil {
				t.Fatal("Inspect() accepted invalid inspection output")
			}
		})
	}
}

func TestInspectRejectsMissingNodeAndNamespace(t *testing.T) {
	client := newDatabaseClient(inspectClient(t), &scriptedExecutor{})
	if _, err := client.Inspect(context.Background(), "", model.Binding{Node: "node-b"}); err == nil || !strings.Contains(err.Error(), "namespace") {
		t.Fatalf("missing namespace error = %v", err)
	}
	if _, err := client.Inspect(context.Background(), testNamespace, model.Binding{}); err == nil || !strings.Contains(err.Error(), "Node name") {
		t.Fatalf("missing Node error = %v", err)
	}
}
