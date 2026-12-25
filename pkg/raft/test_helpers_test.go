package raft

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	testNBCID      = "11111111-1111-4111-8111-111111111111"
	testNBSID      = "22222222-2222-4222-8222-222222222222"
	testNBPeerOne  = "33333333-3333-4333-8333-333333333333"
	testNBPeerTwo  = "44444444-4444-4444-8444-444444444444"
	testSBCID      = "55555555-5555-4555-8555-555555555555"
	testSBSID      = "66666666-6666-4666-8666-666666666666"
	testSBPeerOne  = "77777777-7777-4777-8777-777777777777"
	testSBPeerTwo  = "88888888-8888-4888-8888-888888888888"
	testNamespace  = "kube-system"
	testPodUID     = "pod-uid-a"
	testNodeOneUID = "node-uid-a"
)

func shortID(id string) string { return id[:4] }

func serverLine(id, address, rest string) string {
	return fmt.Sprintf("%s (%s at %s) %s", shortID(id), shortID(id), address, rest)
}

func clusterStatusText(name, cid, sid, address, status, role, leader string, servers []string) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "Name: %s\n", name)
	fmt.Fprintf(&builder, "Cluster ID: %s (%s)\n", shortID(cid), cid)
	fmt.Fprintf(&builder, "Server ID: %s (%s)\n", shortID(sid), sid)
	fmt.Fprintf(&builder, "Address: %s\n", address)
	fmt.Fprintf(&builder, "Status: %s\n", status)
	fmt.Fprintf(&builder, "Role: %s\n", role)
	fmt.Fprintf(&builder, "Leader: %s\n", leader)
	builder.WriteString("Log: [2, 42]\n")
	builder.WriteString("Entries not yet committed: 0\n")
	builder.WriteString("Entries not yet applied: 0\n")
	builder.WriteString("Servers:\n")
	for _, server := range servers {
		fmt.Fprintf(&builder, "    %s\n", server)
	}
	return builder.String()
}

func healthyThreeMemberStatus(name, cid, sid, selfAddress, peerOneAddress, peerTwoAddress string) string {
	return clusterStatusText(name, cid, sid, selfAddress, "cluster member", "leader", "self", []string{
		serverLine(sid, selfAddress, "(self) next_index=42 match_index=41"),
		serverLine(testNBPeerOne, peerOneAddress, "last msg 15 ms ago next_index=41 match_index=40"),
		serverLine(testNBPeerTwo, peerTwoAddress, "last msg 25 ms ago next_index=40 match_index=39"),
	})
}

func centralPod(name string, env ...corev1.EnvVar) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name, UID: testPodUID},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name: "ovn-central",
				Env:  env,
				VolumeMounts: []corev1.VolumeMount{{
					Name: "ovn-data", MountPath: centralStorageMountPath,
				}},
			}},
			Volumes: []corev1.Volume{{
				Name: "ovn-data",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
					Path: "/etc/origin/ovn",
				}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.11"},
	}
}

type execCall struct {
	pod       *corev1.Pod
	container string
	command   []string
}

type scriptedExecutor struct {
	calls  []execCall
	handle func(call execCall) (string, string, error)
}

func (e *scriptedExecutor) exec(_ context.Context, pod *corev1.Pod, container string, command ...string) (string, string, error) {
	call := execCall{pod: pod, container: container, command: slices.Clone(command)}
	e.calls = append(e.calls, call)
	if e.handle == nil {
		return "", "", fmt.Errorf("unexpected exec %v", command)
	}
	return e.handle(call)
}

func commandAction(command []string) string {
	if len(command) > 3 {
		return command[3]
	}
	return ""
}
