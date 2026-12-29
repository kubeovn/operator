package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func nbStatusFixture() string {
	return clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:[10.0.0.11]:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:[10.0.0.11]:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:[10.0.0.12]:6643", "last msg 10 ms ago next_index=42 match_index=41"),
			serverLine(testNBPeerTwo, "tcp:[10.0.0.13]:6643", "last msg 20 ms ago next_index=41 match_index=40"),
		},
	)
}

func sbStatusFixture() string {
	return clusterStatusText(
		"OVN_Southbound", testSBCID, testSBSID, "tcp:[10.0.0.11]:6644",
		"cluster member", "follower", shortID(testSBPeerOne),
		[]string{
			serverLine(testSBPeerOne, "tcp:[10.0.0.12]:6644", "last msg 5 ms ago next_index=42 match_index=41"),
			serverLine(testSBSID, "tcp:[10.0.0.11]:6644", "(self) last msg 10 ms ago next_index=42 match_index=41"),
			serverLine(testSBPeerTwo, "tcp:[10.0.0.13]:6644", "last msg 20 ms ago next_index=41 match_index=40"),
		},
	)
}

func successfulObserveExecutor(t *testing.T) *scriptedExecutor {
	t.Helper()
	return &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		switch call.command[0] {
		case "ovn-appctl":
			return observeAppctlOutput(call)
		case "/bin/sh":
			return "storage_id=fs-uuid:/etc/origin/ovn\nclean=true\nidle=true\n", "", nil
		case "ovn-nbctl", "ovn-sbctl":
			return "_uuid : 00000000-0000-0000-0000-000000000000\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command %v", call.command)
		}
	}}
}

func observeAppctlOutput(call execCall) (string, string, error) {
	action := commandAction(call.command)
	database := call.command[4]
	switch action {
	case "cluster/status":
		if database == nbDatabaseName {
			return nbStatusFixture(), "", nil
		}
		if database == sbDatabaseName {
			return sbStatusFixture(), "", nil
		}
	case "ovsdb-server/get-db-storage-status":
		return "status: ok\n", "", nil
	}
	return "", "", fmt.Errorf("unexpected ovn-appctl command %v", call.command)
}

func TestObserveReportsDatabaseStorageAndServiceClients(t *testing.T) {
	pod := centralPod("ovn-central1", corev1.EnvVar{Name: "OVN_STORAGE_ID", Value: "fs-uuid:/etc/origin/ovn"})
	exec := successfulObserveExecutor(t)
	client := newDatabaseClient(nil, exec)

	observation, err := client.Observe(context.Background(), pod, "10.96.0.11")
	if err != nil {
		t.Fatalf("Observe() error = %v", err)
	}
	if observation.NB.CID != testNBCID || observation.NB.SID != testNBSID || observation.NB.Role != "Leader" || observation.NB.Index != 42 {
		t.Fatalf("Northbound observation = %#v", observation.NB)
	}
	if observation.SB.CID != testSBCID || observation.SB.SID != testSBSID || observation.SB.Role != "Follower" || observation.SB.Index != 42 {
		t.Fatalf("Southbound observation = %#v", observation.SB)
	}
	if !observation.NB.Connected || !observation.NB.CaughtUp || !observation.SB.Connected || !observation.SB.CaughtUp {
		t.Fatalf("database health flags = NB:%#v SB:%#v", observation.NB, observation.SB)
	}
	if observation.StorageID != "fs-uuid:/etc/origin/ovn" || observation.PodUID != pod.UID {
		t.Fatalf("storage/pod identity = %q/%q", observation.StorageID, observation.PodUID)
	}
	if !observation.Clients || !observation.Synced || !observation.Ready {
		t.Fatalf("client/sync/ready = %t/%t/%t", observation.Clients, observation.Synced, observation.Ready)
	}
	if observation.NB.Members[testNBSID] != "10.0.0.11" || observation.NB.Members[shortID(testNBPeerOne)] != "10.0.0.12" {
		t.Fatalf("Northbound members = %#v", observation.NB.Members)
	}

	var nbctl, sbctl []string
	appctl := map[string][]string{}
	for _, call := range exec.calls {
		if call.command[0] == "ovn-appctl" {
			appctl[commandAction(call.command)+":"+call.command[4]] = call.command
		}
		if call.command[0] == "/bin/sh" {
			if !slices.Equal(call.command[4:], []string{centralStorageMountPath, "/etc/origin/ovn", ""}) {
				t.Fatalf("storage inspection arguments = %v", call.command)
			}
		}
		if call.command[0] == "ovn-nbctl" {
			nbctl = call.command
		}
		if call.command[0] == "ovn-sbctl" {
			sbctl = call.command
		}
		if slices.Contains(call.command, "cluster/kick") || slices.Contains(call.command, "set") {
			t.Fatalf("observation executed a write command: %v", call.command)
		}
	}
	if want := []string{"ovn-nbctl", "--no-leader-only", "--db=tcp:[10.96.0.11]:6641", "--timeout=5", "list", "NB_Global"}; !slices.Equal(nbctl, want) {
		t.Fatalf("ovn-nbctl command = %v, want %v", nbctl, want)
	}
	if want := []string{"ovn-sbctl", "--no-leader-only", "--db=tcp:[10.96.0.11]:6642", "--timeout=5", "list", "SB_Global"}; !slices.Equal(sbctl, want) {
		t.Fatalf("ovn-sbctl command = %v, want %v", sbctl, want)
	}
	wantAppctl := map[string][]string{
		"cluster/status:" + nbDatabaseName:                     {"ovn-appctl", "-t", nbCtl, "cluster/status", nbDatabaseName},
		"cluster/status:" + sbDatabaseName:                     {"ovn-appctl", "-t", sbCtl, "cluster/status", sbDatabaseName},
		"ovsdb-server/get-db-storage-status:" + nbDatabaseName: {"ovn-appctl", "-t", nbCtl, "ovsdb-server/get-db-storage-status", nbDatabaseName},
		"ovsdb-server/get-db-storage-status:" + sbDatabaseName: {"ovn-appctl", "-t", sbCtl, "ovsdb-server/get-db-storage-status", sbDatabaseName},
	}
	foreach := func(key string, want []string) {
		if got := appctl[key]; !slices.Equal(got, want) {
			t.Fatalf("ovn-appctl %s command = %v, want %v", key, got, want)
		}
	}
	for key, want := range wantAppctl {
		foreach(key, want)
	}
}

func TestObserveSingleAddressUsesServerModel(t *testing.T) {
	for _, tc := range []struct {
		name, model, sbModel             string
		wantError, noClient, extraMember bool
	}{
		{name: "standalone", model: "standalone"},
		{name: "unreachable service", model: "standalone", noClient: true},
		{name: "existing Raft", model: "clustered"},
		{name: "survivor of a larger group", model: "clustered", extraMember: true, wantError: true},
		{name: "missing model", wantError: true},
		{name: "unknown model", model: "unknown", wantError: true},
		{name: "mixed models", model: "standalone", sbModel: "clustered", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := centralPod("ovn-central1", corev1.EnvVar{Name: "NODE_IPS", Value: "10.0.0.11"})
			exec := successfulObserveExecutor(t)
			base := exec.handle
			var models []string
			exec.handle = func(call execCall) (string, string, error) {
				if call.command[0] == "ovsdb-client" {
					name, value := nbDatabaseName, tc.model
					if call.command[3] == "unix:/var/run/ovn/ovnsb_db.sock" {
						name = sbDatabaseName
						if tc.sbModel != "" {
							value = tc.sbModel
						}
					} else if call.command[3] != "unix:/var/run/ovn/ovnnb_db.sock" {
						t.Fatalf("unexpected socket: %v", call.command)
					}
					if call.command[2] != "query" || !strings.Contains(call.command[4], `"_Server"`) ||
						!strings.Contains(call.command[4], `"op":"select"`) || !strings.Contains(call.command[4], name) {
						t.Fatalf("unexpected model query: %v", call.command)
					}
					models = append(models, name)
					if value == "" {
						return `[{"rows":[]}]`, "", nil
					}
					return fmt.Sprintf(`[{"rows":[{"model":%q}]}]`, value), "", nil
				}
				if commandAction(call.command) == "cluster/status" {
					if tc.model != "clustered" {
						t.Fatal("queried Raft without confirming clustered servers")
					}
					if tc.extraMember {
						return base(call)
					}
					name, cid, sid, addr := nbDatabaseName, testNBCID, testNBSID, "tcp:[10.0.0.11]:6643"
					if call.command[4] == sbDatabaseName {
						name, cid, sid, addr = sbDatabaseName, testSBCID, testSBSID, "tcp:[10.0.0.11]:6644"
					}
					return clusterStatusText(name, cid, sid, addr, "cluster member", "leader", "self",
						[]string{serverLine(sid, addr, "(self) next_index=42 match_index=41")}), "", nil
				}
				if tc.noClient && call.command[0] == "ovn-sbctl" {
					return "", "", errors.New("connection refused")
				}
				return base(call)
			}
			o, err := newDatabaseClient(nil, exec).Observe(t.Context(), pod, "10.96.0.11")
			if tc.wantError {
				if err == nil {
					t.Fatalf("accepted unexpected storage or membership: %+v", o)
				}
				return
			}
			if !slices.Equal(models, []string{nbDatabaseName, sbDatabaseName}) {
				t.Fatalf("expected both server models to be queried, got %v", models)
			}
			if err != nil || !o.Ready || o.Standalone != (tc.model == "standalone") || o.Clients == tc.noClient || o.Synced == tc.noClient {
				t.Fatalf("observation = %+v, err = %v", o, err)
			}
			if o.Standalone {
				if o.NB.CID != "" || o.NB.SID != "" || o.SB.CID != "" || o.SB.SID != "" || o.NB.Role != "" || o.SB.Role != "" {
					t.Fatalf("standalone reported Raft identities: %+v", o)
				}
			} else if o.NB.CID != testNBCID || o.NB.SID != testNBSID || o.SB.CID != testSBCID || o.SB.SID != testSBSID {
				t.Fatalf("lost Raft identities: %+v", o)
			}
		})
	}
}

func TestStorageStatusAcceptsOnlyOVSDBOK(t *testing.T) {
	cases := map[string]bool{
		"status: ok\n":        true,
		"  status: OK\r\n":    true,
		"status: ok\nextra\n": false,
		"status: error\n":     false,
		"status: okay\n":      false,
		"":                    false,
	}
	for output, want := range cases {
		exec := &scriptedExecutor{handle: func(execCall) (string, string, error) {
			return output, "", nil
		}}
		got, err := newDatabaseClient(nil, exec).storageHealthy(context.Background(), centralPod("ovn-central1"), "ovn-central", "nb")
		if err != nil {
			t.Fatalf("storageHealthy(%q) error = %v", output, err)
		}
		if got != want {
			t.Fatalf("storageHealthy(%q) = %t, want %t", output, got, want)
		}
	}
}

func TestObserveUsesSSLAndIPv6MemberServiceEndpoint(t *testing.T) {
	pod := centralPod("ovn-central1", corev1.EnvVar{Name: "ENABLE_SSL", Value: "true"})
	exec := successfulObserveExecutor(t)
	client := newDatabaseClient(nil, exec)

	observation, err := client.Observe(context.Background(), pod, "2001:db8::11")
	if err != nil {
		t.Fatalf("Observe() error = %v", err)
	}
	if !observation.Clients {
		t.Fatal("TLS client connection was not observed")
	}
	var nbctl, sbctl []string
	for _, call := range exec.calls {
		if call.command[0] == "ovn-nbctl" {
			nbctl = call.command
		}
		if call.command[0] == "ovn-sbctl" {
			sbctl = call.command
		}
	}
	wantNB := []string{
		"ovn-nbctl",
		"--no-leader-only",
		"--private-key=/var/run/tls/key",
		"--certificate=/var/run/tls/cert",
		"--ca-cert=/var/run/tls/cacert",
		"--db=ssl:[2001:db8::11]:6641",
		"--timeout=5",
		"list",
		"NB_Global",
	}
	if !slices.Equal(nbctl, wantNB) {
		t.Fatalf("TLS ovn-nbctl command = %v, want %v", nbctl, wantNB)
	}
	wantSB := []string{
		"ovn-sbctl",
		"--no-leader-only",
		"--private-key=/var/run/tls/key",
		"--certificate=/var/run/tls/cert",
		"--ca-cert=/var/run/tls/cacert",
		"--db=ssl:[2001:db8::11]:6642",
		"--timeout=5",
		"list",
		"SB_Global",
	}
	if !slices.Equal(sbctl, wantSB) {
		t.Fatalf("TLS ovn-sbctl command = %v, want %v", sbctl, wantSB)
	}
}

func TestObserveRejectsInvalidPodAndStorageIdentity(t *testing.T) {
	client := newDatabaseClient(nil, successfulObserveExecutor(t))
	if _, err := client.Observe(context.Background(), nil, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "missing Central Pod") {
		t.Fatalf("nil Pod error = %v", err)
	}
	pending := centralPod("ovn-central1")
	pending.Status.Phase = corev1.PodPending
	if _, err := client.Observe(context.Background(), pending, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "not running") {
		t.Fatalf("pending Pod error = %v", err)
	}
	withoutContainer := centralPod("ovn-central1")
	withoutContainer.Spec.Containers = nil
	if _, err := client.Observe(context.Background(), withoutContainer, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "no executable container") {
		t.Fatalf("empty Pod error = %v", err)
	}

	mismatch := centralPod("ovn-central1", corev1.EnvVar{Name: "OVN_STORAGE_ID", Value: "another-disk:/etc/origin/ovn"})
	if _, err := client.Observe(context.Background(), mismatch, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "does not match mounted storage") {
		t.Fatalf("storage mismatch error = %v", err)
	}
	withoutMount := centralPod("ovn-central1")
	withoutMount.Spec.Containers[0].VolumeMounts = nil
	if _, err := client.Observe(context.Background(), withoutMount, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "does not mount Central storage") {
		t.Fatalf("missing mount error = %v", err)
	}
	withoutHostPath := centralPod("ovn-central1")
	withoutHostPath.Spec.Volumes[0].HostPath = nil
	if _, err := client.Observe(context.Background(), withoutHostPath, "10.96.0.11"); err == nil || !strings.Contains(err.Error(), "not backed by a HostPath volume") {
		t.Fatalf("non-HostPath mount error = %v", err)
	}
}

func TestObservePropagatesCommandAndParseFailures(t *testing.T) {
	sentinel := errors.New("exec failed")
	cases := []struct {
		name    string
		handle  func(call execCall) (string, string, error)
		wantErr bool
	}{
		{
			name: "nb cluster status command",
			handle: func(call execCall) (string, string, error) {
				if commandAction(call.command) == "cluster/status" && call.command[4] == nbDatabaseName {
					return "", "status unavailable", sentinel
				}
				return successfulObserveExecutor(t).handle(call)
			},
			wantErr: true,
		},
		{
			name: "nb storage status command",
			handle: func(call execCall) (string, string, error) {
				if commandAction(call.command) == "ovsdb-server/get-db-storage-status" && call.command[4] == nbDatabaseName {
					return "", "", sentinel
				}
				return successfulObserveExecutor(t).handle(call)
			},
			wantErr: true,
		},
		{
			name: "incomplete storage inspection",
			handle: func(call execCall) (string, string, error) {
				if call.command[0] == "/bin/sh" {
					return "storage_id=fs-uuid:/etc/ovn\nclean=true\n", "", nil
				}
				return successfulObserveExecutor(t).handle(call)
			},
			wantErr: true,
		},
		{
			name: "storage inspection command",
			handle: func(call execCall) (string, string, error) {
				if call.command[0] == "/bin/sh" {
					return "", "inspection failed", sentinel
				}
				return successfulObserveExecutor(t).handle(call)
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := newDatabaseClient(nil, &scriptedExecutor{handle: tc.handle})
			_, err := client.Observe(context.Background(), centralPod("ovn-central1"), "10.96.0.11")
			if (err != nil) != tc.wantErr {
				t.Fatalf("Observe() error = %v, wantErr=%t", err, tc.wantErr)
			}
			if tc.wantErr && !errors.Is(err, sentinel) && !strings.Contains(err.Error(), "parse") && !strings.Contains(err.Error(), "incomplete") {
				t.Fatalf("error %v does not preserve the cause", err)
			}
		})
	}
}

func TestObserveRetainsStateWhenStorageOrClientChecksFail(t *testing.T) {
	t.Run("storage error", func(t *testing.T) {
		base := successfulObserveExecutor(t)
		exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
			if commandAction(call.command) == "ovsdb-server/get-db-storage-status" && call.command[4] == nbDatabaseName {
				return "status: error\n", "", nil
			}
			return base.handle(call)
		}}
		observation, err := newDatabaseClient(nil, exec).Observe(context.Background(), centralPod("ovn-central1"), "10.96.0.11")
		if err != nil {
			t.Fatalf("Observe() error = %v", err)
		}
		if observation.NB.CaughtUp || observation.Ready || observation.Synced || !observation.Clients {
			t.Fatalf("unexpected observation after storage fault: %#v", observation)
		}
	})

	t.Run("member service clients unavailable", func(t *testing.T) {
		base := successfulObserveExecutor(t)
		exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
			if call.command[0] == "ovn-nbctl" || call.command[0] == "ovn-sbctl" {
				return "", "", errors.New("connection refused")
			}
			return base.handle(call)
		}}
		observation, err := newDatabaseClient(nil, exec).Observe(context.Background(), centralPod("ovn-central1"), "10.96.0.11")
		if err != nil {
			t.Fatalf("Observe() error = %v", err)
		}
		if observation.Clients || observation.Synced || !observation.Ready {
			t.Fatalf("unexpected observation after client failure: %#v", observation)
		}
	})

	t.Run("invalid service IP", func(t *testing.T) {
		exec := successfulObserveExecutor(t)
		observation, err := newDatabaseClient(nil, exec).Observe(context.Background(), centralPod("ovn-central1"), "not-an-ip")
		if err != nil {
			t.Fatalf("Observe() error = %v", err)
		}
		if observation.Clients {
			t.Fatal("client check succeeded for an invalid service IP")
		}
		for _, call := range exec.calls {
			if call.command[0] == "ovn-nbctl" || call.command[0] == "ovn-sbctl" {
				t.Fatalf("client command executed for an invalid service IP: %v", call.command)
			}
		}
	})
}

func TestRemoveKicksVerifiedFollowerAndConfirmsAbsence(t *testing.T) {
	before := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:10.0.0.12:6643", "last msg 10 ms ago next_index=42 match_index=41"),
			serverLine(testNBPeerTwo, "tcp:10.0.0.13:6643", "last msg 15 ms ago next_index=42 match_index=41"),
		},
	)
	after := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:10.0.0.12:6643", "last msg 10 ms ago next_index=42 match_index=41"),
		},
	)
	kicked := false
	var kicks []execCall
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		switch commandAction(call.command) {
		case "cluster/status":
			if kicked {
				return after, "", nil
			}
			return before, "", nil
		case "cluster/kick":
			kicked = true
			kicks = append(kicks, call)
			return "", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command %v", call.command)
		}
	}}
	client := newDatabaseClient(nil, exec)
	leader := centralPod("ovn-central1")
	if err := client.Remove(context.Background(), leader, "nb", testNBCID, testNBPeerTwo); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	wantKick := []string{"ovn-appctl", "-t", nbCtl, "cluster/kick", nbDatabaseName, testNBPeerTwo}
	if len(kicks) != 1 || !slices.Equal(kicks[0].command, wantKick) {
		t.Fatalf("kick calls = %#v, want %v", kicks, wantKick)
	}
	if kicks[0].container != "ovn-central" || kicks[0].pod.Name != leader.Name {
		t.Fatalf("kick executed on wrong Pod/container: %#v", kicks[0])
	}
}

func TestRemoveIsIdempotentWhenTargetIsAlreadyAbsent(t *testing.T) {
	status := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:10.0.0.12:6643", "last msg 10 ms ago next_index=42 match_index=41"),
		},
	)
	exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
		if commandAction(call.command) == "cluster/status" {
			return status, "", nil
		}
		return "", "", fmt.Errorf("unexpected command %v", call.command)
	}}
	err := newDatabaseClient(nil, exec).Remove(context.Background(), centralPod("ovn-central1"), "nb", testNBCID, testNBPeerTwo)
	if err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	if len(exec.calls) != 1 {
		t.Fatalf("exec calls = %d, want one status read", len(exec.calls))
	}
}

func TestRemoveRejectsUnsafeMembershipBeforeKick(t *testing.T) {
	baseServers := []string{
		serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
		serverLine(testNBPeerOne, "tcp:10.0.0.12:6643", "last msg 10 ms ago next_index=42 match_index=41"),
		serverLine(testNBPeerTwo, "tcp:10.0.0.13:6643", "last msg 15 ms ago next_index=42 match_index=41"),
	}
	healthy := clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643",
		"cluster member", "leader", "self", baseServers)
	cases := []struct {
		name     string
		database string
		cid      string
		sid      string
		status   string
		wantErr  string
	}{
		{name: "invalid database", database: "ic", cid: testNBCID, sid: testNBPeerTwo, status: healthy, wantErr: "invalid database"},
		{name: "short CID", database: "nb", cid: "1111", sid: testNBPeerTwo, status: healthy, wantErr: "full UUIDs"},
		{name: "short SID", database: "nb", cid: testNBCID, sid: "4444", status: healthy, wantErr: "full UUIDs"},
		{name: "CID mismatch", database: "nb", cid: "99999999-9999-4999-8999-999999999999", sid: testNBPeerTwo, status: healthy, wantErr: "cluster ID mismatch"},
		{
			name: "follower is not leader", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status:  clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643", "cluster member", "follower", shortID(testNBPeerOne), baseServers),
			wantErr: "not the active Raft leader",
		},
		{
			name: "status is not cluster member", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status:  clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643", "joining", "leader", "self", baseServers),
			wantErr: "is not a cluster member",
		},
		{name: "leader itself", database: "nb", cid: testNBCID, sid: testNBSID, status: healthy, wantErr: "leader SID"},
		{
			name: "reconfiguration in progress", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status:  strings.Replace(healthy, "Servers:", "Removing server 4444 (4444 at tcp:10.0.0.13:6643)\nServers:", 1),
			wantErr: "reconfiguration is already in progress",
		},
		{
			name: "only two voters", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status: clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643", "cluster member", "leader", "self", []string{
				serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
				serverLine(testNBPeerTwo, "tcp:10.0.0.13:6643", "last msg 15 ms ago next_index=42 match_index=41"),
			}),
			wantErr: "removal requires a three-voter group",
		},
		{
			name: "unexpected voter count", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status: clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643", "cluster member", "leader", "self", append(slices.Clone(baseServers),
				serverLine("99999999-9999-4999-8999-999999999999", "tcp:10.0.0.14:6643", "last msg 15 ms ago next_index=42 match_index=41"))),
			wantErr: "removal requires a three-voter group",
		},
		{
			name: "remaining voters lack quorum", database: "nb", cid: testNBCID, sid: testNBPeerTwo,
			status: clusterStatusText("OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.11:6643", "cluster member", "leader", "self", []string{
				serverLine(testNBSID, "tcp:10.0.0.11:6643", "(self) next_index=42 match_index=41"),
				serverLine(testNBPeerOne, "tcp:10.0.0.12:6643", "last msg 120000 ms ago next_index=0 match_index=0"),
				serverLine(testNBPeerTwo, "tcp:10.0.0.13:6643", "last msg 15 ms ago next_index=42 match_index=41"),
			}),
			wantErr: "cannot commit",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
				if commandAction(call.command) == "cluster/status" {
					return tc.status, "", nil
				}
				return "", "", fmt.Errorf("unexpected command %v", call.command)
			}}
			err := newDatabaseClient(nil, exec).Remove(context.Background(), centralPod("ovn-central1"), tc.database, tc.cid, tc.sid)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Remove() error = %v, want substring %q", err, tc.wantErr)
			}
			for _, call := range exec.calls {
				if commandAction(call.command) == "cluster/kick" {
					t.Fatalf("unsafe removal executed kick: %v", call.command)
				}
			}
		})
	}
}

func TestRemoveReportsKickAndVerificationFailures(t *testing.T) {
	before := healthyThreeMemberStatus("OVN_Northbound", testNBCID, testNBSID,
		"tcp:10.0.0.11:6643", "tcp:10.0.0.12:6643", "tcp:10.0.0.13:6643")
	t.Run("kick error", func(t *testing.T) {
		sentinel := errors.New("kick failed")
		exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
			if commandAction(call.command) == "cluster/status" {
				return before, "", nil
			}
			if commandAction(call.command) == "cluster/kick" {
				return "", "leader unavailable", sentinel
			}
			return "", "", fmt.Errorf("unexpected command %v", call.command)
		}}
		err := newDatabaseClient(nil, exec).Remove(context.Background(), centralPod("ovn-central1"), "nb", testNBCID, testNBPeerTwo)
		if !errors.Is(err, sentinel) {
			t.Fatalf("Remove() error = %v, want wrapped sentinel", err)
		}
	})
	t.Run("member still present after kick", func(t *testing.T) {
		kicks := 0
		statusReads := 0
		exec := &scriptedExecutor{handle: func(call execCall) (string, string, error) {
			switch commandAction(call.command) {
			case "cluster/status":
				statusReads++
				return before, "", nil
			case "cluster/kick":
				kicks++
				return "", "", nil
			default:
				return "", "", fmt.Errorf("unexpected command %v", call.command)
			}
		}}
		err := newDatabaseClient(nil, exec).Remove(context.Background(), centralPod("ovn-central1"), "nb", testNBCID, testNBPeerTwo)
		if err == nil || !strings.Contains(err.Error(), "still present") {
			t.Fatalf("Remove() error = %v, want still-present verification failure", err)
		}
		if kicks != 1 || statusReads != 2 {
			t.Fatalf("kicks=%d statusReads=%d, want 1/2", kicks, statusReads)
		}
	})
}
