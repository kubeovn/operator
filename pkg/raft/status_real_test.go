package raft

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type realLinuxStatusCase struct {
	file      string
	clusterID string
	serverID  string
	address   string
	leader    bool
	peers     map[string]string
}

func TestRealOVSDBLinuxStatusFixtures(t *testing.T) {
	cases := []realLinuxStatusCase{
		{
			file: "status-nb-0.txt", clusterID: "3f82a62a-547d-4963-8ebf-978e57c19653",
			serverID: "38ab8de0-5d73-4cae-ab2d-6483d76de608", address: "127.0.0.1", leader: true,
			peers: map[string]string{"03fc": "127.0.0.2", "a143": "127.0.0.3"},
		},
		{
			file: "status-nb-1.txt", clusterID: "3f82a62a-547d-4963-8ebf-978e57c19653",
			serverID: "03fc7bd1-1636-48d5-afa1-8d831cdca1dc", address: "127.0.0.2",
			peers: map[string]string{"38ab": "127.0.0.1", "a143": "127.0.0.3"},
		},
		{
			file: "status-nb-2.txt", clusterID: "3f82a62a-547d-4963-8ebf-978e57c19653",
			serverID: "a143cfb1-869f-429d-9f71-013aee998e3b", address: "127.0.0.3",
			peers: map[string]string{"03fc": "127.0.0.2", "38ab": "127.0.0.1"},
		},
		{
			file: "status-sb-0.txt", clusterID: "6d1f7ca1-e249-4efd-bb9e-47ee16033437",
			serverID: "65aa1ee3-63fa-40df-8117-50d104bb3000", address: "127.0.0.1", leader: true,
			peers: map[string]string{"5077": "127.0.0.3", "c8f1": "127.0.0.2"},
		},
		{
			file: "status-sb-1.txt", clusterID: "6d1f7ca1-e249-4efd-bb9e-47ee16033437",
			serverID: "c8f16e95-46b5-4307-88e0-8ade0dc3d061", address: "127.0.0.2",
			peers: map[string]string{"5077": "127.0.0.3", "65aa": "127.0.0.1"},
		},
		{
			file: "status-sb-2.txt", clusterID: "6d1f7ca1-e249-4efd-bb9e-47ee16033437",
			serverID: "50777ed1-1268-443b-afc8-5af890d51b11", address: "127.0.0.3",
			peers: map[string]string{"c8f1": "127.0.0.2", "65aa": "127.0.0.1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("testdata", tc.file))
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}
			status, err := parseClusterStatus(string(raw))
			if err != nil {
				t.Fatalf("parseClusterStatus() error = %v", err)
			}
			if status.clusterID != tc.clusterID || status.serverID != tc.serverID || status.address != tc.address {
				t.Fatalf("parsed identity = %s/%s/%s", status.clusterID, status.serverID, status.address)
			}
			if !status.connected() || !status.caughtUp(true) {
				t.Fatalf("connected/caughtUp = %t/%t", status.connected(), status.caughtUp(true))
			}
			if status.leaderIsSelf() != tc.leader {
				t.Fatalf("leaderIsSelf() = %t, want %t", status.leaderIsSelf(), tc.leader)
			}

			db := databaseFromStatus(status, true)
			if db.CID != tc.clusterID || db.SID != tc.serverID || len(db.Members) != 3 {
				t.Fatalf("database projection = %#v", db)
			}
			if db.Members[tc.serverID] != tc.address {
				t.Fatalf("local full SID mapping = %#v, want %s -> %s", db.Members, tc.serverID, tc.address)
			}
			if _, duplicate := db.Members[tc.serverID[:4]]; duplicate {
				t.Fatalf("database projection retained a short alias for local SID: %#v", db.Members)
			}
			for short, address := range tc.peers {
				if db.Members[short] != address {
					t.Fatalf("peer %s mapping = %q, want %q in %#v", short, db.Members[short], address, db.Members)
				}
			}
		})
	}
}

func TestRemoveRealLinuxStatusKicksFullVerifiedSID(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "status-nb-0.txt"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	const (
		clusterID = "3f82a62a-547d-4963-8ebf-978e57c19653"
		targetSID = "a143cfb1-869f-429d-9f71-013aee998e3b"
	)
	before := string(raw)
	after := removeStatusServer(before, "a143")
	if !strings.Contains(before, "a143 (a143 at") || strings.Contains(after, "a143 (a143 at") {
		t.Fatalf("failed to derive post-removal fixture:\n%s", after)
	}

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
			return "", "", &net.OpError{Op: "exec", Net: "unexpected", Err: os.ErrInvalid}
		}
	}}
	leader := centralPod("ovn-central1")
	if err := newDatabaseClient(nil, exec).Remove(context.Background(), leader, "nb", clusterID, targetSID); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	wantKick := []string{"ovn-appctl", "-t", nbCtl, "cluster/kick", nbDatabaseName, targetSID}
	if len(kicks) != 1 || !slices.Equal(kicks[0].command, wantKick) {
		t.Fatalf("kick calls = %#v, want %v", kicks, wantKick)
	}
}

func removeStatusServer(status, shortID string) string {
	lines := strings.Split(status, "\n")
	kept := make([]string, 0, len(lines)-1)
	for _, line := range lines {
		if strings.Contains(line, shortID+" ("+shortID+" at ") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}
