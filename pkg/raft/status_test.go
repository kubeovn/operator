package raft

import (
	"strings"
	"testing"
	"time"
)

func TestParseClusterStatusThreeMembersAndDatabaseProjection(t *testing.T) {
	address := "tcp:[172.18.0.2]:6643"
	output := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, address,
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, address, "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:[172.18.0.3]:6643", "last msg 20 ms ago next_index=42 match_index=41"),
			serverLine(testNBPeerTwo, "tcp:[172.18.0.4]:6643", "last msg 35 ms ago next_index=41 match_index=40"),
		},
	)

	status, err := parseClusterStatus(output)
	if err != nil {
		t.Fatalf("parseClusterStatus() error = %v", err)
	}
	if status.clusterID != testNBCID || status.serverID != testNBSID {
		t.Fatalf("identities = %s/%s, want %s/%s", status.clusterID, status.serverID, testNBCID, testNBSID)
	}
	if status.address != "172.18.0.2" {
		t.Fatalf("address = %q", status.address)
	}
	if len(status.servers) != 3 {
		t.Fatalf("servers = %d, want 3", len(status.servers))
	}
	if !status.servers[0].self || status.servers[1].address != "172.18.0.3" || status.servers[2].address != "172.18.0.4" {
		t.Fatalf("unexpected servers: %#v", status.servers)
	}
	if !status.connected() || !status.caughtUp(true) {
		t.Fatalf("connected/caughtUp = %t/%t", status.connected(), status.caughtUp(true))
	}
	quorum, fresh := status.hasQuorumAfterRemoval(testNBPeerOne, 30*time.Second)
	if !quorum || fresh != 2 {
		t.Fatalf("hasQuorumAfterRemoval() = %t/%d, want true/2", quorum, fresh)
	}

	db := databaseFromStatus(status, true)
	if db.CID != testNBCID || db.SID != testNBSID || db.Role != "Leader" || db.Index != 42 {
		t.Fatalf("database projection = %#v", db)
	}
	if !db.Connected || !db.CaughtUp {
		t.Fatalf("database connected/caughtUp = %t/%t", db.Connected, db.CaughtUp)
	}
	if len(db.Members) != 3 || db.Members[testNBSID] != "172.18.0.2" || db.Members[shortID(testNBPeerOne)] != "172.18.0.3" {
		t.Fatalf("members = %#v", db.Members)
	}
	if _, duplicate := db.Members[shortID(testNBSID)]; duplicate {
		t.Fatalf("members contain a duplicate short self ID: %#v", db.Members)
	}
}

func TestParseClusterStatusPrefersFullMemberID(t *testing.T) {
	fullPeer := "abcd1234-1234-4234-8234-123456789abc"
	output := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.1:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.1:6643", "(self) next_index=42 match_index=41"),
			"abcd (abcd1234-1234-4234-8234-123456789abc at tcp:10.0.0.2:6643) last msg 15 ms ago",
			serverLine(testNBPeerTwo, "tcp:10.0.0.3:6643", "last msg 15 ms ago"),
		},
	)
	status, err := parseClusterStatus(output)
	if err != nil {
		t.Fatalf("parseClusterStatus() error = %v", err)
	}
	if status.servers[1].id != fullPeer {
		t.Fatalf("server ID = %q, want full ID %q", status.servers[1].id, fullPeer)
	}
	if _, found, err := status.findServer(fullPeer); err != nil || !found {
		t.Fatalf("findServer(full peer) = found:%t err:%v", found, err)
	}
}

func TestParseClusterStatusIPv6AndShortServerMatching(t *testing.T) {
	status, err := parseClusterStatus(clusterStatusText(
		"OVN_Southbound", testSBCID, testSBSID, "ssl:[2001:db8::1]:6644",
		"cluster member", "follower", shortID(testSBSID),
		[]string{
			serverLine(testSBSID, "ssl:[2001:db8::1]:6644", "(self) last msg 10 ms ago next_index=42 match_index=41"),
			serverLine(testSBPeerOne, "ssl:[2001:db8::2]:6644", "last msg 15 ms ago next_index=42 match_index=41"),
			serverLine(testSBPeerTwo, "ssl:[2001:db8::3]:6644", "last msg 20 ms ago next_index=42 match_index=41"),
		},
	))
	if err != nil {
		t.Fatalf("parseClusterStatus() error = %v", err)
	}
	if status.address != "2001:db8::1" || status.servers[0].address != "2001:db8::1" ||
		status.servers[1].address != "2001:db8::2" || status.servers[2].address != "2001:db8::3" {
		t.Fatalf("IPv6 addresses were not normalized: %#v", status)
	}
	if !status.leaderIsSelf() {
		t.Fatal("short leader ID did not match local server")
	}
	target, found, err := status.findServer(testSBPeerOne)
	if err != nil || !found || target.address != "2001:db8::2" {
		t.Fatalf("findServer(full peer ID) = %#v found=%t err=%v", target, found, err)
	}
}

func TestCanonicalAddressAcceptsRaftEndpointForms(t *testing.T) {
	cases := map[string]string{
		"tcp:10.0.0.1:6643":            "10.0.0.1",
		"tcp:[10.0.0.1]:6643":          "10.0.0.1",
		"ssl:10.0.0.1:6643":            "10.0.0.1",
		"ssl:[2001:db8:0:0::1]:6643":   "2001:db8::1",
		"tcp:[2001:db8::1]:6643":       "2001:db8::1",
		"2001:db8::1":                  "2001:db8::1",
		"[2001:db8::1]":                "2001:db8::1",
		"tcp:[::ffff:192.0.2.10]:6643": "192.0.2.10",
	}
	for input, want := range cases {
		if got := canonicalAddress(input); got != want {
			t.Errorf("canonicalAddress(%q) = %q, want %q", input, got, want)
		}
	}
	for _, input := range []string{"", "unix:/var/run/ovn.sock", "not-an-address", "tcp:example.com:6643"} {
		if got := canonicalAddress(input); got != "" {
			t.Errorf("canonicalAddress(%q) = %q, want empty", input, got)
		}
	}
}

func TestParseClusterStatusRejectsUnsafeOrIncompleteState(t *testing.T) {
	base := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.1:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.1:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:10.0.0.2:6643", "last msg 15 ms ago next_index=42 match_index=41"),
			serverLine(testNBPeerTwo, "tcp:10.0.0.3:6643", "last msg 15 ms ago next_index=42 match_index=41"),
		},
	)

	cases := []struct {
		name      string
		output    string
		connected bool
		caughtUp  bool
	}{
		{name: "joining", output: strings.Replace(base, "Status: cluster member", "Status: joining", 1), connected: false, caughtUp: false},
		{name: "unknown leader", output: strings.Replace(base, "Leader: self", "Leader: unknown", 1), connected: false, caughtUp: false},
		{name: "missing log", output: strings.Replace(base, "Log: [2, 42]\n", "", 1), connected: true, caughtUp: false},
		{name: "uncommitted entries", output: strings.Replace(base, "Entries not yet committed: 0", "Entries not yet committed: 2", 1), connected: true, caughtUp: false},
		{name: "unapplied entries", output: strings.Replace(base, "Entries not yet applied: 0", "Entries not yet applied: 1", 1), connected: true, caughtUp: false},
		{name: "storage unhealthy", output: base, connected: true, caughtUp: false},
		{
			name:      "removing server marker",
			output:    strings.Replace(base, "Servers:", "Removing server 4444 (4444 at tcp:10.0.0.3:6643)\nServers:", 1),
			connected: true,
			caughtUp:  false,
		},
		{
			name:      "adding phase on member",
			output:    strings.Replace(base, "last msg 15 ms ago", "(adding: catchup) last msg 15 ms ago", 1),
			connected: true,
			caughtUp:  false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, err := parseClusterStatus(tc.output)
			if err != nil {
				t.Fatalf("parseClusterStatus() error = %v", err)
			}
			storageHealthy := tc.name != "storage unhealthy"
			if got := status.connected(); got != tc.connected {
				t.Fatalf("connected = %t, want %t", got, tc.connected)
			}
			if got := status.caughtUp(storageHealthy); got != tc.caughtUp {
				t.Fatalf("caughtUp = %t, want %t", got, tc.caughtUp)
			}
		})
	}

	invalid := []struct {
		name   string
		output string
	}{
		{name: "missing self", output: strings.Replace(base, "    "+serverLine(testNBSID, "tcp:10.0.0.1:6643", "(self) next_index=42 match_index=41")+"\n", "", 1)},
		{name: "short header CID", output: strings.Replace(base, "Cluster ID: 1111 ("+testNBCID+")", "Cluster ID: 1111", 1)},
		{name: "short header SID", output: strings.Replace(base, "Server ID: 2222 ("+testNBSID+")", "Server ID: 2222", 1)},
		{name: "invalid log", output: strings.Replace(base, "Log: [2, 42]", "Log: invalid", 1)},
		{name: "negative committed entries", output: strings.Replace(base, "Entries not yet committed: 0", "Entries not yet committed: -1", 1)},
		{name: "invalid address", output: strings.Replace(base, "Address: tcp:10.0.0.1:6643", "Address: tcp:not-an-ip:6643", 1)},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseClusterStatus(tc.output); err == nil {
				t.Fatal("parseClusterStatus() unexpectedly succeeded")
			}
		})
	}
}

func TestClusterStatusRejectsAmbiguousShortServerID(t *testing.T) {
	output := clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.1:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.1:6643", "(self) next_index=42 match_index=41"),
			"abcd (abcd at tcp:10.0.0.2:6643) last msg 10 ms ago",
			"abcd (abcd at tcp:10.0.0.3:6643) last msg 10 ms ago",
		},
	)
	if _, err := parseClusterStatus(output); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("parseClusterStatus() error = %v, want ambiguous-ID failure", err)
	}
	status := clusterStatus{servers: []serverInfo{
		{id: "abcd", address: "10.0.0.2"},
		{id: "abcd", address: "10.0.0.3"},
	}}
	if _, _, err := status.findServer("abcd0000-0000-4000-8000-000000000000"); err == nil {
		t.Fatal("findServer() accepted an ambiguous prefix")
	}
}

func TestHasQuorumAfterRemovalRequiresFreshRemainingMajority(t *testing.T) {
	status, err := parseClusterStatus(clusterStatusText(
		"OVN_Northbound", testNBCID, testNBSID, "tcp:10.0.0.1:6643",
		"cluster member", "leader", "self",
		[]string{
			serverLine(testNBSID, "tcp:10.0.0.1:6643", "(self) next_index=42 match_index=41"),
			serverLine(testNBPeerOne, "tcp:10.0.0.2:6643", "last msg 120000 ms ago next_index=0 match_index=0"),
			serverLine(testNBPeerTwo, "tcp:10.0.0.3:6643", "last msg 15 ms ago next_index=42 match_index=41"),
		},
	))
	if err != nil {
		t.Fatalf("parseClusterStatus() error = %v", err)
	}
	if quorum, fresh := status.hasQuorumAfterRemoval(testNBPeerTwo, 30*time.Second); quorum || fresh != 1 {
		t.Fatalf("removing healthy peer: quorum=%t fresh=%d, want false/1", quorum, fresh)
	}
	if quorum, fresh := status.hasQuorumAfterRemoval(testNBPeerOne, 30*time.Second); !quorum || fresh != 2 {
		t.Fatalf("removing stale peer: quorum=%t fresh=%d, want true/2", quorum, fresh)
	}
}
