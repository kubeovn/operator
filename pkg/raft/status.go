package raft

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

var (
	serverLinePattern  = regexp.MustCompile(`^\s*([[:xdigit:]-]+)\s+\(\s*([[:xdigit:]-]+)\s+at\s+([^)]+)\)(.*)$`)
	logLinePattern     = regexp.MustCompile(`^\[\s*(-?\d+)\s*,\s*(-?\d+)\s*\]$`)
	lastMessagePattern = regexp.MustCompile(`last msg\s+([0-9]+)\s+ms ago`)
	matchIndexPattern  = regexp.MustCompile(`match_index=([0-9]+)`)
	reconfigDetail     = regexp.MustCompile(`\((?:adding:\s*)?(?:catchup|caught up|committing|remove|removing)\)`)
)

type serverInfo struct {
	id          string
	address     string
	self        bool
	lastMessage time.Duration
	hasLastMsg  bool
	matchIndex  int64
	hasMatch    bool
}

type clusterStatus struct {
	clusterID string
	serverID  string
	address   string
	status    string
	role      string
	leader    string

	logNext    int64
	hasLog     bool
	notCommit  int64
	hasCommit  bool
	notApplied int64
	hasApplied bool
	servers    []serverInfo
	reconfig   bool
	excerpt    string
}

func (s clusterStatus) connected() bool {
	role := strings.ToLower(s.role)
	if s.status != "cluster member" || (role != "leader" && role != "follower") {
		return false
	}
	return s.leader != "" && !strings.EqualFold(s.leader, "unknown")
}

func (s clusterStatus) caughtUp(storageHealthy bool) bool {
	if !storageHealthy || !s.connected() || s.reconfig {
		return false
	}
	if !s.hasLog || !s.hasCommit || !s.hasApplied {
		return false
	}
	return s.notCommit == 0 && s.notApplied == 0
}

func (s clusterStatus) leaderIsSelf() bool {
	if strings.EqualFold(s.leader, "self") {
		return true
	}
	return sameServerID(s.serverID, s.leader)
}

func (s clusterStatus) selfServer() (serverInfo, bool) {
	server, found, err := s.findServer(s.serverID)
	if err != nil || !found {
		return serverInfo{}, false
	}
	return server, true
}

func (s clusterStatus) findServer(fullID string) (serverInfo, bool, error) {
	var match serverInfo
	found := false
	for _, server := range s.servers {
		if !serverIDMatches(server.id, fullID) {
			continue
		}
		if found {
			return serverInfo{}, false, fmt.Errorf("server ID %s matches multiple Raft members", fullID)
		}
		match = server
		found = true
	}
	return match, found, nil
}

func (s clusterStatus) hasQuorumAfterRemoval(target string, freshness time.Duration) (bool, int) {
	remaining := make([]serverInfo, 0, len(s.servers))
	for _, server := range s.servers {
		if serverIDMatches(server.id, target) {
			continue
		}
		remaining = append(remaining, server)
	}
	if len(remaining) == 0 {
		return false, 0
	}
	quorum := len(remaining)/2 + 1
	fresh := 0
	for _, server := range remaining {
		if server.self || (server.hasLastMsg && server.lastMessage <= freshness) {
			fresh++
		}
	}
	return fresh >= quorum, remainingFreshCount(remaining, freshness)
}

func remainingFreshCount(servers []serverInfo, freshness time.Duration) int {
	fresh := 0
	for _, server := range servers {
		if server.self || (server.hasLastMsg && server.lastMessage <= freshness) {
			fresh++
		}
	}
	return fresh
}

func parseClusterStatus(output string) (clusterStatus, error) {
	var status clusterStatus
	status.excerpt = truncateExcerpt(output, 4000)
	for line := range strings.SplitSeq(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if processed, err := parseStatusHeader(trimmed, &status); err != nil {
			return clusterStatus{}, err
		} else if processed {
			continue
		}
		if match := serverLinePattern.FindStringSubmatch(line); match != nil {
			server, err := parseServer(match)
			if err != nil {
				return clusterStatus{}, err
			}
			status.servers = append(status.servers, server)
		}
		if strings.Contains(line, "Adding server ") || strings.Contains(line, "Removing server ") || reconfigDetail.MatchString(line) {
			status.reconfig = true
		}
	}
	if err := validateClusterStatus(&status); err != nil {
		return clusterStatus{}, err
	}
	status.clusterID = canonicalID(status.clusterID)
	status.serverID = canonicalID(status.serverID)
	if !isFullUUID(status.clusterID) {
		return clusterStatus{}, fmt.Errorf("parse cluster status: cluster ID %q is not a full UUID: %s", status.clusterID, status.excerpt)
	}
	if !isFullUUID(status.serverID) {
		return clusterStatus{}, fmt.Errorf("parse cluster status: server ID %q is not a full UUID: %s", status.serverID, status.excerpt)
	}
	status.address = canonicalAddress(status.address)
	if status.address == "" {
		return clusterStatus{}, fmt.Errorf("parse cluster status: invalid local address %q", status.excerpt)
	}
	for i := range status.servers {
		if status.servers[i].address == "" {
			return clusterStatus{}, fmt.Errorf("parse cluster status: invalid address for server %s: %s", status.servers[i].id, status.excerpt)
		}
	}
	return status, nil
}

func parseStatusHeader(line string, status *clusterStatus) (bool, error) {
	name, value, ok := strings.Cut(line, ":")
	if !ok {
		return false, nil
	}
	value = strings.TrimSpace(value)
	switch name {
	case "Cluster ID":
		status.clusterID = extractFullID(value)
	case "Server ID":
		status.serverID = extractFullID(value)
	case "Address":
		status.address = value
	case "Status":
		status.status = value
	case "Role":
		fields := strings.Fields(value)
		if len(fields) == 0 {
			return true, errors.New("parse cluster status with empty role")
		}
		status.role = strings.ToLower(fields[0])
	case "Leader":
		fields := strings.Fields(value)
		if len(fields) > 0 {
			status.leader = fields[0]
		}
	case "Log":
		match := logLinePattern.FindStringSubmatch(value)
		if match == nil {
			return true, fmt.Errorf("parse cluster status log %q", value)
		}
		next, err := strconv.ParseInt(match[2], 10, 64)
		if err != nil || next < 0 {
			return true, fmt.Errorf("parse cluster status log %q: %w", value, err)
		}
		status.logNext = next
		status.hasLog = true
	case "Entries not yet committed":
		value, err := parseNonNegative(value)
		if err != nil {
			return true, fmt.Errorf("parse committed entries: %w", err)
		}
		status.notCommit = value
		status.hasCommit = true
	case "Entries not yet applied":
		value, err := parseNonNegative(value)
		if err != nil {
			return true, fmt.Errorf("parse applied entries: %w", err)
		}
		status.notApplied = value
		status.hasApplied = true
	default:
		return false, nil
	}
	return true, nil
}

func parseServer(match []string) (serverInfo, error) {
	reported := canonicalID(match[1])
	identity := canonicalID(match[2])
	if reported == "" || identity == "" {
		return serverInfo{}, fmt.Errorf("parse Raft server with empty ID from %q", match[0])
	}
	id := reported
	switch {
	case identity == reported:
	case isFullUUID(identity) && serverIDMatches(reported, identity):
		id = identity
	case isFullUUID(reported) && serverIDMatches(identity, reported):
	default:
		return serverInfo{}, fmt.Errorf("parse Raft server with mismatched IDs %q and %q from %q", reported, identity, match[0])
	}
	server := serverInfo{
		id:      id,
		address: canonicalAddress(match[3]),
		self:    strings.Contains(match[4], "(self)"),
	}
	if last := lastMessagePattern.FindStringSubmatch(match[4]); last != nil {
		milliseconds, err := strconv.ParseInt(last[1], 10, 64)
		if err != nil {
			return serverInfo{}, fmt.Errorf("parse last message for %s: %w", server.id, err)
		}
		server.lastMessage = time.Duration(milliseconds) * time.Millisecond
		server.hasLastMsg = true
	}
	if index := matchIndexPattern.FindStringSubmatch(match[4]); index != nil {
		matchIndex, err := strconv.ParseInt(index[1], 10, 64)
		if err != nil {
			return serverInfo{}, fmt.Errorf("parse match index for %s: %w", server.id, err)
		}
		server.matchIndex = matchIndex
		server.hasMatch = true
	}
	return server, nil
}

func validateClusterStatus(status *clusterStatus) error {
	if status.clusterID == "" || status.serverID == "" || status.status == "" || status.role == "" || status.leader == "" || len(status.servers) == 0 {
		return fmt.Errorf("incomplete cluster status: cluster=%q server=%q status=%q role=%q leader=%q servers=%d: %s",
			status.clusterID, status.serverID, status.status, status.role, status.leader, len(status.servers), status.excerpt)
	}
	for i := range status.servers {
		for j := i + 1; j < len(status.servers); j++ {
			if serverIDsOverlap(status.servers[i].id, status.servers[j].id) {
				return fmt.Errorf("cluster status lists ambiguous server IDs %q and %q: %s",
					status.servers[i].id, status.servers[j].id, status.excerpt)
			}
		}
	}
	if _, found, err := status.findServer(status.serverID); err != nil {
		return fmt.Errorf("cluster status has ambiguous local server %s: %w: %s", status.serverID, err, status.excerpt)
	} else if !found {
		return fmt.Errorf("cluster status does not list local server %s: %s", status.serverID, status.excerpt)
	}
	return nil
}

func parseNonNegative(raw string) (int64, error) {
	value, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, err
	}
	if value < 0 {
		return 0, fmt.Errorf("value %d is negative", value)
	}
	return value, nil
}

func extractFullID(raw string) string {
	raw = strings.TrimSpace(raw)
	if open := strings.IndexByte(raw, '('); open >= 0 {
		if closeIndex := strings.IndexByte(raw[open+1:], ')'); closeIndex >= 0 {
			return strings.TrimSpace(raw[open+1 : open+1+closeIndex])
		}
	}
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func canonicalID(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func canonicalAddress(endpoint string) string {
	host := strings.TrimSpace(endpoint)
	if _, rest, ok := strings.Cut(host, ":"); ok && (strings.HasPrefix(host, "tcp:") || strings.HasPrefix(host, "ssl:") || strings.HasPrefix(host, "unix:") || strings.HasPrefix(host, "pssl:")) {
		host = rest
	} else {
		host = strings.TrimPrefix(host, "tcp:")
		host = strings.TrimPrefix(host, "ssl:")
	}
	if parsed, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
		return parsed.Unmap().String()
	}
	if parsedHost, _, err := net.SplitHostPort(host); err == nil {
		if address, err := netip.ParseAddr(strings.Trim(parsedHost, "[]")); err == nil {
			return address.Unmap().String()
		}
	}
	return ""
}

func serverIDsOverlap(left, right string) bool {
	return serverIDMatches(left, right) || serverIDMatches(right, left)
}

func serverIDMatches(reported, full string) bool {
	reported = canonicalID(reported)
	full = canonicalID(full)
	if reported == "" || full == "" {
		return false
	}
	if reported == full {
		return true
	}
	compactReported := strings.ReplaceAll(reported, "-", "")
	compactFull := strings.ReplaceAll(full, "-", "")
	if len(compactReported) < 4 || len(compactFull) < 4 {
		return false
	}
	return strings.HasPrefix(compactFull, compactReported)
}

func sameServerID(a, b string) bool {
	a = canonicalID(a)
	b = canonicalID(b)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if isFullUUID(a) && isFullUUID(b) {
		return false
	}
	if isFullUUID(a) {
		return serverIDMatches(b, a)
	}
	if isFullUUID(b) {
		return serverIDMatches(a, b)
	}
	return strings.HasPrefix(strings.ReplaceAll(b, "-", ""), strings.ReplaceAll(a, "-", "")) ||
		strings.HasPrefix(strings.ReplaceAll(a, "-", ""), strings.ReplaceAll(b, "-", ""))
}

func isFullUUID(value string) bool {
	value = canonicalID(value)
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	for i, char := range value {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

func truncateExcerpt(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit] + "..."
}

func databaseFromStatus(status clusterStatus, storageHealthy bool) model.Database {
	members := make(map[string]string, len(status.servers))
	local, hasLocal := status.selfServer()
	for _, server := range status.servers {
		key := canonicalID(server.id)
		if hasLocal && server.id == local.id && server.address == local.address {
			key = status.serverID
		}
		members[key] = server.address
	}
	if _, ok := members[status.serverID]; !ok && status.address != "" {
		members[status.serverID] = status.address
	}
	role := status.role
	if role != "" {
		role = strings.ToUpper(role[:1]) + strings.ToLower(role[1:])
	}
	return model.Database{
		CID:       status.clusterID,
		SID:       status.serverID,
		Role:      role,
		Connected: status.connected(),
		CaughtUp:  status.caughtUp(storageHealthy),
		Members:   members,
		Index:     status.logNext,
	}
}
