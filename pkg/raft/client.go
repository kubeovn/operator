package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	nbDatabaseName = "OVN_Northbound"
	sbDatabaseName = "OVN_Southbound"
	nbCtl          = "/var/run/ovn/ovnnb_db.ctl"
	sbCtl          = "/var/run/ovn/ovnsb_db.ctl"
	nbPort         = 6641
	sbPort         = 6642

	defaultStoragePath      = "/etc/origin/ovn"
	centralStorageMountPath = "/etc/ovn"
	commandTimeout          = 10 * time.Second
	quorumFreshness         = 30 * time.Second
	tlsPrivateKey           = "/var/run/tls/key"
	tlsCertificate          = "/var/run/tls/cert"
	tlsCA                   = "/var/run/tls/cacert"
)

var validStoragePath = regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`)

type databaseClient struct {
	client ctrlclient.Client
	exec   podExecutor
}

// New constructs the live OVN database adapter. Every observation is read-only;
// membership removal validates identity, leadership, quorum and membership,
// then reads the group back after the kick.
func New(restConfig *rest.Config, c ctrlclient.Client) (model.DatabaseClient, error) {
	if restConfig == nil {
		return nil, errors.New("create Raft database client: missing REST config")
	}
	if c == nil {
		return nil, errors.New("create Raft database client: missing Kubernetes client")
	}
	exec, err := newSPDYExecutor(restConfig)
	if err != nil {
		return nil, err
	}
	return &databaseClient{client: c, exec: exec}, nil
}

func newDatabaseClient(c ctrlclient.Client, exec podExecutor) *databaseClient {
	return &databaseClient{client: c, exec: exec}
}

func (d *databaseClient) Observe(ctx context.Context, pod *corev1.Pod, serviceIP string) (model.Observation, error) {
	if pod == nil {
		return model.Observation{}, errors.New("observe OVN databases: missing Central Pod")
	}
	if !podRunning(pod) {
		return model.Observation{}, fmt.Errorf("observe OVN databases: Central Pod %s/%s is not running", pod.Namespace, pod.Name)
	}
	container := selectContainer(pod, "ovn-central")
	if container == "" {
		return model.Observation{}, fmt.Errorf("observe OVN databases: Pod %s/%s has no executable container", pod.Namespace, pod.Name)
	}

	nbHealthy, err := d.storageHealthy(ctx, pod, container, "nb")
	if err != nil {
		return model.Observation{}, err
	}
	sbHealthy, err := d.storageHealthy(ctx, pod, container, "sb")
	if err != nil {
		return model.Observation{}, err
	}

	mountPath, hostPath, err := centralStorageMount(pod, container)
	if err != nil {
		return model.Observation{}, fmt.Errorf("observe Central storage on Pod %s: %w", pod.Name, err)
	}
	storage, err := d.inspectStorage(ctx, pod, container, "", mountPath, hostPath)
	if err != nil {
		return model.Observation{}, fmt.Errorf("observe Central storage on Pod %s: %w", pod.Name, err)
	}
	declaredStorage := strings.TrimSpace(containerEnv(pod, container, "OVN_STORAGE_ID"))
	if declaredStorage != "" && declaredStorage != storage.ID {
		return model.Observation{}, fmt.Errorf("observe Central storage on Pod %s: OVN_STORAGE_ID %q does not match mounted storage %q",
			pod.Name, declaredStorage, storage.ID)
	}

	observation := model.Observation{StorageID: storage.ID, PodUID: pod.UID}
	// One address is ambiguous. Ask both running servers before issuing
	// any Raft-only command. Multi-member Central always requires Raft.
	single := canonicalIP(containerEnv(pod, container, "NODE_IPS")) != ""
	if single {
		nbModel, err := d.databaseModel(ctx, pod, container, nbCtl, nbDatabaseName)
		if err != nil {
			return model.Observation{}, err
		}
		sbModel, err := d.databaseModel(ctx, pod, container, sbCtl, sbDatabaseName)
		if err != nil {
			return model.Observation{}, err
		}
		if nbModel != sbModel {
			return model.Observation{}, fmt.Errorf("inconsistent database models on Pod %s: NB %s, SB %s", pod.Name, nbModel, sbModel)
		}
		observation.Standalone = nbModel == "standalone"
	}
	if observation.Standalone {
		observation.NB.Connected = nbHealthy
		observation.SB.Connected = sbHealthy
	} else {
		nbStatus, err := d.readClusterStatus(ctx, pod, container, "nb")
		if err != nil {
			return model.Observation{}, err
		}
		sbStatus, err := d.readClusterStatus(ctx, pod, container, "sb")
		if err != nil {
			return model.Observation{}, err
		}
		if single && (len(nbStatus.servers) != 1 || len(sbStatus.servers) != 1) {
			return model.Observation{}, fmt.Errorf("single Central address on Pod %s conflicts with Raft membership (NB %d, SB %d)",
				pod.Name, len(nbStatus.servers), len(sbStatus.servers))
		}
		observation.NB = databaseFromStatus(nbStatus, nbHealthy)
		observation.SB = databaseFromStatus(sbStatus, sbHealthy)
	}
	observation.Clients = d.clientsConnected(ctx, pod, container, serviceIP)
	observation.Ready = nbHealthy && sbHealthy && observation.NB.Connected && observation.SB.Connected
	if observation.Standalone {
		observation.Synced = observation.Clients && observation.Ready
	} else {
		observation.Synced = observation.Clients && observation.NB.CaughtUp && observation.SB.CaughtUp
	}
	return observation, nil
}

func (d *databaseClient) databaseModel(ctx context.Context, pod *corev1.Pod, container, ctl, name string) (string, error) {
	socket := "unix:" + strings.TrimSuffix(ctl, ".ctl") + ".sock"
	query := fmt.Sprintf(`["_Server",{"op":"select","table":"Database","where":[["name","==",%q]],"columns":["model"]}]`, name)
	output, err := d.run(ctx, pod, container, "ovsdb-client", "--timeout=5", "query", socket, query)
	if err != nil {
		return "", fmt.Errorf("query %s model on Pod %s: %w", name, pod.Name, err)
	}
	var results []struct {
		Rows []struct{ Model string }
	}
	if err := json.Unmarshal([]byte(output), &results); err != nil {
		return "", fmt.Errorf("decode %s model on Pod %s: %w", name, pod.Name, err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 {
		return "", fmt.Errorf("expected one _Server.Database row for %s on Pod %s, got %s", name, pod.Name, truncateExcerpt(output, 256))
	}
	value := results[0].Rows[0].Model
	if value != "standalone" && value != "clustered" {
		return "", fmt.Errorf("unsupported %s model %q on Pod %s", name, value, pod.Name)
	}
	return value, nil
}

func (d *databaseClient) readClusterStatus(ctx context.Context, pod *corev1.Pod, container, database string) (clusterStatus, error) {
	stdout, err := d.run(ctx, pod, container, databaseCommand(database, "cluster/status")...)
	if err != nil {
		return clusterStatus{}, fmt.Errorf("read %s cluster status from Pod %s: %w", database, pod.Name, err)
	}
	status, err := parseClusterStatus(stdout)
	if err != nil {
		return clusterStatus{}, fmt.Errorf("read %s cluster status from Pod %s: %w", database, pod.Name, err)
	}
	return status, nil
}

func (d *databaseClient) storageHealthy(ctx context.Context, pod *corev1.Pod, container, database string) (bool, error) {
	stdout, err := d.run(ctx, pod, container, databaseCommand(database, "ovsdb-server/get-db-storage-status")...)
	if err != nil {
		return false, fmt.Errorf("read %s storage status from Pod %s: %w", database, pod.Name, err)
	}
	return strings.EqualFold(strings.TrimSpace(stdout), "status: ok"), nil
}

func (d *databaseClient) clientsConnected(ctx context.Context, pod *corev1.Pod, container, serviceIP string) bool {
	address := canonicalIP(serviceIP)
	if address == "" {
		return false
	}
	tls := strings.EqualFold(strings.TrimSpace(containerEnv(pod, container, "ENABLE_SSL")), "true")
	nb := d.clientRead(ctx, pod, container, "nb", address, tls)
	sb := d.clientRead(ctx, pod, container, "sb", address, tls)
	return nb && sb
}

func (d *databaseClient) clientRead(ctx context.Context, pod *corev1.Pod, container, database, address string, tls bool) bool {
	command := clientCommand(database, address, tls)
	if len(command) == 0 {
		return false
	}
	commandCtx, cancel := commandContext(ctx)
	defer cancel()
	stdout, _, err := d.exec.exec(commandCtx, pod, container, command...)
	return err == nil && strings.TrimSpace(stdout) != ""
}

func clientCommand(database, address string, tls bool) []string {
	scheme := "tcp"
	if tls {
		scheme = "ssl"
	}
	var binary, table, endpoint string
	switch database {
	case "nb":
		binary, table, endpoint = "ovn-nbctl", "NB_Global", dbEndpoint(scheme, address, nbPort)
	case "sb":
		binary, table, endpoint = "ovn-sbctl", "SB_Global", dbEndpoint(scheme, address, sbPort)
	default:
		return nil
	}
	// Read-only probes may use any Raft member; group leadership is verified separately.
	command := []string{binary, "--no-leader-only"}
	if tls {
		command = append(command,
			"--private-key="+tlsPrivateKey,
			"--certificate="+tlsCertificate,
			"--ca-cert="+tlsCA,
		)
	}
	command = append(command, "--db="+endpoint, "--timeout=5", "list", table)
	return command
}

func dbEndpoint(scheme, address string, port int) string {
	return fmt.Sprintf("%s:[%s]:%d", scheme, strings.Trim(address, "[]"), port)
}

func databaseCommand(database, action string) []string {
	var ctl, name string
	switch database {
	case "nb":
		ctl, name = nbCtl, nbDatabaseName
	case "sb":
		ctl, name = sbCtl, sbDatabaseName
	default:
		return nil
	}
	return []string{"ovn-appctl", "-t", ctl, action, name}
}

func databaseIsValid(database string) bool {
	return database == "nb" || database == "sb"
}

func (d *databaseClient) Remove(ctx context.Context, leader *corev1.Pod, database, cid, sid string) error {
	if leader == nil {
		return errors.New("remove OVN database member: missing leader Pod")
	}
	if !databaseIsValid(database) {
		return fmt.Errorf("remove OVN database member: invalid database %q", database)
	}
	if !isFullUUID(cid) || !isFullUUID(sid) {
		return fmt.Errorf("remove OVN database member: CID and SID must be full UUIDs (cid=%q sid=%q)", cid, sid)
	}
	if !podRunning(leader) {
		return fmt.Errorf("remove OVN database member: leader Pod %s/%s is not running", leader.Namespace, leader.Name)
	}
	cid = canonicalID(cid)
	sid = canonicalID(sid)
	container := selectContainer(leader, "ovn-central")
	if container == "" {
		return fmt.Errorf("remove OVN database member: leader Pod %s has no executable container", leader.Name)
	}

	status, err := d.readClusterStatus(ctx, leader, container, database)
	if err != nil {
		return err
	}
	if err := validateRemovalLeader(status, cid, sid); err != nil {
		return err
	}
	target, found, err := status.findServer(sid)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if target.self || sameServerID(target.id, status.serverID) {
		return fmt.Errorf("remove OVN database member: refusing to remove the current leader SID %s", sid)
	}
	if status.reconfig {
		return fmt.Errorf("remove OVN database member: Raft reconfiguration is already in progress for %s", database)
	}
	if len(status.servers) != 3 {
		return fmt.Errorf("remove OVN database member: %s group has %d voters; removal requires a three-voter group", database, len(status.servers))
	}
	quorum, fresh := status.hasQuorumAfterRemoval(sid, quorumFreshness)
	if !quorum {
		return fmt.Errorf("remove OVN database member: remaining %s members cannot commit after removing %s (%d fresh voters)", database, sid, fresh)
	}

	if _, err := d.run(ctx, leader, container, databaseCommandWith(database, "cluster/kick", sid)...); err != nil {
		return fmt.Errorf("remove %s member %s from Pod %s: %w", database, sid, leader.Name, err)
	}
	after, err := d.readClusterStatus(ctx, leader, container, database)
	if err != nil {
		return fmt.Errorf("verify removal of %s member %s: %w", database, sid, err)
	}
	if canonicalID(after.clusterID) != cid {
		return fmt.Errorf("verify removal of %s member %s: cluster ID changed from %s to %s", database, sid, cid, after.clusterID)
	}
	if _, stillPresent, err := after.findServer(sid); err != nil {
		return err
	} else if stillPresent {
		return fmt.Errorf("verify removal of %s member %s: member is still present after kick", database, sid)
	}
	return nil
}

func validateRemovalLeader(status clusterStatus, cid, sid string) error {
	if canonicalID(status.clusterID) != cid {
		return fmt.Errorf("remove OVN database member: cluster ID mismatch (expected %s, observed %s)", cid, status.clusterID)
	}
	if strings.ToLower(status.role) != "leader" || !status.leaderIsSelf() {
		return fmt.Errorf("remove OVN database member: Pod is not the active Raft leader (role=%s leader=%s)", status.role, status.leader)
	}
	if status.status != "cluster member" {
		return fmt.Errorf("remove OVN database member: database status %q is not a cluster member", status.status)
	}
	if sameServerID(status.serverID, sid) {
		return fmt.Errorf("remove OVN database member: refusing to remove the leader SID %s", sid)
	}
	return nil
}

func (d *databaseClient) Inspect(ctx context.Context, namespace string, binding model.Binding) (model.Host, error) {
	if namespace == "" {
		return model.Host{}, errors.New("inspect Central host: missing namespace")
	}
	if binding.Node == "" {
		return model.Host{}, errors.New("inspect Central host: missing Node name")
	}
	storagePath, err := normalizeStoragePath(binding.StoragePath)
	if err != nil {
		return model.Host{}, err
	}
	helper, container, err := d.hostHelper(ctx, namespace, binding.Node, storagePath)
	if err != nil {
		return model.Host{}, err
	}
	inspectPath, mounted := containerMountPath(helper, container, storagePath)
	base := ""
	if !mounted {
		inspectPath = storagePath
		base = "/proc/1/root"
	}
	info, err := d.inspectStorage(ctx, helper, container, base, inspectPath, storagePath)
	if err != nil {
		return model.Host{}, fmt.Errorf("inspect Central host %s through Pod %s: %w", binding.Node, helper.Name, err)
	}
	return model.Host{StorageID: info.ID, Clean: info.Clean, Idle: info.Idle}, nil
}

type helperCandidate struct {
	pod       *corev1.Pod
	container string
	rank      int
	mounted   bool
}

func (d *databaseClient) hostHelper(ctx context.Context, namespace, node, storagePath string) (*corev1.Pod, string, error) {
	pods := &corev1.PodList{}
	if err := d.client.List(ctx, pods, ctrlclient.InNamespace(namespace)); err != nil {
		return nil, "", fmt.Errorf("list host inspection Pods in %s: %w", namespace, err)
	}
	var candidates []helperCandidate
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podRunning(pod) || pod.Spec.NodeName != node {
			continue
		}
		if !pod.Spec.HostPID {
			continue
		}
		rank, container := helperRank(pod)
		if rank < 0 || container == "" {
			continue
		}
		_, mounted := containerMountPath(pod, container, storagePath)
		candidates = append(candidates, helperCandidate{
			pod: pod, container: container, rank: rank,
			mounted: mounted,
		})
	}
	if len(candidates) == 0 {
		return nil, "", fmt.Errorf("inspect Central host %s: no running hostPID ovs-ovn, kube-ovn-cni or managed same-node Pod is available", node)
	}
	slices.SortFunc(candidates, func(a, b helperCandidate) int {
		if a.mounted != b.mounted {
			if a.mounted {
				return -1
			}
			return 1
		}
		if a.rank != b.rank {
			return a.rank - b.rank
		}
		return strings.Compare(a.pod.Name, b.pod.Name)
	})
	return candidates[0].pod, candidates[0].container, nil
}

func helperRank(pod *corev1.Pod) (int, string) {
	name := pod.Labels["app.kubernetes.io/name"]
	legacy := pod.Labels["app"]
	switch {
	case name == "ovn-central" || legacy == "ovn-central":
		return 0, selectContainer(pod, "ovn-central")
	case name == "kube-ovn-ovs" || legacy == "ovs":
		return 10, selectContainer(pod, "openvswitch")
	case name == "kube-ovn-ovs-dpdk" || legacy == "ovs-dpdk":
		return 20, selectContainer(pod, "openvswitch")
	case name == "kube-ovn-cni" || legacy == "kube-ovn-cni":
		return 30, selectContainer(pod, "kube-ovn-cni", "agent")
	default:
		return -1, ""
	}
}

func centralStorageMount(pod *corev1.Pod, containerName string) (string, string, error) {
	container := containerByName(pod, containerName)
	if container == nil {
		return "", "", fmt.Errorf("missing container %q", containerName)
	}
	var hostPath string
	for i := range container.VolumeMounts {
		mount := &container.VolumeMounts[i]
		if path.Clean(mount.MountPath) != centralStorageMountPath {
			continue
		}
		resolved, ok, err := mountedHostPath(pod, mount)
		if err != nil {
			return "", "", err
		}
		if !ok {
			return "", "", fmt.Errorf("container %q mount %s is not backed by a HostPath volume", containerName, centralStorageMountPath)
		}
		if hostPath != "" && hostPath != resolved {
			return "", "", fmt.Errorf("container %q has ambiguous HostPath mounts at %s", containerName, centralStorageMountPath)
		}
		hostPath = resolved
	}
	if hostPath == "" {
		return "", "", fmt.Errorf("container %q does not mount Central storage at %s", containerName, centralStorageMountPath)
	}
	return centralStorageMountPath, hostPath, nil
}

func containerMountPath(pod *corev1.Pod, containerName, hostPath string) (string, bool) {
	container := containerByName(pod, containerName)
	if container == nil {
		return "", false
	}
	for i := range container.VolumeMounts {
		mount := &container.VolumeMounts[i]
		resolved, ok, err := mountedHostPath(pod, mount)
		if err == nil && ok && resolved == hostPath {
			return path.Clean(mount.MountPath), true
		}
	}
	return "", false
}

func mountedHostPath(pod *corev1.Pod, mount *corev1.VolumeMount) (string, bool, error) {
	if pod == nil || mount == nil {
		return "", false, nil
	}
	for i := range pod.Spec.Volumes {
		volume := &pod.Spec.Volumes[i]
		if volume.Name != mount.Name {
			continue
		}
		if volume.HostPath == nil || strings.TrimSpace(volume.HostPath.Path) == "" {
			return "", false, nil
		}
		base, err := normalizeStoragePath(volume.HostPath.Path)
		if err != nil {
			return "", false, err
		}
		if mount.SubPath == "" {
			return base, true, nil
		}
		if strings.HasPrefix(mount.SubPath, "/") || slices.Contains(strings.Split(mount.SubPath, "/"), "..") {
			return "", false, fmt.Errorf("invalid volume subPath %q", mount.SubPath)
		}
		resolved, err := normalizeStoragePath(path.Join(base, mount.SubPath))
		if err != nil || resolved == base {
			if err == nil {
				err = errors.New("subPath does not select a child directory")
			}
			return "", false, err
		}
		return resolved, true, nil
	}
	return "", false, nil
}

func containerByName(pod *corev1.Pod, name string) *corev1.Container {
	if pod == nil {
		return nil
	}
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	return nil
}

type storageInspection struct {
	ID    string
	Clean bool
	Idle  bool
}

func (d *databaseClient) inspectStorage(ctx context.Context, pod *corev1.Pod, container, base, storagePath, identityPath string) (storageInspection, error) {
	stdout, err := d.run(ctx, pod, container, "/bin/sh", "-c", storageInspectionScript, "storage-inspection", storagePath, identityPath, base)
	if err != nil {
		return storageInspection{}, err
	}
	inspection, err := parseStorageInspection(stdout)
	if err != nil {
		return storageInspection{}, fmt.Errorf("parse storage inspection from Pod %s: %w", pod.Name, err)
	}
	return inspection, nil
}

func parseStorageInspection(output string) (storageInspection, error) {
	var result storageInspection
	var gotID, gotClean, gotIdle bool
	for line := range strings.SplitSeq(output, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		switch key {
		case "storage_id":
			result.ID = strings.TrimSpace(value)
			gotID = result.ID != ""
		case "clean":
			parsed, err := strconv.ParseBool(strings.TrimSpace(value))
			if err != nil {
				return storageInspection{}, fmt.Errorf("parse clean value %q: %w", value, err)
			}
			result.Clean, gotClean = parsed, true
		case "idle":
			parsed, err := strconv.ParseBool(strings.TrimSpace(value))
			if err != nil {
				return storageInspection{}, fmt.Errorf("parse idle value %q: %w", value, err)
			}
			result.Idle, gotIdle = parsed, true
		}
	}
	if !gotID || !gotClean || !gotIdle {
		return storageInspection{}, fmt.Errorf("incomplete storage inspection: id=%t clean=%t idle=%t (%s)", gotID, gotClean, gotIdle, truncateExcerpt(output, 1000))
	}
	return result, nil
}

func normalizeStoragePath(raw string) (string, error) {
	if raw == "" {
		raw = defaultStoragePath
	}
	if !strings.HasPrefix(raw, "/") || !validStoragePath.MatchString(raw) {
		return "", fmt.Errorf("inspect Central host: invalid storage path %q", raw)
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" {
		return "", errors.New("inspect Central host: refusing to inspect the host root as Central storage")
	}
	if strings.Contains("/"+strings.TrimPrefix(raw, "/")+"/", "/../") {
		return "", fmt.Errorf("inspect Central host: storage path %q contains parent traversal", raw)
	}
	return cleaned, nil
}

func canonicalIP(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "[")
	raw = strings.TrimSuffix(raw, "]")
	address, err := netip.ParseAddr(raw)
	if err != nil {
		return ""
	}
	return address.Unmap().String()
}

func (d *databaseClient) run(ctx context.Context, pod *corev1.Pod, container string, command ...string) (string, error) {
	commandCtx, cancel := commandContext(ctx)
	defer cancel()
	stdout, _, err := d.exec.exec(commandCtx, pod, container, command...)
	if err != nil {
		return "", err
	}
	return stdout, nil
}

func commandContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	// A caller-provided shorter deadline is preserved by WithTimeout.
	return context.WithTimeout(ctx, commandTimeout)
}

func databaseCommandWith(database, action, argument string) []string {
	command := databaseCommand(database, action)
	return append(command, argument)
}

const storageInspectionScript = `set -eu
storage_path=$1
identity_path=$2
base=$3
target="${base}${storage_path}"
probe=$target
while [ ! -e "$probe" ] && [ "$probe" != "$base" ] && [ "$probe" != "/" ]; do
    parent=${probe%/*}
    [ -n "$parent" ] || parent=/
    if [ "$parent" = "$probe" ]; then
        break
    fi
    probe=$parent
done
if [ ! -e "$probe" ]; then
    echo "storage probe $probe does not exist" >&2
    exit 1
fi
filesystem_id=$(findmnt -n --raw --output UUID --target "$probe" 2>/dev/null || true)
if [ -z "$filesystem_id" ] || [ "$filesystem_id" = "-" ]; then
    filesystem_id=$(stat -Lc 'dev-%d' "$probe")
fi
clean=true
if [ -d "$target" ]; then
    # A failed read must not authorize a seed or join on unknown storage.
    entry=$(find "$target" -mindepth 1 -maxdepth 1 -print -quit)
    if [ -n "$entry" ]; then
        clean=false
    fi
fi
idle=true
self_pid=$$
parent_pid=$PPID
for proc in /proc/[0-9]*/cmdline; do
    [ -r "$proc" ] || continue
    pid=${proc#/proc/}
    pid=${pid%/cmdline}
    if [ "$pid" = "$self_pid" ] || [ "$pid" = "$parent_pid" ]; then
        continue
    fi
    cmd=$(tr '\0' ' ' < "$proc" 2>/dev/null || true)
    executable=${cmd%% *}
    case "${executable##*/}" in
        ovsdb-server)
            case "$cmd" in
                *ovnnb_db*|*ovnsb_db*)
                    idle=false
                    break
                    ;;
            esac
            ;;
    esac
done
printf 'storage_id=%s:%s\n' "$filesystem_id" "$identity_path"
printf 'clean=%s\n' "$clean"
printf 'idle=%s\n' "$idle"
`
