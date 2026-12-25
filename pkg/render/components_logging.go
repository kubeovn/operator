package render

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
)

// The OVS entrypoints start three daemons, none of which consume --v. Apply
// file verbosity once when their control sockets are ready. OVS has only one
// level above the normal info level. Keep start-ovs.sh's noisy module filters.
func componentOVSVerbosity(c *corev1.Container, level int32) {
	const configure = `bash /kube-ovn/ovs-healthcheck.sh
ovs-appctl -t ovsdb-server vlog/set "ANY:FILE:$1" jsonrpc:file:err reconnect:file:err
ovs-appctl -t ovs-vswitchd vlog/set "ANY:FILE:$1"
ovn-appctl -t ovn-controller vlog/set "ANY:FILE:$1"`
	verbosity := "info"
	if level > 0 {
		verbosity = "dbg"
	}
	// Retain the native liveness startup budget, but allow a healthy Pod
	// through immediately. Explicit startupProbe timings are applied later.
	probe := c.LivenessProbe.DeepCopy()
	probe.FailureThreshold += probe.InitialDelaySeconds / probe.PeriodSeconds
	probe.InitialDelaySeconds = 0
	probe.Exec.Command = []string{"bash", "-ec", configure, "configure-ovs-logging", verbosity}
	c.StartupProbe = probe
}

// kube-ovn-daemon runs logrotate inside cni-server. Copy only its two OVS/OVN
// policies into the Pod, retaining the image's reopen hooks and permissions.
// Zero removes the size threshold while leaving time-based rotation intact.
func componentOVSRotation(pod *corev1.PodSpec, maxSizeMB int32) {
	const volume = "ovs-logrotate"
	const prepare = `
for service in openvswitch ovn; do
  policy="/etc/logrotate.d/$service"
  out="/run/ovs-logrotate/$service"
  grep -q '^[[:space:]]*size ' "$policy"
  sed "s/^[[:space:]]*size .*/    $OVS_LOG_SIZE/" "$policy" > "$out"
done
`
	size := "size " + strconv.Itoa(int(maxSizeMB)) + "M"
	if maxSizeMB == 0 {
		size = "# no size threshold"
	}
	pod.Volumes = append(pod.Volumes, corev1.Volume{
		Name: volume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	// All four CNI assets run hostpath-init with sh -xec before install-cni.
	init := &pod.InitContainers[0]
	init.Env = append(init.Env, corev1.EnvVar{Name: "OVS_LOG_SIZE", Value: size})
	init.VolumeMounts = append(init.VolumeMounts, corev1.VolumeMount{Name: volume, MountPath: "/run/ovs-logrotate"})
	init.Command[2] += prepare
	main := &pod.Containers[0]
	for _, service := range []string{"openvswitch", "ovn"} {
		main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{
			Name: volume, MountPath: "/etc/logrotate.d/" + service, SubPath: service, ReadOnly: true,
		})
	}
}
