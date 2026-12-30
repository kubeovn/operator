package render_test

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeovn/kube-ovn-operator/pkg/config"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
	"github.com/kubeovn/kube-ovn-operator/pkg/resource"
)

type componentConfig = map[string]any

type componentResult struct {
	object   client.Object
	template *corev1.PodTemplateSpec
	selector *metav1.LabelSelector
}

func componentInput() model.RenderInput {
	return model.RenderInput{
		Namespace: "ovn-system", UID: "installation-uid", Bundle: model.Bundle{Version: "v1.18.0"},
		Config: componentConfig{}, ServiceIPs: []string{"10.96.0.19", "10.96.0.2", "10.96.0.8"},
		Images: map[string]string{"kubeovn": "mirror.local/ovn@sha256:" + strings.Repeat("b", 64)},
	}
}

func renderComponents(t *testing.T, in model.RenderInput) map[string]componentResult {
	t.Helper()
	objects, err := render.Components(in)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]componentResult)
	for _, obj := range objects {
		name := obj.GetName()
		if _, duplicate := result[name]; duplicate {
			t.Fatalf("duplicate workload %s", name)
		}
		var w componentResult
		var kind string
		switch typed := obj.(type) {
		case *appsv1.Deployment:
			w = componentResult{obj, &typed.Spec.Template, typed.Spec.Selector}
			kind = "Deployment"
		case *appsv1.DaemonSet:
			w = componentResult{obj, &typed.Spec.Template, typed.Spec.Selector}
			kind = "DaemonSet"
		default:
			t.Fatalf("unexpected object %T", obj)
		}
		if obj.GetObjectKind().GroupVersionKind() != appsv1.SchemeGroupVersion.WithKind(kind) ||
			obj.GetNamespace() != in.Namespace || !reflect.DeepEqual(obj.GetOwnerReferences(), []metav1.OwnerReference{model.Owner(in.UID)}) {
			t.Fatalf("invalid %s metadata or owner", name)
		}
		selector, err := metav1.LabelSelectorAsSelector(w.selector)
		if err != nil || !selector.Matches(labels.Set(w.template.Labels)) {
			t.Fatalf("%s selector %+v does not match %v: %v", name, w.selector, w.template.Labels, err)
		}
		pod := &w.template.Spec
		image := in.Images["kubeovn"]
		if name == "ovs-ovn-dpdk" {
			image = in.Images["dpdk"]
		}
		for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
			for i := range containers {
				c := &containers[i]
				if c.Image != image || c.SecurityContext == nil {
					t.Fatalf("%s/%s unexpected image %s or missing security context", name, c.Name, c.Image)
				}
				centralEnv(t, *c)
				for _, mount := range c.VolumeMounts {
					if !slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == mount.Name }) {
						t.Fatalf("%s/%s has dangling mount %s", name, c.Name, mount.Name)
					}
				}
			}
		}
		result[name] = w
	}
	return result
}

func componentArgs(t *testing.T, args []string, want ...string) {
	t.Helper()
	seen := map[string]bool{}
	for _, arg := range args {
		key, _, ok := strings.Cut(arg, "=")
		if ok && seen[key] {
			t.Fatalf("duplicate flag %s in %v", key, args)
		}
		seen[key] = true
	}
	for _, arg := range want {
		if !slices.Contains(args, arg) {
			t.Errorf("missing %q in %v", arg, args)
		}
	}
}

func componentVolume(t *testing.T, pod corev1.PodSpec, name string) corev1.Volume {
	t.Helper()
	for _, v := range pod.Volumes {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("missing volume %s", name)
	return corev1.Volume{}
}

func TestOVSCentralInspectionMount(t *testing.T) {
	for _, want := range []string{"/etc/origin/ovn", "/mnt/ovn"} {
		in := componentInput()
		if want != "/etc/origin/ovn" {
			in.Config["ovsOvn"] = componentConfig{"hostPaths": componentConfig{"ovn": want}}
		}
		pod := renderComponents(t, in)["ovs-ovn"].template.Spec
		v := componentVolume(t, pod, "host-config-ovn")
		if v.HostPath == nil || v.HostPath.Path != want || v.HostPath.Type == nil || *v.HostPath.Type != corev1.HostPathDirectoryOrCreate {
			t.Fatalf("expected Central host directory %s, got %+v", want, v.HostPath)
		}
		main := pod.Containers[0]
		if !pod.HostPID || main.Name != "openvswitch" || !slices.ContainsFunc(main.VolumeMounts, func(m corev1.VolumeMount) bool {
			return m.Name == v.Name && m.ReadOnly && m.MountPath == "/run/kube-ovn/central-inspection"
		}) {
			t.Fatalf("missing read-only Central storage inspection mount for %s", want)
		}
	}
}

func TestComponentsFresh(t *testing.T) {
	in := componentInput()
	workloads := renderComponents(t, in)
	expected := map[string]string{
		"kube-ovn-controller": "kube-ovn-controller", "kube-ovn-monitor": "kube-ovn-monitor",
		"ovs-ovn": "kube-ovn-ovs", "kube-ovn-cni": "kube-ovn-cni", "kube-ovn-pinger": "kube-ovn-pinger",
	}
	if len(workloads) != len(expected) {
		t.Fatalf("got workloads %v", slices.Sorted(maps.Keys(workloads)))
	}
	for name, component := range expected {
		w, ok := workloads[name]
		if !ok {
			t.Fatalf("missing %s", name)
		}
		if !maps.Equal(w.selector.MatchLabels, map[string]string{"app.kubernetes.io/name": component, "app.kubernetes.io/part-of": "kube-ovn"}) ||
			w.template.Labels["app"] == "" || w.object.GetLabels()["app.kubernetes.io/version"] != in.Bundle.Version {
			t.Fatalf("invalid labels for %s: %v", name, w.template.Labels)
		}
		pod := w.template.Spec
		if len(pod.ImagePullSecrets) != 0 || pod.NodeSelector["kubernetes.io/os"] != "linux" || pod.ServiceAccountName == "" {
			t.Fatalf("%s has incorrect scheduling or credentials", name)
		}
		for _, v := range pod.Volumes {
			if v.Secret != nil {
				t.Fatalf("%s mounted credentials with TLS disabled", name)
			}
		}
		for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
			for _, c := range containers {
				if c.ImagePullPolicy != corev1.PullIfNotPresent {
					t.Fatalf("%s/%s has incorrect pull policy", name, c.Name)
				}
			}
		}
		main := pod.Containers[0]
		if main.LivenessProbe == nil || main.ReadinessProbe == nil || main.StartupProbe != nil {
			t.Fatalf("%s unexpected default probes", name)
		}
		env := centralEnv(t, main)
		if env["ENABLE_SSL"] != "false" {
			t.Errorf("%s ENABLE_SSL=%s", name, env["ENABLE_SSL"])
		}
		if name == "kube-ovn-controller" || name == "ovs-ovn" {
			if env["OVN_DB_IPS"] != strings.Join(in.ServiceIPs, ",") || env["NODE_IPS"] != "" {
				t.Errorf("%s incorrect database addresses %v", name, env)
			}
		}
	}
	controller := workloads["kube-ovn-controller"].object.(*appsv1.Deployment)
	pod := controller.Spec.Template.Spec
	if pod.ServiceAccountName != "kube-ovn-controller" || pod.AutomountServiceAccountToken == nil || !*pod.AutomountServiceAccountToken {
		t.Fatal("controller Pod must explicitly request its dedicated ServiceAccount token")
	}
	if *controller.Spec.Replicas != 3 || controller.Spec.Strategy.RollingUpdate.MaxUnavailable.String() != "100%" {
		t.Fatalf("unexpected controller defaults")
	}
	componentArgs(t, controller.Spec.Template.Spec.Containers[0].Args, "--default-cidr=10.16.0.0/16", "--gc-interval=360",
		"--default-gateway=10.16.0.1", "--np-enforcement=standard", "--enable-np=true", "--image="+in.Images["kubeovn"])
	agent := workloads["kube-ovn-cni"].template.Spec
	if strings.Contains(strings.Join(agent.Containers[0].Args, " "), "--mtu=") || agent.InitContainers[2].Name != "ipsec-cleanup" {
		t.Fatal("CNI must calculate its own MTU and clean up IPsec")
	}
	componentArgs(t, agent.Containers[0].Args, "--encap-checksum=true", "--iface=", "--service-cluster-ip-range=10.96.0.0/12")
	componentArgs(t, workloads["kube-ovn-pinger"].template.Spec.Containers[0].Args, "--external-address=1.1.1.1", "--external-dns=kube-ovn.io.")
	if len(in.Config) != 0 {
		t.Fatal("render modified caller configuration")
	}
	resolved, err := config.Resolve(componentConfig{"namespace": in.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	in.Config = resolved
	before := runtime.DeepCopyJSON(in.Config)
	if !reflect.DeepEqual(renderComponents(t, in), workloads) || !reflect.DeepEqual(in.Config, before) {
		t.Fatal("resolved configuration changes the output or input")
	}
}

func TestComponentsNativePlacement(t *testing.T) {
	in := componentInput()
	in.ServiceIPs = in.ServiceIPs[:1]
	in.Images["dpdk"] = "local/ovn-dpdk:v1"
	in.Config["ovsOvn"] = componentConfig{"dpdkHybrid": componentConfig{"enabled": true}}
	in.Config["features"] = componentConfig{"enableOvnInterconnections": true}
	workloads := renderComponents(t, in)
	for _, name := range []string{"kube-ovn-controller", "kube-ovn-monitor", "ovn-ic-controller"} {
		if got := *workloads[name].object.(*appsv1.Deployment).Spec.Replicas; got != 1 {
			t.Errorf("%s replicas = %d, want 1", name, got)
		}
	}

	noSchedule := corev1.Toleration{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}
	noExecute := corev1.Toleration{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}
	critical := corev1.Toleration{Operator: corev1.TolerationOpExists, Key: "CriticalAddonsOnly"}
	central := centralDeployment(t, centralInput(t, 1), 0, 1)
	workloads["ovn-central"] = componentResult{template: &central.Spec.Template}
	for name, w := range workloads {
		selector := map[string]string{corev1.LabelOSStable: "linux"}
		tolerations := []corev1.Toleration{noSchedule, noExecute, critical}
		switch name {
		case "kube-ovn-controller", "kube-ovn-monitor":
			tolerations = []corev1.Toleration{noSchedule, critical}
		case "ovs-ovn-dpdk":
			selector[corev1.LabelArchStable] = "amd64"
			selector["ovn.kubernetes.io/ovs_dp_type"] = "userspace"
			tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
		}
		pod := &w.template.Spec
		if !maps.Equal(pod.NodeSelector, selector) || !reflect.DeepEqual(pod.Tolerations, tolerations) {
			t.Errorf("%s selector = %v, tolerations = %v", name, pod.NodeSelector, pod.Tolerations)
		}
	}
}

func TestComponentsOverrides(t *testing.T) {
	in := componentInput()
	in.AccountPullSecrets = map[string]bool{"kube-ovn-app": true, "ovn": true}
	in.Config = componentConfig{
		"image": componentConfig{"pullPolicy": "Always", "pullSecrets": []string{"reg-a", "reg-b"}},
		"global": componentConfig{
			"nodeSelector": map[string]string{"zone": "north"}, "tolerations": []any{componentConfig{"operator": "Exists"}},
			"logging": componentConfig{"level": 4, "maxSizeMB": 256},
		},
		"logging": componentConfig{"directory": "/mnt/log"},
		"kubelet": componentConfig{"directory": "/mnt/kubelet"},
		"networking": componentConfig{
			"pods": componentConfig{
				"subnetName": "net-a", "excludeIps": "10.16.0.5..10.16.0.8", "nicType": "offload-port",
				"mtu": 1420, "enableGatewayChecks": false, "enableLogicalGateways": true,
			},
			"join": componentConfig{"subnetName": "join-blue"}, "defaultVpcName": "blue",
			"vlan":            componentConfig{"exchangeLinkName": true, "providerName": "fabric", "interfaceName": "enp1", "name": "vlan-15", "id": "15"},
			"externalGateway": componentConfig{"configNamespace": "gateways", "eipSnatEnabled": false},
			"nodeLocalDnsIp":  "169.254.1.2", "skipConntrackDstCidrs": "192.0.2.0/24", "enableEcmp": true,
		},
		"controller": componentConfig{
			"replicas": 2, "strategy": componentConfig{"type": "Recreate"},
			"leaderElection": componentConfig{"leaseDuration": "40s", "renewDeadline": "25s", "retryPeriod": "3s"},
			"workerNum":      6, "gcInterval": "0s", "inspectInterval": "2m", "ovnTimeout": "12000ms",
			"ovsdb":         componentConfig{"connectionTimeout": "5s", "maxRetries": 0, "inactivityTimeout": "30s"},
			"logicalSwitch": componentConfig{"dnatModifyDestinationMac": false, "conntrackSkipDestinationLportIps": true},
			"resources": componentConfig{
				"requests": componentConfig{"cpu": "0.5", "memory": "512Mi", "ephemeralStorage": "100Mi"},
				"limits":   componentConfig{"cpu": 2, "memory": "2Gi", "ephemeralStorage": "3Gi"},
			},
			"nodeSelector": componentConfig{"dedicated": "controller"}, "tolerations": []any{},
			"affinity": componentConfig{"nodeAffinity": componentConfig{"requiredDuringSchedulingIgnoredDuringExecution": componentConfig{
				"nodeSelectorTerms": []any{componentConfig{"matchExpressions": []any{componentConfig{"key": "region", "operator": "Exists"}}}},
			}}},
			"podLabels": componentConfig{"tenant": "blue"}, "podAnnotations": componentConfig{"audit": "on"},
			"logging": componentConfig{"level": 0}, "startupProbe": componentConfig{"failureThreshold": 20, "periodSeconds": 2},
			"livenessProbe": componentConfig{"initialDelaySeconds": 0, "timeoutSeconds": 9}, "readinessProbe": componentConfig{"successThreshold": 2},
			"extraArgs": []string{"--cust-crd-retry-min-delay=70"}, "extraEnv": []any{componentConfig{"name": "GOGC", "value": "off"}},
		},
		"monitor": componentConfig{"replicas": 2, "strategy": componentConfig{}, "pollInterval": "2m", "ovsTimeout": "4s", "priorityClassName": "monitor-high"},
		"pinger": componentConfig{
			"targets":  componentConfig{"externalAddress": componentConfig{"override": "203.0.113.1"}, "externalDomain": componentConfig{"override": ""}},
			"interval": "7s", "ovsPollInterval": "1m", "ovsTimeout": "8s", "updateStrategy": componentConfig{"type": "OnDelete"},
			"extraArgs": []string{"--enable-verbose-conn-check=true"},
		},
		"agent": componentConfig{
			"mirroring": componentConfig{"enabled": true, "interface": "mirror1"}, "encapChecksum": false,
			"tunnelOffload":       componentConfig{"disableGeneveTx": true, "disableVxlanTx": true},
			"tunnelInterface":     componentConfig{"default": "eth2", "dpdk": "br2", "overrides": componentConfig{"node-a": "eth3"}},
			"ovsVsctlConcurrency": 12, "updateStrategy": componentConfig{"rollingUpdate": componentConfig{"maxUnavailable": "20%", "maxSurge": 0}},
		},
		"cni": componentConfig{
			"binaryDirectory": "/mnt/bin", "installCNIPlugins": false,
			"configFile": componentConfig{"hostDirectory": "/mnt/cni", "mountDirectory": "/cni/conf", "sourceFile": "/plugin/ovn.json", "priority": "05"},
			"tooling":    componentConfig{"hostDirectory": "/mnt/tools", "mount": true},
		},
		"ovsOvn": componentConfig{
			"hostPaths": componentConfig{"ovs": "/mnt/ovs", "ovn": "/mnt/ovn"}, "disableModulesManagement": true,
			"probeIntervals": componentConfig{"southboundMs": 0, "openFlowSeconds": 20},
		},
		"features": componentConfig{
			"enableBindLocalIp": false, "enableExternalVpcs": true, "enableHardwareOffload": true, "enableLoadbalancerService": true,
			"enableU2OInterconnections": true, "enableRecompute": true, "enableOvnInterconnections": true, "enableAnp": true,
			"enableDnsNameResolver": true, "kubeVirt": componentConfig{"keepVmIps": false, "optimizeLiveMigration": false},
		},
		"networkPolicies": componentConfig{"enabled": false, "enforcement": "lax"}, "loadBalancer": componentConfig{"preferLocal": true},
		"aclSampling": componentConfig{
			"enabled": true, "setID": 16, "localGroupID": 17, "appIDNew": 18, "appIDEstablished": 19,
			"collectorIDAllow": 20, "collectorIDDefaultDeny": 21, "allowProbabilityPercent": 0, "defaultDenyProbabilityPercent": 75,
		},
	}
	workloads := renderComponents(t, in)
	if len(workloads) != 6 || workloads["ovn-ic-controller"].selector.MatchLabels["app.kubernetes.io/name"] != "ovn-ic-controller" {
		t.Fatal("expected v2 interconnection controller")
	}
	for name, w := range workloads {
		pod := w.template.Spec
		if name != "kube-ovn-controller" && (pod.NodeSelector["zone"] != "north" || len(pod.Tolerations) != 1) {
			t.Errorf("%s lacks global scheduling", name)
		}
		var want []corev1.LocalObjectReference
		if !in.AccountPullSecrets[pod.ServiceAccountName] {
			want = []corev1.LocalObjectReference{{Name: "reg-a"}, {Name: "reg-b"}}
		}
		if !reflect.DeepEqual(pod.ImagePullSecrets, want) {
			t.Errorf("%s has wrong pull secrets %v", name, pod.ImagePullSecrets)
		}
		for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
			for _, c := range containers {
				if c.ImagePullPolicy != corev1.PullAlways {
					t.Fatalf("%s/%s wrong pull policy", name, c.Name)
				}
			}
		}
		for _, v := range pod.Volumes {
			if v.HostPath != nil && (strings.HasPrefix(v.HostPath.Path, "/var/log") || strings.HasPrefix(v.HostPath.Path, "/var/lib/kubelet") ||
				strings.HasPrefix(v.HostPath.Path, "/etc/origin/ovn") || strings.HasPrefix(v.HostPath.Path, "/etc/origin/openvswitch")) {
				t.Fatalf("%s retained hostPath %s", name, v.HostPath.Path)
			}
		}
	}
	d := workloads["kube-ovn-controller"].object.(*appsv1.Deployment)
	if *d.Spec.Replicas != 2 || d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType || d.Spec.Strategy.RollingUpdate != nil {
		t.Fatal("wrong controller strategy")
	}
	template := d.Spec.Template
	pod := template.Spec
	if !maps.Equal(pod.NodeSelector, map[string]string{"dedicated": "controller"}) || len(pod.Tolerations) != 0 ||
		pod.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Key != "region" ||
		template.Labels["tenant"] != "blue" || template.Annotations["audit"] != "on" {
		t.Fatal("controller placement or metadata mismatch")
	}
	c := pod.Containers[0]
	if c.Resources.Requests.Cpu().MilliValue() != 500 || c.Resources.Limits.Memory().String() != "2Gi" ||
		c.Resources.Requests.StorageEphemeral().String() != "100Mi" || c.Resources.Limits.StorageEphemeral().String() != "3Gi" {
		t.Fatalf("resource mismatch %+v", c.Resources)
	}
	if c.StartupProbe.FailureThreshold != 20 || c.StartupProbe.PeriodSeconds != 2 || c.StartupProbe.HTTPGet.Path != "/readyz" ||
		c.LivenessProbe.InitialDelaySeconds != 0 || c.LivenessProbe.TimeoutSeconds != 9 || c.ReadinessProbe.SuccessThreshold != 2 {
		t.Fatal("controller probe mismatch")
	}
	env := centralEnv(t, c)
	if env["GOGC"] != "off" || env["ENABLE_BIND_LOCAL_IP"] != "false" {
		t.Fatalf("controller env %v", env)
	}
	componentArgs(t, c.Args, "--v=0", "--log_file_max_size=256", "--cust-crd-retry-min-delay=70",
		"--default-ls=net-a", "--default-exclude-ips=10.16.0.5..10.16.0.8", "--pod-nic-type=offload-port", "--default-gateway-check=false",
		"--default-logical-gateway=true", "--node-switch=join-blue", "--cluster-router=blue", "--default-provider-name=fabric",
		"--default-interface-name=enp1", "--default-vlan-name=vlan-15", "--default-vlan-id=15", "--default-exchange-link-name=true",
		"--external-gateway-config-ns=gateways", "--enable-eip-snat=false", "--enable-ecmp=true", "--node-local-dns-ip=169.254.1.2",
		"--skip-conntrack-dst-cidrs=192.0.2.0/24", "--leader-elect-lease-duration=40s", "--leader-elect-renew-deadline=25s", "--leader-elect-retry-period=3s",
		"--worker-num=6", "--gc-interval=0", "--inspect-interval=120", "--ovn-timeout=12", "--ovsdb-con-timeout=5", "--ovsdb-con-maxretry=0",
		"--ovsdb-inactivity-timeout=30", "--ls-dnat-mod-dl-dst=false", "--ls-ct-skip-dst-lport-ips=true", "--enable-external-vpc=true",
		"--enable-lb-svc=true", "--default-u2o-interconnection=true", "--enable-anp=true", "--enable-dns-name-resolver=true", "--keep-vm-ip=false",
		"--enable-live-migration-optimize=false", "--enable-np=false", "--np-enforcement=lax", "--enable-ovn-lb-prefer-local=true",
		"--enable-acl-sampling=true", "--acl-sampling-set-id=16", "--acl-sampling-app-id-new=18", "--acl-sampling-app-id-established=19",
		"--acl-sampling-collector-id-allow=20", "--acl-sampling-collector-id-default-deny=21", "--acl-sampling-allow-probability-percent=0",
		"--acl-sampling-default-deny-probability-percent=75")

	monitor := workloads["kube-ovn-monitor"].object.(*appsv1.Deployment)
	if *monitor.Spec.Replicas != 2 || monitor.Spec.Strategy.RollingUpdate.MaxSurge.String() != "25%" || monitor.Spec.Template.Spec.PriorityClassName != "monitor-high" {
		t.Fatal("monitor defaults or priority mismatch")
	}
	componentArgs(t, monitor.Spec.Template.Spec.Containers[0].Args, "--ovs.poll-interval=120", "--ovs.timeout=4", "--v=4")
	pinger := workloads["kube-ovn-pinger"].object.(*appsv1.DaemonSet)
	if pinger.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType || pinger.Spec.UpdateStrategy.RollingUpdate != nil {
		t.Fatal("unexpected pinger strategy")
	}
	componentArgs(t, pinger.Spec.Template.Spec.Containers[0].Args, "--interval=7", "--ovs.poll-interval=60", "--ovs.timeout=8",
		"--external-address=203.0.113.1", "--external-dns=", "--enable-verbose-conn-check=true")
	agent := workloads["kube-ovn-cni"].object.(*appsv1.DaemonSet)
	if *agent.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable != intstr.FromString("20%") {
		t.Fatal("agent update strategy mismatch")
	}
	pod = agent.Spec.Template.Spec
	componentArgs(t, pod.Containers[0].Args, "--enable-mirror=true", "--mirror-iface=mirror1", "--node-switch=join-blue", "--encap-checksum=false",
		"--iface=eth2", "--dpdk-tunnel-iface=br2", "--set-geneve-tx-off=true", "--set-vxlan-tx-off=true", "--ovs-vsctl-concurrency=12",
		"--mtu=1420", "--kubelet-dir=/mnt/kubelet", "--enable-recompute=true", "--enable-acl-sampling=true", "--acl-sampling-set-id=16", "--acl-sampling-local-group-id=17")
	installer := pod.InitContainers[1]
	componentArgs(t, installer.Command, "--install-cni-plugins=false", "--cni-conf-dir=/cni/conf", "--cni-conf-file=/plugin/ovn.json", "--cni-conf-name=05-kube-ovn.conflist")
	for name, want := range map[string]string{"cni-bin": "/mnt/bin", "cni-conf": "/mnt/cni", "local-bin": "/mnt/tools", "systemid": "/mnt/ovs", "shared-dir": "/mnt/kubelet/pods", "kube-ovn-log": "/mnt/log/kube-ovn"} {
		checkCentralVolume(t, pod, name, want)
	}
	if installer.VolumeMounts[1].MountPath != "/cni/conf" || installer.VolumeMounts[2].MountPath != "/usr/local/bin" {
		t.Fatalf("installer mounts %v", installer.VolumeMounts)
	}
	ovs := workloads["ovs-ovn"].template.Spec
	env = centralEnv(t, ovs.Containers[0])
	if env["HW_OFFLOAD"] != "true" || env["OVN_REMOTE_PROBE_INTERVAL"] != "0" || env["OVN_REMOTE_OPENFLOW_INTERVAL"] != "20" ||
		strings.Contains(ovs.InitContainers[0].Command[2], "load-kmod") || !strings.Contains(ovs.InitContainers[0].Command[2], "/usr/local/sbin/modprobe") {
		t.Fatalf("incorrect OVS settings %v", env)
	}
}

func TestServiceAccountPullReferenceRollout(t *testing.T) {
	const key = model.Group + "/image-pull-refs-hash"
	in := centralInput(t, 3)
	in.Legacy = true
	in.AccountPullSecrets = map[string]bool{"ovn-ovs": true}
	ovs := in.Config["ovsOvn"].(componentConfig)
	ovs["updateStrategy"] = componentConfig{"type": "OnDelete"}
	ovs["podAnnotations"] = componentConfig{"audit": "keep"}
	renderHash := func(names []any) string {
		t.Helper()
		if names == nil {
			delete(in.Config, "image")
		} else {
			in.Config["image"] = componentConfig{"pullSecrets": names}
		}
		workloads := renderComponents(t, in)
		ds := workloads["ovs-ovn"].object.(*appsv1.DaemonSet)
		if ds.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType || ds.Spec.Template.Annotations["audit"] != "keep" {
			t.Fatal("ServiceAccount pull settings changed the rollout strategy or unrelated annotations")
		}
		hash := ds.Spec.Template.Annotations[key]
		central := centralDeployment(t, in, 0, 1)
		if hash == "" || central.Spec.Template.Annotations[key] != hash ||
			len(central.Spec.Template.Spec.ImagePullSecrets) != 0 || len(ds.Spec.Template.Spec.ImagePullSecrets) != 0 {
			t.Fatal("expected the same hash and inherited pull references on all ovn-ovs templates")
		}
		direct := workloads["kube-ovn-controller"].template
		if _, ok := direct.Annotations[key]; ok || len(direct.Spec.ImagePullSecrets) != len(names) {
			t.Fatal("unrelated Pod template lost its own pull reference placement")
		}
		return hash
	}
	original := renderHash([]any{"old"})
	updated := renderHash([]any{"new"})
	cleared := renderHash([]any{})
	if original == updated || updated == cleared || cleared != renderHash(nil) || renderHash([]any{"old"}) != original {
		t.Fatal("the annotation should change only with the managed pull reference names")
	}
}

func TestComponentsAddressFamiliesAndTLS(t *testing.T) {
	for _, tc := range []struct {
		stack, prefix, target string
	}{
		{"IPv6", "", "2001:db8::8"},
		{"Dual", "10.16.0.0/16,", "203.0.113.4,2001:db8::8"},
	} {
		t.Run(tc.stack, func(t *testing.T) {
			in := componentInput()
			in.ServiceIPs = []string{"fd99::f", "fd99::2", "fd99::4"}
			in.AccountPullSecrets = map[string]bool{"ovn-ovs": true}
			in.Images["dpdk"] = "mirror.local/dpdk@sha256:" + strings.Repeat("d", 64)
			in.Config = componentConfig{
				"networking": componentConfig{
					"stack":    tc.stack,
					"pods":     componentConfig{"cidr": componentConfig{"v6": "fd10::/96"}, "gateways": componentConfig{"v6": "fd10::1"}},
					"join":     componentConfig{"cidr": componentConfig{"v6": "fd11::/96"}},
					"services": componentConfig{"cidr": componentConfig{"v6": "fd99::/112"}},
					"tls": componentConfig{
						"enabled": true, "secureServing": true, "minVersion": "TLS12", "maxVersion": "TLS13",
						"cipherSuites": []any{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "TLS_AES_128_GCM_SHA256"}, "renewalCheckInterval": "0s",
					},
				},
				"pinger": componentConfig{"targets": componentConfig{
					"externalAddress": componentConfig{"v4": "203.0.113.4", "v6": "2001:db8::8"}, "externalDomain": componentConfig{"v4": "v4.example.org", "v6": "v6.example.org"},
				}},
				"features": componentConfig{"enableOvnInterconnections": true},
				"agent":    componentConfig{"tunnelInterface": componentConfig{"dpdk": "br-tun"}, "startupProbe": componentConfig{"periodSeconds": 3}},
				"kubelet":  componentConfig{"directory": "/data/kubelet"},
				"image":    componentConfig{"pullSecrets": []any{"pull"}, "pullPolicy": "Never"},
				"ovsOvn": componentConfig{
					"updateStrategy": componentConfig{"type": "OnDelete"}, "nodeSelector": componentConfig{"network": "enabled"},
					"dpdkHybrid": componentConfig{
						"enabled": true, "hugepageSizeType": "hugepages-1Gi", "hugepages": "4Gi",
						"resources": componentConfig{"requests": componentConfig{"cpu": "3", "memory": "2Gi"}},
					},
					"affinity": componentConfig{"nodeAffinity": componentConfig{"requiredDuringSchedulingIgnoredDuringExecution": componentConfig{"nodeSelectorTerms": []any{
						componentConfig{"matchExpressions": []any{componentConfig{"key": "zone", "operator": "Exists"}}},
						componentConfig{"matchExpressions": []any{componentConfig{"key": "rack", "operator": "Exists"}}},
					}}}},
				},
			}
			w := renderComponents(t, in)
			if len(w) != 7 {
				t.Fatalf("unexpected workloads %v", slices.Sorted(maps.Keys(w)))
			}
			const suites = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256"
			for name, workload := range w {
				pod := workload.template.Spec
				c := pod.Containers[0]
				env := centralEnv(t, c)
				if env["ENABLE_SSL"] != "true" || env["TLS_MIN_VERSION"] != "TLS12" || env["TLS_MAX_VERSION"] != "TLS13" || env["TLS_CIPHER_SUITES"] != suites {
					t.Fatalf("%s missing TLS env %v", name, env)
				}
				if name != "kube-ovn-cni" {
					v := componentVolume(t, pod, "kube-ovn-tls")
					if v.Secret == nil || v.Secret.SecretName != "kube-ovn-tls" || v.Secret.Optional != nil ||
						!slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "kube-ovn-tls" && m.MountPath == "/var/run/tls" }) {
						t.Errorf("%s missing required credential mount", name)
					}
				}
				switch name {
				case "ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-controller", "ovn-ic-controller":
					if env["OVN_DB_IPS"] != "fd99::f,fd99::2,fd99::4" {
						t.Errorf("%s used wrong address order", name)
					}
				}
				switch name {
				case "kube-ovn-controller", "kube-ovn-cni", "kube-ovn-monitor":
					componentArgs(t, c.Args, "--secure-serving=true", "--tls-min-version=TLS12", "--tls-max-version=TLS13", "--tls-cipher-suites="+suites)
					if c.ReadinessProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS || c.LivenessProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS {
						t.Errorf("%s did not switch probe scheme", name)
					}
				}
			}
			ctrl := w["kube-ovn-controller"].template.Spec.Containers[0]
			if centralEnv(t, ctrl)["KUBE_OVN_TLS_ROTATION_INTERVAL"] != "0s" {
				t.Fatal("renewal not disabled")
			}
			gw, join, services := "fd10::1", "fd11::/96", "fd99::/112"
			if tc.stack == "Dual" {
				gw, join, services = "10.16.0.1,"+gw, "100.64.0.0/16,"+join, "10.96.0.0/12,"+services
			}
			componentArgs(t, ctrl.Args, "--default-cidr="+tc.prefix+"fd10::/96", "--default-gateway="+gw, "--node-switch-cidr="+join, "--service-cluster-ip-range="+services)
			agent := w["kube-ovn-cni"].template.Spec.Containers[0]
			componentArgs(t, agent.Args, "--service-cluster-ip-range="+services)
			if agent.StartupProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS {
				t.Fatal("wrong startup probe scheme")
			}
			componentArgs(t, w["kube-ovn-pinger"].template.Spec.Containers[0].Args, "--external-address="+tc.target, "--external-dns=v6.example.org")
			kernel, dpdk := w["ovs-ovn"].template.Spec, w["ovs-ovn-dpdk"].template.Spec
			for _, name := range []string{"ovs-ovn", "ovs-ovn-dpdk"} {
				ds := w[name].object.(*appsv1.DaemonSet)
				if ds.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType || ds.Spec.UpdateStrategy.RollingUpdate != nil ||
					ds.Spec.Template.Spec.NodeSelector["network"] != "enabled" || len(ds.Spec.Template.Spec.ImagePullSecrets) != 0 {
					t.Errorf("wrong hybrid placement, rollout, or pull secrets for %s", name)
				}
			}
			const key = "ovn.kubernetes.io/ovs_dp_type"
			for _, term := range kernel.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				if len(term.MatchExpressions) != 2 || term.MatchExpressions[1].Key != key || term.MatchExpressions[1].Operator != corev1.NodeSelectorOpNotIn || term.MatchExpressions[1].Values[0] != "userspace" {
					t.Fatalf("kernel overlaps userspace: %v", term)
				}
			}
			c := dpdk.Containers[0]
			env := centralEnv(t, c)
			if dpdk.NodeSelector[key] != "userspace" || dpdk.NodeSelector[corev1.LabelArchStable] != "amd64" || env["DPDK_TUNNEL_IFACE"] != "br-tun" ||
				env["OVN_SB_ADDR"] != "ssl:[fd99::f]:6642,ssl:[fd99::2]:6642,ssl:[fd99::4]:6642" || c.ImagePullPolicy != corev1.PullNever {
				t.Fatal("incorrect DPDK parameters")
			}
			checkCentralVolume(t, dpdk, "shareddir", "/data/kubelet/pods")
			huge := c.Resources.Limits["hugepages-1Gi"]
			if _, stale := c.Resources.Limits["hugepages-2Mi"]; stale || huge.String() != "4Gi" || c.Resources.Requests.Cpu().String() != "3" || c.Resources.Requests.Memory().String() != "2Gi" {
				t.Fatalf("wrong DPDK resources %v", c.Resources)
			}
		})
	}
}

func TestComponentsAgentVariants(t *testing.T) {
	for _, tc := range []struct {
		name          string
		ipsec, tproxy bool
	}{
		{"plain", false, false}, {"ipsec", true, false}, {"tproxy", false, true}, {"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := componentInput()
			in.ServiceIPs = []string{"10.96.0.99"}
			in.Config = componentConfig{
				"central":  componentConfig{"replicas": 1},
				"features": componentConfig{"enableTproxy": tc.tproxy},
				"networking": componentConfig{
					"ipsec": componentConfig{"enabled": tc.ipsec, "keysDirectory": "/data/keys"},
					"tls":   componentConfig{"secureServing": true},
				},
				"agent": componentConfig{"readinessProbe": componentConfig{"periodSeconds": 17}},
			}
			w := renderComponents(t, in)
			for _, name := range []string{"kube-ovn-controller", "kube-ovn-cni", "kube-ovn-monitor"} {
				c := w[name].template.Spec.Containers[0]
				componentArgs(t, c.Args, "--secure-serving=true", "--tls-min-version=TLS13", "--tls-max-version=TLS13")
				if slices.ContainsFunc(c.Args, func(arg string) bool { return strings.HasPrefix(arg, "--tls-curve-preferences") }) {
					t.Errorf("%s must allow Go to negotiate TLS groups with older kubelets", name)
				}
				if c.ReadinessProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS || c.LivenessProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS {
					t.Errorf("%s must use HTTPS probes", name)
				}
			}
			pod := w["kube-ovn-cni"].template.Spec
			checkCentralVolume(t, pod, "ovs-ipsec-keys", "/data/keys")
			has := func(containers []corev1.Container, name string) bool {
				return slices.ContainsFunc(containers, func(c corev1.Container) bool { return c.Name == name })
			}
			if has(pod.Containers, "ipsec") != tc.ipsec || has(pod.InitContainers, "ipsec-cleanup") == tc.ipsec || has(pod.Containers, "tproxy") != tc.tproxy ||
				(pod.SecurityContext.FSGroup != nil) != tc.tproxy || pod.Containers[0].ReadinessProbe.PeriodSeconds != 17 {
				t.Fatal("wrong CNI variant")
			}
			if tc.ipsec {
				ipsec := pod.Containers[len(pod.Containers)-1]
				if ipsec.ReadinessProbe.PeriodSeconds == 17 || ipsec.StartupProbe.Exec == nil || *ipsec.SecurityContext.Privileged {
					t.Fatal("IPsec sidecar was overwritten")
				}
				componentArgs(t, w["kube-ovn-controller"].template.Spec.Containers[0].Args, "--enable-ovn-ipsec=true")
				if centralEnv(t, w["ovs-ovn"].template.Spec.Containers[0])["ENABLE_OVN_IPSEC"] != "true" {
					t.Fatal("missing OVS IPsec protection")
				}
			}
			if tc.tproxy {
				componentArgs(t, pod.Containers[0].Args, "--enable-tproxy=true")
				if componentVolume(t, pod, "tproxy-socket").EmptyDir == nil {
					t.Fatal("missing tproxy socket")
				}
			}
		})
	}
}

func TestComponentsDisabledAndServingOnly(t *testing.T) {
	in := componentInput()
	in.Config = componentConfig{
		"controller": componentConfig{"replicas": int64(0)}, "monitor": componentConfig{"replicas": 0},
		"ovsOvn":     componentConfig{"dpdkHybrid": componentConfig{"enabled": false}},
		"features":   componentConfig{"enableOvnInterconnections": false},
		"networking": componentConfig{"tls": componentConfig{"secureServing": true, "enabled": false}},
	}
	w := renderComponents(t, in)
	if got := slices.Sorted(maps.Keys(w)); !slices.Equal(got, []string{"kube-ovn-cni", "kube-ovn-pinger", "ovs-ovn"}) {
		t.Fatalf("unexpected active workloads %v", got)
	}
	if in.Config["controller"].(componentConfig)["replicas"] != int64(0) {
		t.Fatal("input was changed")
	}
	c := w["kube-ovn-cni"].template.Spec.Containers[0]
	if c.ReadinessProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS || centralEnv(t, c)["ENABLE_SSL"] != "false" {
		t.Fatal("OVN and HTTPS settings are not independent")
	}
	for _, workload := range w {
		for _, v := range workload.template.Spec.Volumes {
			if v.Secret != nil {
				t.Fatal("serving-only mode exposed database credentials")
			}
		}
	}
	in.Config["networking"].(componentConfig)["enableMetrics"] = false
	w = renderComponents(t, in)
	c = w["kube-ovn-cni"].template.Spec.Containers[0]
	componentArgs(t, c.Args, "--enable-metrics=false")
	if c.ReadinessProbe.HTTPGet.Scheme != corev1.URISchemeHTTP {
		t.Fatal("health-only endpoint uses plain HTTP")
	}
	c = w["kube-ovn-pinger"].template.Spec.Containers[0]
	if c.ReadinessProbe.HTTPGet != nil || c.LivenessProbe.HTTPGet != nil {
		t.Fatal("pinger probes still depend on disabled metrics")
	}
}

func TestComponentsAdoptionKeepsSourceSelectors(t *testing.T) {
	in := componentInput()
	in.Legacy = true
	w := renderComponents(t, in)
	for _, name := range []string{"kube-ovn-controller", "kube-ovn-monitor", "kube-ovn-cni", "kube-ovn-pinger", "ovs-ovn"} {
		t.Run(name, func(t *testing.T) {
			desired := w[name].object
			live := desired.DeepCopyObject().(client.Object)
			live.SetUID("legacy-source")
			live.SetOwnerReferences(nil)
			app := name
			if name == "ovs-ovn" {
				app = "ovs"
			}
			if w[name].template.Labels["app"] != app {
				t.Fatalf("missing app=%s", app)
			}
			selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": app, "legacy": "required"}}
			legacyLabels := map[string]string{"app": app, "legacy": "required", "original": "true"}
			switch obj := live.(type) {
			case *appsv1.Deployment:
				obj.Spec.Selector = selector
				obj.Spec.Template.Labels = legacyLabels
			case *appsv1.DaemonSet:
				obj.Spec.Selector = selector
				obj.Spec.Template.Labels = legacyLabels
			}
			kube := fake.NewClientBuilder().WithObjects(live).Build()
			got, changed, err := resource.Apply(t.Context(), kube, desired, nil, live.GetUID(), true)
			if err != nil || !changed {
				t.Fatalf("adoption failed: %v", err)
			}
			switch obj := got.(type) {
			case *appsv1.Deployment:
				if !equality.Semantic.DeepEqual(obj.Spec, live.(*appsv1.Deployment).Spec) {
					t.Fatal("adoption changed Deployment spec")
				}
			case *appsv1.DaemonSet:
				if !equality.Semantic.DeepEqual(obj.Spec, live.(*appsv1.DaemonSet).Spec) {
					t.Fatal("adoption changed DaemonSet spec")
				}
			default:
				t.Fatalf("unexpected adoption object %T", got)
			}
		})
	}
}

func TestComponentsRejectInvalidInputs(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		mutate      func(*model.RenderInput)
	}{
		{"uid", "UID", func(in *model.RenderInput) { in.UID = "" }},
		{"namespace", "namespace", func(in *model.RenderInput) { in.Config["namespace"] = "different" }},
		{"empty addresses", "OVN_DB_IPS", func(in *model.RenderInput) { in.ServiceIPs = nil }},
		{"duplicate addresses", "OVN_DB_IPS", func(in *model.RenderInput) { in.ServiceIPs = []string{"fd00::1", "fd00::01", "fd00::2"} }},
		{"mixed addresses", "OVN_DB_IPS", func(in *model.RenderInput) { in.ServiceIPs[0] = "fd00::1" }},
		{"mismatched bindings", "bindings", func(in *model.RenderInput) { in.Bindings = []model.Binding{{}} }},
		{"mismatched replicas", "central.replicas", func(in *model.RenderInput) { in.Config["central"] = componentConfig{"replicas": 1} }},
		{"unavailable image", "kubeovn", func(in *model.RenderInput) { in.Images = nil }},
		{"dpdk missing image", "dpdk", func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"dpdkHybrid": componentConfig{"enabled": true}}
		}},
		{"negative count", "monitor.replicas", func(in *model.RenderInput) { in.Config["monitor"] = componentConfig{"replicas": -1} }},
		{"bad stack", "networking.stack", func(in *model.RenderInput) { in.Config["networking"] = componentConfig{"stack": "IPv10"} }},
		{"overlap", "services.cidr", func(in *model.RenderInput) {
			in.Config["networking"] = componentConfig{"services": componentConfig{"cidr": componentConfig{"v4": "10.16.0.0/24"}}}
		}},
		{"invalid TLS", "tls.minVersion", func(in *model.RenderInput) {
			in.Config["networking"] = componentConfig{"tls": componentConfig{"minVersion": "TLS13", "maxVersion": "TLS12"}}
		}},
		{"invalid suite", "cipherSuites", func(in *model.RenderInput) {
			in.Config["networking"] = componentConfig{"tls": componentConfig{"enabled": true, "cipherSuites": []any{"unknown"}}}
		}},
		{"storage", "hostPaths", func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"hostPaths": componentConfig{"ovn": "/"}}
		}},
		{"relative path", "hostPaths.ovs", func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"hostPaths": componentConfig{"ovs": "data"}}
		}},
		{"traversal", "ipsec.keysDirectory", func(in *model.RenderInput) {
			in.Config["networking"] = componentConfig{"ipsec": componentConfig{"keysDirectory": "/keys/../secrets"}}
		}},
		{"CNI collision", "mountDirectory", func(in *model.RenderInput) {
			in.Config["cni"] = componentConfig{"configFile": componentConfig{"mountDirectory": "/opt/cni/bin"}}
		}},
		{"bad role", "podLabels.app", func(in *model.RenderInput) {
			in.Config["controller"] = componentConfig{"podLabels": componentConfig{"app": "foreign"}}
		}},
		{"bad strategy", "updateStrategy", func(in *model.RenderInput) {
			in.Config["agent"] = componentConfig{"updateStrategy": componentConfig{"type": "OnDelete", "rollingUpdate": componentConfig{}}}
		}},
		{"bad probe", "startupProbe", func(in *model.RenderInput) {
			in.Config["agent"] = componentConfig{"startupProbe": componentConfig{"successThreshold": 2}}
		}},
		{"bad duration", "gcInterval", func(in *model.RenderInput) { in.Config["controller"] = componentConfig{"gcInterval": "1500ms"} }},
		{"reserved env", "extraEnv", func(in *model.RenderInput) {
			in.Config["monitor"] = componentConfig{"extraEnv": []any{componentConfig{"name": "OVN_DB_IPS", "value": "1"}}}
		}},
		{"duplicate flag", "extraArgs", func(in *model.RenderInput) {
			in.Config["pinger"] = componentConfig{"extraArgs": []string{"--enable-metrics=false"}}
		}},
		{"bad hugepages", "hugepages", func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"dpdkHybrid": componentConfig{"enabled": true, "hugepages": "3Mi"}}
		}},
		{"conflicting datapath", "ovs_dp_type", func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"nodeSelector": componentConfig{"ovn.kubernetes.io/ovs_dp_type": "userspace"}, "dpdkHybrid": componentConfig{"enabled": true}}
		}},
		{"conflicting DPDK architecture", corev1.LabelArchStable, func(in *model.RenderInput) {
			in.Config["ovsOvn"] = componentConfig{"nodeSelector": componentConfig{corev1.LabelArchStable: "arm64"}, "dpdkHybrid": componentConfig{"enabled": true}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := componentInput()
			tc.mutate(&in)
			got, err := render.Components(in)
			if err == nil || !strings.Contains(err.Error(), tc.field) || got != nil {
				t.Fatalf("wanted no objects and error containing %q, got %d and %v", tc.field, len(got), err)
			}
		})
	}
}

func TestComponentsOVSLogging(t *testing.T) {
	for _, tc := range []struct {
		level, size       int
		verbosity, policy string
	}{
		{0, 0, "info", "# no size threshold"},
		{4, 256, "dbg", "size 256M"},
	} {
		t.Run(tc.verbosity, func(t *testing.T) {
			in := componentInput()
			in.Images["dpdk"] = "registry.example/ovs-dpdk:v1"
			in.Config = componentConfig{
				"global": componentConfig{"logging": componentConfig{"level": 2, "maxSizeMB": 200}},
				"ovsOvn": componentConfig{
					"logging":      componentConfig{"level": tc.level, "maxSizeMB": tc.size},
					"startupProbe": componentConfig{"periodSeconds": 8, "failureThreshold": 25},
					"dpdkHybrid":   componentConfig{"enabled": true},
				},
				"networking": componentConfig{"ipsec": componentConfig{"enabled": true}},
				"features":   componentConfig{"enableTproxy": true},
			}
			w := renderComponents(t, in)
			for _, name := range []string{"ovs-ovn", "ovs-ovn-dpdk"} {
				c := w[name].template.Spec.Containers[0]
				p := c.StartupProbe
				if len(c.Args) != 0 || p == nil || p.Exec == nil || p.PeriodSeconds != 8 || p.FailureThreshold != 25 ||
					!slices.Contains(p.Exec.Command, tc.verbosity) || !strings.Contains(p.Exec.Command[2], "ovs-healthcheck.sh") ||
					!strings.Contains(p.Exec.Command[2], "ovn-appctl") || len(c.LivenessProbe.Exec.Command) != 2 {
					t.Fatalf("unexpected %s logging setup %+v", name, p)
				}
			}
			agent := w["kube-ovn-cni"].template.Spec
			componentArgs(t, agent.Containers[0].Args, "--v=2", "--log_file_max_size=200")
			if centralEnv(t, agent.InitContainers[0])["OVS_LOG_SIZE"] != tc.policy || componentVolume(t, agent, "ovs-logrotate").EmptyDir == nil {
				t.Fatal("logrotate settings missing")
			}
			for _, file := range []string{"openvswitch", "ovn"} {
				if !slices.ContainsFunc(agent.Containers[0].VolumeMounts, func(m corev1.VolumeMount) bool {
					return m.ReadOnly && m.MountPath == "/etc/logrotate.d/"+file && m.SubPath == file && m.Name == "ovs-logrotate"
				}) {
					t.Fatalf("missing policy for %s", file)
				}
			}
		})
	}
}

func TestComponentsRefreshMemberAddresses(t *testing.T) {
	in := componentInput()
	in.Images["dpdk"] = "local/ovn-dpdk:v1"
	in.Config = componentConfig{
		"ovsOvn":     componentConfig{"dpdkHybrid": componentConfig{"enabled": true}},
		"features":   componentConfig{"enableOvnInterconnections": true},
		"networking": componentConfig{"tls": componentConfig{"enabled": true, "secureServing": false}},
	}
	before := renderComponents(t, in)
	in.ServiceIPs[1] = "10.96.0.71"
	after := renderComponents(t, in)
	for name, w := range after {
		same := equality.Semantic.DeepEqual(w.template, before[name].template)
		switch name {
		case "kube-ovn-controller", "ovs-ovn", "ovs-ovn-dpdk", "ovn-ic-controller":
			if same || centralEnv(t, w.template.Spec.Containers[0])["OVN_DB_IPS"] != "10.96.0.19,10.96.0.71,10.96.0.8" {
				t.Errorf("%s did not refresh the ordered endpoints", name)
			}
		default:
			if !same {
				t.Errorf("%s would roll on an unrelated address change", name)
			}
		}
	}
	if after["kube-ovn-controller"].template.Spec.Containers[0].LivenessProbe.HTTPGet.Scheme != corev1.URISchemeHTTP {
		t.Fatal("OVN-only TLS enabled HTTPS probes")
	}
}
