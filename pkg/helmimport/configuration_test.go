package helmimport

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPullSecretEvidence(t *testing.T) {
	t.Run("admission and account defaults alone", func(t *testing.T) {
		f := newFixture(1)
		f.account.ImagePullSecrets = nil
		f.manifest(t)
		f.account.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "external-default"}}
		s := f.success(t)
		checkConfig(t, s, map[string]any{"image.pullSecrets": nil})
		if len(s.AccountPullSecrets) != 0 {
			t.Fatal("took ownership of external defaults")
		}
	})
	t.Run("only release names from account", func(t *testing.T) {
		f := newFixture(1)
		f.manifest(t)
		f.account.ImagePullSecrets = append(f.account.ImagePullSecrets, corev1.LocalObjectReference{Name: "external"})
		s := f.success(t)
		checkConfig(t, s, map[string]any{"image.pullSecrets": []any{"pull-one", "pull-two"}})
		if !s.AccountPullSecrets[f.account.Name] {
			t.Fatal("release account lost")
		}
	})
	t.Run("template precedence", func(t *testing.T) {
		f := newFixture(1)
		f.shared.Spec.Template.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "from-template"}}
		s := f.success(t)
		checkConfig(t, s, map[string]any{"image.pullSecrets": []any{"from-template"}})
		if len(s.AccountPullSecrets) != 0 {
			t.Fatal("template secret moved to account")
		}
	})
	t.Run("lost reference", func(t *testing.T) {
		f := newFixture(1)
		f.manifest(t)
		f.account.ImagePullSecrets = f.account.ImagePullSecrets[:1]
		expectFailure(t, f, "lost release imagePullSecrets")
	})
	t.Run("wrong values", func(t *testing.T) {
		f := newFixture(1)
		put(f.release.Config, "global.registry.imagePullSecrets", []any{"different"})
		expectFailure(t, f, "do not match release values")
	})
	t.Run("incompatible workloads", func(t *testing.T) {
		f := newFixture(1)
		ctrl := clientDeployment("kube-ovn-controller")
		ctrl.Spec.Template.Spec.ServiceAccountName = "ovn"
		ctrl.Spec.Template.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "different"}}
		f.inventory = append(f.inventory, ctrl)
		expectFailure(t, f, "both ovn-central and kube-ovn-controller")
	})
}

func TestDualStackAndCNI(t *testing.T) {
	f := newFixture(3)
	r := &f.release
	put(r.Config, "networking.NET_STACK", "dual_stack")
	r.Config["dual_stack"] = map[string]any{
		"POD_CIDR":    "fd00:10:16::/112,10.16.0.0/16",
		"POD_GATEWAY": "10.16.0.1,fd00:10:16::1",
		"SVC_CIDR":    "10.96.0.0/12,fd00:10:96::/112",
		"JOIN_CIDR":   "100.64.0.0/16,fd00:100:64::/112",
	}
	cni := &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"}, ObjectMeta: owned("kube-ovn-cni"),
		Spec: appsv1.DaemonSetSpec{Template: clientDeployment("cni-server", "--iface=eth0", "--mtu=0", "--set-geneve-tx-off=true", "--set-vxlan-tx-off=false", "--enable-ovn-ipsec=true").Spec.Template},
	}
	spec := &cni.Spec.Template.Spec
	spec.InitContainers = []corev1.Container{{
		Name: "install-cni", Image: sourceImage, Args: []string{"--cni-conf-dir=/mnt/conf", "--cni-conf-file=/source/ovn.conflist", "--cni-conf-name=08-kube-ovn.conflist", "--install-cni-plugins=false"},
		VolumeMounts: []corev1.VolumeMount{{Name: "cni-conf", MountPath: "/mnt/conf"}, {Name: "local-bin", MountPath: "/usr/local/bin"}},
	}}
	spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "keys", MountPath: "/etc/ovs_ipsec_keys"}}
	for name, dir := range map[string]string{"cni-conf": "/etc/cni/conf", "local-bin": "/opt/tools", "keys": "/host/key-dir"} {
		spec.Volumes = append(spec.Volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: dir}}})
	}
	f.inventory = append(f.inventory, cni)
	s := f.success(t)
	checkConfig(t, s, map[string]any{
		"networking.stack": "Dual", "networking.pods.cidr.v4": "10.16.0.0/16", "networking.pods.cidr.v6": "fd00:10:16::/112",
		"networking.services.cidr.v6": "fd00:10:96::/112", "networking.join.cidr.v4": "100.64.0.0/16",
		"networking.pods.mtu": int64(0), "networking.ipsec.enabled": true, "networking.ipsec.keysDirectory": "/host/key-dir",
		"agent.tunnelInterface.default": "eth0", "agent.tunnelOffload.disableGeneveTx": true, "agent.tunnelOffload.disableVxlanTx": false,
		"cni.configFile.hostDirectory": "/etc/cni/conf", "cni.configFile.mountDirectory": "/mnt/conf", "cni.configFile.priority": "08",
		"cni.configFile.sourceFile": "/source/ovn.conflist", "cni.tooling.mount": true, "cni.tooling.hostDirectory": "/opt/tools", "cni.installCNIPlugins": false,
	})
	if s.Bindings[0].Address != "192.0.2.33" {
		t.Fatal("network stack changed Raft address")
	}
	put(r.Config, "dual_stack.POD_CIDR", "10.16.0.0/16,10.17.0.0/16")
	expectFailure(t, f, "duplicate address family")
}

func TestChartV2IPv6WithIPv4Central(t *testing.T) {
	f := newFixture(1)
	f.release.Chart.Metadata.Name = "kube-ovn-v2"
	f.release.Chart.Values = map[string]any{
		"masterNodes": []any{"192.0.2.33"},
		"networking": map[string]any{
			"stack": "IPv6", "enableSsl": false,
			"pods":     map[string]any{"cidr": map[string]any{"v4": "10.16.0.0/16", "v6": "fd00:10:16::/112"}, "gateways": map[string]any{"v6": "fd00:10:16::1"}},
			"services": map[string]any{"cidr": map[string]any{"v6": "fd00:10:96::/112"}},
			"join":     map[string]any{"cidr": map[string]any{"v6": "fd00:100:64::/112"}},
		},
		"pinger": map[string]any{"targets": map[string]any{
			"externalAddresses": map[string]any{"v4": "1.1.1.1", "v6": "2001:db8::12"},
			"externalDomain":    map[string]any{"v6": "example.org."},
		}},
	}
	f.account.ImagePullSecrets = nil
	f.release.Config = map[string]any{}
	pinger := &appsv1.DaemonSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "DaemonSet"}, ObjectMeta: owned("kube-ovn-pinger"),
		Spec: appsv1.DaemonSetSpec{Template: clientDeployment("pinger", "--external-address=2001:db8::42", "--external-dns=").Spec.Template},
	}
	ctrl := clientDeployment("kube-ovn-controller", "--default-cidr=fd00:10:16::/112", "--np-enforcement=\"standard\"", "--enable-live-migration-optimize=false", "--keep-vm-ip=true")
	f.inventory = append(f.inventory, pinger, ctrl)
	s := f.success(t)
	checkConfig(t, s, map[string]any{
		"networking.stack": "IPv6", "networking.pods.cidr.v4": nil, "networking.pods.cidr.v6": "fd00:10:16::/112",
		"networking.pods.gateways.v6": "fd00:10:16::1", "pinger.targets.externalAddress.v6": "2001:db8::12",
		"pinger.targets.externalAddress.override": "2001:db8::42", "pinger.targets.externalDomain.v6": "",
		"controller.ovsdb.maxRetries": int64(60), "networkPolicies.enforcement": "standard",
		"features.kubeVirt.optimizeLiveMigration": false, "features.kubeVirt.keepVmIps": true,
	})
	if s.Bindings[0].Address != "192.0.2.33" {
		t.Fatal("unexpected Raft address")
	}
}

func TestSourceTLSAndImageEvidence(t *testing.T) {
	f := newFixture(1)
	spec := &f.shared.Spec.Template.Spec
	c := &spec.Containers[0]
	c.Env[1].Value = "true"
	c.Env = append(c.Env, corev1.EnvVar{Name: "TLS_MIN_VERSION", Value: "TLSv1.2"}, corev1.EnvVar{Name: "TLS_CIPHER_SUITES", Value: "TLS_AES_128_GCM_SHA256"})
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: "trust", MountPath: "/var/run/tls"})
	spec.Volumes = append(spec.Volumes, corev1.Volume{Name: "trust", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "kube-ovn-tls"}}})
	f.pods[0].Spec = *spec.DeepCopy()
	f.pods[0].Spec.NodeName = f.nodes[0].Name
	ctrl := clientDeployment("kube-ovn-controller", "--secure-serving=true", "--tls-min-version=TLS12", "--tls-cipher-suites=TLS_AES_128_GCM_SHA256")
	secret := &corev1.Secret{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: owned("kube-ovn-tls"), Data: map[string][]byte{"key": []byte("DO-NOT-EXPORT")}}
	f.inventory = append(f.inventory, ctrl, secret)
	s := f.success(t)
	checkConfig(t, s, map[string]any{"networking.tls.enabled": true, "networking.tls.minVersion": "TLS12", "networking.tls.cipherSuites": []any{"TLS_AES_128_GCM_SHA256"}})
	secret.Data["key"] = []byte("renewed")
	if f.success(t).Hash != s.Hash {
		t.Fatal("Secret contents entered source hash")
	}
	ctrl.Spec.Template.Spec.Containers[0].Args[1] = "--tls-min-version=TLS13"
	expectFailure(t, f, "networking.tls.minVersion")
	ctrl.Spec.Template.Spec.Containers[0].Image = "other.example/ovn:v1.16.21"
	expectFailure(t, f, "image.repositories.kubeovn")
	ctrl.Spec.Template.Spec.Containers[0].Image = sourceImage
	ctrl.Spec.Template.Spec.Containers[0].Args[1] = "--tls-min-version=TLS12"
	spec.Volumes[1].Secret.SecretName = "changed"
	expectFailure(t, f, "Secret mount")
}

func TestIPv6VoterOrderAndSeparateServiceFamily(t *testing.T) {
	f := newFixture(1)
	put(f.release.Config, "MASTER_NODES", "2001:0db8::1")
	f.shared.Spec.Template.Spec.Containers[0].Env[0].Value = "2001:db8::1"
	p := f.pods[0]
	p.Spec.Containers[0].Env[0].Value = "2001:db8::0001"
	p.Status.PodIPs = []corev1.PodIP{{IP: p.Status.PodIP}, {IP: "2001:db8::1"}}
	s := f.success(t)
	if s.Bindings[0].Address != "2001:db8::1" || !strings.Contains(s.Bindings[0].StartupIPs[0], ":") {
		t.Fatal("IPv6 voter identity lost")
	}
}

func TestSplitProcessesRequireBothDatabasesOnSameFiles(t *testing.T) {
	f := newFixture(1)
	spec := &f.shared.Spec.Template.Spec
	base := spec.Containers[0]
	spec.Containers = nil
	for i, role := range []string{"manager", "nb", "sb", "northd"} {
		c := base.DeepCopy()
		if i > 0 {
			c.Name = "ovn-" + role
		}
		c.Env = append(c.Env, corev1.EnvVar{Name: "OVN_CENTRAL_COMPONENT", Value: role})
		spec.Containers = append(spec.Containers, *c)
	}
	f.pods[0].Spec = *spec.DeepCopy()
	f.pods[0].Spec.NodeName = f.nodes[0].Name
	f.pods[0].Status.ContainerStatuses = nil
	s := f.success(t)
	if s.ImageDigest != "" || !strings.Contains(strings.Join(s.Drift, " "), "digest") {
		t.Fatal("missing registry digest was hidden")
	}
	spec.Containers[2].VolumeMounts[0].Name = "other-files"
	spec.Volumes = append(spec.Volumes, corev1.Volume{Name: "other-files", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/srv/different"}}})
	expectFailure(t, f, "conflicting Central database hostPath")
}

func TestSourceImageTagOnMixedArchitectures(t *testing.T) {
	f := newFixture(3)
	for _, node := range f.nodes {
		node.Status.NodeInfo.Architecture = "amd64"
	}
	f.pods[0].Status.ContainerStatuses[0].ImageID = "mirror.example/acp/kube-ovn@sha256:" + strings.Repeat("b", 64)
	expectFailure(t, f, "different digests")
	f.nodes[0].Status.NodeInfo.Architecture = ""
	expectFailure(t, f, "unknown architecture")
	f.nodes[0].Status.NodeInfo.Architecture = "arm64"
	source := f.success(t)
	if source.ImageDigest != "" {
		t.Fatalf("picked one platform's digest for a multi-architecture tag: %q", source.ImageDigest)
	}
	if hash := f.success(t).Hash; hash != source.Hash {
		t.Fatal("the source hash changed across identical imports")
	}
	f.pods[0].Status.ContainerStatuses[0].ImageID = "mirror.example/acp/kube-ovn@sha256:" + strings.Repeat("c", 64)
	if hash := f.success(t).Hash; hash == source.Hash {
		t.Fatal("the source hash omitted a platform's image ID")
	}
}

func TestSourceHashIgnoresLeaderAndEquivalentPodChanges(t *testing.T) {
	f := newFixture(3)
	original := f.success(t)
	delete(f.pods[0].Labels, "ovn-nb-leader")
	pod := f.pods[2]
	pod.UID = "replacement-on-same-binding"
	pod.Labels["ovn-nb-leader"] = "true"
	ep := &f.slices[0].Endpoints[0]
	ep.TargetRef.Name = pod.Name
	ep.TargetRef.UID = pod.UID
	ep.Addresses = []string{pod.Status.PodIP}
	if f.success(t).Hash != original.Hash {
		t.Fatal("volatile Pod state changed the source hash")
	}
	f.nodes[2].UID = "replacement-host"
	if f.success(t).Hash == original.Hash {
		t.Fatal("host identity did not change the source hash")
	}
}
