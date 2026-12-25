package render

import (
	"embed"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/yaml"
)

// The assets are native manifests derived from the qualified Kube-OVN v2
// templates. The Operator embeds and overlays them directly so reconciliation
// never invokes Helm or depends on a live Chart release.
//
//go:embed components_assets/*.yaml
var componentAssets embed.FS

const (
	componentControllerAsset      = "components_assets/controller.yaml"
	componentMonitorAsset         = "components_assets/monitor.yaml"
	componentOVSAsset             = "components_assets/ovs.yaml"
	componentOVSDPDKAsset         = "components_assets/ovs_dpdk.yaml"
	componentCNIAsset             = "components_assets/cni.yaml"
	componentCNITProxyAsset       = "components_assets/cni_tproxy.yaml"
	componentCNIIPSecAsset        = "components_assets/cni_ipsec.yaml"
	componentCNIIPSecTProxyAsset  = "components_assets/cni_ipsec_tproxy.yaml"
	componentPingerAsset          = "components_assets/pinger.yaml"
	componentInterconnectionAsset = "components_assets/ic.yaml"
)

func componentLoadDeployment(asset string) (*appsv1.Deployment, error) {
	data, err := componentAssets.ReadFile(asset)
	if err != nil {
		return nil, fmt.Errorf("read embedded deployment %s: %w", asset, err)
	}
	deployment := &appsv1.Deployment{}
	if err := yaml.Unmarshal(data, deployment); err != nil {
		return nil, fmt.Errorf("decode embedded deployment %s: %w", asset, err)
	}
	return deployment, nil
}

func componentLoadDaemonSet(asset string) (*appsv1.DaemonSet, error) {
	data, err := componentAssets.ReadFile(asset)
	if err != nil {
		return nil, fmt.Errorf("read embedded daemonset %s: %w", asset, err)
	}
	daemonSet := &appsv1.DaemonSet{}
	if err := yaml.Unmarshal(data, daemonSet); err != nil {
		return nil, fmt.Errorf("decode embedded daemonset %s: %w", asset, err)
	}
	return daemonSet, nil
}
