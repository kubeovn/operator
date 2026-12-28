package render

import (
	"embed"
	"fmt"
	"sort"
	"strings"

	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const clusterNetworkPolicyCRDFile = "policy.networking.k8s.io_clusternetworkpolicies.yaml"

//go:embed assets/crds/*.yaml
var baseCRDData embed.FS

func baseCRDs(config map[string]any) ([]client.Object, error) {
	if _, err := baseConfigBool(config, false, "features", "enableAnp"); err != nil {
		return nil, err
	}
	entries, err := baseCRDData.ReadDir("assets/crds")
	if err != nil {
		return nil, fmt.Errorf("render base: read packaged CRDs: %w", err)
	}
	crds := make([]*apiextv1.CustomResourceDefinition, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".yaml") {
			continue
		}
		// Network Policy API CRDs are external prerequisites. Base must never
		// create, overwrite or take ownership of them. The packaged ClusterNetworkPolicy
		// manifest remains available for the adopted legacy v1alpha2 upgrade.
		if strings.HasPrefix(entry.Name(), "policy.networking.k8s.io_") {
			continue
		}
		crd, err := baseDecodeCRD(entry.Name())
		if err != nil {
			return nil, err
		}
		crds = append(crds, crd)
	}
	sort.Slice(crds, func(left, right int) bool {
		return crds[left].Name < crds[right].Name
	})
	objects := make([]client.Object, 0, len(crds))
	for _, crd := range crds {
		objects = append(objects, crd)
	}
	return objects, nil
}

// ClusterNetworkPolicyCRD returns a fresh copy of the packaged
// ClusterNetworkPolicy CRD used to upgrade an adopted legacy v1alpha2-only CRD
// in place before consumer rollout.
func ClusterNetworkPolicyCRD() (*apiextv1.CustomResourceDefinition, error) {
	return baseDecodeCRD(clusterNetworkPolicyCRDFile)
}

func baseDecodeCRD(name string) (*apiextv1.CustomResourceDefinition, error) {
	data, err := baseCRDData.ReadFile("assets/crds/" + name)
	if err != nil {
		return nil, fmt.Errorf("render base: read CRD %s: %w", name, err)
	}
	crd := &apiextv1.CustomResourceDefinition{}
	if err := yaml.Unmarshal(data, crd); err != nil {
		return nil, fmt.Errorf("render base: decode CRD %s: %w", name, err)
	}
	if crd.Kind != "CustomResourceDefinition" || crd.APIVersion != "apiextensions.k8s.io/v1" || crd.Name == "" {
		return nil, fmt.Errorf("render base: invalid CRD manifest %s", name)
	}
	crd.ResourceVersion = ""
	crd.UID = ""
	crd.Generation = 0
	crd.ManagedFields = nil
	crd.DeletionTimestamp = nil
	crd.DeletionGracePeriodSeconds = nil
	crd.Status = apiextv1.CustomResourceDefinitionStatus{}
	return crd, nil
}
