package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

const (
	policyAPIGroup          = "policy.networking.k8s.io"
	policyAPIsUnavailable   = "PolicyAPIsUnavailable"
	policyAPIVersionAlpha1  = "v1alpha1"
	policyAPIVersionAlpha2  = "v1alpha2"
	policyAPIVersionBeta1   = "v1beta1"
	adminNetworkPolicyCRD   = "adminnetworkpolicies.policy.networking.k8s.io"
	baselineAdminPolicyCRD  = "baselineadminnetworkpolicies.policy.networking.k8s.io"
	clusterNetworkPolicyCRD = "clusternetworkpolicies.policy.networking.k8s.io"
)

type policyAPI struct {
	crdName string
	kind    string
	version string
}

var (
	adminNetworkPolicyAPI         = policyAPI{crdName: adminNetworkPolicyCRD, kind: "AdminNetworkPolicy", version: policyAPIVersionAlpha1}
	baselineAdminNetworkPolicyAPI = policyAPI{
		crdName: baselineAdminPolicyCRD, kind: "BaselineAdminNetworkPolicy", version: policyAPIVersionAlpha1,
	}
	clusterNetworkPolicyAPI = policyAPI{
		crdName: clusterNetworkPolicyCRD, kind: "ClusterNetworkPolicy", version: policyAPIVersionBeta1,
	}
	requiredPolicyAPIs = []policyAPI{adminNetworkPolicyAPI, baselineAdminNetworkPolicyAPI, clusterNetworkPolicyAPI}
)

func (a policyAPI) String() string {
	return fmt.Sprintf("%s/%s %s (%s)", policyAPIGroup, a.version, a.kind, a.crdName)
}

func (a policyAPI) groupKind() schema.GroupKind {
	return schema.GroupKind{Group: policyAPIGroup, Kind: a.kind}
}

type policyUnavailableError struct {
	api    policyAPI
	detail string
}

func (e *policyUnavailableError) Error() string {
	return fmt.Sprintf("required Network Policy API %s is unavailable: %s", e.api, e.detail)
}

func unavailablePolicy(api policyAPI, detail string) error {
	return &policyUnavailableError{api: api, detail: detail}
}

func policyAPIsEnabled(config map[string]any) (bool, error) {
	features, ok := config["features"].(map[string]any)
	if !ok || features == nil {
		return false, nil
	}
	raw, exists := features["enableAnp"]
	if !exists || raw == nil {
		return false, nil
	}
	enabled, ok := raw.(bool)
	if !ok {
		return false, errors.New("features.enableAnp must be a boolean")
	}
	return enabled, nil
}

func crdEstablished(crd *apiextv1.CustomResourceDefinition) bool {
	return slices.ContainsFunc(crd.Status.Conditions, func(condition apiextv1.CustomResourceDefinitionCondition) bool {
		return condition.Type == apiextv1.Established && condition.Status == apiextv1.ConditionTrue
	})
}

func policyVersionServed(crd *apiextv1.CustomResourceDefinition, version string) bool {
	return slices.ContainsFunc(crd.Spec.Versions, func(candidate apiextv1.CustomResourceDefinitionVersion) bool {
		return candidate.Name == version && candidate.Served
	})
}

func readPolicyCRD(ctx context.Context, p *model.Pass, name string) (*apiextv1.CustomResourceDefinition, bool, error) {
	crd := &apiextv1.CustomResourceDefinition{}
	if err := p.Client.Get(ctx, client.ObjectKey{Name: name}, crd); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return crd, true, nil
}

func checkPolicyDiscovery(p *model.Pass, api policyAPI) error {
	mapper := p.Client.RESTMapper()
	if mapper == nil {
		return unavailablePolicy(api, "RESTMapper is unavailable")
	}
	if _, err := mapper.RESTMapping(api.groupKind(), api.version); err != nil {
		if meta.IsNoMatchError(err) {
			return unavailablePolicy(api, fmt.Sprintf("version %s is not discoverable", api.version))
		}
		return err
	}
	return nil
}

func checkPolicyCRD(api policyAPI, crd *apiextv1.CustomResourceDefinition) error {
	if crd.Spec.Group != policyAPIGroup || crd.Spec.Names.Kind != api.kind {
		return unavailablePolicy(api, fmt.Sprintf("CustomResourceDefinition defines %s %s", crd.Spec.Group, crd.Spec.Names.Kind))
	}
	if !crdEstablished(crd) {
		return unavailablePolicy(api, "CustomResourceDefinition is not Established")
	}
	if !policyVersionServed(crd, api.version) {
		return unavailablePolicy(api, fmt.Sprintf("version %s is not served", api.version))
	}
	return nil
}

func checkPolicyAPI(ctx context.Context, p *model.Pass, api policyAPI) error {
	crd, found, err := readPolicyCRD(ctx, p, api.crdName)
	if err != nil {
		return err
	}
	if !found {
		return unavailablePolicy(api, "CustomResourceDefinition is missing")
	}
	if err := checkPolicyCRD(api, crd); err != nil {
		return err
	}
	return checkPolicyDiscovery(p, api)
}

func legacyClusterNetworkPolicy(crd *apiextv1.CustomResourceDefinition) bool {
	if len(crd.Spec.Versions) != 1 {
		return false
	}
	version := crd.Spec.Versions[0]
	return version.Name == policyAPIVersionAlpha2 && version.Served && version.Storage
}

func dryRunClusterNetworkPolicyUpgrade(
	ctx context.Context,
	p *model.Pass,
	live *apiextv1.CustomResourceDefinition,
) error {
	target, err := render.ClusterNetworkPolicyCRD()
	if err != nil {
		return err
	}
	candidate := live.DeepCopy()
	candidate.Spec = *target.Spec.DeepCopy()
	if candidate.Spec.Conversion == nil {
		candidate.Spec.Conversion = live.Spec.Conversion.DeepCopy()
	}
	candidate.Spec.PreserveUnknownFields = live.Spec.PreserveUnknownFields
	if err := p.Client.Update(ctx, candidate, client.DryRunAll); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return unavailablePolicy(
			clusterNetworkPolicyAPI,
			fmt.Sprintf("in-place upgrade to serve and store %s was rejected: %v", policyAPIVersionBeta1, err),
		)
	}
	return nil
}

func policyFailure(p *model.Pass, err error) (model.Result, error) {
	var unavailable *policyUnavailableError
	if !errors.As(err, &unavailable) {
		return model.Result{}, err
	}
	message := unavailable.Error()
	if adopting(p) {
		if p.State != nil && p.State.Adoption != nil {
			p.State.Adoption["reason"] = policyAPIsUnavailable
			p.State.Adoption["message"] = message
		}
		if p.Status != nil {
			adoption := section(p.Status, "adoption")
			adoption["reason"] = policyAPIsUnavailable
			adoption["message"] = message
			if p.Installation != nil {
				adoption["observedGeneration"] = p.Installation.GetGeneration()
			}
		}
	}
	return blocked(policyAPIsUnavailable, unavailable), nil
}

// preflightPolicyAPIs validates external policy API prerequisites before any
// finalizer, transfer, version pin or network write. Fresh installations never
// mutate policy CRDs; adopted installations may validate a legacy
// ClusterNetworkPolicy upgrade with a server-side dry-run.
func preflightPolicyAPIs(ctx context.Context, p *model.Pass) (model.Result, error) {
	enabled, err := policyAPIsEnabled(p.Config)
	if err != nil {
		return model.Result{}, err
	}
	if !enabled {
		return model.Result{Done: true}, nil
	}
	if adopting(p) {
		return preflightAdoptedPolicyAPIs(ctx, p)
	}
	for _, api := range requiredPolicyAPIs {
		if err := checkPolicyAPI(ctx, p, api); err != nil {
			return policyFailure(p, err)
		}
	}
	return model.Result{Done: true}, nil
}

func preflightAdoptedPolicyAPIs(ctx context.Context, p *model.Pass) (model.Result, error) {
	for _, api := range []policyAPI{adminNetworkPolicyAPI, baselineAdminNetworkPolicyAPI} {
		if err := checkPolicyAPI(ctx, p, api); err != nil {
			return policyFailure(p, err)
		}
	}
	crd, found, err := readPolicyCRD(ctx, p, clusterNetworkPolicyCRD)
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI, "CustomResourceDefinition is missing"))
	}
	if crd.Spec.Group != policyAPIGroup || crd.Spec.Names.Kind != clusterNetworkPolicyAPI.kind {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI,
			fmt.Sprintf("CustomResourceDefinition defines %s %s", crd.Spec.Group, crd.Spec.Names.Kind)))
	}
	if !crdEstablished(crd) {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI, "CustomResourceDefinition is not Established"))
	}
	if policyVersionServed(crd, policyAPIVersionBeta1) {
		if err := checkPolicyDiscovery(p, clusterNetworkPolicyAPI); err != nil {
			return policyFailure(p, err)
		}
		return model.Result{Done: true}, nil
	}
	if !legacyClusterNetworkPolicy(crd) {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI,
			fmt.Sprintf("version %s is not served", policyAPIVersionBeta1)))
	}
	if err := dryRunClusterNetworkPolicyUpgrade(ctx, p, crd); err != nil {
		return policyFailure(p, err)
	}
	return model.Result{Done: true}, nil
}

// reconcilePolicyAPIs verifies prerequisites before consumer rollout and
// performs only the adopted legacy ClusterNetworkPolicy migration through the
// durable writer. Compatible external CRDs and all fresh-install CRDs are
// never rewritten.
func reconcilePolicyAPIs(ctx context.Context, p *model.Pass) (model.Result, error) {
	enabled, err := policyAPIsEnabled(p.Config)
	if err != nil {
		return model.Result{}, err
	}
	if !enabled {
		return model.Result{Done: true}, nil
	}
	if !adopting(p) {
		for _, api := range requiredPolicyAPIs {
			if err := checkPolicyAPI(ctx, p, api); err != nil {
				return policyFailure(p, err)
			}
		}
		return model.Result{Done: true}, nil
	}
	for _, api := range []policyAPI{adminNetworkPolicyAPI, baselineAdminNetworkPolicyAPI} {
		if err := checkPolicyAPI(ctx, p, api); err != nil {
			return policyFailure(p, err)
		}
	}
	crd, found, err := readPolicyCRD(ctx, p, clusterNetworkPolicyCRD)
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI, "CustomResourceDefinition is missing"))
	}
	if crd.Spec.Group != policyAPIGroup || crd.Spec.Names.Kind != clusterNetworkPolicyAPI.kind {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI,
			fmt.Sprintf("CustomResourceDefinition defines %s %s", crd.Spec.Group, crd.Spec.Names.Kind)))
	}
	if !legacyClusterNetworkPolicy(crd) {
		if err := checkPolicyCRD(clusterNetworkPolicyAPI, crd); err != nil {
			return policyFailure(p, err)
		}
		if err := checkPolicyDiscovery(p, clusterNetworkPolicyAPI); err != nil {
			return policyFailure(p, err)
		}
		return model.Result{Done: true}, nil
	}
	target, err := render.ClusterNetworkPolicyCRD()
	if err != nil {
		return model.Result{}, err
	}
	changed, err := p.Writer.Ensure(ctx, target)
	if err != nil {
		return model.Result{}, err
	}
	live, found, err := readPolicyCRD(ctx, p, clusterNetworkPolicyCRD)
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return policyFailure(p, unavailablePolicy(clusterNetworkPolicyAPI, "CustomResourceDefinition is missing"))
	}
	ready, err := crdReady(p.Client.RESTMapper(), target, live)
	if err != nil {
		return model.Result{}, err
	}
	if !ready {
		return model.Result{Changed: changed, Reason: "EstablishingCRDs", Message: target.Name}, nil
	}
	return model.Result{Done: true, Changed: changed}, nil
}
