package central

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/health"
	"github.com/kubeovn/kube-ovn-operator/pkg/journal"
	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func desiredDeployment(p *model.Pass, slot int, replicas int32) (*appsv1.Deployment, error) {
	if p.ReleasePaused() && p.State.Move["slot"] == model.SlotName(slot) {
		key := model.Key("Deployment", p.Namespace, model.CentralName(slot))
		entry := p.State.Inventory[key]
		var issued appsv1.Deployment
		if err := journal.Unpack(entry.Managed, &issued); err != nil {
			return nil, fmt.Errorf("read submitted template for %s: %w", key, err)
		}
		if issued.Name != model.CentralName(slot) || issued.Namespace != p.Namespace || entry.UID == "" {
			return nil, fmt.Errorf("missing accepted Deployment for %s", key)
		}
		issued.Spec.Replicas = &replicas
		if err := render.RebindCentral(&issued.Spec.Template.Spec, p.RenderInput, slot); err != nil {
			return nil, err
		}
		return &issued, nil
	}
	input := p.RenderInput
	input.Config = p.Config
	input.Namespace = p.Namespace
	input.UID = p.UID
	input.Bundle = p.Bundle
	input.Bindings = cloneBindings(p.Bindings)
	input.ServiceIPs = append([]string(nil), p.ServiceIPs...)
	input.Images = cloneStringMap(p.Images)
	input.AccountPullSecrets = cloneBoolMap(p.AccountPullSecrets)
	return render.Central(input, slot, replicas)
}

func liveDeployment(ctx context.Context, p *model.Pass, slot int) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	err := p.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: model.CentralName(slot)}, deployment)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read Central Deployment %s: %w", model.CentralName(slot), err)
	}
	return deployment, nil
}

func ensureSlotDeployment(ctx context.Context, p *model.Pass, slot int, replicas int32) (bool, error) {
	desired, err := desiredDeployment(p, slot, replicas)
	if err != nil {
		return false, err
	}
	live, err := liveDeployment(ctx, p, slot)
	if err != nil {
		return false, err
	}
	if live == nil && replicas == 0 {
		return false, nil
	}
	if live != nil {
		differs, err := deploymentNeedsUpdate(p, slot, desired, live)
		if err != nil {
			return false, err
		}
		if !differs {
			return false, nil
		}
	}
	changed, err := p.Writer.Ensure(ctx, desired)
	if err != nil {
		return false, fmt.Errorf("reconcile Central Deployment %s: %w", desired.Name, err)
	}
	return changed, nil
}

func deploymentNeedsUpdate(p *model.Pass, slot int, desired, live *appsv1.Deployment) (bool, error) {
	if live == nil {
		return true, nil
	}
	key := model.Key("Deployment", p.Namespace, model.CentralName(slot))
	if p.State.Inventory != nil {
		if entry, found := p.State.Inventory[key]; found {
			if entry.UID != "" && live.UID != entry.UID {
				return true, nil
			}
			if len(entry.Managed) > 0 {
				previous := &appsv1.Deployment{}
				if err := journal.Unpack(entry.Managed, previous); err != nil {
					return false, fmt.Errorf("decode previous %s template: %w", key, err)
				}
				if !equality.Semantic.DeepEqual(previous.Spec, desired.Spec) {
					return true, nil
				}
			}
		}
	}
	if deploymentReplicas(desired) != deploymentReplicas(live) || !health.DeploymentStrategyMatches(desired, live) {
		return true, nil
	}
	if !equality.Semantic.DeepEqual(desired.Spec.Selector, live.Spec.Selector) {
		return true, nil
	}
	matches, err := health.PodTemplateMatches(&desired.Spec.Template, &live.Spec.Template)
	if err != nil {
		return false, fmt.Errorf("compare Central Deployment %s template: %w", desired.Name, err)
	}
	return !matches, nil
}

func deploymentReplicas(deployment *appsv1.Deployment) int32 {
	if deployment == nil || deployment.Spec.Replicas == nil {
		return 1
	}
	return *deployment.Spec.Replicas
}

func templateSlots(ctx context.Context, p *model.Pass) ([]int, error) {
	differences := make([]int, 0, len(p.Bindings))
	for slot := range p.Bindings {
		desired, err := desiredDeployment(p, slot, 1)
		if err != nil {
			return nil, err
		}
		live, err := liveDeployment(ctx, p, slot)
		if err != nil {
			return nil, err
		}
		if live == nil {
			differences = append(differences, slot)
			continue
		}
		differs, err := deploymentNeedsUpdate(p, slot, desired, live)
		if err != nil {
			return nil, err
		}
		if differs {
			differences = append(differences, slot)
		}
	}
	return differences, nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneBoolMap(in map[string]bool) map[string]bool {
	if in == nil {
		return nil
	}
	out := make(map[string]bool, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
