package config

import (
	"fmt"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metavalidation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

const (
	required  = "requiredDuringSchedulingIgnoredDuringExecution"
	preferred = "preferredDuringSchedulingIgnoredDuringExecution"
)

func validateAffinity(path string, raw object) error {
	if raw == nil {
		return nil
	}
	var affinity corev1.Affinity
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &affinity); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if node := affinity.NodeAffinity; node != nil {
		base := path + ".nodeAffinity."
		if req := node.RequiredDuringSchedulingIgnoredDuringExecution; req != nil {
			if len(req.NodeSelectorTerms) == 0 {
				return fmt.Errorf("%s%s.nodeSelectorTerms cannot be empty", base, required)
			}
			for i, term := range req.NodeSelectorTerms {
				if err := validateNodeTerm(fmt.Sprintf("%s%s.nodeSelectorTerms[%d]", base, required, i), term); err != nil {
					return err
				}
			}
		}
		for i, pref := range node.PreferredDuringSchedulingIgnoredDuringExecution {
			p := fmt.Sprintf("%s%s[%d]", base, preferred, i)
			if pref.Weight < 1 || pref.Weight > 100 {
				return fmt.Errorf("%s.weight must be in [1,100]", p)
			}
			if err := validateNodeTerm(p+".preference", pref.Preference); err != nil {
				return err
			}
		}
	}
	if pod := affinity.PodAffinity; pod != nil {
		if err := validatePodTerms(path+".podAffinity.", pod.RequiredDuringSchedulingIgnoredDuringExecution, pod.PreferredDuringSchedulingIgnoredDuringExecution); err != nil {
			return err
		}
	}
	if anti := affinity.PodAntiAffinity; anti != nil {
		return validatePodTerms(path+".podAntiAffinity.", anti.RequiredDuringSchedulingIgnoredDuringExecution, anti.PreferredDuringSchedulingIgnoredDuringExecution)
	}
	return nil
}

func validateNodeTerm(path string, term corev1.NodeSelectorTerm) error {
	for i, r := range term.MatchFields {
		p := fmt.Sprintf("%s.matchFields[%d]", path, i)
		if r.Key != "metadata.name" || (r.Operator != "In" && r.Operator != "NotIn") || len(r.Values) != 1 {
			return fmt.Errorf("%s requires metadata.name with In or NotIn and one value", p)
		}
		if err := checkName(p+".values[0]", r.Values[0], validation.IsDNS1123Subdomain(r.Values[0])); err != nil {
			return err
		}
	}
	for i, r := range term.MatchExpressions {
		p := fmt.Sprintf("%s.matchExpressions[%d]", path, i)
		if err := checkName(p+".key", r.Key, validation.IsQualifiedName(r.Key)); err != nil {
			return err
		}
		switch r.Operator {
		case "In", "NotIn":
			if len(r.Values) == 0 {
				return fmt.Errorf("%s.values cannot be empty for %s", p, r.Operator)
			}
		case "Exists", "DoesNotExist":
			if len(r.Values) != 0 {
				return fmt.Errorf("%s.values must be empty for %s", p, r.Operator)
			}
		case "Gt", "Lt":
			if len(r.Values) != 1 {
				return fmt.Errorf("%s.values must contain one integer", p)
			}
			if _, err := strconv.ParseInt(r.Values[0], 10, 64); err != nil {
				return fmt.Errorf("%s.values[0]: %w", p, err)
			}
		default:
			return fmt.Errorf("%s.operator is not a supported node selector operator", p)
		}
		for j, v := range r.Values {
			if err := checkName(fmt.Sprintf("%s.values[%d]", p, j), v, validation.IsValidLabelValue(v)); err != nil {
				return err
			}
		}
	}
	return nil
}

func validatePodTerms(base string, req []corev1.PodAffinityTerm, pref []corev1.WeightedPodAffinityTerm) error {
	for i, term := range req {
		if err := validatePodTerm(fmt.Sprintf("%s%s[%d]", base, required, i), term); err != nil {
			return err
		}
	}
	for i, term := range pref {
		p := fmt.Sprintf("%s%s[%d]", base, preferred, i)
		if term.Weight < 1 || term.Weight > 100 {
			return fmt.Errorf("%s.weight must be in [1,100]", p)
		}
		if err := validatePodTerm(p+".podAffinityTerm", term.PodAffinityTerm); err != nil {
			return err
		}
	}
	return nil
}

func validatePodTerm(path string, t corev1.PodAffinityTerm) error {
	if err := checkName(path+".topologyKey", t.TopologyKey, validation.IsQualifiedName(t.TopologyKey)); err != nil {
		return err
	}
	for i, ns := range t.Namespaces {
		if err := checkName(fmt.Sprintf("%s.namespaces[%d]", path, i), ns, validation.IsDNS1123Label(ns)); err != nil {
			return err
		}
	}
	opts := metavalidation.LabelSelectorValidationOptions{}
	if errs := metavalidation.ValidateLabelSelector(t.LabelSelector, opts, field.NewPath(path+".labelSelector")); len(errs) > 0 {
		return errs.ToAggregate()
	}
	if errs := metavalidation.ValidateLabelSelector(t.NamespaceSelector, opts, field.NewPath(path+".namespaceSelector")); len(errs) > 0 {
		return errs.ToAggregate()
	}
	seen := map[string]bool{}
	if t.LabelSelector != nil {
		for k := range t.LabelSelector.MatchLabels {
			seen[k] = true
		}
		for _, e := range t.LabelSelector.MatchExpressions {
			seen[e.Key] = true
		}
	}
	for name, keys := range map[string][]string{"matchLabelKeys": t.MatchLabelKeys, "mismatchLabelKeys": t.MismatchLabelKeys} {
		for i, k := range keys {
			p := fmt.Sprintf("%s.%s[%d]", path, name, i)
			if t.LabelSelector == nil || seen[k] {
				return fmt.Errorf("%s requires a labelSelector and a distinct key", p)
			}
			if err := checkName(p, k, validation.IsQualifiedName(k)); err != nil {
				return err
			}
			seen[k] = true
		}
	}
	return nil
}
