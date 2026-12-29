package helmimport

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/version"
)

type account struct {
	manifest, live []corev1.LocalObjectReference
}

func referenceNames(refs []corev1.LocalObjectReference) []string {
	names := make([]string, len(refs))
	for i, r := range refs {
		names[i] = r.Name
	}
	return names
}

// Only templates and Helm-owned ServiceAccounts prove intent. Admission can
// inject an unrelated imagePullSecrets list into the actual running Pods.
func (s *snapshot) pullSecrets() error {
	var legacy []string
	if v := get(s.values, "global.registry.imagePullSecrets"); v != nil {
		a, ok := v.([]any)
		if !ok {
			return errors.New("global.registry.imagePullSecrets requires a list")
		}
		for _, item := range a {
			name, ok := item.(string)
			if !ok {
				return errors.New("global.registry.imagePullSecrets requires Secret names")
			}
			if name != "" {
				legacy = append(legacy, name)
			}
		}
	}
	var selected []string
	var first string
	mode := map[string]bool{}
	for _, w := range s.workloads {
		spec := &w.template.Spec
		sa := spec.ServiceAccountName
		if sa != w.manifest.Spec.ServiceAccountName && (sa != "default" || w.manifest.Spec.ServiceAccountName != "") {
			return fmt.Errorf("%s serviceAccountName changed from manifest", w.name)
		}
		names := referenceNames(spec.ImagePullSecrets)
		if len(names) == 0 && len(w.manifest.Spec.ImagePullSecrets) > 0 {
			return fmt.Errorf("%s lost explicit imagePullSecrets", w.name)
		}
		byAccount := false
		if acc, ok := s.accounts[sa]; ok && len(names) == 0 && len(acc.manifest) > 0 {
			expected := referenceNames(acc.manifest)
			if !slices.Equal(legacy, expected) {
				return fmt.Errorf("%s ServiceAccount %s imagePullSecrets do not match release values", w.name, sa)
			}
			// Preserve external additions without taking ownership of them.
			for _, ref := range acc.live {
				if slices.Contains(expected, ref.Name) {
					names = append(names, ref.Name)
				}
			}
			if !slices.Equal(names, expected) {
				return fmt.Errorf("%s ServiceAccount %s lost release imagePullSecrets", w.name, sa)
			}
			byAccount = true
			s.AccountPullSecrets[sa] = true
		}
		if prev, ok := mode[sa]; ok && prev != byAccount {
			return fmt.Errorf("conflicting template and ServiceAccount pull secret placement for %s", sa)
		}
		mode[sa] = byAccount
		if first != "" && !slices.Equal(names, selected) {
			return fmt.Errorf("image.pullSecrets cannot represent both %s and %s", first, w.name)
		}
		first, selected = w.name, names
	}
	if len(selected) > 0 {
		refs := make([]any, len(selected))
		for i, name := range selected {
			if len(validation.IsDNS1123Subdomain(name)) != 0 || slices.Contains(selected[:i], name) {
				return errors.New("invalid or duplicate image.pullSecrets name")
			}
			refs[i] = name
		}
		put(s.Config, "image.pullSecrets", refs)
	}
	return nil
}

var digestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func parseImage(ref string) (location, tag, digest string, err error) {
	location, digest, hasDigest := strings.Cut(ref, "@")
	if hasDigest && !digestPattern.MatchString(digest) || strings.ContainsAny(location, " \t\n?#") || strings.Contains(location, "//") {
		return "", "", "", errors.New("unsupported image reference or digest")
	}
	slash := strings.LastIndex(location, "/")
	if i := strings.LastIndex(location, ":"); i > slash {
		tag, location = location[i+1:], location[:i]
	}
	if slash <= 0 || slash == len(location)-1 || tag == "" && digest == "" {
		return "", "", "", errors.New("source image requires a registry, repository and tag or digest")
	}
	return location, tag, digest, nil
}

func (s *snapshot) sourceImages() error {
	for _, key := range []string{"global.registry.password", "global.registry.token", "image.password", "image.token"} {
		if v := get(s.values, key); v != nil && v != "" {
			return errors.New("inline registry credentials cannot be imported safely")
		}
	}
	main := s.Shared.Spec.Template.Spec.Containers[0].Image
	location, tag, digest, err := parseImage(main)
	if err != nil {
		return fmt.Errorf("ovn-central: %w", err)
	}
	registry, repo, _ := strings.Cut(location, "/")
	if prefix, ok := get(s.values, "global.registry.address").(string); ok && prefix != "" && strings.HasPrefix(location, prefix+"/") {
		registry, repo = prefix, strings.TrimPrefix(location, prefix+"/")
	}
	put(s.Config, "image.registry", registry)
	put(s.Config, "image.repositories.kubeovn", repo)
	app := s.release.Chart.Metadata.AppVersion
	if tag == "" {
		tag, _ = get(s.values, "global.images.kubeovn.tag").(string)
		if tag == "" {
			tag = app
		}
	}
	if _, err := version.ParseSemantic(tag); err != nil {
		return errors.New("cannot verify Kube-OVN component version from source image")
	}
	s.Version = "v" + strings.TrimPrefix(tag, "v")
	if app != "" {
		if _, err := version.ParseSemantic(app); err != nil {
			return errors.New("invalid Kube-OVN chart appVersion")
		}
	}
	if app != "" && s.Version != "v"+strings.TrimPrefix(app, "v") {
		s.Drift = append(s.Drift, "deployed component version differs from chart appVersion")
	}
	for _, w := range s.workloads {
		spec := &w.template.Spec
		for _, c := range w.manifest.Spec.Containers {
			_, expected, _, err := parseImage(c.Image)
			if err != nil || w.component != "dpdk" && expected != "" && strings.TrimPrefix(expected, "v") != strings.TrimPrefix(tag, "v") {
				return fmt.Errorf("%s source image version differs from deployed Helm manifest", w.name)
			}
		}
		for _, group := range [][]corev1.Container{spec.Containers, spec.InitContainers} {
			for _, c := range group {
				if c.Image != main {
					loc, _, _, err := parseImage(c.Image)
					if w.component != "dpdk" || err != nil || loc != location {
						return fmt.Errorf("image.repositories.kubeovn cannot reproduce image for %s/%s", w.name, c.Name)
					}
				}
				s.images[w.name+"/"+c.Name] = c.Image
				if c.ImagePullPolicy != "" {
					if err := s.observe("image.pullPolicy", string(c.ImagePullPolicy)); err != nil {
						return fmt.Errorf("%s: %w", w.name, err)
					}
				}
			}
		}
	}
	architectures := make(map[string]string, len(s.nodes))
	for i := range s.nodes {
		node := &s.nodes[i]
		architectures[node.Name] = node.Status.NodeInfo.Architecture
	}
	byArch := map[string]string{}
	for _, p := range s.pods {
		for _, c := range p.Spec.Containers {
			if c.Image != main {
				return fmt.Errorf("central Pod %s image differs from Deployment", p.Name)
			}
		}
		for _, status := range p.Status.ContainerStatuses {
			// CRIs can return a config hash rather than a pullable digest.
			// Only repo@sha256 IDs identify a registry image.
			_, id, ok := strings.Cut(status.ImageID, "@")
			if !ok {
				continue
			}
			if !digestPattern.MatchString(id) {
				return errors.New("invalid Central imageID digest")
			}
			s.images["node/"+p.Spec.NodeName+"/"+status.Name] = id
			if digest != "" {
				// Preserve an explicitly pinned index even if the runtime
				// reports its platform-specific child manifest.
				continue
			}
			arch := architectures[p.Spec.NodeName]
			if previous := byArch[arch]; previous != "" && previous != id {
				return errors.New("central Pods report different digests for the same image tag and architecture")
			}
			byArch[arch] = id
		}
	}
	if digest == "" && len(byArch) == 0 {
		s.Drift = append(s.Drift, "Central image has no verifiable registry digest")
	}
	// Different platforms can resolve the same tag to distinct manifests.
	// Keep those IDs in the source hash without choosing one for all nodes.
	for _, id := range byArch {
		if digest != "" && digest != id {
			if byArch[""] != "" {
				return errors.New("central Pods report different digests for the same image tag with unknown architecture")
			}
			digest = ""
			break
		}
		digest = id
	}
	s.ImageDigest = digest
	if s.natImage != "" {
		loc, _, _, err := parseImage(s.natImage)
		if err != nil || !strings.HasPrefix(loc, registry+"/") {
			return errors.New("image.repositories.natGw cannot reproduce source NAT image")
		}
		put(s.Config, "image.repositories.natGw", strings.TrimPrefix(loc, registry+"/"))
		s.images["ovn-vpc-nat-config"] = s.natImage
	}
	return s.pullSecrets()
}
