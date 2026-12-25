package health

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	mixedVersionWarningStart = "Mixed component versions are running: "
	mixedVersionWarningEnd   = " New OVN flow programming may be inconsistent until all components converge on one version."
)

// SplitMixedVersionWarning removes operator-owned version warning suffixes from
// a status message. Only a complete trailing warning is recognized so ordinary
// message text is never rewritten as warning metadata.
func SplitMixedVersionWarning(message string) (string, string) {
	rest := strings.TrimSpace(message)
	warning := ""
	for {
		start := strings.LastIndex(rest, mixedVersionWarningStart)
		if start < 0 {
			break
		}
		candidate := rest[start:]
		end := strings.Index(candidate, mixedVersionWarningEnd)
		if end < 0 {
			break
		}
		end += len(mixedVersionWarningEnd)
		if end != len(candidate) {
			break
		}
		if warning == "" {
			warning = candidate
		}
		rest = strings.TrimSpace(rest[:start])
	}
	return rest, warning
}

// MergeMixedVersionWarning appends one version warning while retaining any
// other operator status text.
func MergeMixedVersionWarning(message, warning string) string {
	base, _ := SplitMixedVersionWarning(message)
	warning = strings.TrimSpace(warning)
	if warning == "" {
		return base
	}
	if _, embedded := SplitMixedVersionWarning(warning); embedded != "" {
		warning = embedded
	}
	return joinMessageParts(base, warning)
}

func joinMessageParts(left, right string) string {
	left, right = strings.TrimSpace(left), strings.TrimSpace(right)
	switch {
	case left == "":
		return right
	case right == "":
		return left
	default:
		return left + " " + right
	}
}

func mixedVersionWarning(components map[string]map[string]struct{}) string {
	all := map[string]struct{}{}
	for _, versions := range components {
		for version := range versions {
			all[version] = struct{}{}
		}
	}
	if len(all) < 2 {
		return ""
	}
	names := make([]string, 0, len(components))
	for name, versions := range components {
		if len(versions) != 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		versions := make([]string, 0, len(components[name]))
		for version := range components[name] {
			versions = append(versions, version)
		}
		slices.Sort(versions)
		parts = append(parts, fmt.Sprintf("%s=[%s]", name, strings.Join(versions, ", ")))
	}
	return mixedVersionWarningStart + strings.Join(parts, ", ") + "." + mixedVersionWarningEnd
}

func observedVersionWarning(p *model.Pass, items []*workloadResult) string {
	known := knownImageVersions(p)
	byComponent := map[string]map[string]struct{}{}
	seen := map[string]bool{}
	add := func(component string, pod *corev1.Pod) {
		version := observedPodVersion(pod, component, known)
		if version == "" {
			return
		}
		key := string(pod.UID)
		if key == "" {
			key = pod.Namespace + "/" + pod.Name
		}
		if seen[key] {
			return
		}
		seen[key] = true
		if byComponent[component] == nil {
			byComponent[component] = map[string]struct{}{}
		}
		byComponent[component][version] = struct{}{}
	}
	for _, item := range items {
		for _, pod := range item.livePods {
			add(item.name, pod)
		}
	}
	if p != nil {
		for _, pod := range p.Pods {
			if pod == nil {
				continue
			}
			key := string(pod.UID)
			if key == "" {
				key = pod.Namespace + "/" + pod.Name
			}
			if seen[key] {
				continue
			}
			// During adoption the shared ovn-central Pods are not workload
			// targets yet. Observe already selected them using owner UIDs.
			add("ovn-central", pod)
		}
	}
	return mixedVersionWarning(byComponent)
}

func observedPodVersion(pod *corev1.Pod, workloadName string, known map[string]string) string {
	container, status := runningPrimaryPodContainer(pod, workloadName)
	if container == nil || status == nil {
		return ""
	}
	var candidates []string
	if version := strings.TrimSpace(pod.Labels["app.kubernetes.io/version"]); version != "" {
		candidates = append(candidates, version)
	}
	if version := known[imageReferenceDigest(container.Image)]; version != "" {
		candidates = append(candidates, version)
	}
	if version := known[imageIDDigest(status.ImageID)]; version != "" {
		candidates = append(candidates, version)
	}
	if tag := versionFromImage(container.Image); versionTag(tag) {
		candidates = append(candidates, tag)
	}
	version := ""
	for _, candidate := range candidates {
		if version == "" {
			version = candidate
			continue
		}
		if candidate != version {
			// Conflicting evidence does not identify a running version.
			return ""
		}
	}
	return version
}

func runningPrimaryPodContainer(pod *corev1.Pod, workloadName string) (*corev1.Container, *corev1.ContainerStatus) {
	if pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return nil, nil
	}
	container := primaryPodContainer(&pod.Spec, workloadName)
	if container == nil {
		return nil, nil
	}
	status := podContainerStatus(pod, container.Name)
	if status == nil || status.State.Running == nil {
		return nil, nil
	}
	return container, status
}

func primaryPodContainer(spec *corev1.PodSpec, workloadName string) *corev1.Container {
	if spec == nil {
		return nil
	}
	if workloadName != "" {
		for i := range spec.Containers {
			if spec.Containers[i].Name == workloadName {
				return &spec.Containers[i]
			}
		}
	}
	if len(spec.Containers) == 0 {
		return nil
	}
	return &spec.Containers[0]
}

func podContainerStatus(pod *corev1.Pod, name string) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

func versionTag(tag string) bool {
	tag = strings.TrimSpace(tag)
	if tag == "" || strings.EqualFold(tag, "latest") {
		return false
	}
	digits := strings.TrimPrefix(tag, "v")
	return digits != "" && digits[0] >= '0' && digits[0] <= '9'
}

func imageReferenceDigest(image string) string {
	image = strings.TrimSpace(image)
	at := strings.LastIndexByte(image, '@')
	if at < 0 {
		return ""
	}
	digest := strings.ToLower(image[at+1:])
	if !validSHA256Digest(digest) {
		return ""
	}
	return digest
}

func imageIDDigest(imageID string) string {
	imageID = strings.ToLower(strings.TrimSpace(imageID))
	at := strings.LastIndex(imageID, "sha256:")
	if at < 0 {
		return ""
	}
	digest := imageID[at:]
	if !validSHA256Digest(digest) {
		return ""
	}
	return digest
}

func validSHA256Digest(digest string) bool {
	if len(digest) != len("sha256:")+64 || !strings.HasPrefix(digest, "sha256:") {
		return false
	}
	for _, r := range digest[len("sha256:"):] {
		if !strings.ContainsRune("0123456789abcdef", r) {
			return false
		}
	}
	return true
}

type digestVersion struct {
	version  string
	conflict bool
}

func knownImageVersions(p *model.Pass) map[string]string {
	catalog := map[string]*digestVersion{}
	add := func(digest, version string) {
		digest = imageIDDigest(digest)
		version = strings.TrimSpace(version)
		if digest == "" || version == "" {
			return
		}
		existing := catalog[digest]
		if existing == nil {
			catalog[digest] = &digestVersion{version: version}
			return
		}
		if existing.version != version {
			existing.conflict = true
		}
	}
	addBundle := func(bundle model.Bundle) {
		for _, digest := range bundle.Digests {
			add(digest, bundle.Version)
		}
	}
	if p != nil {
		addBundle(p.Bundle)
		if p.State != nil {
			if p.State.Applied != nil {
				addBundle(p.State.Applied.Bundle)
			}
			if p.State.Release != nil {
				addBundle(*p.State.Release)
			}
			addAdoptionDigests(add, p.State.Adoption, p.Bundle.Version)
			addAdoptionDigests(add, p.State.LastAdoption, p.Bundle.Version)
			if completed, ok := p.State.Upgrade["completed"].(map[string]any); ok {
				add(asString(completed["sourceImageDigest"]), asString(completed["fromVersion"]))
				add(asString(completed["targetImageDigest"]), asString(completed["toVersion"]))
			}
		}
		if p.Status != nil {
			add(asString(p.Status["imageDigest"]), asString(p.Status["currentVersion"]))
			upgrade := asMap(p.Status["upgrade"])
			add(asString(upgrade["sourceImageDigest"]), asString(upgrade["fromVersion"]))
			add(asString(upgrade["targetImageDigest"]), asString(upgrade["toVersion"]))
			adoption := asMap(p.Status["adoption"])
			addAdoptionDigests(add, adoption, p.Bundle.Version)
		}
	}
	known := make(map[string]string, len(catalog))
	for digest, entry := range catalog {
		if !entry.conflict {
			known[digest] = entry.version
		}
	}
	return known
}

func addAdoptionDigests(add func(string, string), state map[string]any, fallbackVersion string) {
	if len(state) == 0 {
		return
	}
	// A source digest without its observed version is not enough to infer
	// which version the old Pods run. The target belongs to this bundle and
	// may safely use its fallback version.
	add(asString(state["sourceImageDigest"]), asString(state["detectedVersion"]))
	targetVersion := asString(state["targetVersion"])
	if targetVersion == "" {
		targetVersion = fallbackVersion
	}
	add(asString(state["targetImageDigest"]), targetVersion)
}
