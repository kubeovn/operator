package adoption

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/render"
)

func previewRenderInput(p *model.Pass, images map[string]string) (model.RenderInput, []string) {
	input := p.RenderInput
	input.Config = deepCopyMap(p.Config)
	input.Namespace = p.Namespace
	input.UID = p.UID
	input.Bundle = p.Bundle
	input.Bindings = cloneBindings(p.State.Bindings)
	input.Images = maps.Clone(images)
	input.Legacy = true
	input.AccountPullSecrets = copyBoolMap(p.AccountPullSecrets)
	if len(input.AccountPullSecrets) == 0 {
		input.AccountPullSecrets = copyBoolMap(accountPullSecrets(p))
	}

	actual := serviceAddresses(p)
	if len(actual) == len(p.State.Bindings) && !slices.Contains(actual, "") {
		input.ServiceIPs = actual
		return input, nil
	}
	// Rendering workloads requires syntactically valid DB addresses even
	// before member Services exist. These addresses are replaced with stable
	// symbolic references before comparison and are never persisted or written.
	placeholders := make([]string, len(p.State.Bindings))
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("192.0.2.%d", 10+i)
	}
	input.ServiceIPs = placeholders
	return input, placeholders
}

func renderPreviewTargets(input model.RenderInput) (map[string]client.Object, error) {
	objects, err := render.Base(input)
	if err != nil {
		return nil, fmt.Errorf("render adoption preview base: %w", err)
	}
	components, err := render.Components(input)
	if err != nil {
		return nil, fmt.Errorf("render adoption preview components: %w", err)
	}
	objects = append(objects, components...)
	services, err := render.Services(input)
	if err != nil {
		return nil, fmt.Errorf("render adoption preview services: %w", err)
	}
	objects = append(objects, services...)
	for slot := range input.Bindings {
		deployment, err := render.Central(input, slot, 0)
		if err != nil {
			return nil, fmt.Errorf("render adoption preview %s: %w", model.CentralName(slot), err)
		}
		objects = append(objects, deployment)
	}

	out := make(map[string]client.Object, len(objects))
	for _, object := range objects {
		if object == nil {
			continue
		}
		kind := object.GetObjectKind().GroupVersionKind().Kind
		if kind == "" {
			return nil, fmt.Errorf("rendered adoption preview object %T has no kind", object)
		}
		key := model.Key(kind, object.GetNamespace(), object.GetName())
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("rendered adoption preview contains duplicate resource %s", key)
		}
		out[key] = object
	}
	return out, nil
}

func previewLiveSources(ctx context.Context, p *model.Pass) (map[string]*unstructured.Unstructured, error) {
	keys := make([]string, 0, len(p.State.Source))
	for key := range p.State.Source {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make(map[string]*unstructured.Unstructured, len(keys))
	for _, key := range keys {
		kind, namespace, name, err := splitSourceKey(key)
		if err != nil {
			return nil, err
		}
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(schema.FromAPIVersionAndKind(sourceAPIVersion(kind), kind))
		if err := p.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, live); err != nil {
			return nil, fmt.Errorf("read adoption preview source %s: %w", key, err)
		}
		if expected := p.State.Source[key]; expected != "" && live.GetUID() != expected {
			return nil, fmt.Errorf("source resource %s UID %q does not match verified inventory %q", key, live.GetUID(), expected)
		}
		out[key] = live
	}
	return out, nil
}

func previewSourceImages(live map[string]*unstructured.Unstructured) map[string]string {
	out := map[string]string{}
	keys := make([]string, 0, len(live))
	for key := range live {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		kind, _, name, err := splitSourceKey(key)
		if err != nil {
			continue
		}
		object := live[key]
		switch {
		case kind == "Deployment" && name == sharedDeploymentName:
			if image := firstContainerImage(object.Object); image != "" {
				out["kubeovn"] = image
			}
		case kind == "ConfigMap" && name == "ovn-vpc-nat-config":
			if image, found, err := unstructured.NestedString(object.Object, "data", "image"); err == nil && found && image != "" {
				out["natGw"] = image
			}
		case kind == "DaemonSet" && strings.Contains(name, "dpdk"):
			if image := firstContainerImage(object.Object); image != "" {
				out["dpdk"] = image
			}
		}
	}
	if out["kubeovn"] == "" {
		for _, key := range keys {
			kind, _, _, err := splitSourceKey(key)
			if err != nil || (kind != "Deployment" && kind != "DaemonSet") {
				continue
			}
			if image := firstContainerImage(live[key].Object); image != "" {
				out["kubeovn"] = image
				break
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func firstContainerImage(object map[string]any) string {
	containers, found, err := unstructured.NestedSlice(object, "spec", "template", "spec", "containers")
	if err != nil || !found {
		return ""
	}
	for _, raw := range containers {
		container, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if image, ok := container["image"].(string); ok && image != "" {
			return image
		}
	}
	return ""
}

func previewImageChanges(source, target map[string]string) []previewImageChange {
	components := make([]string, 0, len(source)+len(target))
	seen := map[string]bool{}
	for component := range source {
		seen[component] = true
		components = append(components, component)
	}
	for component := range target {
		if !seen[component] {
			components = append(components, component)
		}
	}
	sort.Strings(components)
	var changes []previewImageChange
	for _, component := range components {
		if source[component] == target[component] {
			continue
		}
		changes = append(changes, previewImageChange{Component: component, Source: source[component], Target: target[component]})
	}
	return changes
}

func previewMemberService(p *model.Pass, targets map[string]client.Object, slot int) previewService {
	name := model.CentralName(slot)
	service := previewService{
		Member:     model.SlotName(slot),
		Namespace:  p.Namespace,
		Name:       name,
		ClusterIP:  mapString(serviceIPMap(p), model.SlotName(slot)),
		UID:        mapString(serviceUIDMap(p), model.SlotName(slot)),
		SourcePort: "TCP/6641,TCP/6642",
	}
	if target, ok := targets[model.Key("Service", p.Namespace, name)]; ok {
		if raw, err := previewRawObject(target); err == nil {
			service.Type = mapString(rawSpec(raw), "type")
			service.Selector = previewSelector(raw, "Service")
		}
	}
	return service
}

func previewResources(
	p *model.Pass,
	targets map[string]client.Object,
	liveSources map[string]*unstructured.Unstructured,
	previewPlaceholders []string,
) ([]previewResource, []previewResource, error) {
	keys := make([]string, 0, len(p.State.Source))
	for key := range p.State.Source {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	resources := make([]previewResource, 0, len(keys))
	for _, key := range keys {
		kind, namespace, name, err := splitSourceKey(key)
		if err != nil {
			return nil, nil, err
		}
		live := liveSources[key]
		if live == nil {
			return nil, nil, fmt.Errorf("adoption preview source %s is unavailable", key)
		}
		target, hasTarget := targets[key]
		action := "adopt"
		switch {
		case retainedSourceKind(kind):
			action = "retain"
		case kind == "Deployment" && name == sharedDeploymentName:
			action = "retire-after-transfer"
		case !hasTarget && previewWorkloadKind(kind):
			action = "retire"
		}
		resource := previewResource{
			Action:          action,
			APIVersion:      sourceAPIVersion(kind),
			Kind:            kind,
			Namespace:       namespace,
			Name:            name,
			UID:             string(p.State.Source[key]),
			SourceRelease:   previewReleaseMetadata(live.Object),
			ControllerOwner: previewControllerOwner(live.Object),
			ManagedWorkload: previewWorkloadKind(kind),
		}
		if hasTarget {
			raw, err := previewRawObject(target)
			if err != nil {
				return nil, nil, fmt.Errorf("convert adoption preview target %s: %w", key, err)
			}
			replacePreviewPlaceholders(raw, previewPlaceholders)
			resource.Selector = previewSelector(raw, kind)
			resource.PodLabels = previewPodLabels(raw, kind)
			if previewWorkloadKind(kind) {
				resource.Desired = previewDesiredWorkload(raw)
			}
			resource.Changes = previewChanges(live.Object, raw, kind)
		} else {
			resource.Selector = previewSelector(live.Object, kind)
			resource.PodLabels = previewPodLabels(live.Object, kind)
		}
		resources = append(resources, resource)
	}

	targetKeys := make([]string, 0, len(targets))
	for key := range targets {
		if _, found := p.State.Source[key]; !found {
			targetKeys = append(targetKeys, key)
		}
	}
	sort.Strings(targetKeys)
	creates := make([]previewResource, 0, len(targetKeys))
	for _, key := range targetKeys {
		object := targets[key]
		raw, err := previewRawObject(object)
		if err != nil {
			return nil, nil, fmt.Errorf("convert adoption preview create %s: %w", key, err)
		}
		replacePreviewPlaceholders(raw, previewPlaceholders)
		kind := object.GetObjectKind().GroupVersionKind().Kind
		action := "create"
		if kind == "Deployment" && strings.HasPrefix(object.GetName(), "ovn-central") && object.GetName() != sharedDeploymentName {
			action = "create-at-zero"
		}
		resource := previewResource{
			Action:          action,
			APIVersion:      object.GetObjectKind().GroupVersionKind().GroupVersion().String(),
			Kind:            kind,
			Namespace:       object.GetNamespace(),
			Name:            object.GetName(),
			ManagedWorkload: previewWorkloadKind(kind),
			Selector:        previewSelector(raw, kind),
			PodLabels:       previewPodLabels(raw, kind),
		}
		if previewWorkloadKind(kind) {
			resource.Desired = previewDesiredWorkload(raw)
		}
		creates = append(creates, resource)
	}
	return resources, creates, nil
}

func previewWorkloadKind(kind string) bool {
	return kind == "Deployment" || kind == "DaemonSet" || kind == "StatefulSet"
}

func previewRawObject(object any) (map[string]any, error) {
	switch typed := object.(type) {
	case *unstructured.Unstructured:
		if typed == nil {
			return nil, errors.New("nil unstructured object")
		}
		return runtime.DeepCopyJSON(typed.Object), nil
	case client.Object:
		if typed == nil {
			return nil, errors.New("nil Kubernetes object")
		}
		raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
		if err != nil {
			return nil, err
		}
		return runtime.DeepCopyJSON(raw), nil
	default:
		return nil, fmt.Errorf("unsupported preview object %T", object)
	}
}

func previewChanges(source, target map[string]any, kind string) []previewChange {
	left := previewComparable(source, kind)
	right := previewComparable(target, kind)
	changes := make([]previewChange, 0, 8)
	previewDiff("", left, right, &changes)
	sort.Slice(changes, func(i, j int) bool { return changes[i].Path < changes[j].Path })
	if len(changes) > previewMaxChanges {
		additional := len(changes) - previewMaxChanges
		changes = changes[:previewMaxChanges]
		changes = append(changes, previewChange{Path: "<truncated>", Target: fmt.Sprintf("%d additional changes", additional)})
	}
	return changes
}

func previewComparable(raw map[string]any, kind string) map[string]any {
	out := map[string]any{}
	if metadata, ok := raw["metadata"].(map[string]any); ok {
		meta := map[string]any{}
		if labels := previewResourceLabels(metadata["labels"]); len(labels) > 0 {
			meta["labels"] = labels
		}
		if annotations := previewAnnotations(metadata["annotations"]); len(annotations) > 0 {
			meta["annotations"] = annotations
		}
		if owners := previewOwnerList(metadata["ownerReferences"]); len(owners) > 0 {
			meta["ownerReferences"] = owners
		}
		if len(meta) > 0 {
			out["metadata"] = meta
		}
	}
	switch {
	case previewWorkloadKind(kind):
		out["spec"] = previewWorkloadSpec(raw)
	case kind == "Service":
		out["spec"] = previewServiceSpec(raw)
	case kind == "ConfigMap":
		if data, ok := raw["data"].(map[string]any); ok {
			out["data"] = previewRedactedData(data)
		}
	}
	return out
}

func previewResourceLabels(value any) map[string]any {
	labels := previewStringMap(value)
	out := map[string]any{}
	for key, item := range labels {
		if previewVolatileLeaderLabel(key) {
			continue
		}
		out[key] = item
	}
	return out
}

func previewAnnotations(value any) map[string]any {
	out := map[string]any{}
	for key, item := range previewStringMap(value) {
		if key == "kubectl.kubernetes.io/last-applied-configuration" ||
			key == "deployment.kubernetes.io/revision" ||
			previewVolatileLeaderLabel(key) {
			continue
		}
		out[key] = item
	}
	return out
}

func previewVolatileLeaderLabel(key string) bool {
	return strings.Contains(strings.ToLower(key), "leader")
}

func previewStringMap(value any) map[string]string {
	out := map[string]string{}
	switch typed := value.(type) {
	case map[string]string:
		for key, item := range typed {
			out[key] = item
		}
	case map[string]any:
		for key, item := range typed {
			if text, ok := item.(string); ok {
				out[key] = text
			}
		}
	}
	return out
}

func previewOwnerList(value any) []any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	out := make([]any, 0, len(items))
	for _, item := range items {
		owner, ok := item.(map[string]any)
		if !ok {
			continue
		}
		projected := map[string]any{}
		for _, key := range []string{"apiVersion", "kind", "name", "uid", "controller"} {
			if val, found := owner[key]; found {
				projected[key] = val
			}
		}
		if len(projected) > 0 {
			out = append(out, projected)
		}
	}
	return out
}

func previewWorkloadSpec(raw map[string]any) map[string]any {
	spec, _ := raw["spec"].(map[string]any)
	out := map[string]any{}
	for _, key := range []string{"replicas", "minReadySeconds", "revisionHistoryLimit", "progressDeadlineSeconds", "strategy", "updateStrategy", "selector"} {
		if value, found := spec[key]; found {
			out[key] = runtime.DeepCopyJSONValue(value)
		}
	}
	template, _ := spec["template"].(map[string]any)
	if len(template) > 0 {
		projected := map[string]any{}
		if metadata, ok := template["metadata"].(map[string]any); ok {
			meta := map[string]any{}
			if labels := previewResourceLabels(metadata["labels"]); len(labels) > 0 {
				meta["labels"] = labels
			}
			if annotations := previewAnnotations(metadata["annotations"]); len(annotations) > 0 {
				meta["annotations"] = annotations
			}
			if len(meta) > 0 {
				projected["metadata"] = meta
			}
		}
		if pod, ok := template["spec"].(map[string]any); ok {
			projected["spec"] = previewPodSpec(pod)
		}
		if len(projected) > 0 {
			out["template"] = projected
		}
	}
	return out
}

func previewPodSpec(pod map[string]any) map[string]any {
	out := map[string]any{}
	for _, key := range []string{
		"serviceAccountName", "automountServiceAccountToken", "hostNetwork", "hostPID", "hostIPC",
		"dnsPolicy", "priorityClassName", "schedulerName", "terminationGracePeriodSeconds",
		"nodeSelector", "runtimeClassName", "tolerations", "affinity", "topologySpreadConstraints",
		"imagePullSecrets", "volumes", "securityContext",
	} {
		if value, found := pod[key]; found {
			out[key] = runtime.DeepCopyJSONValue(value)
		}
	}
	for _, key := range []string{"containers", "initContainers"} {
		if value, found := pod[key]; found {
			out[key] = previewContainers(value)
		}
	}
	return out
}

func previewContainers(value any) []any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	out := make([]any, 0, len(items))
	for _, raw := range items {
		container, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		projected := map[string]any{}
		for _, key := range []string{
			"name", "image", "imagePullPolicy", "command", "args", "workingDir", "ports",
			"resources", "volumeMounts", "securityContext", "livenessProbe", "readinessProbe", "startupProbe",
		} {
			if value, found := container[key]; found {
				projected[key] = runtime.DeepCopyJSONValue(value)
			}
		}
		if env, found := container["env"].([]any); found {
			projected["env"] = previewEnv(env)
		}
		if envFrom, found := container["envFrom"]; found {
			projected["envFrom"] = runtime.DeepCopyJSONValue(envFrom)
		}
		out = append(out, projected)
	}
	return out
}

func previewEnv(env []any) []any {
	out := make([]any, 0, len(env))
	for _, raw := range env {
		variable, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		projected := map[string]any{}
		if name, ok := variable["name"].(string); ok {
			projected["name"] = name
		}
		if valueFrom, found := variable["valueFrom"]; found {
			projected["valueFrom"] = runtime.DeepCopyJSONValue(valueFrom)
		} else if value, ok := variable["value"].(string); ok {
			name, _ := projected["name"].(string)
			if previewSensitiveName(name) {
				projected["value"] = "<redacted>"
			} else {
				projected["value"] = value
			}
		}
		out = append(out, projected)
	}
	return out
}

func previewServiceSpec(raw map[string]any) map[string]any {
	spec, _ := raw["spec"].(map[string]any)
	out := map[string]any{}
	for _, key := range []string{"type", "selector", "externalTrafficPolicy", "internalTrafficPolicy", "sessionAffinity", "loadBalancerIP", "loadBalancerClass"} {
		if value, found := spec[key]; found {
			out[key] = runtime.DeepCopyJSONValue(value)
		}
	}
	if ports, ok := spec["ports"].([]any); ok {
		projected := make([]any, 0, len(ports))
		for _, rawPort := range ports {
			port, ok := rawPort.(map[string]any)
			if !ok {
				continue
			}
			item := map[string]any{}
			for _, key := range []string{"name", "protocol", "port", "targetPort", "appProtocol"} {
				if value, found := port[key]; found {
					item[key] = runtime.DeepCopyJSONValue(value)
				}
			}
			projected = append(projected, item)
		}
		out["ports"] = projected
	}
	return out
}

func previewRedactedData(data map[string]any) map[string]any {
	out := map[string]any{}
	for key, value := range data {
		if previewSensitiveName(key) {
			out[key] = "<redacted>"
		} else {
			out[key] = runtime.DeepCopyJSONValue(value)
		}
	}
	return out
}

func previewSensitiveName(name string) bool {
	lower := strings.ToLower(name)
	for _, token := range []string{
		"password", "passwd", "passphrase", "token", "secret", "private",
		"credential", "certificate", "tls.key", "tls_key", "client-key",
		"tls.crt", "tls_crt", "ca.crt", "ca_crt", "tls.cert", "tls_cert",
		"client.crt", "client.key", ".crt", ".key", "apikey", "api_key",
		"authorization",
	} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func previewDiff(path string, source, target any, changes *[]previewChange) {
	if reflect.DeepEqual(source, target) {
		return
	}
	sourceMap, sourceMapOK := source.(map[string]any)
	targetMap, targetMapOK := target.(map[string]any)
	if sourceMapOK && targetMapOK {
		keys := make([]string, 0, len(sourceMap)+len(targetMap))
		seen := map[string]bool{}
		for key := range sourceMap {
			seen[key] = true
			keys = append(keys, key)
		}
		for key := range targetMap {
			if !seen[key] {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		for _, key := range keys {
			sourceValue, sourceFound := sourceMap[key]
			targetValue, targetFound := targetMap[key]
			next := key
			if path != "" {
				next = path + "." + key
			}
			if !sourceFound || !targetFound {
				*changes = append(*changes, previewChange{Path: next, Source: sourceValue, Target: targetValue})
				continue
			}
			previewDiff(next, sourceValue, targetValue, changes)
		}
		return
	}
	*changes = append(*changes, previewChange{Path: path, Source: runtime.DeepCopyJSONValue(source), Target: runtime.DeepCopyJSONValue(target)})
}

// Only the rendered database client settings use provisional Service IPs.
// The live network and unrelated target fields can contain those exact IPs.
func replacePreviewPlaceholders(target map[string]any, placeholders []string) {
	if len(placeholders) == 0 {
		return
	}
	pod := rawSpec(nestedMap(rawSpec(target), "template"))
	containers, _ := pod["containers"].([]any)
	for _, container := range containers {
		env, _ := mapOf(container)["env"].([]any)
		for _, variable := range env {
			item := mapOf(variable)
			name, value := mapString(item, "name"), mapString(item, "value")
			switch name {
			case "OVN_DB_IPS", "LOCAL_SERVICE_IP", "OVN_SB_ADDR":
				if value != "" {
					item["value"] = previewEndpoints(value, placeholders)
				}
			}
		}
	}
}

func previewEndpoints(value string, placeholders []string) string {
	endpoints := strings.Split(value, ",")
	for i, endpoint := range endpoints {
		// OVN_SB_ADDR wraps each IPv4 placeholder in protocol:address:port.
		parts := strings.Split(endpoint, ":")
		host := 0
		if len(parts) == 3 {
			host = 1
		}
		if slot := slices.Index(placeholders, parts[host]); slot >= 0 {
			parts[host] = fmt.Sprintf("<allocated-member-service-ip-%d>", slot)
			endpoints[i] = strings.Join(parts, ":")
		}
	}
	return strings.Join(endpoints, ",")
}

func previewSelector(raw map[string]any, kind string) map[string]string {
	spec, _ := raw["spec"].(map[string]any)
	switch {
	case previewWorkloadKind(kind):
		selector, _ := spec["selector"].(map[string]any)
		if matchLabels, ok := selector["matchLabels"].(map[string]any); ok {
			out := previewStringMap(matchLabels)
			if len(out) > 0 {
				return out
			}
		}
	case kind == "Service":
		if out := previewStringMap(spec["selector"]); len(out) > 0 {
			return out
		}
	}
	return nil
}

func previewPodLabels(raw map[string]any, kind string) map[string]string {
	if !previewWorkloadKind(kind) {
		return nil
	}
	spec, _ := raw["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	metadata, _ := template["metadata"].(map[string]any)
	out := map[string]string{}
	for key, value := range previewStringMap(metadata["labels"]) {
		if previewVolatileLeaderLabel(key) {
			continue
		}
		out[key] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func previewReleaseMetadata(raw map[string]any) *previewSourceRelease {
	metadata, _ := raw["metadata"].(map[string]any)
	annotations := previewStringMap(metadata["annotations"])
	release := &previewSourceRelease{
		Name:      annotations[helmReleaseNameAnnotation],
		Namespace: annotations[helmReleaseNamespaceAnnotation],
	}
	if release.Name == "" && release.Namespace == "" {
		return nil
	}
	return release
}

func previewControllerOwner(raw map[string]any) *previewOwner {
	metadata, _ := raw["metadata"].(map[string]any)
	owners, _ := metadata["ownerReferences"].([]any)
	for _, item := range owners {
		owner, _ := item.(map[string]any)
		controller, _ := owner["controller"].(bool)
		if !controller {
			continue
		}
		return &previewOwner{
			APIVersion: mapString(owner, "apiVersion"),
			Kind:       mapString(owner, "kind"),
			Name:       mapString(owner, "name"),
		}
	}
	return nil
}

func previewDesiredWorkload(raw map[string]any) map[string]any {
	summary := map[string]any{}
	spec, _ := raw["spec"].(map[string]any)
	for _, key := range []string{"replicas", "strategy", "updateStrategy", "selector"} {
		if value, found := spec[key]; found {
			summary[key] = runtime.DeepCopyJSONValue(value)
		}
	}
	if images := previewContainerImages(raw); len(images) > 0 {
		summary["images"] = images
	}
	if podLabels := previewPodLabels(raw, "Deployment"); len(podLabels) > 0 {
		summary["podLabels"] = podLabels
	}
	if template, ok := spec["template"].(map[string]any); ok {
		if pod, ok := template["spec"].(map[string]any); ok {
			for _, key := range []string{"nodeSelector", "serviceAccountName"} {
				if value, found := pod[key]; found {
					summary[key] = runtime.DeepCopyJSONValue(value)
				}
			}
		}
	}
	if len(summary) == 0 {
		return nil
	}
	return summary
}

func previewContainerImages(raw map[string]any) []previewImageChange {
	containers, found, err := unstructured.NestedSlice(raw, "spec", "template", "spec", "containers")
	if err != nil || !found {
		return nil
	}
	out := make([]previewImageChange, 0, len(containers))
	for _, rawContainer := range containers {
		container, ok := rawContainer.(map[string]any)
		if !ok {
			continue
		}
		name, _ := container["name"].(string)
		image, _ := container["image"].(string)
		if name == "" && image == "" {
			continue
		}
		out = append(out, previewImageChange{Component: name, Target: image})
	}
	return out
}

func rawSpec(raw map[string]any) map[string]any {
	spec, _ := raw["spec"].(map[string]any)
	return spec
}
