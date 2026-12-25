package resource

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

type mergeContext struct {
	kind  string
	name  string
	adopt bool
}

var (
	protectedMetadataFields = map[string]bool{
		"name":                       true,
		"namespace":                  true,
		"uid":                        true,
		"resourceVersion":            true,
		"generation":                 true,
		"creationTimestamp":          true,
		"deletionTimestamp":          true,
		"deletionGracePeriodSeconds": true,
		"managedFields":              true,
		"selfLink":                   true,
	}
	probeHandlers = []string{"exec", "httpGet", "tcpSocket", "grpc", "sleep"}
	volumeSources = []string{
		"emptyDir", "hostPath", "gcePersistentDisk", "awsElasticBlockStore", "gitRepo",
		"secret", "nfs", "iscsi", "glusterfs", "persistentVolumeClaim", "rbd", "flexVolume",
		"cinder", "cephfs", "flocker", "downwardAPI", "fc", "azureFile", "configMap",
		"vsphereVolume", "quobyte", "azureDisk", "photonPersistentDisk", "projected",
		"portworxVolume", "scaleIO", "storageos", "csi", "ephemeral", "image",
	}
)

func reconcileObject(live, desired, previous map[string]any, ctx mergeContext) (map[string]any, error) {
	out := deepCopyMap(live)
	if out == nil {
		out = map[string]any{}
	}

	for _, key := range []string{"apiVersion", "kind"} {
		if _, exists := out[key]; !exists {
			if value, ok := desired[key]; ok {
				out[key] = deepCopyValue(value)
			}
		}
	}

	meta, err := reconcileMetadata(asMap(live["metadata"]), asMap(desired["metadata"]), asMap(previous["metadata"]), ctx)
	if err != nil {
		return nil, err
	}
	if len(meta) == 0 {
		delete(out, "metadata")
	} else {
		out["metadata"] = meta
	}

	liveManaged := withoutKeys(live, "apiVersion", "kind", "metadata", "status")
	desiredManaged := withoutKeys(desired, "apiVersion", "kind", "metadata", "status")
	previousManaged := withoutKeys(previous, "apiVersion", "kind", "metadata", "status")
	mergedManaged := mergeMaps(liveManaged, desiredManaged, previousManaged, "", ctx)
	for key := range mergedManaged {
		out[key] = mergedManaged[key]
	}
	for key := range liveManaged {
		if _, ok := mergedManaged[key]; !ok {
			delete(out, key)
		}
	}

	preserveWorkload(live, out, ctx)
	preserveServiceAllocations(live, out, ctx)
	preserveTLSSecret(live, out, ctx)
	return out, nil
}

func reconcileMetadata(live, desired, previous map[string]any, ctx mergeContext) (map[string]any, error) {
	out := deepCopyMap(live)
	if out == nil {
		out = map[string]any{}
	}

	if value, ok := live["finalizers"]; ok {
		out["finalizers"] = deepCopyValue(value)
	}
	reconcileStringMap(out, live, desired, previous, "labels", nil)
	var protectedAnnotations map[string]bool
	if ctx.kind == "Secret" && ctx.name == kubeOVNSecretName {
		protectedAnnotations = map[string]bool{tlsCertificateHashKey: true}
	}
	reconcileStringMap(out, live, desired, previous, "annotations", protectedAnnotations)
	if finalizers, ok, err := reconcileFinalizers(live["finalizers"], desired["finalizers"], previous["finalizers"]); err != nil {
		return nil, err
	} else if ok {
		out["finalizers"] = finalizers
	} else {
		delete(out, "finalizers")
	}

	if refs, ok := reconcileOwnerReferences(live["ownerReferences"], desired["ownerReferences"], previous["ownerReferences"]); ok {
		out["ownerReferences"] = refs
	} else {
		delete(out, "ownerReferences")
	}

	for key, value := range desired {
		if keysHandledInMetadata(key) || protectedMetadataFields[key] {
			continue
		}
		if value == nil {
			delete(out, key)
			continue
		}
		out[key] = deepCopyValue(value)
	}
	for key := range previous {
		if keysHandledInMetadata(key) || protectedMetadataFields[key] {
			continue
		}
		if _, ok := desired[key]; !ok {
			delete(out, key)
		}
	}

	for key := range protectedMetadataFields {
		if value, ok := live[key]; ok {
			out[key] = deepCopyValue(value)
		} else {
			delete(out, key)
		}
	}
	return out, nil
}

func keysHandledInMetadata(key string) bool {
	switch key {
	case "labels", "annotations", "finalizers", "ownerReferences":
		return true
	default:
		return false
	}
}

func reconcileStringMap(out, live, desired, previous map[string]any, field string, protected map[string]bool) {
	liveMap := asMap(live[field])
	desiredMap := asMap(desired[field])
	previousMap := asMap(previous[field])

	result := deepCopyMap(liveMap)
	if result == nil {
		result = map[string]any{}
	}
	for key, value := range desiredMap {
		if protected != nil && protected[key] {
			continue
		}
		if value == nil {
			delete(result, key)
			continue
		}
		result[key] = deepCopyValue(value)
	}
	for key := range previousMap {
		if _, present := desiredMap[key]; present {
			continue
		}
		if protected != nil && protected[key] {
			continue
		}
		delete(result, key)
	}
	for key := range protected {
		if value, ok := liveMap[key]; ok {
			result[key] = deepCopyValue(value)
		} else {
			delete(result, key)
		}
	}
	if len(result) == 0 {
		delete(out, field)
		return
	}
	out[field] = result
}

func reconcileFinalizers(live, desired, previous any) ([]any, bool, error) {
	liveList, err := stringSlice(live)
	if err != nil {
		return nil, false, err
	}
	desiredList, err := stringSlice(desired)
	if err != nil {
		return nil, false, err
	}
	previousList, err := stringSlice(previous)
	if err != nil {
		return nil, false, err
	}
	result := append([]string(nil), liveList...)
	for _, finalizer := range desiredList {
		if !containsString(result, finalizer) {
			result = append(result, finalizer)
		}
	}
	for _, finalizer := range previousList {
		if !containsString(desiredList, finalizer) {
			result = removeString(result, finalizer)
		}
	}
	values := make([]any, len(result))
	for i := range result {
		values[i] = result[i]
	}
	return values, len(values) > 0, nil
}

func reconcileOwnerReferences(live, desired, previous any) ([]any, bool) {
	merged := mergeMapList(toAnySlice(live), toAnySlice(desired), toAnySlice(previous), "metadata.ownerReferences", mergeContext{})
	desiredController := ownerReferenceMap(toAnySlice(desired), true)
	previousController := ownerReferenceMap(toAnySlice(previous), true)
	result := make([]any, 0, len(merged)+1)
	for _, item := range merged {
		ref, ok := item.(map[string]any)
		if ok && isControllerReference(ref) {
			continue
		}
		result = append(result, item)
	}
	switch {
	case desiredController != nil:
		result = append(result, desiredController)
	case previousController != nil:
		// A controller reference removed from the target is not retained.
	default:
		if liveController := ownerReferenceMap(toAnySlice(live), true); liveController != nil {
			result = append(result, liveController)
		}
	}
	return result, len(result) > 0
}

func ownerReferenceMap(refs []any, controller bool) map[string]any {
	for _, item := range refs {
		ref, ok := item.(map[string]any)
		if !ok || isControllerReference(ref) != controller {
			continue
		}
		return deepCopyMap(ref)
	}
	return nil
}

func isControllerReference(ref map[string]any) bool {
	value, _ := ref["controller"].(bool)
	return value
}

func mergeMaps(live, desired, previous map[string]any, path string, ctx mergeContext) map[string]any {
	out := deepCopyMap(live)
	if out == nil {
		out = map[string]any{}
	}
	for key, desiredValue := range desired {
		keyPath := joinPath(path, key)
		if desiredValue == nil {
			delete(out, key)
			continue
		}
		liveValue, livePresent := out[key]
		previousValue, previousPresent := previous[key]
		merged, keep := mergeValue(liveValue, livePresent, previousValue, previousPresent, desiredValue, true, keyPath, ctx)
		if keep {
			out[key] = merged
		} else {
			delete(out, key)
		}
	}
	for key, previousValue := range previous {
		if _, present := desired[key]; present {
			continue
		}
		liveValue, livePresent := out[key]
		if !livePresent {
			continue
		}
		merged, keep := mergeRemovedValue(liveValue, previousValue, joinPath(path, key), ctx)
		if keep {
			out[key] = merged
		} else {
			delete(out, key)
		}
	}
	applyDomainMapRules(out, live, desired, path, ctx)
	return out
}

func mergeValue(liveValue any, livePresent bool, previousValue any, previousPresent bool, desiredValue any, desiredPresent bool, path string, ctx mergeContext) (any, bool) {
	if !desiredPresent || desiredValue == nil {
		return nil, false
	}
	if desiredMap, ok := desiredValue.(map[string]any); ok {
		if liveMap, ok := liveValue.(map[string]any); livePresent && ok {
			return mergeMaps(liveMap, desiredMap, asMap(previousValue), path, ctx), true
		}
		if previousPresent {
			return mergeMaps(nil, desiredMap, asMap(previousValue), path, ctx), true
		}
		return deepCopyMap(desiredMap), true
	}
	if desiredSlice, ok := desiredValue.([]any); ok {
		liveSlice, _ := liveValue.([]any)
		previousSlice, previousIsSlice := previousValue.([]any)
		if !previousIsSlice && previousPresent {
			previousSlice = nil
		}
		if isMapSlice(desiredSlice) || isMapSlice(liveSlice) || isMapSlice(previousSlice) {
			return mergeMapList(liveSlice, desiredSlice, previousSlice, path, ctx), true
		}
		return deepCopySlice(desiredSlice), true
	}
	return deepCopyValue(desiredValue), true
}

func mergeRemovedValue(liveValue, previousValue any, path string, ctx mergeContext) (any, bool) {
	if previousMap, ok := previousValue.(map[string]any); ok {
		liveMap, liveIsMap := liveValue.(map[string]any)
		if !liveIsMap {
			return nil, false
		}
		merged := mergeMaps(liveMap, nil, previousMap, path, ctx)
		return merged, len(merged) > 0
	}
	if previousSlice, ok := previousValue.([]any); ok {
		liveSlice, liveIsSlice := liveValue.([]any)
		if !liveIsSlice {
			return nil, false
		}
		if isMapSlice(previousSlice) || isMapSlice(liveSlice) {
			merged := mergeMapList(liveSlice, nil, previousSlice, path, ctx)
			return merged, len(merged) > 0
		}
		return nil, false
	}
	return nil, false
}

func mergeMapList(live, desired, previous []any, path string, ctx mergeContext) []any {
	type queuedItem struct {
		item map[string]any
		used bool
	}
	desiredQueues := map[string][]*queuedItem{}
	desiredOrder := make([]*queuedItem, 0, len(desired))
	for _, raw := range desired {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		entry := &queuedItem{item: item}
		id := listItemIdentity(item, path, ctx)
		desiredQueues[id] = append(desiredQueues[id], entry)
		desiredOrder = append(desiredOrder, entry)
	}
	previousQueues := map[string][]map[string]any{}
	for _, raw := range previous {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id := listItemIdentity(item, path, ctx)
		previousQueues[id] = append(previousQueues[id], item)
	}

	result := make([]any, 0, len(live)+len(desired))
	for _, raw := range live {
		liveItem, ok := raw.(map[string]any)
		if !ok {
			result = append(result, deepCopyValue(raw))
			continue
		}
		id := listItemIdentity(liveItem, path, ctx)
		if queue := desiredQueues[id]; len(queue) > 0 {
			entry := queue[0]
			desiredQueues[id] = queue[1:]
			entry.used = true
			previousItem := popMapQueue(previousQueues, id)
			result = append(result, mergeMaps(liveItem, entry.item, previousItem, path+"[]", ctx))
			continue
		}
		if len(previousQueues[id]) > 0 {
			previousQueues[id] = previousQueues[id][1:]
			continue
		}
		result = append(result, deepCopyMap(liveItem))
	}
	for _, entry := range desiredOrder {
		if entry.used {
			continue
		}
		// The entry may have been matched by identity above even if a duplicate
		// queue entry remained; used is the authoritative consumed marker.
		result = append(result, deepCopyMap(entry.item))
	}
	return result
}

func popMapQueue(queues map[string][]map[string]any, id string) map[string]any {
	queue := queues[id]
	if len(queue) == 0 {
		return nil
	}
	queues[id] = queue[1:]
	return queue[0]
}

func listItemIdentity(item map[string]any, path string, ctx mergeContext) string {
	cleanPath := strings.ReplaceAll(strings.TrimPrefix(path, "."), "[]", "")
	switch {
	case strings.HasSuffix(cleanPath, "ownerReferences"):
		if uid := scalarString(item["uid"]); uid != "" {
			return "uid=" + uid
		}
		return fmt.Sprintf("owner=%s|%s|%s", scalarString(item["apiVersion"]), scalarString(item["kind"]), scalarString(item["name"]))
	case ctx.kind == "Service" && strings.HasSuffix(cleanPath, "spec.ports"):
		if port := scalarString(item["port"]); port != "" {
			return fmt.Sprintf("port=%s|protocol=%s", port, portProtocol(item))
		}
		return "name=" + scalarString(item["name"])
	case strings.HasSuffix(cleanPath, "ports"):
		return fmt.Sprintf("containerPort=%s|protocol=%s", scalarString(item["containerPort"]), portProtocol(item))
	case strings.HasSuffix(cleanPath, "env"):
		return "name=" + scalarString(item["name"])
	case strings.HasSuffix(cleanPath, "envFrom"):
		if prefix := scalarString(item["prefix"]); prefix != "" {
			return "prefix=" + prefix
		}
		for _, key := range []string{"configMapRef", "secretRef"} {
			if ref, ok := item[key].(map[string]any); ok {
				if name := scalarString(ref["name"]); name != "" {
					return key + "=" + name
				}
			}
		}
	case strings.HasSuffix(cleanPath, "containers"), strings.HasSuffix(cleanPath, "initContainers"), strings.HasSuffix(cleanPath, "ephemeralContainers"):
		return "name=" + scalarString(item["name"])
	case strings.HasSuffix(cleanPath, "volumeMounts"):
		return "mountPath=" + scalarString(item["mountPath"])
	case strings.HasSuffix(cleanPath, "volumes"), strings.HasSuffix(cleanPath, "imagePullSecrets"), strings.HasSuffix(cleanPath, "secrets"):
		return "name=" + scalarString(item["name"])
	case strings.HasSuffix(cleanPath, "tolerations"):
		return fmt.Sprintf("toleration=%s|%s|%s|%s", scalarString(item["key"]), scalarString(item["operator"]), scalarString(item["value"]), scalarString(item["effect"]))
	case strings.HasSuffix(cleanPath, "subjects"):
		return fmt.Sprintf("subject=%s|%s|%s|%s", scalarString(item["kind"]), scalarString(item["apiGroup"]), scalarString(item["namespace"]), scalarString(item["name"]))
	case strings.HasSuffix(cleanPath, "versions"), strings.HasSuffix(cleanPath, "webhooks"):
		return "name=" + scalarString(item["name"])
	}
	for _, key := range []string{"name", "conditionType", "key", "type", "port", "containerPort", "mountPath"} {
		if value := scalarString(item[key]); value != "" {
			return key + "=" + value
		}
	}
	return canonicalValue(item)
}

func applyDomainMapRules(out, live, desired map[string]any, path string, ctx mergeContext) {
	cleanPath := strings.ReplaceAll(strings.TrimPrefix(path, "."), "[]", "")
	switch {
	case strings.HasSuffix(cleanPath, "livenessProbe"), strings.HasSuffix(cleanPath, "readinessProbe"), strings.HasSuffix(cleanPath, "startupProbe"), strings.HasSuffix(cleanPath, "postStart"), strings.HasSuffix(cleanPath, "preStop"):
		replaceExclusiveKeys(out, desired, probeHandlers)
	case strings.HasSuffix(cleanPath, "env"):
		if _, ok := desired["valueFrom"]; ok {
			delete(out, "value")
		}
		if _, ok := desired["value"]; ok {
			delete(out, "valueFrom")
		}
	case strings.HasSuffix(cleanPath, "envFrom"):
		if _, ok := desired["configMapRef"]; ok {
			delete(out, "secretRef")
		}
		if _, ok := desired["secretRef"]; ok {
			delete(out, "configMapRef")
		}
	case strings.HasSuffix(cleanPath, "volumes"):
		replaceExclusiveKeys(out, desired, volumeSources)
	case strings.HasSuffix(cleanPath, "spec.strategy"), strings.HasSuffix(cleanPath, "spec.updateStrategy"):
		if strategyType, _ := desired["type"].(string); strategyType == "Recreate" || strategyType == "OnDelete" {
			delete(out, "rollingUpdate")
		}
	case ctx.kind == "Service" && strings.HasSuffix(cleanPath, "spec.ports"):
		desiredNodePort, desiredHasNodePort := numericValue(desired["nodePort"])
		if !desiredHasNodePort || desiredNodePort == 0 {
			if liveNodePort, ok := numericValue(live["nodePort"]); ok && liveNodePort != 0 {
				out["nodePort"] = deepCopyValue(live["nodePort"])
			}
		}
	}
}

func replaceExclusiveKeys(out, desired map[string]any, owned []string) {
	desiredHasOwned := false
	for _, key := range owned {
		if _, ok := desired[key]; ok {
			desiredHasOwned = true
			break
		}
	}
	if !desiredHasOwned {
		return
	}
	for _, key := range owned {
		if _, ok := desired[key]; !ok {
			delete(out, key)
		}
	}
}

func preserveWorkload(live, out map[string]any, ctx mergeContext) {
	if !isWorkloadKind(ctx.kind) {
		return
	}
	liveSpec := asMap(live["spec"])
	outSpec := asMap(out["spec"])
	if len(liveSpec) == 0 || len(outSpec) == 0 {
		return
	}
	liveSelector, selectorOK := liveSpec["selector"].(map[string]any)
	if selectorOK && len(liveSelector) > 0 {
		outSpec["selector"] = deepCopyMap(liveSelector)
	}
	liveTemplate := asMap(liveSpec["template"])
	if len(liveTemplate) == 0 {
		return
	}
	outTemplate := asMap(outSpec["template"])
	if len(outTemplate) == 0 {
		outTemplate = map[string]any{}
	}
	if ctx.adopt {
		if liveMeta, ok := liveTemplate["metadata"]; ok {
			outTemplate["metadata"] = deepCopyValue(liveMeta)
		} else {
			delete(outTemplate, "metadata")
		}
		outSpec["template"] = outTemplate
		return
	}
	liveMeta := asMap(liveTemplate["metadata"])
	outMeta := asMap(outTemplate["metadata"])
	if len(liveMeta) == 0 {
		return
	}
	if len(outMeta) == 0 {
		outMeta = map[string]any{}
	}
	liveLabels := asMap(liveMeta["labels"])
	outLabels := asMap(outMeta["labels"])
	if len(outLabels) == 0 {
		outLabels = map[string]any{}
	}
	required := selectorLabelKeys(liveSelector)
	for key := range required {
		if value, ok := liveLabels[key]; ok {
			outLabels[key] = deepCopyValue(value)
		}
	}
	if len(outLabels) > 0 {
		outMeta["labels"] = outLabels
		outTemplate["metadata"] = outMeta
		outSpec["template"] = outTemplate
	}
}

func preserveServiceAllocations(live, out map[string]any, ctx mergeContext) {
	if ctx.kind != "Service" {
		return
	}
	liveSpec := asMap(live["spec"])
	outSpec := asMap(out["spec"])
	if len(liveSpec) == 0 || len(outSpec) == 0 {
		return
	}
	for _, key := range []string{"clusterIP", "clusterIPs", "ipFamilies", "ipFamilyPolicy"} {
		value, ok := liveSpec[key]
		if !ok || isEmptyValue(value) {
			continue
		}
		outSpec[key] = deepCopyValue(value)
	}
	if value, ok := liveSpec["healthCheckNodePort"]; ok {
		if port, numeric := numericValue(value); numeric && port != 0 {
			outSpec["healthCheckNodePort"] = deepCopyValue(value)
		}
	}
	out["spec"] = outSpec
}

func preserveTLSSecret(live, out map[string]any, ctx mergeContext) {
	if ctx.kind != "Secret" || ctx.name != kubeOVNSecretName {
		return
	}
	for _, key := range []string{"data", "stringData"} {
		if value, ok := live[key]; ok {
			out[key] = deepCopyValue(value)
		} else {
			delete(out, key)
		}
	}
	if secretType, ok := live["type"]; ok && !isEmptyValue(secretType) {
		out["type"] = deepCopyValue(secretType)
	}
	liveMeta := asMap(live["metadata"])
	outMeta := asMap(out["metadata"])
	liveAnnotations := asMap(liveMeta["annotations"])
	outAnnotations := asMap(outMeta["annotations"])
	if len(outAnnotations) == 0 {
		outAnnotations = map[string]any{}
	}
	if value, ok := liveAnnotations[tlsCertificateHashKey]; ok {
		outAnnotations[tlsCertificateHashKey] = deepCopyValue(value)
	} else {
		delete(outAnnotations, tlsCertificateHashKey)
	}
	if len(outAnnotations) > 0 {
		outMeta["annotations"] = outAnnotations
	} else {
		delete(outMeta, "annotations")
	}
	out["metadata"] = outMeta
}

func isWorkloadKind(kind string) bool {
	switch kind {
	case "Deployment", "DaemonSet", "StatefulSet", "ReplicaSet", "ReplicationController":
		return true
	default:
		return false
	}
}

func selectorLabelKeys(selector map[string]any) map[string]bool {
	keys := map[string]bool{}
	for key := range asMap(selector["matchLabels"]) {
		keys[key] = true
	}
	expressions, _ := selector["matchExpressions"].([]any)
	for _, raw := range expressions {
		expr, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if operator := scalarString(expr["operator"]); operator == "DoesNotExist" {
			continue
		}
		if key := scalarString(expr["key"]); key != "" {
			keys[key] = true
		}
	}
	return keys
}

func withoutKeys(source map[string]any, keys ...string) map[string]any {
	if source == nil {
		return nil
	}
	excluded := make(map[string]bool, len(keys))
	for _, key := range keys {
		excluded[key] = true
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		if !excluded[key] {
			result[key] = value
		}
	}
	return result
}

func asMap(value any) map[string]any {
	result, _ := value.(map[string]any)
	return result
}

func toAnySlice(value any) []any {
	if value == nil {
		return nil
	}
	if items, ok := value.([]any); ok {
		return items
	}
	return nil
}

func stringSlice(value any) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%w: finalizers must be a list", ErrInvalidObject)
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("%w: finalizer %v is not a string", ErrInvalidObject, item)
		}
		result = append(result, text)
	}
	return result, nil
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func removeString(items []string, target string) []string {
	result := items[:0]
	for _, item := range items {
		if item != target {
			result = append(result, item)
		}
	}
	return result
}

func isMapSlice(items []any) bool {
	for _, item := range items {
		if _, ok := item.(map[string]any); ok {
			return true
		}
	}
	return false
}

func portProtocol(item map[string]any) string {
	protocol := scalarString(item["protocol"])
	if protocol == "" {
		return "TCP"
	}
	return protocol
}

func scalarString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case bool:
		return strconv.FormatBool(typed)
	case int:
		return strconv.Itoa(typed)
	case int8:
		return strconv.FormatInt(int64(typed), 10)
	case int16:
		return strconv.FormatInt(int64(typed), 10)
	case int32:
		return strconv.FormatInt(int64(typed), 10)
	case int64:
		return strconv.FormatInt(typed, 10)
	case uint:
		return strconv.FormatUint(uint64(typed), 10)
	case uint8:
		return strconv.FormatUint(uint64(typed), 10)
	case uint16:
		return strconv.FormatUint(uint64(typed), 10)
	case uint32:
		return strconv.FormatUint(uint64(typed), 10)
	case uint64:
		return strconv.FormatUint(typed, 10)
	case float32:
		return strconv.FormatFloat(float64(typed), 'g', -1, 32)
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64)
	case json.Number:
		return typed.String()
	default:
		return fmt.Sprint(value)
	}
}

func canonicalValue(value any) string {
	bytes, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%T:%v", value, value)
	}
	digest := sha256.Sum256(bytes)
	return hex.EncodeToString(digest[:])
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func numericValue(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int8:
		return int64(typed), true
	case int16:
		return int64(typed), true
	case int32:
		return int64(typed), true
	case int64:
		return typed, true
	case uint:
		return numericValue(uint64(typed))
	case uint8:
		return int64(typed), true
	case uint16:
		return int64(typed), true
	case uint32:
		return int64(typed), true
	case uint64:
		if typed > math.MaxInt64 {
			return 0, false
		}
		return int64(typed), true
	case float32:
		return int64(typed), true
	case float64:
		return int64(typed), true
	case json.Number:
		value, err := typed.Int64()
		return value, err == nil
	default:
		return 0, false
	}
}

func deepCopyMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		result[key] = deepCopyValue(value)
	}
	return result
}

func deepCopySlice(source []any) []any {
	if source == nil {
		return nil
	}
	result := make([]any, len(source))
	for i, value := range source {
		result[i] = deepCopyValue(value)
	}
	return result
}

func deepCopyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return deepCopyMap(typed)
	case []any:
		return deepCopySlice(typed)
	default:
		return value
	}
}

func equivalentValue(left, right any, path string) bool {
	if left == nil || right == nil {
		return isEmptyValue(left) && isEmptyValue(right)
	}
	switch leftValue := left.(type) {
	case map[string]any:
		rightValue, ok := right.(map[string]any)
		if !ok {
			return false
		}
		for key, leftItem := range leftValue {
			rightItem, present := rightValue[key]
			if !present {
				if !isEmptyValue(leftItem) {
					return false
				}
				continue
			}
			if !equivalentValue(leftItem, rightItem, joinPath(path, key)) {
				return false
			}
		}
		for key, rightItem := range rightValue {
			if _, present := leftValue[key]; !present && !isEmptyValue(rightItem) {
				return false
			}
		}
		return true
	case []any:
		rightValue, ok := right.([]any)
		if !ok || len(leftValue) != len(rightValue) {
			return false
		}
		for i := range leftValue {
			if !equivalentValue(leftValue[i], rightValue[i], path+"[]") {
				return false
			}
		}
		return true
	case string:
		rightValue, ok := right.(string)
		if !ok {
			return false
		}
		if isQuantityPath(path) {
			leftQuantity, leftErr := resource.ParseQuantity(leftValue)
			rightQuantity, rightErr := resource.ParseQuantity(rightValue)
			if leftErr == nil && rightErr == nil {
				return leftQuantity.Cmp(rightQuantity) == 0
			}
		}
		return leftValue == rightValue
	default:
		if leftNumber, ok := numericRat(left); ok {
			rightNumber, ok := numericRat(right)
			return ok && leftNumber.Cmp(rightNumber) == 0
		}
		return reflect.DeepEqual(left, right)
	}
}

func isEmptyValue(value any) bool {
	if value == nil {
		return true
	}
	switch typed := value.(type) {
	case map[string]any:
		return len(typed) == 0
	case []any:
		return len(typed) == 0
	default:
		return false
	}
}

func isQuantityPath(path string) bool {
	clean := strings.ReplaceAll(path, "[]", "")
	return strings.Contains(clean, ".resources.requests.") || strings.Contains(clean, ".resources.limits.")
}

func numericRat(value any) (*big.Rat, bool) {
	var text string
	switch typed := value.(type) {
	case int:
		text = strconv.FormatInt(int64(typed), 10)
	case int8:
		text = strconv.FormatInt(int64(typed), 10)
	case int16:
		text = strconv.FormatInt(int64(typed), 10)
	case int32:
		text = strconv.FormatInt(int64(typed), 10)
	case int64:
		text = strconv.FormatInt(typed, 10)
	case uint:
		text = strconv.FormatUint(uint64(typed), 10)
	case uint8:
		text = strconv.FormatUint(uint64(typed), 10)
	case uint16:
		text = strconv.FormatUint(uint64(typed), 10)
	case uint32:
		text = strconv.FormatUint(uint64(typed), 10)
	case uint64:
		text = strconv.FormatUint(typed, 10)
	case float32:
		text = strconv.FormatFloat(float64(typed), 'g', -1, 32)
	case float64:
		text = strconv.FormatFloat(typed, 'g', -1, 64)
	case json.Number:
		text = typed.String()
	default:
		return nil, false
	}
	rat, ok := new(big.Rat).SetString(text)
	return rat, ok
}
