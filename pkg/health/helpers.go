package health

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/netip"
	"reflect"
	"regexp"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var (
	uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

	urlUserInfoPattern = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/@\s]+@`)
	querySecretPattern = regexp.MustCompile(`(?i)([?&](?:access_?token|auth|credential|key|pass|password|passwd|secret|sig|signature|token)=)[^&#\s]+`)
	authHeaderPattern  = regexp.MustCompile(`(?i)((?:authorization|proxy-authorization)\s*[:=]\s*)(?:bearer\s+|basic\s+)?[^\s,;]+`)
	bearerTokenPattern = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[a-zA-Z0-9._~+/=-]+`)
	fieldSecretPattern = regexp.MustCompile(`(?i)\b((?:access_?key|api_?key|password|passwd|secret|token)\s*[:=]\s*)[^\s,;]+`)
)

func asMap(value any) map[string]any {
	mapped, _ := value.(map[string]any)
	return mapped
}

func asSlice(value any) []any {
	values, _ := value.([]any)
	return values
}

func asString(value any) string {
	text, _ := value.(string)
	return text
}

func asBool(value any) bool {
	result, _ := value.(bool)
	return result
}

func asInt64(value any) (int64, bool) {
	// Journal decoding preserves integers. Reject fractional values rather
	// than truncating a corrupt duration or generation.
	switch number := value.(type) {
	case int64:
		return number, true
	case int:
		return int64(number), true
	case float64:
		return int64(number), float64(int64(number)) == number
	default:
		return 0, false
	}
}

func stringList(value any) []string {
	switch values := value.(type) {
	case []string:
		return append([]string(nil), values...)
	case []any:
		out := make([]string, 0, len(values))
		for _, value := range values {
			if text, ok := value.(string); ok {
				out = append(out, text)
			}
		}
		return out
	default:
		return nil
	}
}

func anyStrings(values []string) []any {
	out := make([]any, len(values))
	for i := range values {
		out[i] = values[i]
	}
	return out
}

func canonicalIP(value string) string {
	value = strings.TrimSpace(value)
	if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
		value = value[1 : len(value)-1]
	}
	address, err := netip.ParseAddr(value)
	if err != nil {
		return ""
	}
	return address.Unmap().String()
}

func sameIP(left, right string) bool {
	a, b := canonicalIP(left), canonicalIP(right)
	return a != "" && a == b
}

func sameID(left, right string) bool {
	return left != "" && right != "" && strings.EqualFold(left, right)
}

func validUUID(value string) bool {
	return uuidPattern.MatchString(value)
}

func normalizeRole(role string) string {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "leader":
		return "Leader"
	case "follower":
		return "Follower"
	case "candidate":
		return "Candidate"
	default:
		return ""
	}
}

func controllerReference(references []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range references {
		if references[i].Controller != nil && *references[i].Controller {
			return &references[i]
		}
	}
	return nil
}

// redactError removes credentials and secret query values from live kubelet or
// API details before placing them in status conditions.
func redactError(message string) string {
	redacted := strings.TrimSpace(message)
	redacted = urlUserInfoPattern.ReplaceAllString(redacted, "${1}[REDACTED]@")
	redacted = querySecretPattern.ReplaceAllString(redacted, "${1}[REDACTED]")
	redacted = authHeaderPattern.ReplaceAllString(redacted, "${1}[REDACTED]")
	redacted = bearerTokenPattern.ReplaceAllString(redacted, "${1} [REDACTED]")
	redacted = fieldSecretPattern.ReplaceAllString(redacted, "${1}[REDACTED]")
	return redacted
}

func hashValue(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func addressFamily(address string) string {
	ip := net.ParseIP(strings.TrimSpace(strings.Trim(address, "[]")))
	if ip == nil {
		return ""
	}
	if ip.To4() != nil {
		return "IPv4"
	}
	return "IPv6"
}

// subsetValue verifies that every field explicitly present in desired is
// present with the same value in actual. Kubernetes defaulting and admission
// may add fields and named list elements, so those are tolerated.
func subsetValue(desired, actual any) bool {
	if desired == nil {
		return true
	}
	if actual == nil {
		return false
	}
	switch desiredValue := desired.(type) {
	case map[string]any:
		actualValue, ok := actual.(map[string]any)
		if !ok {
			return false
		}
		for key, desiredItem := range desiredValue {
			actualItem, present := actualValue[key]
			if !present || !subsetValue(desiredItem, actualItem) {
				return false
			}
		}
		return true
	case []any:
		actualValue, ok := actual.([]any)
		if !ok {
			return false
		}
		if len(desiredValue) == 0 {
			return len(actualValue) == 0
		}
		if listUsesNamedElements(desiredValue) {
			used := make([]bool, len(actualValue))
			for _, desiredItem := range desiredValue {
				desiredMap, _ := desiredItem.(map[string]any)
				name, _ := desiredMap["name"].(string)
				found := false
				for index, actualItem := range actualValue {
					if used[index] {
						continue
					}
					actualMap, _ := actualItem.(map[string]any)
					actualName, _ := actualMap["name"].(string)
					if actualName == name && subsetValue(desiredItem, actualItem) {
						used[index] = true
						found = true
						break
					}
				}
				if !found {
					return false
				}
			}
			return true
		}
		if listUsesObjectElements(desiredValue) {
			used := make([]bool, len(actualValue))
			for _, desiredItem := range desiredValue {
				found := false
				for index, actualItem := range actualValue {
					if used[index] || !subsetValue(desiredItem, actualItem) {
						continue
					}
					used[index] = true
					found = true
					break
				}
				if !found {
					return false
				}
			}
			return true
		}
		if len(desiredValue) != len(actualValue) {
			return false
		}
		for index := range desiredValue {
			if !subsetValue(desiredValue[index], actualValue[index]) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(desired, actual)
	}
}

func listUsesNamedElements(values []any) bool {
	for _, value := range values {
		item, ok := value.(map[string]any)
		if !ok {
			return false
		}
		name, _ := item["name"].(string)
		if name == "" {
			return false
		}
	}
	return len(values) > 0
}

func listUsesObjectElements(values []any) bool {
	for _, value := range values {
		if _, ok := value.(map[string]any); !ok {
			return false
		}
	}
	return len(values) > 0
}
