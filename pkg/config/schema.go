package config

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"

	api "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

type object = map[string]any

// Use the public API's JSON names and types, including core/v1 Affinity. A
// round-trip through the Go structs would lose empty maps and missing required
// fields (notably extraEnv.value), and could coerce a float into an integer.
var configSchema = schemaFor(reflect.TypeFor[api.Config]())

type schema struct {
	kind   reflect.Kind
	fields map[string]*schema
	elem   *schema
}

func schemaFor(t reflect.Type) *schema {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == reflect.TypeFor[intstr.IntOrString]() || t == reflect.TypeFor[resource.Quantity]() {
		return &schema{kind: reflect.Interface} // x-kubernetes-int-or-string
	}
	s := &schema{kind: t.Kind()}
	switch s.kind {
	case reflect.Struct:
		s.fields = make(map[string]*schema, t.NumField())
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if f.IsExported() && key != "" && key != "-" {
				s.fields[key] = schemaFor(f.Type)
			}
		}
	case reflect.Map, reflect.Slice:
		s.elem = schemaFor(t.Elem())
	}
	return s
}

func (s *schema) copy(path string, raw any) (any, error) {
	switch s.kind {
	case reflect.Struct, reflect.Map:
		src, ok := stringMap(raw)
		if !ok || src == nil {
			return nil, fmt.Errorf("%s must be an object", path)
		}
		dst := make(object, len(src))
		for _, k := range slices.Sorted(maps.Keys(src)) {
			field := s.elem
			if s.kind == reflect.Struct {
				field = s.fields[k]
			}
			if field == nil {
				return nil, fmt.Errorf("%s.%s is an unknown field", path, k)
			}
			value := src[k]
			// The API drops null selectors and lists. Keep {} and [] so a
			// component can explicitly opt out of shared settings.
			if (field.kind == reflect.Slice || field.kind == reflect.Map && k == "nodeSelector") && isNil(value) {
				continue
			}
			copied, err := field.copy(path+"."+k, value)
			if err != nil {
				return nil, err
			}
			dst[k] = copied
		}
		return dst, nil
	case reflect.Slice:
		src, ok := anySlice(raw)
		if !ok || src == nil {
			return nil, fmt.Errorf("%s must be an array", path)
		}
		dst := make([]any, len(src))
		for i, item := range src {
			value, err := s.elem.copy(fmt.Sprintf("%s[%d]", path, i), item)
			if err != nil {
				return nil, err
			}
			dst[i] = value
		}
		return dst, nil
	case reflect.Interface:
		if n, ok := integerValue(raw); ok {
			return n, nil
		}
		if value, ok := stringValue(raw); ok {
			if strings.ContainsRune(value, '\x00') {
				return nil, fmt.Errorf("%s must be a string without NUL bytes", path)
			}
			return value, nil
		}
		return nil, fmt.Errorf("%s must be an integer or string", path)
	case reflect.Int32:
		n, ok := integerValue(raw)
		if !ok || n < math.MinInt32 || n > math.MaxInt32 {
			return nil, fmt.Errorf("%s must be a 32-bit integer", path)
		}
		return n, nil
	case reflect.Int64:
		n, ok := integerValue(raw)
		if !ok {
			return nil, fmt.Errorf("%s must be an integer", path)
		}
		return n, nil
	case reflect.Bool:
		value, ok := boolValue(raw)
		if !ok {
			return nil, fmt.Errorf("%s must be a boolean", path)
		}
		return value, nil
	case reflect.String:
		if isDurationField(path) {
			if n, ok := integerValue(raw); ok {
				return strconv.FormatInt(n, 10) + "s", nil
			}
		}
		value, ok := stringValue(raw)
		if !ok || strings.ContainsRune(value, '\x00') {
			return nil, fmt.Errorf("%s must be a string without NUL bytes", path)
		}
		return value, nil
	default:
		return nil, fmt.Errorf("%s has unsupported API type %s", path, s.kind)
	}
}

func isDurationField(path string) bool {
	switch strings.TrimPrefix(path, root+".") {
	case "controller.gcInterval", "controller.inspectInterval", "controller.ovnTimeout",
		"controller.ovsdb.connectionTimeout", "controller.ovsdb.inactivityTimeout",
		"controller.leaderElection.leaseDuration", "controller.leaderElection.renewDeadline", "controller.leaderElection.retryPeriod",
		"networking.tls.renewalCheckInterval",
		"pinger.interval", "pinger.ovsPollInterval", "pinger.ovsTimeout",
		"monitor.pollInterval", "monitor.ovsTimeout":
		return true
	default:
		return false
	}
}

// stringMap accepts maps produced by structured values or by Kubernetes'
// unstructured converter without retaining the caller's map or element values.
func stringMap(raw any) (map[string]any, bool) {
	if raw == nil {
		return nil, false
	}
	if value, ok := raw.(map[string]any); ok {
		return value, true
	}
	v := reflect.ValueOf(raw)
	if v.Kind() != reflect.Map || v.Type().Key().Kind() != reflect.String {
		return nil, false
	}
	if v.IsNil() {
		return nil, true
	}
	result := make(map[string]any, v.Len())
	iter := v.MapRange()
	for iter.Next() {
		result[iter.Key().String()] = iter.Value().Interface()
	}
	return result, true
}

func anySlice(raw any) ([]any, bool) {
	if raw == nil {
		return nil, false
	}
	if value, ok := raw.([]any); ok {
		return value, true
	}
	v := reflect.ValueOf(raw)
	if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
		return nil, false
	}
	if v.Kind() == reflect.Slice && v.IsNil() {
		return nil, true
	}
	result := make([]any, v.Len())
	for i := range result {
		result[i] = v.Index(i).Interface()
	}
	return result, true
}

func isNil(raw any) bool {
	if raw == nil {
		return true
	}
	v := reflect.ValueOf(raw)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func integerValue(raw any) (int64, bool) {
	if raw == nil {
		return 0, false
	}
	if number, ok := raw.(json.Number); ok {
		n, err := number.Int64()
		return n, err == nil
	}
	v := reflect.ValueOf(raw)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		n := v.Uint()
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	default:
		return 0, false
	}
}

func stringValue(raw any) (string, bool) {
	if raw == nil {
		return "", false
	}
	v := reflect.ValueOf(raw)
	if v.Kind() != reflect.String {
		return "", false
	}
	return v.String(), true
}

func boolValue(raw any) (bool, bool) {
	if raw == nil {
		return false, false
	}
	v := reflect.ValueOf(raw)
	if v.Kind() != reflect.Bool {
		return false, false
	}
	return v.Bool(), true
}
