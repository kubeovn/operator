package v1alpha1

import (
	"bytes"
	"encoding/json"
)

// marshalWithoutNulls serializes API objects while preserving the difference
// between an omitted list (nil) and an explicitly empty list. List fields omit
// "omitempty" so encoding/json emits null for nil and [] for empty; nil values
// are then removed to keep the result valid for non-nullable CRD properties.
func marshalWithoutNulls(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	return json.Marshal(removeNullValues(decoded))
}

func removeNullValues(v any) any {
	switch value := v.(type) {
	case map[string]any:
		for key, item := range value {
			if item == nil {
				delete(value, key)
				continue
			}
			value[key] = removeNullValues(item)
		}
	case []any:
		for i, item := range value {
			value[i] = removeNullValues(item)
		}
	}
	return v
}
