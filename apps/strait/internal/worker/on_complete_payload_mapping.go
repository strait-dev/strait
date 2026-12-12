package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/tidwall/gjson"
)

// applyPayloadMapping extracts fields from result using the mapping definition.
// The mapping is a JSON object where keys are output field names and values
// are dot-notation paths into the result.
func applyPayloadMapping(result, mapping json.RawMessage) (json.RawMessage, error) {
	if len(result) == 0 || len(mapping) == 0 {
		return result, nil
	}

	paths, hasEmptyPath, err := parsePayloadMapping(mapping)
	if err != nil {
		return nil, err
	}
	if firstNonSpaceJSONByte(result) != '{' || !gjson.ValidBytes(result) {
		return result, nil
	}
	if hasEmptyPath {
		return applyPayloadMappingViaMaps(result, payloadMappingPathsToMap(paths))
	}

	return appendMappedFields(make([]byte, 0, len(mapping)+len(paths)*8), result, paths)
}

// appendMappedFields writes to out the object of the mapped fields result holds.
func appendMappedFields(out []byte, result json.RawMessage, paths []payloadMappingPath) (json.RawMessage, error) {
	out = append(out, '{')
	fieldCount := 0
	for i := range paths {
		val := gjson.GetBytes(result, paths[i].path)
		if !val.Exists() || val.Type == gjson.Null {
			continue
		}
		if fieldCount > 0 {
			out = append(out, ',')
		}
		key, err := json.Marshal(paths[i].key)
		if err != nil {
			return nil, fmt.Errorf("marshal mapped payload key: %w", err)
		}
		out = append(out, key...)
		out = append(out, ':')
		if val.Raw != "" {
			out = append(out, val.Raw...)
		} else {
			out = append(out, mappedPayloadFieldRaw(val)...)
		}
		fieldCount++
	}
	out = append(out, '}')
	return out, nil
}

func mappedPayloadFieldRaw(val gjson.Result) []byte {
	if val.Raw != "" {
		return []byte(val.Raw)
	}
	raw, _ := json.Marshal(val.Value()) //nolint:errchkjson // a value gjson parsed from JSON encodes again
	return raw
}

type payloadMappingPath struct {
	key  string
	path string
}

func parsePayloadMapping(mapping json.RawMessage) ([]payloadMappingPath, bool, error) {
	if firstNonSpaceJSONByte(mapping) != '{' || !gjson.ValidBytes(mapping) {
		return nil, false, errors.New("unmarshal payload mapping: invalid JSON object")
	}

	paths := make([]payloadMappingPath, 0, bytes.Count(mapping, []byte{':'}))
	hasEmptyPath := false
	var parseErr error
	gjson.ParseBytes(mapping).ForEach(func(key, value gjson.Result) bool {
		if value.Type != gjson.String {
			parseErr = fmt.Errorf("unmarshal payload mapping: expected string path for %q", key.String())
			return false
		}
		path := value.String()
		if path == "" {
			hasEmptyPath = true
		}
		field := payloadMappingPath{key: key.String(), path: path}
		for i := range paths {
			if paths[i].key == field.key {
				paths[i] = field
				return true
			}
		}
		paths = append(paths, field)
		return true
	})
	if parseErr != nil {
		return nil, false, parseErr
	}
	sort.Slice(paths, func(i, j int) bool {
		return paths[i].key < paths[j].key
	})
	return paths, hasEmptyPath, nil
}

func payloadMappingPathsToMap(paths []payloadMappingPath) map[string]string {
	pathMap := make(map[string]string, len(paths))
	for i := range paths {
		pathMap[paths[i].key] = paths[i].path
	}
	return pathMap
}

func applyPayloadMappingViaMaps(result json.RawMessage, pathMap map[string]string) (json.RawMessage, error) {
	var resultData map[string]any
	if unmarshalErr := json.Unmarshal(result, &resultData); unmarshalErr != nil {
		// If result isn't a JSON object, return as-is.
		return result, nil //nolint:nilerr // intentional: non-object results pass through unchanged
	}

	output := make(map[string]any, len(pathMap))
	for key, path := range pathMap {
		val := extractPath(resultData, path)
		if val != nil {
			output[key] = val
		}
	}

	mapped, err := json.Marshal(output)
	if err != nil {
		return nil, fmt.Errorf("marshal mapped payload: %w", err)
	}
	return mapped, nil
}

func firstNonSpaceJSONByte(in json.RawMessage) byte {
	for _, c := range in {
		switch c {
		case ' ', '\n', '\r', '\t':
			continue
		default:
			return c
		}
	}
	return 0
}

// extractPath extracts a value from a nested map using dot-notation.
func extractPath(data map[string]any, path string) any {
	current := any(data)
	start := 0
	for i := 0; i <= len(path); i++ {
		if i != len(path) && path[i] != '.' {
			continue
		}
		key := path[start:i]
		start = i + 1

		m, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = m[key]
	}
	return current
}
