package rest

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"
)

// errInvalidAuditRawJSON reports a json.RawMessage detail that is not JSON.
var errInvalidAuditRawJSON = errors.New("audit details: invalid raw JSON")

// marshalAuditDetails encodes an audit event's details without the reflection
// overhead of json.Marshal on map[string]any. It handles the value kinds the
// audit paths use and falls back to encoding/json for anything else, so the
// bytes match json.Marshal.
func marshalAuditDetails(details map[string]any) ([]byte, error) {
	if details == nil {
		return []byte("null"), nil
	}
	return appendAuditJSONMap(make([]byte, 0, 128), details)
}

func appendAuditJSONMap(dst []byte, values map[string]any) ([]byte, error) {
	if len(values) == 0 {
		return append(dst, '{', '}'), nil
	}
	dst = append(dst, '{')
	if len(values) == 1 {
		for key, value := range values {
			dst = appendAuditJSONString(dst, key)
			dst = append(dst, ':')
			var err error
			if dst, err = appendAuditJSONValue(dst, value); err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for i, key := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendAuditJSONString(dst, key)
		dst = append(dst, ':')
		var err error
		if dst, err = appendAuditJSONValue(dst, values[key]); err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

//nolint:gocognit,gocyclo,cyclop,maintidx // one branch per JSON kind keeps the encoder allocation-free
func appendAuditJSONValue(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case string:
		return appendAuditJSONString(dst, v), nil
	case bool:
		return strconv.AppendBool(dst, v), nil
	case int:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(dst, v, 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case time.Time:
		return appendAuditJSONTime(dst, v), nil
	case *time.Time:
		if v == nil {
			return append(dst, "null"...), nil
		}
		return appendAuditJSONTime(dst, *v), nil
	case json.RawMessage:
		if v == nil {
			return append(dst, "null"...), nil
		}
		if !json.Valid(v) {
			return nil, errInvalidAuditRawJSON
		}
		return append(dst, v...), nil
	case []string:
		if v == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, item := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendAuditJSONString(dst, item)
		}
		return append(dst, ']'), nil
	case []any:
		if v == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, item := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			if dst, err = appendAuditJSONValue(dst, item); err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case map[string]any:
		if v == nil {
			return append(dst, "null"...), nil
		}
		return appendAuditJSONMap(dst, v)
	case map[string]string:
		if v == nil {
			return append(dst, "null"...), nil
		}
		return appendAuditJSONStringMap(dst, v)
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return append(dst, encoded...), nil
	}
}

func appendAuditJSONStringMap(dst []byte, values map[string]string) ([]byte, error) {
	if len(values) == 0 {
		return append(dst, '{', '}'), nil
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	dst = append(dst, '{')
	for i, key := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendAuditJSONString(dst, key)
		dst = append(dst, ':')
		dst = appendAuditJSONString(dst, values[key])
	}
	return append(dst, '}'), nil
}

// appendAuditJSONString writes s as a JSON string. Plain ASCII takes the fast
// path; anything needing escapes goes through encoding/json so the escaping
// rules stay identical to json.Marshal.
func appendAuditJSONString(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c < 0x20 || c == '\\' || c == '"' || c == '<' || c == '>' || c == '&' || c >= 0x80 {
			quoted, _ := json.Marshal(s) //nolint:errchkjson // a string always marshals.
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

func appendAuditJSONTime(dst []byte, t time.Time) []byte {
	dst = append(dst, '"')
	dst = t.AppendFormat(dst, time.RFC3339Nano)
	return append(dst, '"')
}
