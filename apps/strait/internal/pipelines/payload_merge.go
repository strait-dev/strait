package pipelines

import (
	"bytes"
	"encoding/json"
	"slices"
)

type rawPayloadField struct {
	// keyRaw is the slice inside the quotes of an unescaped key, so the common
	// case does not allocate a string. key is set when the key has escapes.
	keyRaw  []byte
	key     string
	escaped bool
	value   []byte
	order   int
}

func (f rawPayloadField) keyLen() int {
	if f.escaped {
		return len(f.key)
	}
	return len(f.keyRaw)
}

func (f rawPayloadField) keyByte(i int) byte {
	if f.escaped {
		return f.key[i]
	}
	return f.keyRaw[i]
}

func compareRawPayloadKeys(a, b rawPayloadField) int {
	n := min(a.keyLen(), b.keyLen())
	for i := range n {
		if ac, bc := a.keyByte(i), b.keyByte(i); ac != bc {
			if ac < bc {
				return -1
			}
			return 1
		}
	}
	switch {
	case a.keyLen() < b.keyLen():
		return -1
	case a.keyLen() > b.keyLen():
		return 1
	default:
		return 0
	}
}

func sameRawPayloadKey(a, b rawPayloadField) bool {
	if a.escaped && b.escaped {
		return a.key == b.key
	}
	if !a.escaped && !b.escaped {
		return bytes.Equal(a.keyRaw, b.keyRaw)
	}
	if a.escaped {
		return a.key == string(b.keyRaw)
	}
	return string(a.keyRaw) == b.key
}

func appendRawPayloadKey(dst []byte, f rawPayloadField) []byte {
	if f.escaped {
		return appendJSONStringNoHTML(dst, f.key)
	}
	dst = append(dst, '"')
	dst = append(dst, f.keyRaw...)
	return append(dst, '"')
}

// appendRawObjectFields adds the top-level fields of a validated JSON object
// in source order. Values are kept raw so large numbers and spelling survive.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // the raw JSON object and value grammar stay explicit
func appendRawObjectFields(fields []rawPayloadField, raw []byte, order *int) ([]rawPayloadField, bool) {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return fields, false
	}
	i = skipJSONSpace(raw, i+1)
	if i < len(raw) && raw[i] == '}' {
		return fields, true
	}
	for {
		i = skipJSONSpace(raw, i)
		if i >= len(raw) || raw[i] != '"' {
			return fields, false
		}
		keyEnd, ok := scanJSONString(raw, i)
		if !ok {
			return fields, false
		}
		keyRaw := raw[i+1 : keyEnd-1]
		field := rawPayloadField{order: *order}
		if bytes.IndexByte(keyRaw, '\\') < 0 {
			field.keyRaw = keyRaw
		} else {
			var key string
			if err := json.Unmarshal(raw[i:keyEnd], &key); err != nil {
				return fields, false
			}
			field.key, field.escaped = key, true
		}
		i = skipJSONSpace(raw, keyEnd)
		if i >= len(raw) || raw[i] != ':' {
			return fields, false
		}
		i = skipJSONSpace(raw, i+1)
		valueEnd, ok := scanRawJSONValue(raw, i)
		if !ok {
			return fields, false
		}
		field.value = raw[i:valueEnd]
		fields = append(fields, field)
		*order++
		i = skipJSONSpace(raw, valueEnd)
		if i >= len(raw) {
			return fields, false
		}
		switch raw[i] {
		case ',':
			i++
		case '}':
			return fields, true
		default:
			return fields, false
		}
	}
}

// scanRawJSONValue returns the end of one validated JSON value, without
// allocating a token.
//
//nolint:gocognit,gocyclo,cyclop // the raw JSON object and value grammar stay explicit
func scanRawJSONValue(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		return scanJSONString(b, i)
	case '{', '[':
		depth := 0
		for ; i < len(b); i++ {
			switch b[i] {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1, true
				}
			case '"':
				end, ok := scanJSONString(b, i)
				if !ok {
					return 0, false
				}
				i = end - 1
			}
		}
		return 0, false
	default:
		start := i
		for i < len(b) && !isJSONDelimiter(b[i]) {
			i++
		}
		if i == start {
			return 0, false
		}
		return i, true
	}
}

func encodeMergedRawObject(fields []rawPayloadField, capacity int) json.RawMessage {
	sortRawPayloadFields(fields)
	out := make([]byte, 0, capacity)
	out = append(out, '{')
	first := true
	for i := 0; i < len(fields); {
		j := i + 1
		for j < len(fields) && sameRawPayloadKey(fields[i], fields[j]) {
			j++
		}
		// Source order decides duplicates; the last write wins.
		value := fields[j-1].value
		if !first {
			out = append(out, ',')
		}
		first = false
		out = appendRawPayloadKey(out, fields[i])
		out = append(out, ':')
		out = appendCompactedJSON(out, value)
		i = j
	}
	return append(out, '}')
}

func sortRawPayloadFields(fields []rawPayloadField) {
	if len(fields) > 32 {
		slices.SortFunc(fields, func(a, b rawPayloadField) int {
			if c := compareRawPayloadKeys(a, b); c != 0 {
				return c
			}
			return a.order - b.order
		})
		return
	}
	// Insertion sort is fastest for the small objects payloads normally have.
	for i := 1; i < len(fields); i++ {
		field := fields[i]
		j := i - 1
		for j >= 0 {
			c := compareRawPayloadKeys(fields[j], field)
			if c == 0 {
				if fields[j].order <= field.order {
					break
				}
			} else if c < 0 {
				break
			}
			fields[j+1] = fields[j]
			j--
		}
		fields[j+1] = field
	}
}

// appendCompactedJSON copies validated JSON with whitespace outside strings
// removed, the form encoding/json gives a RawMessage field.
func appendCompactedJSON(dst, raw []byte) []byte {
	for i := 0; i < len(raw); {
		switch raw[i] {
		case ' ', '\t', '\n', '\r':
			i++
		case '"':
			end, ok := scanJSONString(raw, i)
			if !ok {
				dst = append(dst, raw[i:]...)
				return dst
			}
			dst = append(dst, raw[i:end]...)
			i = end
		default:
			dst = append(dst, raw[i])
			i++
		}
	}
	return dst
}

func appendJSONStringNoHTML(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := range len(s) {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		dst = append(dst, s[start:i]...)
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', jsonHexDigits[c>>4], jsonHexDigits[c&0xf])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}
