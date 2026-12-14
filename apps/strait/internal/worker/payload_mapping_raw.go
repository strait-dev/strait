package worker

import (
	"encoding/json"
	"slices"
)

// extractRawJSONPath follows a dot-notation path through validated raw JSON
// and returns the value bytes, without cloning what gjson.Result would hold.
//
//nolint:gocognit // the raw JSON path walk stays in one loop
func extractRawJSONPath(root []byte, path string) ([]byte, bool) {
	current := root
	start := 0
	for i := 0; i <= len(path); i++ {
		if i != len(path) && path[i] != '.' {
			continue
		}
		part := path[start:i]
		start = i + 1
		current = current[skipRawJSONSpace(current, 0):]
		if len(current) == 0 {
			return nil, false
		}
		switch current[0] {
		case '{':
			var ok bool
			current, ok = rawObjectField(current, part)
			if !ok {
				return nil, false
			}
		case '[':
			index, ok := rawArrayIndex(part)
			if !ok {
				return nil, false
			}
			current, ok = rawArrayField(current, index)
			if !ok {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	return current, true
}

//nolint:gocognit,gocyclo,cyclop,maintidx // the raw JSON path and grammar loops stay explicit
func rawObjectField(object []byte, name string) ([]byte, bool) {
	i := skipRawJSONSpace(object, 0)
	if i >= len(object) || object[i] != '{' {
		return nil, false
	}
	i = skipRawJSONSpace(object, i+1)
	if i < len(object) && object[i] == '}' {
		return nil, false
	}
	for {
		i = skipRawJSONSpace(object, i)
		if i >= len(object) || object[i] != '"' {
			return nil, false
		}
		keyEnd, ok := scanRawJSONString(object, i)
		if !ok {
			return nil, false
		}
		keyRaw := object[i+1 : keyEnd-1]
		matches := false
		if slices.Contains(keyRaw, byte('\\')) {
			var decoded string
			if err := json.Unmarshal(object[i:keyEnd], &decoded); err == nil {
				matches = decoded == name
			}
		} else {
			matches = rawKeyEqualsString(keyRaw, name)
		}
		i = skipRawJSONSpace(object, keyEnd)
		if i >= len(object) || object[i] != ':' {
			return nil, false
		}
		i = skipRawJSONSpace(object, i+1)
		valueEnd, ok := scanRawJSONValueEnd(object, i)
		if !ok {
			return nil, false
		}
		if matches {
			return object[i:valueEnd], true
		}
		i = skipRawJSONSpace(object, valueEnd)
		if i >= len(object) {
			return nil, false
		}
		switch object[i] {
		case ',':
			i++
		case '}':
			return nil, false
		default:
			return nil, false
		}
	}
}

//nolint:gocognit,gocyclo,cyclop // the raw JSON path and grammar loops stay explicit
func rawArrayField(array []byte, index int) ([]byte, bool) {
	if index < 0 {
		return nil, false
	}
	i := skipRawJSONSpace(array, 0)
	if i >= len(array) || array[i] != '[' {
		return nil, false
	}
	i = skipRawJSONSpace(array, i+1)
	if i < len(array) && array[i] == ']' {
		return nil, false
	}
	for current := 0; ; current++ {
		i = skipRawJSONSpace(array, i)
		if i >= len(array) {
			return nil, false
		}
		valueEnd, ok := scanRawJSONValueEnd(array, i)
		if !ok {
			return nil, false
		}
		if current == index {
			return array[i:valueEnd], true
		}
		i = skipRawJSONSpace(array, valueEnd)
		if i >= len(array) {
			return nil, false
		}
		switch array[i] {
		case ',':
			i++
		case ']':
			return nil, false
		default:
			return nil, false
		}
	}
}

func rawArrayIndex(part string) (int, bool) {
	if part == "" {
		return 0, false
	}
	index := 0
	for i := range len(part) {
		c := part[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		next := index*10 + int(c-'0')
		if next < index {
			return 0, false
		}
		index = next
	}
	return index, true
}

func rawKeyEqualsString(raw []byte, s string) bool {
	if len(raw) != len(s) {
		return false
	}
	for i := range raw {
		if raw[i] != s[i] {
			return false
		}
	}
	return true
}

func skipRawJSONSpace(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func scanRawJSONString(b []byte, i int) (int, bool) {
	for i++; i < len(b); i++ {
		switch b[i] {
		case '\\':
			i++
			if i >= len(b) {
				return 0, false
			}
		case '"':
			return i + 1, true
		}
	}
	return 0, false
}

//nolint:gocognit,gocyclo,cyclop // the raw JSON path and grammar loops stay explicit
func scanRawJSONValueEnd(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		return scanRawJSONString(b, i)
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
				end, ok := scanRawJSONString(b, i)
				if !ok {
					return 0, false
				}
				i = end - 1
			}
		}
		return 0, false
	default:
		start := i
		for i < len(b) && b[i] != ' ' && b[i] != '\t' && b[i] != '\n' && b[i] != '\r' && b[i] != ',' && b[i] != ']' && b[i] != '}' {
			i++
		}
		if i == start {
			return 0, false
		}
		return i, true
	}
}

var rawJSONHexDigits = "0123456789abcdef"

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
			dst = append(dst, '\\', 'u', '0', '0', rawJSONHexDigits[c>>4], rawJSONHexDigits[c&0xf])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

func isRawJSONNull(raw []byte) bool {
	return len(raw) == 4 && raw[0] == 'n' && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l'
}
