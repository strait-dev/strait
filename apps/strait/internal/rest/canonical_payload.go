package rest

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"
)

var (
	errInvalidCanonicalPayload     = errors.New("invalid canonical payload")
	errDuplicateCanonicalObjectKey = errors.New("duplicate object key")
)

type canonicalRawMember struct {
	keyRaw     []byte
	key        string
	escaped    bool
	valueStart int
}

func (m canonicalRawMember) keyLen() int {
	if m.escaped {
		return len(m.key)
	}
	return len(m.keyRaw)
}

func (m canonicalRawMember) keyByte(i int) byte {
	if m.escaped {
		return m.key[i]
	}
	return m.keyRaw[i]
}

func compareCanonicalRawKeys(a, b canonicalRawMember) int {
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

func sameCanonicalRawKey(a, b canonicalRawMember) bool {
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

func sortCanonicalRawMembers(members []canonicalRawMember) {
	if len(members) > 32 {
		slices.SortFunc(members, compareCanonicalRawKeys)
		return
	}
	for i := 1; i < len(members); i++ {
		member := members[i]
		j := i - 1
		for j >= 0 && compareCanonicalRawKeys(members[j], member) > 0 {
			members[j+1] = members[j]
			j--
		}
		members[j+1] = member
	}
}

// appendCanonicalRawJSON canonicalizes a validated JSON document without
// building a gjson tree or decoding objects into maps.
func appendCanonicalRawJSON(dst, payload []byte) ([]byte, error) {
	out, next, err := appendCanonicalRawValue(dst, payload, 0)
	if err != nil {
		return nil, err
	}
	next = skipCanonicalSpace(payload, next)
	if next != len(payload) {
		return nil, errInvalidCanonicalPayload
	}
	return out, nil
}

func appendCanonicalRawValue(dst, b []byte, i int) (out []byte, next int, err error) {
	i = skipCanonicalSpace(b, i)
	if i >= len(b) {
		return nil, 0, errInvalidCanonicalPayload
	}
	switch b[i] {
	case '{':
		return appendCanonicalRawObject(dst, b, i)
	case '[':
		return appendCanonicalRawArray(dst, b, i)
	case '"':
		end, ok := scanCanonicalString(b, i)
		if !ok {
			return nil, 0, errInvalidCanonicalPayload
		}
		out, err := appendCanonicalRawString(dst, b[i:end])
		if err != nil {
			return nil, 0, err
		}
		return out, end, nil
	default:
		start := i
		for i < len(b) && !isCanonicalDelimiter(b[i]) {
			i++
		}
		if i == start {
			return nil, 0, errInvalidCanonicalPayload
		}
		return append(dst, b[start:i]...), i, nil
	}
}

//nolint:gocognit,gocyclo,cyclop,maintidx // the JSON object grammar stays explicit in one parser loop
func appendCanonicalRawObject(dst, b []byte, i int) (out []byte, next int, err error) {
	i = skipCanonicalSpace(b, i+1)
	if i < len(b) && b[i] == '}' {
		return append(dst, '{', '}'), i + 1, nil
	}
	var inline [8]canonicalRawMember
	members := inline[:0]
	for {
		i = skipCanonicalSpace(b, i)
		if i >= len(b) || b[i] != '"' {
			return nil, 0, errInvalidCanonicalPayload
		}
		keyEnd, ok := scanCanonicalString(b, i)
		if !ok {
			return nil, 0, errInvalidCanonicalPayload
		}
		member := canonicalRawMember{}
		keyRaw := b[i+1 : keyEnd-1]
		if bytes.IndexByte(keyRaw, '\\') < 0 {
			member.keyRaw = keyRaw
		} else {
			var key string
			if err := json.Unmarshal(b[i:keyEnd], &key); err != nil {
				return nil, 0, errInvalidCanonicalPayload
			}
			member.key, member.escaped = key, true
		}
		i = skipCanonicalSpace(b, keyEnd)
		if i >= len(b) || b[i] != ':' {
			return nil, 0, errInvalidCanonicalPayload
		}
		i = skipCanonicalSpace(b, i+1)
		member.valueStart = i
		valueEnd, ok := scanCanonicalValueEnd(b, i)
		if !ok {
			return nil, 0, errInvalidCanonicalPayload
		}
		members = append(members, member)
		i = skipCanonicalSpace(b, valueEnd)
		if i >= len(b) {
			return nil, 0, errInvalidCanonicalPayload
		}
		switch b[i] {
		case ',':
			i++
		case '}':
			i++
			goto encode
		default:
			return nil, 0, errInvalidCanonicalPayload
		}
	}

encode:
	sortCanonicalRawMembers(members)
	dst = append(dst, '{')
	for idx, member := range members {
		if idx > 0 {
			if sameCanonicalRawKey(member, members[idx-1]) {
				return nil, 0, errDuplicateCanonicalObjectKey
			}
			dst = append(dst, ',')
		}
		dst = appendCanonicalRawMemberKey(dst, member)
		dst = append(dst, ':')
		var err error
		dst, _, err = appendCanonicalRawValue(dst, b, member.valueStart)
		if err != nil {
			return nil, 0, err
		}
	}
	return append(dst, '}'), i, nil
}

func appendCanonicalRawArray(dst, b []byte, i int) (out []byte, next int, err error) {
	i = skipCanonicalSpace(b, i+1)
	dst = append(dst, '[')
	if i < len(b) && b[i] == ']' {
		return append(dst, ']'), i + 1, nil
	}
	first := true
	for {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		var err error
		var next int
		dst, next, err = appendCanonicalRawValue(dst, b, i)
		if err != nil {
			return nil, 0, err
		}
		i = skipCanonicalSpace(b, next)
		if i >= len(b) {
			return nil, 0, errInvalidCanonicalPayload
		}
		switch b[i] {
		case ',':
			i++
		case ']':
			return append(dst, ']'), i + 1, nil
		default:
			return nil, 0, errInvalidCanonicalPayload
		}
	}
}

func appendCanonicalRawMemberKey(dst []byte, member canonicalRawMember) []byte {
	if member.escaped {
		return appendCanonicalJSONString(dst, member.key)
	}
	return appendCanonicalRawInnerQuoted(dst, member.keyRaw)
}

func appendCanonicalRawString(dst, raw []byte) ([]byte, error) {
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') >= 0 {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, errInvalidCanonicalPayload
		}
		return appendCanonicalJSONString(dst, s), nil
	}
	return appendCanonicalRawInnerQuoted(dst, inner), nil
}

func appendCanonicalRawInnerQuoted(dst, inner []byte) []byte {
	for _, c := range inner {
		if c >= utf8.RuneSelf {
			quoted, _ := json.Marshal(string(inner)) //nolint:errchkjson // a string always marshals
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	for _, c := range inner {
		switch c {
		case '<':
			dst = append(dst, `\u003c`...)
		case '>':
			dst = append(dst, `\u003e`...)
		case '&':
			dst = append(dst, `\u0026`...)
		default:
			dst = append(dst, c)
		}
	}
	return append(dst, '"')
}

//nolint:gocognit,gocyclo,cyclop // the JSON value grammar stays explicit in one scanner loop
func scanCanonicalValueEnd(b []byte, i int) (int, bool) {
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '"':
		return scanCanonicalString(b, i)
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
				end, ok := scanCanonicalString(b, i)
				if !ok {
					return 0, false
				}
				i = end - 1
			}
		}
		return 0, false
	default:
		start := i
		for i < len(b) && !isCanonicalDelimiter(b[i]) {
			i++
		}
		if i == start {
			return 0, false
		}
		return i, true
	}
}

func scanCanonicalString(b []byte, i int) (int, bool) {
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

func skipCanonicalSpace(b []byte, i int) int {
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

func isCanonicalDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', ',', ']', '}':
		return true
	default:
		return false
	}
}
