package pipelines

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tidwall/gjson"
)

var (
	templateMarker    = []byte("{{")
	templateClose     = []byte("}}")
	jsonUnicodeEscape = []byte(`\u`)
)

// renderTemplateVars replaces {{var_name}} placeholders in JSON string values
// of payload with corresponding values from the variables JSON object.
//
// If a string value is exactly "{{var_name}}", the replacement preserves the
// variable's original JSON type (number, boolean, object, etc.).
// If {{var_name}} is embedded in a larger string, the replacement is stringified.
// A number is written as it is spelled, and a path may index an array
// ("items.0"). Unresolved variables are left as-is.
func renderTemplateVars(payload, variables json.RawMessage) json.RawMessage {
	if !bytes.Contains(payload, templateMarker) ||
		len(bytes.TrimSpace(payload)) == 0 ||
		len(bytes.TrimSpace(variables)) == 0 {
		return payload
	}
	if !gjson.ValidBytes(variables) || !payloadHasResolvableTemplateJSON(payload, variables) {
		return payload
	}

	var vars map[string]any
	if err := decodeKeepingNumbers(variables, &vars); err != nil {
		return payload
	}
	if len(vars) == 0 || !json.Valid(payload) {
		return payload
	}

	renderer := templatePayloadRenderer{payload: payload, vars: vars}
	rendered, changed := renderer.render()
	if !changed {
		return payload
	}
	return rendered
}

func payloadHasResolvableTemplateJSON(payload, variables []byte) bool {
	for start := 0; ; {
		open, _, name, ok := nextTemplateVarBytes(payload, start)
		if !ok {
			return false
		}
		if gjson.GetBytes(variables, string(name)).Exists() {
			return true
		}
		start = open + len("{{")
	}
}

// decodeKeepingNumbers is json.Unmarshal with each number kept as it is spelled,
// so that one a float64 cannot hold, such as a large id, is not rewritten.
// Valid JSON objects take the direct parser, which keeps the same map,
// json.Number, duplicate-key and string semantics without a stream decoder.
func decodeKeepingNumbers(raw []byte, v any) error {
	valid := json.Valid(raw)
	if target, ok := v.(*map[string]any); ok && valid {
		if parsed, parsedOK := parseTemplateVars(raw); parsedOK {
			*target = parsed
			return nil
		}
	}
	if !valid {
		// A decoder stops at the end of the first value, and Unmarshal does not.
		return json.Unmarshal(raw, v)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(v)
}

type templateVarsParser struct {
	raw []byte
	pos int
}

// parseTemplateVars decodes a valid top-level JSON object or null into the
// same map shape encoding/json produces with UseNumber. It returns false for
// every other top-level value so the caller can keep the standard error path.
func parseTemplateVars(raw []byte) (map[string]any, bool) {
	p := templateVarsParser{raw: raw}
	p.skipSpace()
	if p.pos >= len(raw) {
		return nil, false
	}
	switch raw[p.pos] {
	case '{':
		parsed, ok := p.parseObject()
		if !ok {
			return nil, false
		}
		p.skipSpace()
		if p.pos != len(raw) {
			return nil, false
		}
		return parsed, true
	case 'n':
		p.pos += len("null")
		p.skipSpace()
		if p.pos == len(raw) {
			return nil, true
		}
		return nil, false
	default:
		return nil, false
	}
}

func (p *templateVarsParser) skipSpace() {
	for p.pos < len(p.raw) {
		switch p.raw[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

//nolint:gocognit,cyclop,gocyclo // object parsing keeps keys, values and separators in one place.
func (p *templateVarsParser) parseObject() (map[string]any, bool) {
	p.pos++
	object := make(map[string]any)
	p.skipSpace()
	if p.pos < len(p.raw) && p.raw[p.pos] == '}' {
		p.pos++
		return object, true
	}
	for {
		p.skipSpace()
		if p.pos >= len(p.raw) || p.raw[p.pos] != '"' {
			return nil, false
		}
		key, ok := p.parseString()
		if !ok {
			return nil, false
		}
		p.skipSpace()
		if p.pos >= len(p.raw) || p.raw[p.pos] != ':' {
			return nil, false
		}
		p.pos++
		p.skipSpace()
		value, ok := p.parseValue()
		if !ok {
			return nil, false
		}
		object[key] = value
		p.skipSpace()
		if p.pos >= len(p.raw) {
			return nil, false
		}
		switch p.raw[p.pos] {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return object, true
		default:
			return nil, false
		}
	}
}

func (p *templateVarsParser) parseArray() ([]any, bool) {
	p.pos++
	array := make([]any, 0)
	p.skipSpace()
	if p.pos < len(p.raw) && p.raw[p.pos] == ']' {
		p.pos++
		return array, true
	}
	for {
		p.skipSpace()
		value, ok := p.parseValue()
		if !ok {
			return nil, false
		}
		array = append(array, value)
		p.skipSpace()
		if p.pos >= len(p.raw) {
			return nil, false
		}
		switch p.raw[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return array, true
		default:
			return nil, false
		}
	}
}

func (p *templateVarsParser) parseValue() (any, bool) {
	p.skipSpace()
	if p.pos >= len(p.raw) {
		return nil, false
	}
	switch p.raw[p.pos] {
	case '{':
		return p.parseObject()
	case '[':
		return p.parseArray()
	case '"':
		return p.parseString()
	case 't':
		p.pos += len("true")
		return true, true
	case 'f':
		p.pos += len("false")
		return false, true
	case 'n':
		p.pos += len("null")
		return nil, true
	default:
		start := p.pos
		for p.pos < len(p.raw) && !isJSONDelimiter(p.raw[p.pos]) {
			p.pos++
		}
		if p.pos == start {
			return nil, false
		}
		return json.Number(string(p.raw[start:p.pos])), true
	}
}

func (p *templateVarsParser) parseString() (string, bool) {
	start := p.pos + 1
	escaped := false
	for i := start; i < len(p.raw); {
		switch p.raw[i] {
		case '\\':
			escaped = true
			i += 2
		case '"':
			end := i
			p.pos = end + 1
			if !escaped && utf8.Valid(p.raw[start:end]) {
				return string(p.raw[start:end]), true
			}
			var decoded string
			if err := json.Unmarshal(p.raw[start-1:end+1], &decoded); err != nil {
				return "", false
			}
			return decoded, true
		default:
			i++
		}
	}
	return "", false
}

// templatePayloadRenderer walks the payload's raw JSON and renders placeholders
// in string values in place. Untouched values keep their original bytes, so an
// object with a few templated strings does not pay to decode and re-encode the
// whole document.
type templatePayloadRenderer struct {
	payload []byte
	vars    map[string]any
	memo    placeholderMemo
	out     []byte
	scratch []byte
	copied  int
	changed bool
}

// maxTemplatePayloadDepth matches encoding/json's decoder nesting limit.
const maxTemplatePayloadDepth = 10000

func (r *templatePayloadRenderer) render() (json.RawMessage, bool) {
	if _, ok := r.walkValue(0, 0); !ok {
		return nil, false
	}
	if !r.changed {
		return r.payload, false
	}
	r.out = append(r.out, r.payload[r.copied:]...)
	return r.out, true
}

// walkValue advances past one JSON value, rendering any templated string it
// contains.
func (r *templatePayloadRenderer) walkValue(i, depth int) (int, bool) {
	b := r.payload
	i = skipJSONSpace(b, i)
	if i >= len(b) {
		return 0, false
	}
	switch b[i] {
	case '{':
		return r.walkObject(i, depth)
	case '[':
		return r.walkArray(i, depth)
	case '"':
		end, ok := scanJSONString(b, i)
		if !ok {
			return 0, false
		}
		if templateStringCandidate(b[i:end]) {
			if !r.renderStringToken(i, end) {
				return 0, false
			}
		}
		return end, true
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

//nolint:gocognit,gocyclo,cyclop // the JSON object grammar stays explicit in one parser loop
func (r *templatePayloadRenderer) walkObject(i, depth int) (int, bool) {
	b := r.payload
	i = skipJSONSpace(b, i+1)
	if i < len(b) && b[i] == '}' {
		return i + 1, true
	}
	depth++
	if depth > maxTemplatePayloadDepth {
		return 0, false
	}
	for {
		i = skipJSONSpace(b, i)
		if i >= len(b) || b[i] != '"' {
			return 0, false
		}
		var ok bool
		i, ok = scanJSONString(b, i)
		if !ok {
			return 0, false
		}
		i = skipJSONSpace(b, i)
		if i >= len(b) || b[i] != ':' {
			return 0, false
		}
		i, ok = r.walkValue(i+1, depth)
		if !ok {
			return 0, false
		}
		i = skipJSONSpace(b, i)
		if i >= len(b) {
			return 0, false
		}
		switch b[i] {
		case ',':
			i++
		case '}':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

func (r *templatePayloadRenderer) walkArray(i, depth int) (int, bool) {
	b := r.payload
	i = skipJSONSpace(b, i+1)
	if i < len(b) && b[i] == ']' {
		return i + 1, true
	}
	depth++
	if depth > maxTemplatePayloadDepth {
		return 0, false
	}
	for {
		var ok bool
		i, ok = r.walkValue(i, depth)
		if !ok {
			return 0, false
		}
		i = skipJSONSpace(b, i)
		if i >= len(b) {
			return 0, false
		}
		switch b[i] {
		case ',':
			i++
		case ']':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

func (r *templatePayloadRenderer) renderStringToken(start, end int) bool {
	b := r.payload
	inner := b[start+1 : end-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return r.renderRawStringValueToken(inner, start, end)
	}
	var value string
	if err := json.Unmarshal(b[start:end], &value); err != nil {
		return false
	}
	return r.renderStringValueToken(value, start, end)
}

func (r *templatePayloadRenderer) renderRawStringValueToken(inner []byte, start, end int) bool {
	open, tokenEnd, name, ok := nextTemplateVarBytes(inner, 0)
	if !ok {
		return true
	}
	if open == 0 && tokenEnd == len(inner) {
		return r.replaceWholeRawVariable(inner, name, start, end)
	}
	return r.replaceEmbeddedRawVariables(inner, start, end, open, tokenEnd, name)
}

func (r *templatePayloadRenderer) replaceWholeRawVariable(inner, name []byte, start, end int) bool {
	val, found := resolveVarBytes(r.vars, name)
	if !found {
		return true
	}
	if renderedString, isString := val.(string); isString {
		if equalBytesString(inner, renderedString) {
			return true
		}
		r.beginChange(len(renderedString) + 16)
		r.out = append(r.out, r.payload[r.copied:start]...)
		r.out = appendJSONQuoted(r.out, renderedString)
		r.copied = end
		return true
	}
	return r.replaceWithEncodedValue(val, start, end)
}

func (r *templatePayloadRenderer) replaceEmbeddedRawVariables(inner []byte, start, end, open, tokenEnd int, name []byte) bool {
	started := false
	last := 0
	for {
		val, found := r.memo.lookupMapBytes(name, r.vars)
		if !started {
			if found {
				started = true
				r.beginChange(len(inner) + len(val) + 16)
				r.out = append(r.out, r.payload[r.copied:start]...)
				r.out = append(r.out, '"')
				r.out = appendJSONEscaped(r.out, inner[last:open])
				r.out = appendJSONEscaped(r.out, val)
				last = tokenEnd
			}
		} else {
			r.out = appendJSONEscaped(r.out, inner[last:open])
			if found {
				r.out = appendJSONEscaped(r.out, val)
			} else {
				r.out = appendJSONEscaped(r.out, inner[open:tokenEnd])
			}
			last = tokenEnd
		}
		var ok bool
		open, tokenEnd, name, ok = nextTemplateVarBytes(inner, tokenEnd)
		if !ok {
			break
		}
	}
	if !started {
		return true
	}
	r.out = appendJSONEscaped(r.out, inner[last:])
	r.out = append(r.out, '"')
	r.copied = end
	return true
}

func (r *templatePayloadRenderer) renderStringValueToken(value string, start, end int) bool {
	open, tokenEnd, name, ok := nextTemplateVar(value, 0)
	if !ok {
		return true
	}
	if open == 0 && tokenEnd == len(value) {
		return r.replaceWholeVariable(value, name, start, end)
	}
	return r.replaceEmbeddedVariables(value, start, end)
}

func (r *templatePayloadRenderer) replaceWholeVariable(value, name string, start, end int) bool {
	val, found := resolveVar(r.vars, name)
	if !found {
		return true
	}
	if renderedString, isString := val.(string); isString {
		if renderedString == value {
			return true
		}
		r.beginChange(len(renderedString) + 16)
		r.out = append(r.out, r.payload[r.copied:start]...)
		r.out = appendJSONQuoted(r.out, renderedString)
		r.copied = end
		return true
	}
	return r.replaceWithEncodedValue(val, start, end)
}

func (r *templatePayloadRenderer) replaceEmbeddedVariables(value string, start, end int) bool {
	open, tokenEnd, name, ok := nextTemplateVar(value, 0)
	r.scratch = r.scratch[:0]
	prev := 0
	replaced := false
	for ok {
		r.scratch = append(r.scratch, value[prev:open]...)
		if val, found := r.memo.lookupMap(name, r.vars); found {
			r.scratch = append(r.scratch, val...)
			replaced = true
		} else {
			r.scratch = append(r.scratch, value[open:tokenEnd]...)
		}
		prev = tokenEnd
		open, tokenEnd, name, ok = nextTemplateVar(value, tokenEnd)
	}
	r.scratch = append(r.scratch, value[prev:]...)
	if !replaced {
		return true
	}
	r.beginChange(len(r.scratch) + 16)
	r.out = append(r.out, r.payload[r.copied:start]...)
	r.out = appendJSONQuoted(r.out, r.scratch)
	r.copied = end
	return true
}

func (r *templatePayloadRenderer) replaceWithEncodedValue(value any, start, end int) bool {
	r.scratch = r.scratch[:0]
	encoded, ok := appendTemplateJSONValue(r.scratch, value)
	r.scratch = encoded[:0]
	if !ok {
		encoded, err := json.Marshal(value)
		if err != nil {
			return false
		}
		r.commitEncoded(encoded, start, end)
		return true
	}
	r.commitEncoded(encoded, start, end)
	return true
}

func (r *templatePayloadRenderer) commitEncoded(encoded []byte, start, end int) {
	r.beginChange(len(encoded))
	r.out = append(r.out, r.payload[r.copied:start]...)
	r.out = append(r.out, encoded...)
	r.copied = end
}

// appendTemplateJSONValue writes the JSON encoding of a decoded variable value
// with the same map key order, number spelling and string escaping as
// json.Marshal. It returns false for values outside that decoded shape.
func appendTemplateJSONValue(dst []byte, value any) ([]byte, bool) {
	switch val := value.(type) {
	case nil:
		return append(dst, "null"...), true
	case string:
		return appendJSONValueString(dst, val), true
	case json.Number:
		return append(dst, val.String()...), true
	case bool:
		if val {
			return append(dst, "true"...), true
		}
		return append(dst, "false"...), true
	case map[string]any:
		return appendTemplateJSONObject(dst, val)
	case []any:
		dst = append(dst, '[')
		for index, item := range val {
			if index > 0 {
				dst = append(dst, ',')
			}
			var ok bool
			dst, ok = appendTemplateJSONValue(dst, item)
			if !ok {
				return dst, false
			}
		}
		return append(dst, ']'), true
	default:
		return dst, false
	}
}

func appendTemplateJSONObject(dst []byte, object map[string]any) ([]byte, bool) {
	var stackKeys [8]string
	keys := stackKeys[:0]
	if len(object) > len(stackKeys) {
		keys = make([]string, 0, len(object))
	}
	for key := range object {
		keys = append(keys, key)
	}
	for i := 1; i < len(keys); i++ {
		key := keys[i]
		j := i - 1
		for j >= 0 && keys[j] > key {
			keys[j+1] = keys[j]
			j--
		}
		keys[j+1] = key
	}
	dst = append(dst, '{')
	for index, key := range keys {
		if index > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONValueString(dst, key)
		dst = append(dst, ':')
		var ok bool
		dst, ok = appendTemplateJSONValue(dst, object[key])
		if !ok {
			return dst, false
		}
	}
	return append(dst, '}'), true
}

// appendJSONValueString matches json.Marshal for a decoded string, including
// its escaping of the Unicode line separators.
func appendJSONValueString(dst []byte, s string) []byte {
	for i := 0; i+2 < len(s); i++ {
		if s[i] == 0xe2 && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9) {
			encoded, err := json.Marshal(s)
			if err != nil {
				return appendJSONQuoted(dst, s)
			}
			return append(dst, encoded...)
		}
	}
	return appendJSONQuoted(dst, s)
}

func (r *templatePayloadRenderer) beginChange(extra int) {
	if r.changed {
		return
	}
	r.out = make([]byte, 0, len(r.payload)+extra)
	r.changed = true
}

var jsonHexDigits = "0123456789abcdef"

// appendJSONQuoted appends s as a JSON string using the same escapes the
// standard encoder emits for HTML-sensitive characters.
func appendJSONQuoted[T ~string | ~[]byte](dst []byte, s T) []byte {
	dst = append(dst, '"')
	dst = appendJSONEscaped(dst, s)
	return append(dst, '"')
}

//nolint:gocyclo,cyclop // one switch case per JSON escape class
func appendJSONEscaped[T ~string | ~[]byte](dst []byte, s T) []byte {
	start := 0
	for i := range len(s) {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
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
		case '<':
			dst = append(dst, `\u003c`...)
		case '>':
			dst = append(dst, `\u003e`...)
		case '&':
			dst = append(dst, `\u0026`...)
		default:
			dst = append(dst, '\\', 'u', '0', '0', jsonHexDigits[c>>4], jsonHexDigits[c&0xf])
		}
		start = i + 1
	}
	return append(dst, s[start:]...)
}

func templateStringCandidate(raw []byte) bool {
	// A brace can come from a raw brace or a unicode escape; check both so an
	// escaped template marker is not skipped.
	return bytes.Contains(raw, templateMarker) || bytes.Contains(raw, jsonUnicodeEscape)
}

func scanJSONString(b []byte, i int) (int, bool) {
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

func skipJSONSpace(b []byte, i int) int {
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

func isJSONDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', ',', ']', '}':
		return true
	default:
		return false
	}
}

func nextTemplateVarBytes(s []byte, start int) (open, end int, name []byte, ok bool) {
	for start < len(s) {
		relOpen := bytes.Index(s[start:], templateMarker)
		if relOpen < 0 {
			return 0, 0, nil, false
		}
		open = start + relOpen
		nameStart := open + len("{{")
		relClose := bytes.Index(s[nameStart:], templateClose)
		if relClose < 0 {
			return 0, 0, nil, false
		}
		nameEnd := nameStart + relClose
		end = nameEnd + len("}}")
		name = s[nameStart:nameEnd]
		if isTemplateVarNameBytes(name) {
			return open, end, name, true
		}
		start = open + len("{{")
	}
	return 0, 0, nil, false
}

func isTemplateVarNameBytes(name []byte) bool {
	if len(name) == 0 || !isTemplateVarStart(name[0]) {
		return false
	}
	previousDot := false
	for i := 1; i < len(name); i++ {
		c := name[i]
		if c == '.' && !previousDot && i != len(name)-1 {
			previousDot = true
			continue
		}
		if !isTemplateVarChar(c) {
			return false
		}
		previousDot = false
	}
	return true
}

// renderStringValue handles template variable substitution in a single string.
// If the entire string is a single "{{var_name}}", the variable's native type
// is preserved (e.g. number stays a number). Otherwise, variables are converted
// to their string representation and interpolated.
//
//nolint:unparam // callers that stringify the result still need the native type
func renderStringValue(s string, vars map[string]any, memo *placeholderMemo) any {
	open, end, name, ok := nextTemplateVar(s, 0)
	if !ok {
		return s
	}
	if open == 0 && end == len(s) {
		if val, found := resolveVar(vars, name); found {
			return val
		}
		return s
	}
	return renderMapPlaceholders(s, vars, memo)
}

func renderMapPlaceholders(s string, vars map[string]any, memo *placeholderMemo) string {
	open, end, name, ok := nextTemplateVar(s, 0)
	if !ok {
		return s
	}
	var buf strings.Builder
	buf.Grow(len(s))
	prev := 0
	for ok {
		buf.WriteString(s[prev:open])
		if val, found := memo.lookupMap(name, vars); found {
			buf.WriteString(val)
		} else {
			buf.WriteString(s[open:end])
		}
		prev = end
		open, end, name, ok = nextTemplateVar(s, end)
	}
	buf.WriteString(s[prev:])
	return buf.String()
}

// renderStringTemplate renders {{var}} placeholders in a plain string (not JSON)
// using a JSON variables object. A number is written as the object spells it.
func renderStringTemplate(template string, variables json.RawMessage) string {
	if !strings.Contains(template, "{{") || len(bytes.TrimSpace(variables)) == 0 || !gjson.ValidBytes(variables) {
		return template
	}
	return renderPlaceholders(template, &placeholderMemo{}, func(name string) (string, bool) {
		val := gjson.GetBytes(variables, name)
		return stringifyJSONResult(val), val.Exists()
	})
}

// renderPlaceholders replaces each placeholder of s with what value gives for its
// name, and keeps the ones value does not know.
func renderPlaceholders(s string, memo *placeholderMemo, value func(name string) (string, bool)) string {
	open, end, name, ok := nextTemplateVar(s, 0)
	if !ok {
		return s
	}
	var buf strings.Builder
	buf.Grow(len(s))
	prev := 0
	for ok {
		buf.WriteString(s[prev:open])
		if val, found := memo.lookup(name, value); found {
			buf.WriteString(val)
		} else {
			buf.WriteString(s[open:end])
		}
		prev = end
		open, end, name, ok = nextTemplateVar(s, end)
	}
	buf.WriteString(s[prev:])
	return buf.String()
}

type placeholderName struct {
	text  string
	bytes []byte
	raw   bool
}

// placeholderMemo keeps the text of the first few names of one render, so a payload
// that repeats a placeholder looks it up and formats it once.
type placeholderMemo struct {
	names  [8]placeholderName
	values [8]string
	found  [8]bool
	count  int
}

func (m *placeholderMemo) lookup(name string, value func(name string) (string, bool)) (string, bool) {
	if val, found, ok := m.cached(name); ok {
		return val, found
	}
	val, found := value(name)
	m.store(name, val, found)
	return val, found
}

func (m *placeholderMemo) lookupMap(name string, vars map[string]any) (string, bool) {
	if val, found, ok := m.cached(name); ok {
		return val, found
	}
	var val string
	found := false
	if v, ok := resolveVar(vars, name); ok {
		val, found = stringify(v), true
	}
	m.store(name, val, found)
	return val, found
}

func (m *placeholderMemo) lookupMapBytes(name []byte, vars map[string]any) (string, bool) {
	for i := range m.count {
		entry := &m.names[i]
		if entry.raw {
			if bytes.Equal(entry.bytes, name) {
				return m.values[i], m.found[i]
			}
			continue
		}
		if equalBytesString(name, entry.text) {
			return m.values[i], m.found[i]
		}
	}
	var val string
	found := false
	if v, ok := resolveVarBytes(vars, name); ok {
		val, found = stringify(v), true
	}
	m.storeBytes(name, val, found)
	return val, found
}

func (m *placeholderMemo) cached(name string) (value string, found, ok bool) {
	for i := range m.count {
		entry := &m.names[i]
		if entry.raw {
			if equalBytesString(entry.bytes, name) {
				return m.values[i], m.found[i], true
			}
			continue
		}
		if entry.text == name {
			return m.values[i], m.found[i], true
		}
	}
	return "", false, false
}

func (m *placeholderMemo) store(name, val string, found bool) {
	if m.count < len(m.names) {
		m.names[m.count] = placeholderName{text: name}
		m.values[m.count] = val
		m.found[m.count] = found
		m.count++
	}
}

func (m *placeholderMemo) storeBytes(name []byte, val string, found bool) {
	if m.count < len(m.names) {
		m.names[m.count] = placeholderName{bytes: name, raw: true}
		m.values[m.count] = val
		m.found[m.count] = found
		m.count++
	}
}

// resolveVar looks up a variable name in the vars map. Supports dot-separated
// paths (e.g. "user.email" resolves vars["user"]["email"]), where a number
// indexes an array.
func resolveVar(vars map[string]any, name string) (any, bool) {
	var current any = vars
	for part := range strings.SplitSeq(name, ".") {
		switch node := current.(type) {
		case map[string]any:
			value, ok := node[part]
			if !ok {
				return nil, false
			}
			current = value
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(node) {
				return nil, false
			}
			current = node[i]
		default:
			return nil, false
		}
	}
	return current, true
}

//nolint:gocognit,gocyclo,cyclop // the map and array path walk stays in one loop
func resolveVarBytes(vars map[string]any, name []byte) (any, bool) {
	var current any = vars
	start := 0
	for i := 0; i <= len(name); i++ {
		if i != len(name) && name[i] != '.' {
			continue
		}
		part := name[start:i]
		start = i + 1
		switch node := current.(type) {
		case map[string]any:
			value, ok := node[string(part)]
			if !ok {
				return nil, false
			}
			current = value
		case []any:
			if len(part) == 0 {
				return nil, false
			}
			index := 0
			for _, c := range part {
				if c < '0' || c > '9' {
					return nil, false
				}
				next := index*10 + int(c-'0')
				if next < index {
					return nil, false
				}
				index = next
			}
			if index >= len(node) {
				return nil, false
			}
			current = node[index]
		default:
			return nil, false
		}
	}
	return current, true
}

func equalBytesString(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		if b[i] != s[i] {
			return false
		}
	}
	return true
}

func stringifyJSONResult(v gjson.Result) string {
	switch v.Type {
	case gjson.String:
		return v.Str
	case gjson.Number:
		return v.Raw
	case gjson.True:
		return "true"
	case gjson.False:
		return "false"
	case gjson.JSON:
		return v.Raw
	default:
		return ""
	}
}

func nextTemplateVar(s string, start int) (open, end int, name string, ok bool) {
	for start < len(s) {
		relOpen := strings.Index(s[start:], "{{")
		if relOpen < 0 {
			return 0, 0, "", false
		}
		open = start + relOpen
		nameStart := open + len("{{")
		relClose := strings.Index(s[nameStart:], "}}")
		if relClose < 0 {
			return 0, 0, "", false
		}
		nameEnd := nameStart + relClose
		end = nameEnd + len("}}")
		name = s[nameStart:nameEnd]
		if isTemplateVarName(name) {
			return open, end, name, true
		}
		start = open + len("{{")
	}
	return 0, 0, "", false
}

func isTemplateVarName(name string) bool {
	if name == "" || !isTemplateVarStart(name[0]) {
		return false
	}
	previousDot := false
	for i := 1; i < len(name); i++ {
		c := name[i]
		// A dot separates two parts: it neither ends the name nor follows a dot.
		if c == '.' && !previousDot && i != len(name)-1 {
			previousDot = true
			continue
		}
		if !isTemplateVarChar(c) {
			return false
		}
		previousDot = false
	}
	return true
}

func isTemplateVarStart(c byte) bool {
	return c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}

func isTemplateVarChar(c byte) bool {
	return isTemplateVarStart(c) || (c >= '0' && c <= '9')
}

// stringify converts a value to its string representation for interpolation.
func stringify(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		if val {
			return "true"
		}
		return "false"
	case nil:
		return ""
	default:
		var stack [64]byte
		if encoded, ok := appendTemplateJSONValue(stack[:0], val); ok {
			return string(encoded)
		}
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}
