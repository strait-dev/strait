package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

var templateMarker = []byte("{{")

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
	if len(vars) == 0 {
		return payload
	}

	var data any
	if err := decodeKeepingNumbers(payload, &data); err != nil {
		return payload
	}

	rendered, changed := walkAndRender(data, vars, &placeholderMemo{})
	if !changed {
		return payload
	}

	out, err := json.Marshal(rendered)
	if err != nil {
		return payload
	}
	return out
}

func payloadHasResolvableTemplateJSON(payload, variables []byte) bool {
	text := string(payload)
	for start := 0; ; {
		open, _, name, ok := nextTemplateVar(text, start)
		if !ok {
			return false
		}
		if gjson.GetBytes(variables, name).Exists() {
			return true
		}
		start = open + len("{{")
	}
}

// decodeKeepingNumbers is json.Unmarshal with each number kept as it is spelled,
// so that one a float64 cannot hold, such as a large id, is not rewritten.
func decodeKeepingNumbers(raw []byte, v any) error {
	if !json.Valid(raw) {
		// A decoder stops at the end of the first value, and Unmarshal does not.
		return json.Unmarshal(raw, v)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(v)
}

// walkAndRender recursively walks a parsed JSON value and renders template
// variables in any string values encountered.
func walkAndRender(v any, vars map[string]any, memo *placeholderMemo) (any, bool) {
	switch val := v.(type) {
	case map[string]any:
		changedAny := false
		for k, child := range val {
			rendered, changed := walkAndRender(child, vars, memo)
			if changed {
				val[k] = rendered
				changedAny = true
			}
		}
		return val, changedAny
	case []any:
		changedAny := false
		for i, child := range val {
			rendered, changed := walkAndRender(child, vars, memo)
			if changed {
				val[i] = rendered
				changedAny = true
			}
		}
		return val, changedAny
	case string:
		rendered := renderStringValue(val, vars, memo)
		if renderedString, ok := rendered.(string); ok && renderedString == val {
			return val, false
		}
		return rendered, true
	default:
		return v, false
	}
}

// renderStringValue handles template variable substitution in a single string.
// If the entire string is a single "{{var_name}}", the variable's native type
// is preserved (e.g. number stays a number). Otherwise, variables are converted
// to their string representation and interpolated.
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
	return renderPlaceholders(s, memo, func(name string) (string, bool) {
		val, found := resolveVar(vars, name)
		if !found {
			return "", false
		}
		return stringify(val), true
	})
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

// placeholderMemo keeps the text of the first few names of one render, so a payload
// that repeats a placeholder looks it up and formats it once.
type placeholderMemo struct {
	names  [8]string
	values [8]string
	found  [8]bool
	count  int
}

func (m *placeholderMemo) lookup(name string, value func(name string) (string, bool)) (string, bool) {
	for i := range m.count {
		if m.names[i] == name {
			return m.values[i], m.found[i]
		}
	}
	val, found := value(name)
	if m.count < len(m.names) {
		m.names[m.count], m.values[m.count], m.found[m.count] = name, val, found
		m.count++
	}
	return val, found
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

func nextTemplateVar(s string, start int) (open int, end int, name string, ok bool) {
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
		if c == '.' {
			if previousDot || i == len(name)-1 {
				return false
			}
			previousDot = true
			continue
		}
		if previousDot {
			if !isTemplateVarChar(c) {
				return false
			}
			previousDot = false
			continue
		}
		if !isTemplateVarChar(c) {
			return false
		}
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
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}
