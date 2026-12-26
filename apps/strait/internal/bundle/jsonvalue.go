package bundle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"go.yaml.in/yaml/v4"
)

// JSONValue is a JSON document that a bundle writes as plain YAML, so a payload schema in a
// repository reads like the rest of the file. Object keys are written in alphabetical order.
type JSONValue []byte

var (
	_ json.Marshaler   = JSONValue(nil)
	_ json.Unmarshaler = (*JSONValue)(nil)
	_ yaml.Marshaler   = JSONValue(nil)
	_ yaml.Unmarshaler = (*JSONValue)(nil)
)

// MarshalJSON implements json.Marshaler.
func (v JSONValue) MarshalJSON() ([]byte, error) {
	if len(v) == 0 {
		return []byte("null"), nil
	}
	return v, nil
}

// UnmarshalJSON implements json.Unmarshaler.
func (v *JSONValue) UnmarshalJSON(data []byte) error {
	*v = bytes.Clone(data)
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (v JSONValue) MarshalYAML() (any, error) {
	if len(v) == 0 {
		return jsonToNode(nil), nil
	}
	value, err := decodeJSON(v)
	if err != nil {
		return nil, err
	}
	return jsonToNode(value), nil
}

// UnmarshalYAML implements yaml.Unmarshaler.
func (v *JSONValue) UnmarshalYAML(node *yaml.Node) error {
	value, err := nodeToJSON(node)
	if err != nil {
		return err
	}
	*v, err = encodeJSON(value)
	return err
}

// canonical returns v with sorted keys and no spaces, so two values that differ only in layout are
// equal. Null is no value.
func (v JSONValue) canonical() JSONValue {
	if len(v) == 0 {
		return nil
	}
	value, err := decodeJSON(v)
	if err != nil {
		return v
	}
	if value == nil {
		return nil
	}
	encoded, err := encodeJSON(value)
	if err != nil {
		return v
	}
	return encoded
}

// decodeJSON keeps numbers as they are written: a float64 would round a large integer.
func decodeJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("decode json value: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode json value: more than one value")
	}
	return value, nil
}

func encodeJSON(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, fmt.Errorf("encode json value: %w", err)
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// The YAML tags a JSON value can have.
const (
	tagNull      = "!!null"
	tagBool      = "!!bool"
	tagInt       = "!!int"
	tagFloat     = "!!float"
	tagString    = "!!str"
	tagTimestamp = "!!timestamp"
	tagMerge     = "!!merge"
)

// jsonToNode takes the values decodeJSON returns.
func jsonToNode(value any) *yaml.Node {
	switch value := value.(type) {
	case map[string]any:
		node := &yaml.Node{Kind: yaml.MappingNode}
		for _, key := range slices.Sorted(maps.Keys(value)) {
			node.Content = append(node.Content, jsonToNode(key), jsonToNode(value[key]))
		}
		return node
	case []any:
		node := &yaml.Node{Kind: yaml.SequenceNode}
		for _, item := range value {
			node.Content = append(node.Content, jsonToNode(item))
		}
		return node
	case string:
		node := &yaml.Node{Kind: yaml.ScalarNode, Tag: tagString, Value: value}
		// Plain text that reads as a number in JSON but not in YAML, such as 1e5, has to keep its quotes.
		if json.Valid([]byte(value)) {
			node.Style = yaml.DoubleQuotedStyle
		}
		return node
	case json.Number:
		return &yaml.Node{Kind: yaml.ScalarNode, Value: value.String()}
	case bool:
		if value {
			return &yaml.Node{Kind: yaml.ScalarNode, Tag: tagBool, Value: "true"}
		}
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: tagBool, Value: "false"}
	default:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: tagNull, Value: "null"}
	}
}

// errNotJSON reports a YAML value that JSON has no form for.
var errNotJSON = errors.New("holds a value that JSON cannot express")

func nodeToJSON(node *yaml.Node) (any, error) {
	switch node.Kind {
	case yaml.MappingNode:
		return mappingToJSON(node)
	case yaml.SequenceNode:
		array := make([]any, len(node.Content))
		for i, item := range node.Content {
			value, err := nodeToJSON(item)
			if err != nil {
				return nil, err
			}
			array[i] = value
		}
		return array, nil
	case yaml.ScalarNode:
		return scalarToJSON(node)
	default:
		return nil, errNotJSON
	}
}

func mappingToJSON(node *yaml.Node) (any, error) {
	object := make(map[string]any, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		if key.Kind != yaml.ScalarNode || key.ShortTag() == tagMerge {
			return nil, errNotJSON
		}
		if _, seen := object[key.Value]; seen {
			return nil, errors.New("holds an object with the same key twice")
		}
		value, err := nodeToJSON(node.Content[i+1])
		if err != nil {
			return nil, err
		}
		object[key.Value] = value
	}
	return object, nil
}

func scalarToJSON(node *yaml.Node) (any, error) {
	plain := node.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle|yaml.TaggedStyle) == 0
	if plain && isJSONNumber(node.Value) {
		return json.Number(node.Value), nil
	}
	switch node.ShortTag() {
	case tagNull:
		return nil, nil //nolint:nilnil // nil is the JSON null
	case tagString, tagTimestamp:
		return node.Value, nil
	case tagBool, tagInt, tagFloat:
		var value any
		if err := node.Decode(&value); err != nil {
			return nil, errNotJSON
		}
		// Infinity and not-a-number are YAML floats that JSON refuses.
		if _, err := json.Marshal(value); err != nil {
			return nil, errNotJSON
		}
		return value, nil
	default:
		return nil, errNotJSON
	}
}

func isJSONNumber(text string) bool {
	return text != "" && (text[0] == '-' || (text[0] >= '0' && text[0] <= '9')) && json.Valid([]byte(text))
}
