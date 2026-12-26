package conformance

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// kindUnknown is a message with no payload this build knows.
const kindUnknown = "message of an unknown kind"

// wildcard is the placeholder that takes any value and remembers none.
const wildcard = "_"

var placeholder = regexp.MustCompile(`^\{\{(\w+)(\?)?\}\}$`)

// bindings are the values the placeholders of a session have taken.
type bindings map[string]any

// match compares got with want and returns what differs, with the path of the field.
// Unless strict is set, got may hold fields want does not name.
func (b bindings) match(at string, want, got any, strict bool) error {
	switch want := want.(type) {
	case string:
		if name, _, ok := parsePlaceholder(want); ok {
			return b.bind(at, name, got)
		}
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: want an object", at)
		}
		return b.matchFields(at, want, got, strict)
	case []any:
		got, ok := got.([]any)
		if !ok || len(got) != len(want) {
			return fmt.Errorf("%s: want a list of %d", at, len(want))
		}
		for i := range want {
			if err := b.match(fmt.Sprintf("%s[%d]", at, i), want[i], got[i], strict); err != nil {
				return err
			}
		}
		return nil
	}
	if !reflect.DeepEqual(want, got) {
		return fmt.Errorf("%s: want %v, got %v", at, want, got)
	}
	return nil
}

func (b bindings) matchFields(at string, want, got map[string]any, strict bool) error {
	for _, key := range slices.Sorted(maps.Keys(want)) {
		value, ok := got[key]
		if !ok {
			if b.mayBeAbsent(want[key]) {
				continue
			}
			return fmt.Errorf("%s.%s is missing", at, key)
		}
		if err := b.match(at+"."+key, want[key], value, strict); err != nil {
			return err
		}
	}
	if !strict {
		return nil
	}
	for _, key := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[key]; !ok {
			return fmt.Errorf("%s.%s is not in the session", at, key)
		}
	}
	return nil
}

// mayBeAbsent reports whether a field may be unset: its placeholder ends in a question
// mark and no earlier message gave it a value the field would have to repeat.
func (b bindings) mayBeAbsent(want any) bool {
	text, _ := want.(string)
	name, optional, ok := parsePlaceholder(text)
	_, bound := b[name]
	return ok && optional && !bound
}

func (b bindings) bind(at, name string, got any) error {
	if name == wildcard {
		return nil
	}
	bound, ok := b[name]
	if !ok {
		b[name] = got
		return nil
	}
	if !reflect.DeepEqual(bound, got) {
		return fmt.Errorf("%s: want the %s of this session, %v, got %v", at, name, bound, got)
	}
	return nil
}

func parsePlaceholder(text string) (name string, optional, ok bool) {
	m := placeholder.FindStringSubmatch(text)
	if m == nil {
		return "", false, false
	}
	return m[1], m[2] != "", true
}

var errUnknownField = errors.New("is not in the protocol")

// unknownField returns an error that names the first field of m, at any depth, that the
// protocol does not have.
func unknownField(at string, m protoreflect.Message) error {
	if raw := m.GetUnknown(); len(raw) > 0 {
		number, _, _ := protowire.ConsumeTag(raw)
		return fmt.Errorf("field %d of %s %w", number, cmp.Or(strings.TrimPrefix(at, "."), "the message"), errUnknownField)
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		at := at + "." + string(fd.Name())
		switch {
		case fd.IsMap() || fd.Message() == nil:
		case fd.IsList():
			for i := range value.List().Len() {
				if err = unknownField(at, value.List().Get(i).Message()); err != nil {
					break
				}
			}
		default:
			err = unknownField(at, value.Message())
		}
		return err == nil
	})
	return err
}

// fieldsOf returns the kind of a worker or server message and its fields under their
// names in the protocol. A field that is unset or zero is left out, a 64-bit integer is
// a text, and a field with JSON in it is that JSON.
func fieldsOf(msg proto.Message) (kind string, fields map[string]any, err error) {
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(msg)
	if err != nil {
		return kindUnknown, nil, fmt.Errorf("encode message: %w", err)
	}
	var payload map[string]map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return kindUnknown, nil, fmt.Errorf("decode message: %w", err)
	}
	for kind, fields := range payload {
		openJSON(fields)
		return kind, fields, nil
	}
	return kindUnknown, nil, nil
}

// openJSON replaces the value of every *_json field, which protobuf writes in base64,
// with the JSON in it.
func openJSON(value any) {
	switch value := value.(type) {
	case map[string]any:
		for key, field := range value {
			if text, ok := field.(string); ok && strings.HasSuffix(key, "_json") {
				value[key] = jsonIn(text)
			} else {
				openJSON(field)
			}
		}
	case []any:
		for _, item := range value {
			openJSON(item)
		}
	}
}

// jsonIn returns the JSON in a base64 text, and bytes that are not JSON as a text.
func jsonIn(encoded string) any {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return encoded
	}
	var opened any
	if json.Unmarshal(raw, &opened) != nil {
		return string(raw)
	}
	return opened
}
