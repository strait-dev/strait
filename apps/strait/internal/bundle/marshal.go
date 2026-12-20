package bundle

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
	"go.yaml.in/yaml/v4/plugin/loaderlimits"
)

// MarshalYAML writes a bundle as YAML.
func MarshalYAML(b *Bundle) ([]byte, error) {
	data, err := yaml.Marshal(b)
	if err != nil {
		return nil, fmt.Errorf("marshal bundle: %w", err)
	}
	return data, nil
}

const (
	// maxBundleYAMLSize is the maximum allowed size for bundle YAML input (1MB).
	maxBundleYAMLSize = 1 << 20
	// maxBundleDepth leaves room for a payload schema, the one part of a bundle that nests.
	maxBundleDepth = 128
)

// UnmarshalYAML reads a bundle, written as YAML or as JSON. The read is strict: an unknown field, a
// value of the wrong type, a key that appears twice and an alias are refused, each with its path, in
// one *InvalidError. It reads the document and does not judge it: run Check next.
func UnmarshalYAML(data []byte) (*Bundle, error) {
	if len(data) > maxBundleYAMLSize {
		return nil, fmt.Errorf("bundle YAML exceeds maximum size of %d bytes", maxBundleYAMLSize)
	}
	var document yaml.Node
	limits := loaderlimits.New(loaderlimits.DepthValue(maxBundleDepth))
	// Load, unlike Unmarshal, refuses a second document.
	if err := yaml.Load(data, &document, yaml.WithV3Defaults(), yaml.WithPlugin(limits)); err != nil {
		return nil, fmt.Errorf("unmarshal bundle: %w", err)
	}
	if document.Kind != yaml.DocumentNode || len(document.Content) != 1 {
		return nil, errors.New("bundle version is required")
	}
	root := document.Content[0]
	// The version comes first: the fields of another version are unknown here.
	if err := checkVersion(root); err != nil {
		return nil, err
	}

	renameOldFields(root)
	var reader strictReader
	reader.read(root, reflect.TypeFor[Bundle](), "")
	if err := reader.err(); err != nil {
		return nil, err
	}
	var b Bundle
	if err := root.Decode(&b); err != nil {
		return nil, fmt.Errorf("unmarshal bundle: %w", err)
	}
	if n := b.Resources.Count(); n > MaxResources {
		return nil, &InvalidError{Problems: []Problem{{
			Path: "resources", Message: fmt.Sprintf("has %d resources, over the limit of %d", n, MaxResources),
		}}}
	}
	return &b, nil
}

// versionCronOnTarget is the format in which a job or a pipeline held its cron. It never had a customer.
const versionCronOnTarget = "1"

func checkVersion(root *yaml.Node) error {
	if root.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(root.Content); i += 2 {
			if root.Content[i].Value != "version" {
				continue
			}
			value := root.Content[i+1]
			if value.Kind != yaml.ScalarNode || value.Value == "" || value.ShortTag() == tagNull {
				break
			}
			switch value.Value {
			case Version:
				return nil
			case versionCronOnTarget:
				return fmt.Errorf("bundle version %q is no longer read: write version %q, with each cron of a job or pipeline as an entry of resources.schedules", value.Value, Version)
			default:
				return fmt.Errorf("unsupported bundle version %q, expected %q", value.Value, Version)
			}
		}
	}
	return errors.New("bundle version is required")
}

// strictReader compares a parsed document with the Go types of a bundle and collects what does not
// fit. The YAML library can refuse an unknown field too, but names only its line.
type strictReader struct {
	problemList

	fields map[reflect.Type]map[string]reflect.Type
}

func (r *strictReader) read(node *yaml.Node, want reflect.Type, path string) {
	if node.Kind == yaml.AliasNode {
		r.add(path, node.Line, "aliases are not supported: write the value out")
		return
	}
	if node.Kind == yaml.ScalarNode && node.ShortTag() == tagNull {
		return
	}
	switch want {
	case reflect.TypeFor[JSONValue]():
		r.readJSON(node, path)
	case reflect.TypeFor[time.Time]():
		r.readScalar(node, want, path, "must be a time such as 2026-01-31T09:00:00Z")
	default:
		r.readKind(node, want, path)
	}
}

func (r *strictReader) readKind(node *yaml.Node, want reflect.Type, path string) {
	switch want.Kind() {
	case reflect.Pointer:
		r.read(node, want.Elem(), path)
	case reflect.Struct:
		r.readStruct(node, want, path)
	case reflect.Slice:
		r.readList(node, want, path)
	case reflect.Map:
		r.readMap(node, want, path)
	case reflect.Bool:
		r.readScalar(node, want, path, "must be true or false")
	case reflect.Int, reflect.Int64:
		r.readScalar(node, want, path, "must be a whole number")
	default:
		r.readScalar(node, want, path, "must be text")
	}
}

func (r *strictReader) readStruct(node *yaml.Node, want reflect.Type, path string) {
	fields := r.fieldsOf(want)
	r.eachKey(node, path, func(key, value *yaml.Node, keyPath string) {
		field, known := fields[key.Value]
		if !known {
			r.add(keyPath, key.Line, fmt.Sprintf("unknown field in a bundle of version %q", Version))
			return
		}
		r.read(value, field, keyPath)
	})
}

func (r *strictReader) readMap(node *yaml.Node, want reflect.Type, path string) {
	r.eachKey(node, path, func(_, value *yaml.Node, keyPath string) {
		r.read(value, want.Elem(), keyPath)
	})
}

// eachKey calls visit for each key of a mapping that is plain text and appears once.
func (r *strictReader) eachKey(node *yaml.Node, path string, visit func(key, value *yaml.Node, keyPath string)) {
	if node.Kind != yaml.MappingNode {
		r.add(path, node.Line, "must be a mapping of names to values")
		return
	}
	lines := make(map[string]int, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		if key.Kind != yaml.ScalarNode || key.ShortTag() == tagMerge {
			r.add(path, key.Line, "has a key that is not plain text")
			continue
		}
		keyPath := joinPath(path, key.Value)
		if first, seen := lines[key.Value]; seen {
			r.add(keyPath, key.Line, fmt.Sprintf("is already set on line %d", first))
			continue
		}
		lines[key.Value] = key.Line
		visit(key, node.Content[i+1], keyPath)
	}
}

func (r *strictReader) readList(node *yaml.Node, want reflect.Type, path string) {
	if node.Kind != yaml.SequenceNode {
		r.add(path, node.Line, "must be a list")
		return
	}
	for i, item := range node.Content {
		r.read(item, want.Elem(), indexPath(path, i))
	}
}

func (r *strictReader) readScalar(node *yaml.Node, want reflect.Type, path, message string) {
	if node.Kind != yaml.ScalarNode {
		r.add(path, node.Line, message)
		return
	}
	switch node.ShortTag() {
	case tagBool, tagInt, tagFloat, tagString, tagTimestamp:
	default:
		r.add(path, node.Line, message)
		return
	}
	// The error of the library repeats the value, which may be a secret.
	if err := node.Decode(reflect.New(want).Interface()); err != nil {
		r.add(path, node.Line, message)
	}
}

func (r *strictReader) readJSON(node *yaml.Node, path string) {
	if _, err := nodeToJSON(node); err != nil {
		r.add(path, node.Line, err.Error())
	}
}

func (r *strictReader) fieldsOf(want reflect.Type) map[string]reflect.Type {
	if fields, ok := r.fields[want]; ok {
		return fields
	}
	fields := make(map[string]reflect.Type, want.NumField())
	for field := range want.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		fields[name] = field.Type
	}
	if r.fields == nil {
		r.fields = make(map[reflect.Type]map[string]reflect.Type)
	}
	r.fields[want] = fields
	return fields
}
