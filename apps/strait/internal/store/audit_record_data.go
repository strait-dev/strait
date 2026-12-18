package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"

	"strait/internal/crypto"
)

// RecordDataCapBytes is the largest data one Record entry stores. Larger data is
// replaced by a marker, and the entry keeps the hash of the full data.
const RecordDataCapBytes = 64 * 1024

const (
	// recordRedactedKey lists the secret shapes that were removed from the data.
	recordRedactedKey = "_redacted"
	// recordHiddenPrefix marks a hidden value that was replaced by its keyed hash.
	recordHiddenPrefix = "hmac-sha256:"
	// recordHiddenOpaque replaces a hidden value when there is no key to hash it.
	recordHiddenOpaque = "[hidden]"
)

// recordShapes are the secret formats that the data of an entry never keeps.
var recordShapes = crypto.SecretShapes()

// RedactSecretShapes replaces every secret-shaped part of every string in a
// decoded JSON value, object keys included, with "[redacted:<shape>]", and
// returns the sorted names of the shapes it found. The value passed in is not
// changed.
func RedactSecretShapes(value any) (redactedValue any, shapes []string) {
	// The map is allocated only when a shape matches: most audit details hold
	// no secret.
	var found map[string]struct{}
	redacted, changed := redactValue(value, &found)
	if !changed {
		return value, nil
	}
	return redacted, slices.Sorted(maps.Keys(found))
}

//nolint:gocritic,cyclop // found stays nil until a shape matches; typed values stay in one branch.
func redactValue(value any, found *map[string]struct{}) (any, bool) {
	switch v := value.(type) {
	case string:
		out, changed := redactString(v, found)
		if !changed {
			// Returning value itself keeps the string from being boxed again
			// for the common clean case.
			return value, false
		}
		return out, true
	case map[string]any:
		return redactObject(v, found)
	case []any:
		return redactArray(v, found)
	case json.Number:
		return v, false
	case nil:
		return nil, false
	default:
		rv := reflect.ValueOf(value)
		switch rv.Kind() {
		case reflect.Bool,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
			reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128:
			return v, false
		case reflect.Invalid, reflect.Uintptr, reflect.Array, reflect.Chan, reflect.Func,
			reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.String,
			reflect.Struct, reflect.UnsafePointer:
		}
		// API detail maps may hold typed slices, maps or structs. Normalize
		// them through JSON so nested secret shapes are scanned before queueing.
		raw, err := json.Marshal(value)
		if err != nil {
			return v, false
		}
		decoded, err := decodeRecordData(raw)
		if err != nil {
			return v, false
		}
		redacted, changed := redactValue(decoded, found)
		if !changed {
			return v, false
		}
		return redacted, true
	}
}

//nolint:gocritic // found stays nil until a shape matches, which is the point of the pointer
func redactString(v string, found *map[string]struct{}) (string, bool) {
	out := v
	for _, shape := range recordShapes {
		if !shape.MayMatch(out) {
			continue
		}
		if shape.Pattern.MatchString(out) {
			if *found == nil {
				*found = make(map[string]struct{}, 1)
			}
			(*found)[shape.Name] = struct{}{}
			out = shape.Pattern.ReplaceAllString(out, "[redacted:"+shape.Name+"]")
		}
	}
	return out, out != v
}

// redactObject redacts values and keys. It copies v only when something
// changes, keeps a deterministic key order on collisions, and never overwrites
// a key that needed no redaction.
//
//nolint:gocritic // found stays nil until a shape matches, which is the point of the pointer
func redactObject(v map[string]any, found *map[string]struct{}) (any, bool) {
	keys := slices.Sorted(maps.Keys(v))
	reserved := make(map[string]struct{}, len(keys))
	redactedKeys, keyChanged := redactObjectKeys(keys, found, reserved)

	var out map[string]any
	if keyChanged {
		out = make(map[string]any, len(v))
	}
	for _, key := range keys {
		child, childChanged := redactValue(v[key], found)
		rk := redactedKeys[key]
		if rk == key && !childChanged {
			if out != nil {
				out[key] = v[key]
			}
			continue
		}
		if out == nil {
			out = maps.Clone(v)
		}
		if rk == key {
			out[key] = child
			continue
		}
		delete(out, key)
		candidate := collisionFreeKey(rk, reserved)
		reserved[candidate] = struct{}{}
		out[candidate] = child
	}
	if out == nil {
		return v, false
	}
	return out, true
}

// redactObjectKeys redacts map keys and adds to reserved the names that need no change,
// so a redacted key never overwrites one that was already safe.
//
//nolint:gocritic // found is allocated lazily by redactString.
func redactObjectKeys(keys []string, found *map[string]struct{}, reserved map[string]struct{}) (map[string]string, bool) {
	redactedKeys := make(map[string]string, len(keys))
	keyChanged := false
	for _, key := range keys {
		rk, changed := redactString(key, found)
		redactedKeys[key] = rk
		if changed {
			keyChanged = true
			continue
		}
		reserved[key] = struct{}{}
	}
	return redactedKeys, keyChanged
}

func collisionFreeKey(base string, reserved map[string]struct{}) string {
	candidate := base
	for n := 2; ; n++ {
		if _, taken := reserved[candidate]; !taken {
			return candidate
		}
		candidate = fmt.Sprintf("%s#%d", base, n)
	}
}

// redactArray copies v only when one of its items changes.
//
//nolint:gocritic // found stays nil until a shape matches, which is the point of the pointer
func redactArray(v []any, found *map[string]struct{}) (any, bool) {
	var out []any
	for i, child := range v {
		redacted, changed := redactValue(child, found)
		if !changed {
			continue
		}
		if out == nil {
			out = slices.Clone(v)
		}
		out[i] = redacted
	}
	if out == nil {
		return v, false
	}
	return out, true
}

// RedactAuditDetails returns details with secret-shaped values and keys
// removed. Invalid JSON is returned unchanged so callers can report the
// original parse failure.
func RedactAuditDetails(details json.RawMessage) json.RawMessage {
	if len(details) == 0 {
		return json.RawMessage(`{}`)
	}
	value, err := decodeRecordData(details)
	if err != nil {
		return details
	}
	redacted, shapes := RedactSecretShapes(value)
	if len(shapes) == 0 {
		return details
	}
	if object, ok := redacted.(map[string]any); ok {
		object[recordRedactedKey] = shapes
	}
	encoded, err := json.Marshal(redacted)
	if err != nil {
		return details
	}
	return encoded
}

// RecordData is entry data ready to be stored.
type RecordData struct {
	// Stored is the data the entry keeps.
	Stored json.RawMessage
	// FullHash is the SHA-256 of the full data, set when Stored is only the
	// truncation marker.
	FullHash string
}

// PrepareRecordData makes entry data safe to store, before it is hashed. It
// replaces each hidden field, named as a dot-separated path of object keys, with
// a keyed hash from hash (or an opaque marker when hash is nil), removes
// secret-shaped values, and applies the size cap. details is not changed.
func PrepareRecordData(action string, details json.RawMessage, hidden []string, hash func([]byte) string) (RecordData, error) {
	if len(details) == 0 {
		details = json.RawMessage(`{}`)
	}
	if len(hidden) == 0 && cannotHoldSecretShape(details) && json.Valid(details) {
		// Nothing to hide or redact: the data is stored as given, as it is
		// after the full pass finds nothing to change.
		return sizeCappedRecordData(action, details, nil)
	}
	value, err := decodeRecordData(details)
	if err != nil {
		return RecordData{}, err
	}

	changed, err := hideRecordFields(value, hidden, hash)
	if err != nil {
		return RecordData{}, err
	}
	redacted, shapes := RedactSecretShapes(value)
	if len(shapes) > 0 {
		value, changed = redacted, true
		if object, ok := value.(map[string]any); ok {
			object[recordRedactedKey] = shapes
		}
	}

	stored := details
	if changed {
		encoded, err := json.Marshal(value)
		if err != nil {
			return RecordData{}, fmt.Errorf("encode record data: %w", err)
		}
		stored = encoded
	}
	return sizeCappedRecordData(action, stored, shapes)
}

// decodeRecordData reads details as exactly one JSON value, keeping its numbers
// as written.
func decodeRecordData(details json.RawMessage) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(details))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("record data is not JSON: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("record data is not one JSON value")
	}
	return value, nil
}

// hideRecordFields hides each path in value and reports whether any was there.
func hideRecordFields(value any, hidden []string, hash func([]byte) string) (bool, error) {
	changed := false
	for _, path := range hidden {
		hid, err := hideField(value, strings.Split(path, "."), hash)
		if err != nil {
			return false, fmt.Errorf("hide record field %q: %w", path, err)
		}
		changed = changed || hid
	}
	return changed, nil
}

// HideFields replaces, in a decoded JSON value, the value at each dot-separated path of object keys
// with a keyed hash from hash, as PrepareRecordData does for an entry. It changes value.
func HideFields(value any, paths []string, hash func([]byte) string) error {
	_, err := hideRecordFields(value, paths, hash)
	return err
}

// cannotHoldSecretShape is true when raw JSON text has no escape sequence and
// holds none of the literals a secret shape needs. An escape could spell a
// literal that the text does not show, so any backslash sends the data down the
// full pass.
func cannotHoldSecretShape(details []byte) bool {
	if bytes.IndexByte(details, '\\') >= 0 {
		return false
	}
	for _, shape := range recordShapes {
		if shape.MayMatchBytes(details) {
			return false
		}
	}
	return true
}

// sizeCappedRecordData stores data, or the truncation marker when it is over the cap.
func sizeCappedRecordData(action string, stored json.RawMessage, shapes []string) (RecordData, error) {
	if len(stored) <= RecordDataCapBytes {
		return RecordData{Stored: stored}, nil
	}

	sum := sha256.Sum256(stored)
	fullHash := hex.EncodeToString(sum[:])
	marker := map[string]any{
		"_truncated":     true,
		"original_bytes": len(stored),
		"cap_bytes":      RecordDataCapBytes,
		"full_sha256":    fullHash,
		"action":         action,
	}
	if len(shapes) > 0 {
		marker[recordRedactedKey] = shapes
	}
	encoded, err := json.Marshal(marker)
	if err != nil {
		return RecordData{}, fmt.Errorf("encode record truncation marker: %w", err)
	}
	return RecordData{Stored: encoded, FullHash: fullHash}, nil
}

// hideField replaces the value at path, and reports whether the data had one.
// Objects inside arrays along the path are all visited.
func hideField(value any, path []string, hash func([]byte) string) (bool, error) {
	switch v := value.(type) {
	case []any:
		hid := false
		for _, item := range v {
			found, err := hideField(item, path, hash)
			if err != nil {
				return false, err
			}
			hid = hid || found
		}
		return hid, nil
	case map[string]any:
		return hideObjectField(v, path, hash)
	default:
		return false, nil
	}
}

func hideObjectField(v map[string]any, path []string, hash func([]byte) string) (bool, error) {
	child, ok := v[path[0]]
	if !ok {
		return false, nil
	}
	if len(path) > 1 {
		return hideField(child, path[1:], hash)
	}
	if hash == nil {
		v[path[0]] = recordHiddenOpaque
		return true, nil
	}
	encoded, err := json.Marshal(child)
	if err != nil {
		return false, err
	}
	v[path[0]] = recordHiddenPrefix + hash(encoded)
	return true, nil
}
