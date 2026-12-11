package config

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"time"
)

// redactedValue replaces the value of every field tagged secret:"true". Every
// other form of a Config (String, %v, %+v, %#v, JSON, slog) goes through
// Redacted, so a new field is hidden by tagging it once and never by editing a
// hand-kept list.
const redactedValue = "[REDACTED]"

// Redacted returns every config field by name. Fields tagged secret:"true" are
// replaced by "[REDACTED]". Durations are rendered as text; slices are copied.
//
//nolint:gocritic // a value receiver, so a Config printed or logged by value is still redacted
func (c Config) Redacted() map[string]any {
	v := reflect.ValueOf(c)
	fields := configFields()
	out := make(map[string]any, len(fields))
	for _, f := range fields {
		if !f.IsExported() {
			continue
		}
		if f.Tag.Get("secret") == "true" {
			out[f.Name] = redactedValue
			continue
		}
		out[f.Name] = redactedFieldValue(v.FieldByIndex(f.Index))
	}
	return out
}

func redactedFieldValue(v reflect.Value) any {
	if d, ok := reflect.TypeAssert[time.Duration](v); ok {
		return d.String()
	}
	if v.Kind() == reflect.Slice {
		cp := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		reflect.Copy(cp, v)
		return cp.Interface()
	}
	return v.Interface()
}

// String returns the redacted view with keys sorted, for logging.
func (c Config) String() string {
	r := c.Redacted()
	keys := make([]string, 0, len(r))
	for k := range r {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var sb strings.Builder
	for _, k := range keys {
		if sb.Len() > 0 {
			sb.WriteString(" ")
		}
		fmt.Fprintf(&sb, "%s=%v", k, r[k])
	}
	return sb.String()
}

// GoString keeps %#v from printing the raw struct.
//
//nolint:gocritic // a value receiver, so a Config printed or logged by value is still redacted
func (c Config) GoString() string { return "config.Config{" + c.String() + "}" }

// MarshalJSON serializes the redacted view.
//
//nolint:gocritic // a value receiver, so a Config printed or logged by value is still redacted
func (c Config) MarshalJSON() ([]byte, error) {
	b, err := json.Marshal(c.Redacted())
	if err != nil {
		return nil, fmt.Errorf("marshal redacted config: %w", err)
	}
	return b, nil
}

// LogValue makes a Config logged through slog show the redacted view.
//
//nolint:gocritic // a value receiver, so a Config printed or logged by value is still redacted
func (c Config) LogValue() slog.Value {
	r := c.Redacted()
	keys := make([]string, 0, len(r))
	for k := range r {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	attrs := make([]slog.Attr, 0, len(keys))
	for _, k := range keys {
		attrs = append(attrs, slog.Any(k, r[k]))
	}
	return slog.GroupValue(attrs...)
}

// Clone returns a copy of the config whose slices are independent of the
// receiver, so a caller that edits its copy cannot change another module's
// config.
//
//nolint:gocritic // a value receiver: the copy is the point, and the other Config methods take a value
func (c Config) Clone() *Config {
	cp := c
	v := reflect.ValueOf(&cp).Elem()
	for _, f := range v.Fields() {
		if f.Kind() != reflect.Slice || f.IsNil() {
			continue
		}
		dup := reflect.MakeSlice(f.Type(), f.Len(), f.Len())
		reflect.Copy(dup, f)
		f.Set(dup)
	}
	return &cp
}
