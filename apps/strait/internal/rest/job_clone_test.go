package rest

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// fillValue sets v, and everything inside it, to something that is not zero.
func fillValue(t *testing.T, v reflect.Value) {
	t.Helper()
	if v.Type() == reflect.TypeFor[time.Time]() {
		v.Set(reflect.ValueOf(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("set")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(7)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(7)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(7)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fillValue(t, v.Elem())
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fillValue(t, v.Index(0))
	case reflect.Map:
		key, value := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fillValue(t, key)
		fillValue(t, value)
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(key, value)
	case reflect.Struct:
		for _, field := range v.Fields() {
			if field.CanSet() {
				fillValue(t, field)
			}
		}
	default:
		require.Failf(t, "no value for a kind", "%s", v.Kind())
	}
}

// A clone is the source job with a new identity. Every field of a job is either
// carried over or named here, so a new field cannot be lost without a decision.
func TestREST390_AClonedJobKeepsEverySettingOfItsSource(t *testing.T) {
	t.Parallel()

	source := &domain.Job{}
	fillValue(t, reflect.ValueOf(source).Elem())

	clone := copyJobDefinition(source, "Copy", "copy", "user-2")

	reset := map[string]any{
		"ID": "", "Name": "Copy", "Slug": "copy",
		"Version": 0, "VersionID": "", "CacheVersion": int64(0),
		"CreatedAt": time.Time{}, "UpdatedAt": time.Time{},
		"CreatedBy": "user-2", "UpdatedBy": "user-2",
		"Enabled": true, "Paused": false, "PausedAt": (*time.Time)(nil), "PauseReason": "",
	}
	got, from := reflect.ValueOf(clone).Elem(), reflect.ValueOf(source).Elem()
	for field, value := range got.Fields() {
		want, named := reset[field.Name]
		if !named {
			want = from.FieldByIndex(field.Index).Interface()
		}
		assert.Equal(t, want, value.Interface(), field.Name)
	}

	// The clone shares no memory a later change could reach the source through.
	clone.Tags["set"] = "changed"
	clone.DefaultRunMetadata["set"] = "changed"
	assert.Equal(t, "set", source.Tags["set"])
	assert.Equal(t, "set", source.DefaultRunMetadata["set"])
}
