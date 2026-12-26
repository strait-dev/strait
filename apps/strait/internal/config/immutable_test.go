package config

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCFG041ConfigIsReadOnceAndCopiesAreIndependent(t *testing.T) {
	t.Run("CFG-041 two loads give equal values and share no slice", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("CORS_ALLOWED_ORIGINS", "https://a.example,https://b.example")
		t.Setenv("ENCRYPTION_KEY_OLD", "old-1,old-2")

		first, err := LoadForMode("")
		require.NoError(t, err)
		second, err := LoadForMode("")
		require.NoError(t, err)
		require.Equal(t, first, second)

		first.CORSAllowedOrigins[0] = "https://changed.example"
		first.EncryptionKeyOld[0] = "changed"
		assert.Equal(t, "https://a.example", second.CORSAllowedOrigins[0])
		assert.Equal(t, "old-1", second.EncryptionKeyOld[0])
	})

	t.Run("CFG-041 Clone copies every slice field, so a new slice field cannot be shared by omission", func(t *testing.T) {
		src := &Config{}
		v := reflect.ValueOf(src).Elem()
		var sliceFields []string
		for i := range v.NumField() {
			f := v.Field(i)
			if f.Kind() != reflect.Slice {
				continue
			}
			require.Equal(t, reflect.String, f.Type().Elem().Kind(), "slice field %s: teach Clone about its element type", v.Type().Field(i).Name)
			f.Set(reflect.ValueOf([]string{"original"}))
			sliceFields = append(sliceFields, v.Type().Field(i).Name)
		}
		require.NotEmpty(t, sliceFields)

		cp := src.Clone()
		require.Equal(t, src, cp)

		cv := reflect.ValueOf(cp).Elem()
		for _, name := range sliceFields {
			cv.FieldByName(name).Index(0).SetString("changed")
		}
		for _, name := range sliceFields {
			assert.Equal(t, "original", v.FieldByName(name).Index(0).String(), "editing the clone changed %s on the original", name)
		}
	})

	t.Run("CFG-041 the redacted view does not alias the config slices", func(t *testing.T) {
		cfg := &Config{CORSAllowedOrigins: []string{"https://a.example"}}
		r := cfg.Redacted()
		r["CORSAllowedOrigins"].([]string)[0] = "changed"
		assert.Equal(t, "https://a.example", cfg.CORSAllowedOrigins[0])
	})
}
