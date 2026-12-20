package rest

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bundle"
)

// filled returns a T whose every field holds something, so that a setting nobody copies shows.
func filled[T any](t *testing.T) *T {
	t.Helper()
	value := new(T)
	for _, field := range reflect.ValueOf(value).Elem().Fields() {
		fillSetting(t, field)
	}
	return value
}

func fillSetting(t *testing.T, v reflect.Value) {
	t.Helper()
	switch v.Kind() {
	case reflect.String:
		v.SetString("text")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64:
		v.SetInt(7)
	case reflect.Uint8:
		v.SetUint('7')
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		if v.Type().Elem().Kind() != reflect.Struct {
			fillSetting(t, v.Index(0))
		}
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(reflect.ValueOf("key"), reflect.ValueOf("value"))
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		if v.Type().Elem().Kind() != reflect.Struct {
			fillSetting(t, v.Elem())
		}
	default:
		t.Fatalf("no value for a %s", v.Type())
	}
}

// A setting that is added to a bundle and not to a request, or under another name, fails here and not in an
// apply that leaves it out.
func TestCopySettings_BUN049(t *testing.T) {
	t.Parallel()
	for name, copied := range map[string]struct {
		request, spec any
		apart         []string
	}{
		"create a job":      {new(CreateJobRequest), filled[bundle.JobSpec](t), jobFieldsApart},
		"update a job":      {new(UpdateJobRequest), filled[bundle.JobSpec](t), jobFieldsApart},
		"create a pipeline": {new(createPipelineRequest), filled[bundle.PipelineSpec](t), pipelineFieldsApart},
		"update a pipeline": {new(updatePipelineRequest), filled[bundle.PipelineSpec](t), pipelineFieldsApart},
		"a step":            {new(pipelineStepRequest), filled[bundle.PipelineStepSpec](t), stepFieldsApart},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, copySettings(copied.request, copied.spec, allBut(copied.apart)))
			request := jsonFields(reflect.ValueOf(copied.request).Elem())
			for field := range jsonFields(reflect.ValueOf(copied.spec).Elem()) {
				if allBut(copied.apart)(field) {
					assert.False(t, request[field].IsZero(), "%s was not copied", field)
				}
			}
		})
	}

	t.Run("an update sets a setting the bundle leaves out, and only the named ones", func(t *testing.T) {
		t.Parallel()
		var req UpdateJobRequest
		require.NoError(t, copySettings(&req, &bundle.JobSpec{Name: "name"}, theseBut([]string{"description", "tags", "group_slug"}, jobFieldsApart)))
		assert.Equal(t, UpdateJobRequest{Description: new(""), Tags: new(map[string]string(nil))}, req)
	})
	t.Run("a setting no request has is an error", func(t *testing.T) {
		t.Parallel()
		require.Error(t, copySettings(new(UpdateJobRequest), &bundle.JobSpec{}, allBut(nil)))
	})
}
