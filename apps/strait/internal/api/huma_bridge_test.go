package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestREST380_QueryParamsAreReadForEveryField(t *testing.T) {
	t.Parallel()

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/runs?status=completed&statuses[]=failed&statuses[]=queued&limit=5&cursor=c-1", http.NoBody)
	var input ListRunsInput

	require.NoError(t, extractParams(r, &input))

	assert.Equal(t, ListRunsInput{Status: "completed", Statuses: []string{"failed", "queued"}, Limit: "5", Cursor: "c-1"}, input)
}

// Skipping lists that hold no string must not skip a string behind one that does.
func TestREST381_NullBytesAreStrippedFromEveryStringAndBytesAreLeftAlone(t *testing.T) {
	t.Parallel()

	type nested struct{ Names []string }
	body := struct {
		Raw    json.RawMessage
		Counts []int
		Nested []*nested
		Matrix [][]string
		Mixed  []any
		Tags   map[string][]string
		Pair   [1]string
	}{
		Raw:    json.RawMessage("a\x00b"),
		Counts: []int{1},
		Nested: []*nested{{Names: []string{"a\x00b"}}},
		Matrix: [][]string{{"c\x00d"}},
		Mixed:  []any{"e\x00f"},
		Tags:   map[string][]string{"k\x00": {"g\x00h"}},
		Pair:   [1]string{"i\x00j"},
	}

	stripNullBytesFromStruct(reflect.ValueOf(&body).Elem())

	assert.Equal(t, []byte("a\x00b"), []byte(body.Raw))
	assert.Equal(t, "ab", body.Nested[0].Names[0])
	assert.Equal(t, "cd", body.Matrix[0][0])
	assert.Equal(t, "ef", body.Mixed[0])
	assert.Equal(t, map[string][]string{"k": {"gh"}}, body.Tags)
	assert.Equal(t, "ij", body.Pair[0])
}
