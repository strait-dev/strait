package rest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Every operation has an id of its own, one tag, and says how the caller signs in. Only the health
// checks and the sign-in of a device ask for nothing.
func TestREST150_EveryOperationHasIDTagAndSecurity(t *testing.T) {
	t.Parallel()
	ids := map[string]string{}
	for path, item := range openAPIPathsOf(t, newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)) {
		for method, op := range item {
			name := method + " " + path
			operation := mustBe[map[string]any](t, op)
			id, _ := operation["operationId"].(string)
			assert.NotEmpty(t, id, name)
			assert.Empty(t, ids[id], "%s and %s have one id", name, ids[id])
			ids[id] = name
			assert.Len(t, operation["tags"], 1, name)
			if open := strings.HasSuffix(path, "/health") || strings.HasPrefix(path, "/health/") || strings.HasPrefix(path, "/v2/device-codes"); !open {
				assert.NotEmpty(t, operation["security"], name)
			}
			assert.NotEmpty(t, operation["summary"], name)
		}
	}
}

// Two builds of the documents are the same bytes, so a change of the committed files is always a change of the API.
func TestREST151_DocumentsAreTheSameEachTime(t *testing.T) {
	t.Parallel()
	first, second := mountedTable(t).buildOpenAPI(), mountedTable(t).buildOpenAPI()
	assert.Equal(t, string(first.public.json), string(second.public.json))
	assert.Equal(t, string(first.instance.json), string(second.instance.json))
}
