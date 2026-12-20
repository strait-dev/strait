package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestREST380_QueryParamsAreReadForEveryField(t *testing.T) {
	t.Parallel()

	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/runs?status=completed&statuses[]=failed&statuses[]=queued&limit=5&cursor=c-1", http.NoBody)
	var input ListRunsInput

	require.NoError(t, extractParams(r, &input, false))

	assert.Equal(t, ListRunsInput{Status: "completed", Statuses: []string{"failed", "queued"}, Limit: "5", Cursor: "c-1"}, input)
}
