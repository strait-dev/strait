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

func TestREST380_AListInTheQueryIsReadInEachForm(t *testing.T) {
	t.Parallel()

	for _, query := range []string{
		"statuses=failed,timed_out", "statuses=failed%2Ctimed_out", "statuses=failed&statuses=timed_out", "statuses[]=failed&statuses[]=timed_out",
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/runs?"+query, http.NoBody)
		var input ListRunsInput
		require.NoError(t, extractParams(r, &input, false), query)
		assert.Equal(t, []string{"failed", "timed_out"}, input.Statuses, query)
	}
}
