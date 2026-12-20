//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/publicid/publicidtest"
)

// REST-537: a memory key with a time to live beyond what a duration holds is refused. It is not stored as
// already expired.
func TestREST537_AMemoryKeyWithAHugeTimeToLive(t *testing.T) {
	f := newSpawnFixture(t, "")
	run := f.newParent(t)
	read := func(key string) int {
		rec := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(rec, sdkRequest(t, http.MethodGet, "/v2/sdk/runs/"+run.ID+"/memory/"+key, run.ID, ""))
		return rec.Code
	}
	day := f.call(t, run.ID, "memory/day", `{"value":1,"ttl_secs":86400}`)
	require.Equal(t, http.StatusCreated, day.Code, day.Body.String())
	require.Equal(t, http.StatusOK, read("day"))

	huge := f.call(t, run.ID, "memory/huge", `{"value":1,"ttl_secs":10000000000}`)
	require.Equal(t, http.StatusBadRequest, huge.Code, huge.Body.String())
	assert.Contains(t, huge.Body.String(), "ttl_secs must be at most 9223372036")

	longest := f.call(t, run.ID, "memory/longest", `{"value":1,"ttl_secs":9223372036}`)
	require.Equal(t, http.StatusCreated, longest.Code, longest.Body.String())
	assert.Equal(t, http.StatusOK, read("longest"))
}
