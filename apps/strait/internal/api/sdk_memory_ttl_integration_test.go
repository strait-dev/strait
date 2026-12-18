//go:build integration

package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// REST-537: a memory key with a time to live beyond what a duration holds is refused, or kept. It is not stored as
// already expired.
func TestREST537_AMemoryKeyWithAHugeTimeToLive(t *testing.T) {
	f := newSpawnFixture(t, "")
	run := f.newParent(t)
	read := func(key string) int {
		return f.serve(sdkRequest(t, http.MethodGet, "/sdk/v1/runs/"+run.ID+"/memory/"+key, run.ID, "")).Code
	}
	day := f.call(t, run.ID, "memory/day", `{"value":1,"ttl_secs":86400}`)
	require.Equal(t, http.StatusCreated, day.Code, day.Body.String())
	require.Equal(t, http.StatusOK, read("day"))

	huge := f.call(t, run.ID, "memory/huge", `{"value":1,"ttl_secs":10000000000}`)
	if huge.Code != http.StatusBadRequest {
		require.Equal(t, http.StatusCreated, huge.Code, huge.Body.String())
		assert.Equal(t, http.StatusOK, read("huge"), "the value was accepted and cannot be read")
	}
}
