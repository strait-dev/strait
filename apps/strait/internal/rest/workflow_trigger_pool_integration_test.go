//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A workflow trigger runs on the trigger pool when the server has one, as a job trigger does: an inline input and a
// large input, whose check, run limits and run all take their connections there. Without a trigger pool it runs on
// the server's own pool.
func TestWorkflowTriggerRunsOnTheTriggerPool_DB104(t *testing.T) {
	// acquired triggers the workflow of a with input, requires a run, and returns how many connections pool gave
	// meanwhile.
	acquired := func(t *testing.T, a *bigInputAPI, pool *pgxpool.Pool, input string) int64 {
		t.Helper()
		before := pool.Stat().AcquireCount()
		answered[WorkflowRunResponse](t, a.send(http.MethodPost, "/v2/workflows/"+a.workflow+"/trigger", `{"payload":`+input+`}`),
			http.StatusCreated)
		return pool.Stat().AcquireCount() - before
	}
	inline, large := `{"order_id":"o-1"}`, inputOfSize(domain.InlineValueLimit+1)

	t.Run("DB-104 with a trigger pool a workflow trigger takes its connections from it", func(t *testing.T) {
		a := newBigInputAPIOn(t, true)
		require.NotNil(t, a.trigger)
		assert.Positive(t, acquired(t, a, a.trigger, inline), "an inline input")
		assert.Positive(t, acquired(t, a, a.trigger, large), "an input over the inline limit")
	})

	t.Run("DB-104 without a trigger pool a workflow trigger runs on the server's own pool", func(t *testing.T) {
		a := newBigInputAPIOn(t, false)
		require.Nil(t, a.trigger)
		assert.Positive(t, acquired(t, a, a.pool, inline), "an inline input")
		assert.Positive(t, acquired(t, a, a.pool, large), "an input over the inline limit")
	})
}
