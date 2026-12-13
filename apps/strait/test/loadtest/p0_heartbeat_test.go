//go:build loadtest && integration

package loadtest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	p0HeartbeatRuns     = 100
	p0HeartbeatInterval = 500 * time.Millisecond
	// Postgres publishes an idle session's table counters within 10 seconds. The
	// wait also covers the first beats, which are not HOT while the pages that
	// the claims filled make room.
	p0HeartbeatSettle = 15 * time.Second
	p0HeartbeatWindow = 10 * time.Second
	// The window holds 20 beats per run. Half of them proves the runs kept beating.
	p0HeartbeatMinUpdates = p0HeartbeatRuns * 10
	p0HeartbeatMinHOT     = 0.95
)

type tableWrites struct{ Updates, HOT int64 }

func readTableWrites(t *testing.T, table string) tableWrites {
	t.Helper()
	var w tableWrites
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = $1`, table,
	).Scan(&w.Updates, &w.HOT))
	return w
}

// LOAD-030: while the server executes runs, its heartbeats are HOT updates of
// run_attempts and write nothing to run_slots, so they leave no index bloat.
func TestP0HeartbeatsLeaveNoIndexBloat(t *testing.T) {
	stack := startP0Stack(t, map[string]string{
		"HEARTBEAT_INTERVAL": p0HeartbeatInterval.String(),
		"POLLER_INTERVAL":    (p0HeartbeatInterval / 2).String(),
		"WORKER_CONCURRENCY": "200",
		// The triggers are setup, not the load under test.
		"DB_BACKPRESSURE_DISABLED": "true",
	})
	stack.Endpoint.holdCalls(t)

	slug := "p0-heartbeat-" + newID()
	var job struct {
		ID string `json:"id"`
	}
	stack.do(t, http.MethodPost, "/v1/jobs/", map[string]any{
		"project_id":   stack.ProjectID,
		"name":         slug,
		"slug":         slug,
		"endpoint_url": stack.Endpoint.URL + "/run",
		"max_attempts": 1,
		"timeout_secs": 120,
	}, &job)
	for range p0HeartbeatRuns {
		stack.do(t, http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", map[string]any{"payload": map[string]any{}}, nil)
	}
	require.Equal(t, p0HeartbeatRuns, waitRunCount(t, job.ID, "running", p0HeartbeatRuns, 30*time.Second))

	time.Sleep(p0HeartbeatSettle)
	attemptsBefore, slotsBefore := readTableWrites(t, "run_attempts"), readTableWrites(t, "run_slots")
	time.Sleep(p0HeartbeatWindow)
	attempts, slots := readTableWrites(t, "run_attempts"), readTableWrites(t, "run_slots")

	updates := attempts.Updates - attemptsBefore.Updates
	require.GreaterOrEqual(t, updates, int64(p0HeartbeatMinUpdates), "the runs must be heartbeating")
	require.Equal(t, p0HeartbeatRuns, countRuns(t, job.ID, "running"))
	ratio := float64(attempts.HOT-attemptsBefore.HOT) / float64(updates)
	assert.GreaterOrEqual(t, ratio, p0HeartbeatMinHOT, "heartbeats of run_attempts that were not HOT")
	assert.Zero(t, slots.Updates-slotsBefore.Updates, "run_slots updates during heartbeats")

	recordP0Result(t, "load030_heartbeats", map[string]any{
		"runs":                 p0HeartbeatRuns,
		"run_attempts_updates": updates,
		"hot_update_ratio":     ratio,
		"run_slots_updates":    slots.Updates - slotsBefore.Updates,
	})
}
