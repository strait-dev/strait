//go:build integration

package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/queue"
)

// A bulk trigger that spends tokens takes them before its transaction, so the project's bucket row
// is not locked until it commits. The bucket never refills here, so each token is accounted for.
func TestBulkTriggerReservesItsTokens(t *testing.T) {
	const bucket, items = 1000, 40
	rig := newWireRig(t, wireOptions{bucket: queue.BackpressureConfig{DefaultMaxTokens: bucket, LocalLeaseSize: 8}})

	body := func(t *testing.T, n int, key string) string {
		t.Helper()
		type item struct {
			Payload map[string]int `json:"payload"`
			Key     string         `json:"idempotency_key,omitempty"`
		}
		var sent struct {
			Items []item `json:"items"`
		}
		for i := range n {
			next := item{Payload: map[string]int{"n": i}}
			if key != "" {
				next.Key = fmt.Sprintf("%s-%d", key, i)
			}
			sent.Items = append(sent.Items, next)
		}
		raw, err := json.Marshal(sent)
		require.NoError(t, err)
		return string(raw)
	}
	tokens := func(t *testing.T, project wireProject) int {
		t.Helper()
		var left int
		require.NoError(t, rig.db.Pool.QueryRow(t.Context(),
			`SELECT COALESCE((SELECT tokens FROM project_rate_limits WHERE project_id = $1), $2)`, project.id, bucket).Scan(&left))
		return left
	}
	storedRuns := func(t *testing.T, project wireProject) int {
		t.Helper()
		var stored int
		require.NoError(t, rig.db.Pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE project_id = $1`, project.id).Scan(&stored))
		return stored
	}
	// bucketTrips returns the positions of the trips that touch the bucket row and of the trip
	// that begins the transaction.
	bucketTrips := func() (bucketAt []int, beginAt int) {
		trips := rig.log.of("pg")
		for i, trip := range trips {
			if strings.Contains(strings.Join(trip.statements, "\n"), "project_rate_limits") {
				bucketAt = append(bucketAt, i)
			}
		}
		return bucketAt, slices.IndexFunc(trips, func(trip wireTrip) bool { return slices.Contains(trip.statements, "begin") })
	}

	t.Run("RUNS-443 a batch with keys takes its tokens once, before it begins", func(t *testing.T) {
		project := rig.project(t, "bulk-keys", false)
		path := "/v1/jobs/" + project.jobID + "/trigger/bulk"

		rec := rig.post(project, path, body(t, items, "k"), "")
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		bucketAt, beginAt := bucketTrips()
		require.Len(t, bucketAt, 1, rig.log.String())
		assert.Less(t, bucketAt[0], beginAt, rig.log.String())
		assert.Equal(t, bucket-items, tokens(t, project))

		// The same batch again creates nothing, and keeps nothing.
		rec = rig.post(project, path, body(t, items, "k"), "")
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, bucket-items, tokens(t, project), "the tokens of runs that existed go back")
		assert.Equal(t, items, storedRuns(t, project))
	})

	t.Run("RUNS-444 a batch a limit refuses keeps no token and no run", func(t *testing.T) {
		project := rig.project(t, "bulk-limit", true)
		_, err := rig.db.Pool.Exec(t.Context(),
			`UPDATE project_settings SET max_queued_runs = $2 WHERE project_id = $1`, project.id, items-1)
		require.NoError(t, err)

		rec := rig.post(project, "/v1/jobs/"+project.jobID+"/trigger/bulk", body(t, items, ""), "")
		require.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "queued quota exceeded")
		assert.Equal(t, bucket, tokens(t, project))
		assert.Zero(t, storedRuns(t, project))
	})

	t.Run("RUNS-445 a batch larger than the bucket is refused by what it creates", func(t *testing.T) {
		project := rig.project(t, "bulk-empty", false)
		path := "/v1/jobs/" + project.jobID + "/trigger/bulk"
		require.Equal(t, http.StatusCreated, rig.post(project, path, body(t, items, "k"), "").Code)
		_, err := rig.db.Pool.Exec(t.Context(), `UPDATE project_rate_limits SET tokens = 5 WHERE project_id = $1`, project.id)
		require.NoError(t, err)

		rec := rig.post(project, path, body(t, items, "k"), "")
		assert.Equal(t, http.StatusCreated, rec.Code, "nothing new, nothing to pay: %s", rec.Body.String())
		rec = rig.post(project, path, body(t, items+6, "k"), "")
		assert.Equal(t, http.StatusTooManyRequests, rec.Code, "six new runs and five tokens")
		assert.Equal(t, 5, tokens(t, project))
		rec = rig.post(project, path, body(t, items+5, "k"), "")
		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Zero(t, tokens(t, project))
		assert.Equal(t, items+5, storedRuns(t, project))
	})

	t.Run("RUNS-446 a batch without keys or limits spends no token", func(t *testing.T) {
		project := rig.project(t, "bulk-plain", false)
		rec := rig.post(project, "/v1/jobs/"+project.jobID+"/trigger/bulk", body(t, items, ""), "")
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		bucketAt, _ := bucketTrips()
		assert.Empty(t, bucketAt, rig.log.String())
		assert.Equal(t, bucket, tokens(t, project))
	})
}
