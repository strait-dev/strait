//go:build integration

package rest

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// otherCaller is the project as another API key of it sees it. The saved response of a request belongs to its
// caller, so a key this one repeats is answered from the run that holds it.
func (r *wireRig) otherCaller(t *testing.T, project wireProject) wireProject {
	t.Helper()
	raw := "strait_" + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "") + strings.Repeat("1", 32)
	require.NoError(t, store.New(r.db.Pool).CreateAPIKey(t.Context(), &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project.id, Name: "other", KeyHash: crypto.HashAPIKey(raw),
		KeyPrefix: raw[:12], Scopes: []string{domain.PermissionAll},
	}))
	project.key = raw
	return project
}

// A key that a run holds is answered with that run whatever else is wrong with the trigger, as when it was looked
// up before every check. A key that is free gets the refusal and stores nothing.
func TestTriggerReplayWinsOverRefusals(t *testing.T) {
	rig := newWireRig(t, wireOptions{bucket: standardBucket})
	const body = `{"payload":{"n":1}}`
	for _, c := range []struct {
		name string
		// setup runs before the first trigger of the project, and later after it. Both get the id of the job.
		setup, later string
		again        string
		quota        bool
		refusal      int
	}{
		{name: "nothing", refusal: http.StatusCreated},
		{
			name: "a full queue", quota: true, refusal: http.StatusTooManyRequests,
			setup: `UPDATE project_settings SET max_queued_runs = 1 WHERE project_id = (SELECT project_id FROM jobs WHERE id = $1::uuid)`,
		},
		{
			name: "a full rate window", refusal: http.StatusTooManyRequests,
			setup: `UPDATE jobs SET rate_limit_max = 1, rate_limit_window_secs = 3600 WHERE id = $1::uuid`,
		},
		{
			name: "a spent cost budget", quota: true, refusal: http.StatusTooManyRequests,
			setup: `INSERT INTO cost_budgets (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
				SELECT project_id, 'project', NULL, 'day', 100, 'block' FROM jobs WHERE id = $1::uuid`,
			later: `INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd)
				SELECT 'replay-cost', '', project_id, current_date, 'http', 100 FROM jobs WHERE id = $1::uuid`,
		},
		{
			name: "a job that drops repeated payloads", refusal: http.StatusCreated,
			setup: `UPDATE jobs SET dedup_window_secs = 3600 WHERE id = $1::uuid`,
			again: `{"payload":{"n":2}}`,
		},
	} {
		t.Run("RUNS-524 "+c.name, func(t *testing.T) {
			project := rig.project(t, "replay-"+strings.ReplaceAll(c.name, " ", "-"), c.quota)
			exec := func(sql string) {
				if sql != "" {
					_, err := rig.db.Pool.Exec(t.Context(), sql, project.jobID)
					require.NoError(t, err)
				}
			}
			exec(c.setup)
			path := "/v2/jobs/" + project.jobID + "/trigger"
			first := rig.post(project, path, body, "held")
			require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
			var run struct {
				ID string `json:"id"`
			}
			require.NoError(t, json.Unmarshal(first.Body.Bytes(), &run))
			exec(c.later)
			again := c.again
			if again == "" {
				again = body
			}

			other := rig.otherCaller(t, project)
			replay := rig.post(other, path, again, "held")
			assert.Equal(t, http.StatusOK, replay.Code)
			assert.JSONEq(t, `{"id":"`+run.ID+`","status":"queued","idempotency_hit":true}`, replay.Body.String())
			assert.Equal(t, 1, storedTriggers(t, rig, project).Runs)

			free := rig.post(other, path, again, "free")
			assert.Equal(t, c.refusal, free.Code, free.Body.String())
			if c.refusal != http.StatusCreated {
				assert.Equal(t, 1, storedTriggers(t, rig, project).Runs)
			}
		})
	}
}
