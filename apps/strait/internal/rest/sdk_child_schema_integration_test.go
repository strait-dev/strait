//go:build integration

package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// REST-535: the payload of a spawned child and of a continued run is held to the payload_schema of its job, as the
// payload of a trigger is.
func TestREST535_AChildPayloadIsHeldToTheSchemaOfItsJob(t *testing.T) {
	ctx := context.Background()
	f := newSpawnFixture(t, "")
	_, err := f.db.Pool.Exec(ctx, `UPDATE jobs SET payload_schema = $2 WHERE id = $1`, f.job.ID,
		`{"type":"object","required":["n"],"properties":{"n":{"type":"integer"}}}`)
	require.NoError(t, err)
	children := func() int {
		var n int
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE parent_run_id IS NOT NULL OR continued_from_run_id IS NOT NULL`).Scan(&n))
		return n
	}
	spawn := `"job_slug":"` + f.job.Slug + `","project_id":"` + f.job.ProjectID + `"`
	for _, tc := range []struct{ name, route, body string }{
		{"a spawn with a wrong payload", "spawn", `{` + spawn + `,"payload":{"n":"one"}}`},
		{"a spawn that awaits its child", "spawn", `{` + spawn + `,"payload":{},"await_completion":true,"await_timeout_secs":60}`},
		{"a continue with a wrong payload", "continue", `{"payload":{"m":1}}`},
	} {
		t.Run("REST-535 "+tc.name, func(t *testing.T) {
			before, parent := children(), f.newParent(t)
			rec := f.call(t, parent.ID, tc.route, tc.body)
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "payload validation failed")
			assert.Equal(t, before, children(), "nothing was created")
			run, err := f.q.GetRun(ctx, parent.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateRunning, run.Status, "the parent goes on")
		})
	}
	t.Run("REST-535 a right payload passes", func(t *testing.T) {
		parent := f.newParent(t)
		rec := f.call(t, parent.ID, "spawn", `{`+spawn+`,"payload":{"n":1}}`)
		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		rec = f.call(t, parent.ID, "continue", `{"payload":{"n":2}}`)
		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	})
	t.Run("REST-535 a run continues with the payload it has", func(t *testing.T) {
		status := domain.RunStateRunning
		parent := testutil.MustCreateRun(t, ctx, f.q, f.job, &testutil.RunOpts{Status: &status, Payload: []byte(`{"old":true}`)})
		rec := f.call(t, parent.ID, "continue", `{}`)
		assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	})
}
