//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// TestIntegration_SDKSpawnAwaited pins the writes of an awaited spawn: the parent's move to
// waiting, the child, and the event the parent waits on commit together under the claim of
// the token, or none of them does.
func TestIntegration_SDKSpawnAwaited(t *testing.T) {
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	q := store.NewWithContextRouting(db.Pool)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  q,
		Queue:  newTriggerLimitPgQueQueue(t, db),
	})
	t.Cleanup(srv.Close)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	_, err := db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "awaited spawn project")
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})

	newParent := func(t *testing.T) *domain.JobRun {
		t.Helper()
		status := domain.RunStateRunning
		return testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &status})
	}
	spawn := func(parentID string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		body := `{"job_slug":"` + job.Slug + `","project_id":"` + projectID + `","await_completion":true,"await_timeout_secs":300}`
		srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/"+parentID+"/spawn", parentID, body))
		return w
	}
	type written struct {
		Parent             domain.RunStateName
		Children, Triggers int
	}
	read := func(t *testing.T, parentID string) written {
		t.Helper()
		var got written
		require.NoError(t, db.Pool.QueryRow(ctx, `
			SELECT r.state,
			       (SELECT count(*) FROM runs c WHERE c.parent_run_id = r.id),
			       (SELECT count(*) FROM event_triggers e WHERE e.job_run_id = r.id)
			FROM runs r WHERE r.id = $1`, parentID).Scan(&got.Parent, &got.Children, &got.Triggers))
		return got
	}

	t.Run("ACC-089 the parent waits on the child it was given", func(t *testing.T) {
		parent := newParent(t)

		w := spawn(parent.ID)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		var body struct {
			ID            string `json:"id"`
			AwaitEventKey string `json:"await_event_key"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))

		assert.Equal(t, written{Parent: domain.RunStateWaiting, Children: 1, Triggers: 1}, read(t, parent.ID))
		assert.Equal(t, "spawn-await:"+body.ID, body.AwaitEventKey)
		var key string
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT event_key FROM event_triggers WHERE job_run_id = $1`, parent.ID).Scan(&key))
		assert.Equal(t, body.AwaitEventKey, key)
	})

	t.Run("ACC-089 two awaited spawns at once both land", func(t *testing.T) {
		for range 10 {
			parent := newParent(t)
			var codes [2]int
			var wg conc.WaitGroup
			for i := range codes {
				wg.Go(func() { codes[i] = spawn(parent.ID).Code })
			}
			wg.Wait()

			require.Equal(t, [2]int{http.StatusCreated, http.StatusCreated}, codes)
			require.Equal(t, written{Parent: domain.RunStateWaiting, Children: 2, Triggers: 2}, read(t, parent.ID))
		}
	})

	t.Run("ACC-089 an event that cannot be written leaves no child and no wait", func(t *testing.T) {
		parent := newParent(t)
		_, err := db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_event_trigger() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'event trigger refused'; END $$;
			CREATE TRIGGER refuse_event_trigger BEFORE INSERT ON event_triggers
			FOR EACH ROW EXECUTE FUNCTION refuse_event_trigger()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Pool.Exec(ctx, `
				DROP TRIGGER refuse_event_trigger ON event_triggers;
				DROP FUNCTION refuse_event_trigger()`)
			require.NoError(t, err)
		})

		w := spawn(parent.ID)

		assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
		assert.Equal(t, written{Parent: domain.RunStateRunning}, read(t, parent.ID))
	})
}
