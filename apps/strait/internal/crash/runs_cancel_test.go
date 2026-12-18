//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// TestRunsCancelKilledBetweenParentAndChildren kills the API process of a cancel after it canceled the
// parent and while it cancels the child. None of the tree may be canceled alone, and a cancel sent again
// ends all of it.
func TestRunsCancelKilledBetweenParentAndChildren(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(3*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "cancel-tree"})
	require.NoError(t, err)
	later := time.Now().Add(time.Hour)
	ids, err := s.ScheduleRuns(ctx, jobID, map[string]time.Time{"parent": later, "child": later, "grandchild": later})
	require.NoError(t, err)
	tree := []string{ids["parent"], ids["child"], ids["grandchild"]}
	for i, id := range tree[1:] {
		_, err := s.DB.Exec(ctx, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, id, tree[i])
		require.NoError(t, err)
	}
	states := func() []domain.RunStateName {
		var out []domain.RunStateName
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT array_agg(state ORDER BY array_position($1::uuid[], id)) FROM runs WHERE id = ANY($1::uuid[])`,
			tree).Scan(&out))
		return out
	}

	// The cancel stops inside the move of the child, which comes after that of the parent.
	_, err = s.DB.Exec(ctx, `
		CREATE FUNCTION test_hold_cancel() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(60); RETURN NEW; END $$`)
	require.NoError(t, err)
	_, err = s.DB.Exec(ctx, `CREATE TRIGGER test_hold_cancel BEFORE UPDATE ON runs FOR EACH ROW
		WHEN (NEW.id = '`+tree[1]+`') EXECUTE FUNCTION test_hold_cancel()`)
	require.NoError(t, err)

	body := map[string]any{"run_ids": tree[:1]}
	wg := tasks.New(t)
	var killedErr error
	wg.Go(func() { _, killedErr = s.post(ctx, "/v1/runs/bulk-cancel", "", body, nil) })
	const held = `FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'PgSleep'`
	require.Eventually(t, func() bool {
		var sleeping int
		err := s.DB.QueryRow(ctx, `SELECT count(*) `+held).Scan(&sleeping)
		return err == nil && sleeping > 0
	}, 30*time.Second, 50*time.Millisecond, "the cancel did not reach the child")

	api := s.apiProcess()
	require.NotNil(t, api)
	require.NoError(t, api.Kill())
	wg.Wait()
	require.Error(t, killedErr)
	// Postgres notices a client that is gone once its statement ends.
	_, err = s.DB.Exec(ctx, `SELECT pg_terminate_backend(pid) `+held)
	require.NoError(t, err)
	_, err = s.DB.Exec(ctx, `DROP FUNCTION test_hold_cancel() CASCADE`)
	require.NoError(t, err)
	require.NoError(t, api.Start(ctx))

	scheduled, canceled := domain.RunStateScheduled, domain.RunStateCanceled
	assert.Equal(t, []domain.RunStateName{scheduled, scheduled, scheduled}, states(), "RUNS-476 nothing of the killed cancel stands")

	code, err := s.post(ctx, "/v1/runs/bulk-cancel", "", body, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, []domain.RunStateName{canceled, canceled, canceled}, states(), "RUNS-476 the cancel sent again ends the whole tree")
}
