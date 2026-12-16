//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
)

// groupCommitSaver is specs/groupcommit with the callers of TestConform_SaverStepCap. Steps of the group run in
// goroutines the log cannot see, so each line may follow the steps of the model that lead to it.
var groupCommitSaver = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "groupcommit", "GroupCommit.tla"),
	Config: filepath.Join("..", "..", "specs", "groupcommit", "GroupCommitSaver.cfg"),
	Hidden: 8,
}

// heldSaves holds the first statement of the group until it is let go, so that the saves sent meanwhile form one
// batch behind it, and keeps the size of each statement.
type heldSaves struct {
	SaveStore

	started, release chan struct{}
	calls            atomic.Int32
	second           atomic.Int32
}

func (h *heldSaves) SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	switch h.calls.Add(1) {
	case 1:
		close(h.started)
		<-h.release
	case 2:
		h.second.Store(int32(len(saves)))
	}
	return h.SaveStore.SaveWorkflowSteps(ctx, saves)
}

// Two saves of one run with max_steps 1 share a statement of the Saver's group: the first is saved and the second
// refused with too_many_steps, so the journal never passes its limit. Before the fix each save was judged against
// the journal as it was before the statement, and both were saved (specs/groupcommit,
// GroupCommitBrokenStepCap). The group runs a save that lost its claim first, which holds the turn while the
// two join one batch behind it. The run is checked against the group commit model.
func TestConform_SaverStepCap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "workflows-groupcommit")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	q := store.New(db.Pool)
	project, run := uuid.NewString(), uuid.Must(uuid.NewV7()).String()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-groupcommit", Name: "groupcommit"}))
	_, err = db.Pool.Exec(ctx, `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, queued_at, started_at)
			VALUES ($1, $2, 'workflow', $3, 'running', statement_timestamp(), now())
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 1, now(), interval '30 seconds')`, run, project, uuid.NewString())
	require.NoError(t, err)

	held := &heldSaves{SaveStore: q, started: make(chan struct{}), release: make(chan struct{})}
	s := NewSaver(held)
	callers := []string{"a", "b", "c"}
	caller := func(name string) Caller {
		claim := int64(1)
		if name == "a" {
			// a saves under a claim the run no longer has: the model's refused item.
			claim = 0
		}
		return Caller{RunID: run, ProjectID: project, Attempt: 1, Claim: claim, MaxSteps: 1}
	}
	request := func(name string) *SaveRequest {
		return &SaveRequest{Steps: []StepWrite{{
			Name: name, Type: string(domain.StepTypeRun), State: StepCompleted, Result: json.RawMessage(`1`),
		}}}
	}
	errs := make(map[string]chan error, len(callers))
	send := func(name string) {
		done := make(chan error, 1)
		errs[name] = done
		go func() {
			_, err := s.Save(ctx, caller(name), request(name))
			done <- err
		}()
	}

	var log tracelog.Log
	at := map[string]any{"a": "new", "b": "new", "c": "new"}
	none := map[string]any{"a": "none", "b": "none", "c": "none"}
	state := func() tracelog.State {
		return tracelog.State{"at": maps.Clone(at), "got": none, "table": none, "over": []string{}}
	}
	log.See(state())

	send("a")
	<-held.started
	at["a"] = "waits"
	log.See(state())
	for i, name := range []string{"b", "c"} {
		send(name)
		require.Eventually(t, func() bool { return s.group.Waiting() == i+1 }, 10*time.Second, time.Millisecond,
			"%s joins the batch behind the statement under way", name)
		at[name] = "waits"
		log.See(state())
	}
	close(held.release)

	got, table, over := map[string]any{}, map[string]any{}, []string{}
	for _, name := range callers {
		err := <-errs[name]
		at[name], got[name], table[name] = "answered", name, "none"
		if refusal, ok := errors.AsType[*ProtocolError](err); ok {
			got[name] = "refused"
			if refusal.Code == CodeTooManySteps {
				over = append(over, name)
			}
			continue
		}
		require.NoError(t, err, name)
	}
	assert.Equal(t, int32(2), held.second.Load(), "b and c shared one statement")
	assert.Equal(t, "refused", got["a"])

	rows, err := db.Pool.Query(ctx, `SELECT name FROM workflow_run_steps WHERE run_id = $1`, run)
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Len(t, names, 1, "the journal holds max_steps rows")
	for _, name := range names {
		table[name] = name
	}
	log.See(tracelog.State{"at": maps.Clone(at), "got": got, "table": table, "over": over})

	tracelog.Conform(t, &log, groupCommitSaver)
}
