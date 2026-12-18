package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// refusingStore answers the first end of a call with refuse and applies the next.
type refusingStore struct {
	uncalledStore

	refuse error
}

func (s *refusingStore) EndWorkflowCall(ctx context.Context, scope store.ProjectScope, end store.WorkflowCallEnd, decide func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	if len(s.ends) == 0 {
		s.ends = append(s.ends, end)
		return store.WorkflowCallMove{}, s.refuse
	}
	return s.uncalledStore.EndWorkflowCall(ctx, scope, end, decide)
}

// The end that the database refuses for a value would be refused each time. The run ends all the same, and the
// call it made is still charged.
func TestAnEndTheDatabaseRefusesStillEndsTheRun_WFL261(t *testing.T) {
	t.Parallel()
	run := store.WorkflowCallRun{
		RunID: "run-1", ProjectID: "00000000-0000-0000-0000-000000000001", State: domain.RunStateRunning, Attempt: 1, Claim: 3,
		Mode: domain.ExecutionModeHTTP,
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	require.NoError(t, err)
	end := CallEnd{Outcome: &Outcome{Outcome: OutcomeCompleted, Met: new(0), Output: json.RawMessage(`1`)}}

	t.Run("a refused value", func(t *testing.T) {
		t.Parallel()
		db := &refusingStore{refuse: &pgconn.PgError{Code: "22P05"}}

		move, err := newLifecycleEngine(t, db).End(t.Context(), scope, &run, end)

		require.NoError(t, err)
		assert.Equal(t, domain.RunStateFailed, move.To)
		assert.Equal(t, domain.FailureReasonNonRetryable, move.Reason)
		assert.Contains(t, move.Error, "cannot be stored")
		require.Len(t, db.ends, 2)
		assert.NotNil(t, db.ends[1].Charge)
		assert.Equal(t, db.ends[0], db.ends[1])
	})

	t.Run("another error is returned", func(t *testing.T) {
		t.Parallel()
		refused := errors.New("boom")
		db := &refusingStore{refuse: refused}

		_, err := newLifecycleEngine(t, db).End(t.Context(), scope, &run, end)

		require.ErrorIs(t, err, refused)
		assert.Len(t, db.ends, 1)
	})
}
