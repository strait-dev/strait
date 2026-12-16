package workflows

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// refJournal is a SaveStore whose journal is the rows given, for the reads of a replay.
type refJournal struct {
	rows []store.JournalRow
}

var _ SaveStore = refJournal{}

func (refJournal) SaveWorkflowSteps(context.Context, []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	return nil, nil
}

func (refJournal) SaveWorkflowStepsTakingValues(context.Context, store.WorkflowSave) (store.WorkflowSaveAnswer, error) {
	return store.WorkflowSaveAnswer{}, nil
}

func (j refJournal) ReadResolvedWorkflowSteps(context.Context, store.ProjectScope, string, int, int) ([]store.JournalRow, bool, error) {
	return j.rows, false, nil
}

func (refJournal) GetWorkflowRetryPolicy(context.Context, string) (json.RawMessage, error) {
	return nil, nil
}

func (j refJournal) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{Rows: j.rows, Total: len(j.rows)}, nil
}

// The rows of this test are what the journal holds for a value kept in object storage: the reference in result_ref
// and no result. A save of a large step result and a wait whose child ended with an output in object storage both
// write such a row.
func TestReplayOfAResultInObjectStorage_WFL051(t *testing.T) {
	t.Parallel()
	ref := domain.ValueRef{Key: "s3://values/run/charge", Size: 300 << 10, SHA256: "ab12"}
	encoded, err := json.Marshal(ref)
	require.NoError(t, err)
	charge := store.JournalRow{
		Key: domain.StepKey("", "charge", 0), Name: "charge", Type: string(domain.StepTypeRun), State: StepCompleted,
		Attempt: 1, Order: 1, ResultRef: encoded,
	}
	wantStep := func(t *testing.T, step JournalStep) {
		t.Helper()
		assert.Equal(t, "charge", step.Name)
		assert.Equal(t, StepCompleted, step.State)
		require.NotNil(t, step.ResultRef, "the row is carried as a reference")
		assert.Equal(t, ref, *step.ResultRef)
		assert.Nil(t, step.Result, "the value itself is not inline")
	}

	t.Run("WFL-051 the call carries the saved row as a reference", func(t *testing.T) {
		t.Parallel()
		run := deadlineRun(nil, 2, 3)
		db := &lifecycleStore{journals: map[string][]store.JournalRow{run.RunID: {charge}}}
		raw, err := newLifecycleEngine(t, db).Body(t.Context(), lifecycleScope(t, run.ProjectID), run,
			DefaultHTTPBudget, DefaultHTTPTimeout)
		require.NoError(t, err)

		var body CallBody
		require.NoError(t, json.Unmarshal(raw, &body))
		require.Len(t, body.Journal, 1)
		wantStep(t, body.Journal[0])
		assert.Equal(t, 1, body.Steps)

		// On the wire: result_ref with the key, size and digest the SDK fetches and checks, and no result.
		var wire struct {
			Journal []map[string]json.RawMessage `json:"journal"`
		}
		require.NoError(t, json.Unmarshal(raw, &wire))
		require.Len(t, wire.Journal, 1)
		assert.NotContains(t, wire.Journal[0], "result")
		assert.JSONEq(t, `{"key":"s3://values/run/charge","size":307200,"sha256":"ab12"}`, string(wire.Journal[0]["result_ref"]))
	})

	t.Run("WFL-051 a replay that reads the journal page gets the same reference", func(t *testing.T) {
		t.Parallel()
		saver := NewSaver(refJournal{rows: []store.JournalRow{charge}})
		caller := Caller{RunID: uuid.Must(uuid.NewV7()).String(), ProjectID: uuid.NewString(), Attempt: 2, Claim: 3}
		page, err := saver.ReadSteps(t.Context(), caller, "", nil)
		require.NoError(t, err)
		require.Len(t, page.Steps, 1)
		wantStep(t, page.Steps[0])

		seen := 0
		resolved, err := saver.ReadSteps(t.Context(), caller, "", &seen)
		require.NoError(t, err)
		require.Len(t, resolved.Steps, 1)
		wantStep(t, resolved.Steps[0])
	})

	t.Run("WFL-051 a save that names a reference is refused value_missing and saves nothing", func(t *testing.T) {
		t.Parallel()
		err := checkSave(&SaveRequest{Steps: []StepWrite{{
			Name: "charge", Type: string(domain.StepTypeRun), State: StepCompleted, Attempt: 1, ResultRef: &ref,
		}}})
		require.NotNil(t, err)
		assert.Equal(t, CodeValueMissing, err.Code)
		assert.Equal(t, "steps[0].result_ref", err.Field)
	})
}
