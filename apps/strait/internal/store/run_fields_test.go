package store

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// RUNS-092: a field that one of the two ways to move a run leaves out is lost without an error, so every
// field of RunFields has to reach both.
func TestRunFields_EveryFieldIsWrittenByABatchAndByASingleMove_RUNS092(t *testing.T) {
	t.Parallel()
	at := time.Now()
	all := RunFields{
		Attempt: WriteValue(2), Result: WriteValue(json.RawMessage(`1`)), ResultRef: &domain.ValueRef{}, Error: WriteValue("boom"),
		DeclaredError: &domain.DeclaredError{Type: "t"}, FailureReason: domain.FailureReasonCrash,
		StartedAt: WriteTime(at), FinishedAt: WriteTime(at), NextRetryAt: WriteTime(at), RetryingSince: WriteTime(at),
		DispatchTrace: &domain.ExecutionTrace{TotalMs: 1},
	}
	row := func(t *testing.T, fields RunFields) runMoveRow {
		t.Helper()
		to := domain.RunStateTimedOut
		if fields.FailureReason != domain.FailureReasonNone {
			to = domain.RunStateFailed
		}
		row, err := encodeRunMove(&RunMove{RunID: uuid.NewString(), From: domain.RunStateRunning, To: to, Fields: fields})
		require.NoError(t, err)
		row.move = nil
		return row
	}
	nothing := row(t, RunFields{})
	require.Equal(t, runMoveRow{}, nothing)
	require.Empty(t, new(RunFields).Map())

	values := reflect.ValueOf(all)
	for i := range values.NumField() {
		name := values.Type().Field(i).Name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.False(t, values.Field(i).IsZero(), "give the field a value in this test")
			var one RunFields
			reflect.ValueOf(&one).Elem().Field(i).Set(values.Field(i))

			assert.NotEqual(t, nothing, row(t, one), "a batch writes it")
			single := one.Map()
			assert.Len(t, single, 1)
			assert.NoError(t, validateRunStatusFields(single), "UpdateRunStatus writes it")
		})
	}
}

func TestRunFields_ATimeIsWrittenClearedOrLeft_RUNS092(t *testing.T) {
	t.Parallel()
	at := time.Now()
	fields := RunFields{FinishedAt: WriteTime(at), StartedAt: ClearTime()}
	assert.Equal(t, map[string]any{fieldFinishedAt: at, fieldStartedAt: nil}, fields.Map())

	var row runMoveRow
	require.NoError(t, row.encodeFields(&fields))
	assert.Equal(t, writesFinishedAt|writesStartedAt, row.mask)
	assert.Equal(t, &at, row.finishedAt)
	assert.Nil(t, row.startedAt)
}

// The statement of a batch names the bits by number.
func TestRunFields_TheBitsAreThoseOfTheStatement_RUNS092(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []int32{1, 2, 4, 8, 16, 32, 64, 128, 256}, []int32{
		writesAttempt, writesResult, writesError, writesStartedAt, writesFinishedAt,
		writesNextRetryAt, writesDispatchTrace, writesRetryingSince, writesResultRef,
	})
}
