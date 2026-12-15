package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func benchRunForInsert() *domain.JobRun {
	return &domain.JobRun{
		ProjectID: "01a254fc-7f54-700d-ba92-1b627f13bc56",
		JobID:     "01a254fe-305f-716d-add0-fbddaf2d5251",
		Payload:   []byte(`{"p0":true}`),
		Metadata:  map[string]string{"source": "bench"},
	}
}

// BenchmarkPrepareRunInsert is the statement every trigger builds. The text of
// the statement never depends on the run beyond two flags, so it must not be
// rebuilt per run.
func BenchmarkPrepareRunInsert(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		run := benchRunForInsert()
		if _, err := PrepareRunInsert(run); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPrepareRunBatch builds the arguments of the statement that creates the 500 runs of one
// bulk trigger.
func BenchmarkPrepareRunBatch(b *testing.B) {
	runs := make([]*domain.JobRun, 500)
	for i := range runs {
		runs[i] = benchRunForInsert()
	}
	b.ReportAllocs()
	for b.Loop() {
		guards, columns, err := prepareRunInserts(runs)
		if err != nil {
			b.Fatal(err)
		}
		_ = columns.args(guards, false)
	}
}

// The statement text a run gets is the one built once for its guards, and a run
// carries only the effects it needs: the child count of a run with a parent or a
// predecessor, the slot and the attempt of a run created running.
func TestRunInsertSQLMemoMatchesTheBuilder(t *testing.T) {
	t.Parallel()
	const parent = "01a254fe-305f-716d-add0-fbddaf2d5252"
	for _, tc := range []struct {
		name        string
		shape       func(run *domain.JobRun)
		guards      int
		wantGuards  []string
		wantMissing []string
		wantArgs    int
	}{
		{
			"plain", func(*domain.JobRun) {}, 0, nil,
			[]string{runInsertIdempotencyGuard, runInsertParentDeadlineGuard, runInsertChildDeadline, runChildStartEffect, runSlotTakeEffect},
			42,
		},
		{
			"keyed", func(run *domain.JobRun) { run.IdempotencyKey = "key-1" }, runInsertKeyed,
			[]string{runInsertIdempotencyGuard},
			[]string{runInsertParentDeadlineGuard, runChildStartEffect, runSlotTakeEffect},
			42,
		},
		{
			"spawned", func(run *domain.JobRun) {
				run.ParentRunID = parent
				run.TriggeredBy = domain.TriggerSpawn
			}, runInsertSpawned | runInsertLinked,
			[]string{runInsertParentDeadlineGuard, runInsertChildDeadline, runChildStartEffect},
			[]string{runInsertIdempotencyGuard, runSlotTakeEffect},
			42,
		},
		{
			"keyed and spawned", func(run *domain.JobRun) {
				run.IdempotencyKey = "key-1"
				run.ParentRunID = parent
				run.TriggeredBy = domain.TriggerSpawn
			}, runInsertKeyed | runInsertSpawned | runInsertLinked,
			[]string{runInsertIdempotencyGuard, runInsertParentDeadlineGuard, runChildStartEffect},
			[]string{runSlotTakeEffect},
			42,
		},
		{
			"continuation", func(run *domain.JobRun) { run.ContinuationOf = parent }, runInsertLinked,
			[]string{runChildStartEffect},
			[]string{runInsertParentDeadlineGuard, runSlotTakeEffect},
			42,
		},
		{
			"running", func(run *domain.JobRun) { run.Status = domain.RunStateRunning }, runInsertRunning,
			[]string{runSlotTakeEffect},
			[]string{runChildStartEffect},
			43,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := benchRunForInsert()
			tc.shape(run)
			insert, err := PrepareRunInsert(run)
			require.NoError(t, err)
			require.Equal(t, runInsertStatements[tc.guards].one, insert.SQL)
			require.Len(t, insert.Args, tc.wantArgs, "the heartbeat is an argument only for a run created running")
			for _, guard := range tc.wantGuards {
				require.Contains(t, insert.SQL, guard)
			}
			for _, missing := range tc.wantMissing {
				require.NotContains(t, insert.SQL, missing)
			}
		})
	}
}
