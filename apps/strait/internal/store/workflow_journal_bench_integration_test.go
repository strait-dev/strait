//go:build integration

package store_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// benchJournalSizes are the journals a save and the end of a call are measured against: a short run, a usual
// one and a long one.
var benchJournalSizes = []int{10, 100, 1000}

// fillJournal writes rows completed steps into the journal of a run, saved by its claim.
func (j *journalDB) fillJournal(b *testing.B, run string, claim int64, rows int) {
	b.Helper()
	_, err := j.Pool.Exec(b.Context(), `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, first_claim, branch, name,
			kind, state, result, result_size)
		SELECT $1::uuid, md5('fill' || g)::uuid, $2::uuid, 0, $3, $3, '', 'fill' || g, 'run', 'completed', '1'::json, 1
		FROM generate_series(1, $4::int) g`, run, j.project, claim, rows)
	require.NoError(b, err)
	_, err = j.Pool.Exec(b.Context(), `VACUUM ANALYZE workflow_run_steps_default`)
	require.NoError(b, err)
}

// BenchmarkWorkflowStepSave is one save of one new step, the common save, against journals of several sizes:
// SaveWorkflowSteps and its judgement of the save (workflow_journal_counts). The new row is deleted outside the
// measurement, so every iteration meets the same journal.
func BenchmarkWorkflowStepSave(b *testing.B) {
	j := newJournalDB(b)
	ctx := context.Background()
	for _, size := range benchJournalSizes {
		b.Run(fmt.Sprintf("journal=%d", size), func(b *testing.B) {
			run, claim := j.running(b, j.project, j.workflow, j.version, nil)
			j.fillJournal(b, run, claim, size)
			step := stepWrite("bench", `{"ok":true}`)
			save := j.save(run, claim, -1, step)
			save.MaxSteps = 10 * size
			b.ReportAllocs()
			for b.Loop() {
				answers, err := j.q.SaveWorkflowSteps(ctx, []store.WorkflowSave{save})
				require.NoError(b, err)
				require.Equal(b, store.WorkflowSaved, answers[0].Verdict)
				b.StopTimer()
				_, err = j.Pool.Exec(ctx, `DELETE FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`, run, step.Key)
				require.NoError(b, err)
				b.StartTimer()
			}
		})
	}
}

// BenchmarkWorkflowJournalCounts is the judgement of one save alone: the function the save calls once it holds
// the attempt, for a later save (met not asked) of one new key, and for a first save (met asked). One statement
// calls it countsPerStatement times, so us/call is time in the server, without the round trip.
func BenchmarkWorkflowJournalCounts(b *testing.B) {
	const countsPerStatement = 100
	j := newJournalDB(b)
	ctx := context.Background()
	for _, size := range benchJournalSizes {
		run, claim := j.running(b, j.project, j.workflow, j.version, nil)
		j.fillJournal(b, run, claim, size)
		key := domain.StepKey("", "bench", 0)
		for _, met := range []bool{false, true} {
			b.Run(fmt.Sprintf("journal=%d/met=%t", size, met), func(b *testing.B) {
				start := time.Now()
				for b.Loop() {
					var fresh int64
					require.NoError(b, j.Pool.QueryRow(ctx, `
						SELECT sum(n.fresh) FROM generate_series(1, $5::int) g
						CROSS JOIN LATERAL workflow_journal_counts($1, $2 + g * 0, $3, 10001, ARRAY[$4::uuid]) n`,
						run, claim, met, key, countsPerStatement).Scan(&fresh))
					require.EqualValues(b, countsPerStatement, fresh)
				}
				b.ReportMetric(float64(time.Since(start).Microseconds())/float64(b.N*countsPerStatement), "us/call")
			})
		}
	}
}

// BenchmarkWorkflowCallEnd ends a completed call that saved steps, which reads what the claim saved and counts
// the journal under the lock of the run (EndWorkflowCall with CountRows). decide moves nothing, so the run stays
// held and every iteration ends the same call; the round trips of one end are reported.
func BenchmarkWorkflowCallEnd(b *testing.B) {
	j := newJournalDB(b)
	ctx := context.Background()
	counter := &testutil.RoundTrips{}
	pool, err := j.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q := store.New(pool)
	// saved=all is a call that saved every row; saved=last a call that saved only the last one, after a journal
	// earlier claims wrote, as after a wait.
	for _, tc := range []struct {
		size int
		last bool
	}{{10, false}, {100, false}, {1000, false}, {1000, true}} {
		saved := map[bool]string{false: "all", true: "last"}[tc.last]
		size := tc.size
		b.Run(fmt.Sprintf("journal=%d/saved=%s", size, saved), func(b *testing.B) {
			run, claim := j.running(b, j.project, j.workflow, j.version, nil)
			j.fillJournal(b, run, claim, size)
			if tc.last {
				_, err := j.Pool.Exec(ctx, `
					UPDATE workflow_run_steps SET saved_claim = 0, first_claim = 0
					WHERE run_id = $1 AND step_key <> (SELECT step_key FROM workflow_run_steps WHERE run_id = $1 AND name = $2)`,
					run, fmt.Sprintf("fill%d", size))
				require.NoError(b, err)
				_, err = j.Pool.Exec(ctx, `VACUUM workflow_run_steps_default`)
				require.NoError(b, err)
			}
			end := store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim, CountRows: true}
			b.ReportAllocs()
			counter.Reset()
			for b.Loop() {
				_, err := q.EndWorkflowCall(ctx, scopedProject(j.project), end, func(state store.WorkflowCallState) store.WorkflowCallMove {
					if !state.Held || !state.Saved || state.Rows != size {
						panic(fmt.Sprintf("end read held=%t saved=%t rows=%d", state.Held, state.Saved, state.Rows))
					}
					return store.WorkflowCallMove{}
				})
				require.NoError(b, err)
			}
			b.ReportMetric(float64(counter.Count())/float64(b.N), "roundtrips/op")
		})
	}
}

// BenchmarkWorkflowCallHeartbeat beats the open attempts of 100 workflow calls, the batch of one executor, and
// one call alone: once with leases renewed less than a third ago, once with leases a beat must renew (a lease
// of 0). It reports the write-ahead log bytes of one beat of one call.
func BenchmarkWorkflowCallHeartbeat(b *testing.B) {
	j := newJournalDB(b)
	ctx := context.Background()
	const calls = 100
	ids := make([]string, calls)
	claims := make(map[string]int64, calls)
	for i := range ids {
		ids[i], claims[ids[i]] = j.running(b, j.project, j.workflow, j.version, nil)
	}
	beatCtx := store.WithRunClaims(ctx, claims)
	wal := func(b *testing.B) int64 {
		b.Helper()
		var lsn int64
		require.NoError(b, j.Pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn`).Scan(&lsn))
		return lsn
	}
	for _, tc := range []struct {
		name, lease string
		lone        bool
	}{
		{"batch/renewed", "1 minute", false},
		{"batch/due", "0 seconds", false},
		{"lone/renewed", "1 minute", true},
		{"lone/due", "0 seconds", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, err := j.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now(), lease_duration = $2::interval
				WHERE run_id = ANY($1::uuid[])`, ids, tc.lease)
			require.NoError(b, err)
			_, err = j.Pool.Exec(ctx, `CHECKPOINT`)
			require.NoError(b, err)
			start := wal(b)
			b.ReportAllocs()
			for b.Loop() {
				if tc.lone {
					for _, id := range ids {
						require.NoError(b, j.q.UpdateHeartbeat(store.WithRunClaim(ctx, id, claims[id]), id))
					}
					continue
				}
				require.NoError(b, j.q.BatchUpdateHeartbeat(beatCtx, ids))
			}
			b.StopTimer()
			b.ReportMetric(float64(wal(b)-start)/float64(b.N*calls), "wal-B/beat")
		})
	}
}
