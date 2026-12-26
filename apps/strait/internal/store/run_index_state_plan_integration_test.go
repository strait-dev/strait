//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// statementTracer keeps the statements a pool sends, with their arguments, so a test plans what
// the store really runs.
type statementTracer struct {
	mu   sync.Mutex
	sent []pgx.TraceQueryStartData
}

func (s *statementTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, data)
	return ctx
}

func (*statementTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TraceBatchStart keeps the statements of a batch: the first of a scoped transaction goes out in one.
func (s *statementTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, queued := range data.Batch.QueuedQueries {
		s.sent = append(s.sent, pgx.TraceQueryStartData{SQL: queued.SQL, Args: queued.Arguments})
	}
	return ctx
}

func (*statementTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (*statementTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func (s *statementTracer) take() []pgx.TraceQueryStartData {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent := s.sent
	s.sent = nil
	return sent
}

var (
	readsRuns = regexp.MustCompile(`\b(FROM|JOIN|UPDATE) runs\b`)
	runsIndex = regexp.MustCompile(`(?:using|Bitmap Index Scan on) (idx_runs_\w+|runs_pkey)\b`)
)

// seedRunHistory gives project one job with a long history, a backlog and a few running runs, and
// the other states that an index of their own serves.
func seedRunHistory(t *testing.T, ctx context.Context, project string) {
	t.Helper()
	job := mustCreateJob(t, ctx, superuserStore(t), project)
	_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET queue_depth_alert_threshold = 1 WHERE id = $1`, job.ID)
	require.NoError(t, err)
	for _, group := range []struct {
		state, columns, values string
		rows                   int
	}{
		{"completed", "finished_at", "now() - n * interval '1 second'", 20000},
		{"dead_letter", "finished_at, failure_reason", "now() - n * interval '1 second', 'job_error'", 200},
		{"queued", "priority", "0", 5000},
		{"queued", "next_retry_at", "now() + (n - 20) * interval '1 hour'", 200},
		{"queued", "expires_at", "now() + (n - 20) * interval '1 hour'", 200},
		{"running", "started_at", "now()", 100},
		{"scheduled", "scheduled_at", "now() + (n - 20) * interval '1 hour'", 1000},
		{"waiting", "next_retry_at", "now() + (n - 20) * interval '1 hour'", 200},
		{"waiting", "priority", "0", 200},
	} {
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, definition_id, state, created_at, `+group.columns+`)
			SELECT uuidv7(), $1, $2, '`+group.state+`', now() - n * interval '1 second', `+group.values+`
			FROM generate_series(1, $3::int) n`, project, job.ID, group.rows)
		require.NoError(t, err, group.state)
	}
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO run_slots (run_id, project_id, definition_id, queue_name)
		SELECT id, project_id, definition_id, 'default' FROM runs WHERE state = 'running' AND project_id = $1`, project)
	require.NoError(t, err)
}

// The state indexes of runs name index_state. A statement that filters on state alone, or that
// counts queued or running runs by state, cannot use them and reads the history or the backlog from
// the table.
func TestRunStateQueriesUseTheirIndex(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	project, other := newID(), newID()
	fixtures := superuserStore(t)
	for _, id := range []string{project, other} {
		require.NoError(t, fixtures.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-run-plans", Name: "run-plans-" + id}))
		seedRunHistory(t, ctx, id)
	}
	_, err := testDB.Pool.Exec(ctx, `VACUUM (ANALYZE) runs, run_slots, jobs, projects`)
	require.NoError(t, err)

	tracer := &statementTracer{}
	cfg := testDB.Pool.Config()
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	q, scope := store.New(pool), scopedProject(project)
	running, queued := domain.RunStateRunning, domain.RunStateQueued
	past := time.Now().Add(-time.Hour * 24 * 365)

	const byID, byProject, live = "runs_pkey", "idx_runs_project_state", "idx_runs_live"
	for _, tc := range []struct {
		name string
		send func() error
		// indexes is every index of runs the statement reads. countOnly names the one it must
		// answer without the table.
		indexes   []string
		countOnly string
	}{
		{"DB-156 running runs of a project", func() error { _, err := q.CountProjectActiveRuns(ctx, project); return err }, []string{byID}, ""},
		{"DB-156 admission of a project", func() error { _, _, err := q.CountProjectAdmissionRuns(ctx, project); return err }, []string{byProject, byID}, byProject},
		{"DB-172 admission of a project up to its limit", func() error {
			_, _, err := q.CountProjectAdmissionRunsUpTo(ctx, project, 1000)
			return err
		}, []string{byProject, byID}, byProject},
		{"DB-156 admission of a cron pass", func() error {
			_, err := q.CountRunsByProjects(ctx, leaderScope, []string{project, other})
			return err
		}, []string{byProject, byID}, byProject},
		{"DB-156 queued runs of a project", func() error {
			var n int
			return pool.QueryRow(ctx, "SELECT "+store.CountQueuedRunsSQL("$1"), project).Scan(&n)
		}, []string{byProject, byID}, byProject},
		{"DB-156 queue stats of a project", func() error { _, err := q.GetQueueStatsScoped(ctx, scope); return err }, []string{byProject, byID}, byProject},
		{"DB-156 queue stats", func() error { _, err := q.QueueStats(ctx); return err }, []string{live, byID}, live},
		{"DB-156 readiness backlog", func() error { _, err := q.QueuedRunsUpTo(ctx, 1000); return err }, []string{live, byID}, live},
		{"DB-156 queue depth by job", func() error { _, err := q.ListQueueDepthByJob(ctx); return err }, []string{live, byID}, live},
		{"DB-156 running runs of an organization", func() error { _, err := q.CountExecutingRunsByOrg(ctx, "org-run-plans"); return err }, []string{byID}, ""},
		{"DB-156 running runs by organization", func() error {
			_, err := q.BulkCountExecutingRunsByOrg(ctx, []string{"org-run-plans"})
			return err
		}, []string{byID}, ""},
		{"DB-156 organizations with running runs", func() error { _, err := q.ListOrgsWithExecutingRuns(ctx); return err }, []string{byID}, ""},

		{"DB-157 list of running runs", func() error {
			_, err := q.ListRunsByProjectScoped(ctx, scope, store.RunListFilter{Status: &running, Limit: 50})
			return err
		}, []string{byID}, ""},
		{"DB-157 list of queued runs", func() error {
			_, err := q.ListRunsByProjectScoped(ctx, scope, store.RunListFilter{Status: &queued, Limit: 50})
			return err
		}, []string{byProject}, ""},
		{"DB-157 scheduled runs that are due", func() error { _, err := q.ListDueRuns(ctx); return err }, []string{"idx_runs_due"}, ""},
		{"DB-157 retries that are due", func() error { _, err := q.ReadyRetries(ctx, 50); return err }, []string{"idx_runs_wake_due"}, ""},
		{"DB-157 next due run", func() error { _, _, err := q.NextRunDelay(ctx); return err }, []string{"idx_runs_due", "idx_runs_wake_due", "runs_pkey"}, ""},
		{"DB-157 runs past their start deadline", func() error { _, err := q.ListExpiredRuns(ctx); return err }, []string{"idx_runs_expires"}, ""},
		{"DB-157 runs held on dependencies", func() error { _, err := q.ListHeldRuns(ctx, leaderScope, nil, 50); return err }, []string{"idx_runs_held"}, ""},
		{"DB-157 dead letters of a project", func() error { _, err := q.DLQDepthByProject(ctx, project); return err }, []string{"idx_runs_dead_letter", "idx_runs_replay_of"}, ""},
		{"DB-157 finished runs past retention", func() error {
			_, err := q.DeleteRetainedRuns(ctx, scope, store.RunRetentionCutoffs{Finished: past, DeadLetter: past}, 50)
			return err
		}, []string{"idx_runs_finished", "runs_pkey"}, ""},
		{"DB-157 finished pipeline runs past retention", func() error {
			_, err := q.DeleteRetainedPipelineRuns(ctx, scope, past, 50)
			return err
		}, []string{"idx_runs_pipeline_finished", "idx_runs_parent", "runs_pkey"}, ""},

		// A dispatch makes the first read for each job run of a step, and the second gives a step the
		// outputs of the ones before it. Neither may reach its pipeline run through the runs of the project.
		{"DB-157 step run of a project", func() error {
			if _, err := q.GetPipelineStepRunScoped(ctx, scope, newID()); !errors.Is(err, store.ErrPipelineStepRunNotFound) {
				return fmt.Errorf("read a step run that does not exist: %w", err)
			}
			return nil
		}, []string{byID}, ""},
		{"DB-157 step outputs of a project", func() error {
			_, err := q.GetStepOutputsScoped(ctx, scope, newID(), []string{"a"})
			return err
		}, []string{byID}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer.take()
			require.NoError(t, tc.send())
			var plans strings.Builder
			for _, sent := range tracer.take() {
				if !readsRuns.MatchString(sent.SQL) {
					continue
				}
				rows, err := testDB.Pool.Query(ctx, "EXPLAIN (COSTS OFF) "+sent.SQL, sent.Args...)
				require.NoError(t, err)
				lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
				require.NoError(t, err, sent.SQL)
				plans.WriteString(strings.Join(lines, "\n") + "\n")
			}
			plan := plans.String()
			require.NotEmpty(t, plan, "the call reads no run")

			assert.NotContains(t, plan, "Seq Scan on runs")
			used := lo.Uniq(lo.Map(runsIndex.FindAllStringSubmatch(plan, -1), func(m []string, _ int) string { return m[1] }))
			slices.Sort(used)
			slices.Sort(tc.indexes)
			assert.Equal(t, tc.indexes, used, plan)
			if tc.countOnly != "" {
				assert.Contains(t, plan, "Index Only Scan using "+tc.countOnly, plan)
			}
		})
	}
}
