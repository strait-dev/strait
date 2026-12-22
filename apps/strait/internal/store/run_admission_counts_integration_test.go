//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// planNode is a node of EXPLAIN (ANALYZE, FORMAT JSON).
type planNode struct {
	Index string     `json:"Index Name"`
	Rows  float64    `json:"Actual Rows"`
	Loops float64    `json:"Actual Loops"`
	Plans []planNode `json:"Plans"`
}

func (n planNode) rowsFrom(index string) float64 {
	read := 0.0
	if n.Index == index {
		read = n.Rows * n.Loops
	}
	for _, child := range n.Plans {
		read += child.rowsFrom(index)
	}
	return read
}

// An admission counts under the lock of its project within the statement timeout. A count of the whole
// backlog grew with it until every trigger of the project timed out, and each retry met the same backlog.
func TestAdmissionCountsStopAtTheLimit(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	project := newID()
	require.NoError(t, superuserStore(t).CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-admission-counts", Name: "admission-counts"}))
	seedRunHistory(t, ctx, project)
	_, err := testDB.Pool.Exec(ctx, `VACUUM (ANALYZE) runs, run_slots, jobs, projects`)
	require.NoError(t, err)
	var jobID string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT id FROM jobs WHERE project_id = $1`, project).Scan(&jobID))

	tracer := &statementTracer{}
	cfg := testDB.Pool.Config()
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	q := store.New(pool)

	const limit, running = 10, 100
	for _, tc := range []struct {
		name, index string
		count       func() (int, error)
		most        float64
	}{
		{"DB-172 the runs of a project that have not started", "idx_runs_project_state", func() (int, error) {
			queued, executing, err := q.CountProjectAdmissionRunsUpTo(ctx, project, limit)
			assert.Equal(t, running, executing)
			return queued, err
		}, limit + running},
		{"DB-172 the runs of a job in its rate window", "idx_runs_definition_created", func() (int, error) {
			return q.CountRunsForJobSinceUpTo(ctx, jobID, 24*time.Hour, limit)
		}, limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer.take()
			counted, err := tc.count()
			require.NoError(t, err)
			assert.Equal(t, limit, counted)

			read := 0.0
			for _, sent := range tracer.take() {
				if !readsRuns.MatchString(sent.SQL) {
					continue
				}
				var raw []byte
				require.NoError(t, testDB.Pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sent.SQL, sent.Args...).Scan(&raw))
				var plans []struct {
					Plan planNode `json:"Plan"`
				}
				require.NoError(t, json.Unmarshal(raw, &plans))
				read += plans[0].Plan.rowsFrom(tc.index)
			}
			assert.Positive(t, read, "the count reads %s", tc.index)
			assert.LessOrEqual(t, read, tc.most)
		})
	}
}

// BenchmarkAdmissionCount is the count a trigger makes under the lock of its project, with a backlog
// far over the limit.
func BenchmarkAdmissionCount(b *testing.B) {
	ctx := context.Background()
	const backlog = 200_000
	project, job := newID(), newID()
	for _, seed := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO projects (id, org_id, name) VALUES ($1, org_id_of('org-admission-bench'), 'admission-bench')`, []any{project}},
		{`INSERT INTO jobs (id, project_id, name, slug, endpoint_url) VALUES ($1, $2, 'bench', 'bench', 'https://example.com')`, []any{job, project}},
		{`INSERT INTO runs (id, project_id, definition_id, state, created_at)
		  SELECT uuidv7(), $1, $2, 'queued', now() - n * interval '1 millisecond' FROM generate_series(1, $3::int) n`, []any{project, job, backlog}},
		{`VACUUM (ANALYZE) runs`, nil},
	} {
		if _, err := testDB.Pool.Exec(ctx, seed.sql, seed.args...); err != nil {
			b.Fatal(err)
		}
	}
	q := store.New(testDB.Pool)
	for _, bc := range []struct {
		name  string
		count func() error
	}{
		{"whole_backlog", func() error { _, _, err := q.CountProjectAdmissionRuns(ctx, project); return err }},
		{"up_to_1000", func() error { _, _, err := q.CountProjectAdmissionRunsUpTo(ctx, project, 1000); return err }},
		{"whole_rate_window", func() error { _, err := q.CountRunsForJobSince(ctx, job, time.Hour); return err }},
		{"rate_window_up_to_1000", func() error { _, err := q.CountRunsForJobSinceUpTo(ctx, job, time.Hour, 1000); return err }},
	} {
		b.Run(fmt.Sprintf("backlog=%d/%s", backlog, bc.name), func(b *testing.B) {
			for b.Loop() {
				if err := bc.count(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
