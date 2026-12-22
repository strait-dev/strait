//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The relay appends two entries for each run, so an index that holds them costs two entries per run.
// The index of the actors leaves out the relay, and that of the subjects the runs, which have an index
// of their own. Every filter of the audit log must still read by an index and select what it did.
func TestAuditFiltersReadByAnIndex(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	project := newID()
	const (
		relayed = 30_000
		people  = 3_000
	)
	// Two relay entries for each run, one entry of a person about each of some runs, and entries of
	// people about jobs and about a run named by something that is no id.
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO record_entries (project_id, seq, action, run_id, subject_type, subject_id, actor_type, actor_id,
			data_hash, prev_hash, entry_hash, created_at)
		SELECT $1, n, 'a', run, kind, COALESCE(run::text, subject), 'x', actor, 'd', 'p', 'e', now() - interval '1 day' + n * interval '1 second'
		FROM (
			SELECT g AS n, 'run' AS kind, md5('run' || g / 2)::uuid AS run, '' AS subject, 'system:events' AS actor
			FROM generate_series(1, $2::int) g
			UNION ALL
			SELECT $2 + g, CASE WHEN g % 3 = 0 THEN 'run' WHEN g % 3 = 1 THEN 'job' ELSE 'run' END,
			       CASE WHEN g % 3 = 0 THEN md5('run' || g)::uuid END,
			       CASE WHEN g % 3 = 1 THEN md5('job' || g % 100)::uuid::text ELSE 'no-id-' || g % 100 END,
			       'user-' || g % 50
			FROM generate_series(1, $3::int) g
		) entries`, project, relayed, people)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `VACUUM ANALYZE record_entries`)
	require.NoError(t, err)

	pick := func(expr string) (id string) {
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT `+expr).Scan(&id))
		return id
	}
	run, job := pick(`md5('run' || 30)::uuid::text`), pick(`md5('job' || 1)::uuid::text`)
	const (
		actors   = "record_entries_project_other_actor_created"
		subjects = "record_entries_project_other_subject_created"
		runs     = "record_entries_project_run_seq"
		byTime   = "record_entries_project_created"
	)

	for name, tc := range map[string]struct {
		actor, kind, id string
		indexes         []string
	}{
		"a person":                         {actor: "user-7", indexes: []string{actors}},
		"the relay":                        {actor: "system:events", indexes: []string{byTime}},
		"every run":                        {kind: "run", indexes: []string{byTime}},
		"one run":                          {kind: "run", id: run, indexes: []string{runs}},
		"a run that is no id":              {kind: "run", id: "no-id-5", indexes: []string{subjects}},
		"one job":                          {kind: "job", id: job, indexes: []string{subjects}},
		"an id of a run without its kind":  {id: run, indexes: []string{runs, subjects}},
		"an id of a job without its kind":  {id: job, indexes: []string{runs, subjects}},
		"a name that is no id and no kind": {id: "no-id-5", indexes: []string{subjects}},
		"one run by a person":              {actor: "user-30", kind: "run", id: run, indexes: []string{runs}},
		"one run by the relay":             {actor: "system:events", kind: "run", id: run, indexes: []string{runs}},
		"nobody":                           {actor: "user-none", indexes: []string{actors}},
	} {
		t.Run(name, func(t *testing.T) {
			db := inRolledBackTx(t, ctx)
			got, err := store.New(db).ListAuditEventsScoped(ctx, scopedProject(project), tc.actor, tc.kind, tc.id, 100_000, nil, nil, nil, true)
			require.NoError(t, err)

			var want []string
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT COALESCE(array_agg(id::text ORDER BY created_at, seq), '{}') FROM record_entries
				WHERE project_id = $1 AND ($2 = '' OR actor_id = $2) AND ($3 = '' OR subject_type = $3) AND ($4 = '' OR subject_id = $4)`,
				project, tc.actor, tc.kind, tc.id).Scan(&want))
			assert.Equal(t, want, lo.Map(got, func(e domain.AuditEvent, _ int) string { return e.ID }))
			assert.Equal(t, tc.actor == "user-none", len(want) == 0)

			// A page, as the API reads it.
			db.plans = nil
			_, err = store.New(db).ListAuditEventsScoped(ctx, scopedProject(project), tc.actor, tc.kind, tc.id, 51, nil, nil, nil, false)
			require.NoError(t, err)
			require.Len(t, db.plans, 1)
			for _, index := range tc.indexes {
				assert.Contains(t, db.plans[0], index)
			}
			assert.NotContains(t, db.plans[0], "Seq Scan on record_entries")
		})
	}

	for name, tc := range map[string]struct {
		filter store.AuditStreamFilter
		want   string
	}{
		"an export of a person": {store.AuditStreamFilter{ActorID: "user-7"}, `actor_id = 'user-7'`},
		"an export of the jobs": {store.AuditStreamFilter{ResourceType: "job"}, `subject_type = 'job'`},
		"an export of the runs": {store.AuditStreamFilter{ResourceType: "run"}, `subject_type = 'run'`},
		"an export of a relay":  {store.AuditStreamFilter{ActorID: "system:events"}, `actor_id = 'system:events'`},
	} {
		t.Run(name, func(t *testing.T) {
			db := inRolledBackTx(t, ctx)
			tc.filter.From, tc.filter.To = time.Now().Add(-48*time.Hour), time.Now().Add(48*time.Hour)
			var got, want int
			require.NoError(t, store.New(db).StreamAuditEvents(ctx, project, tc.filter, func(*domain.AuditEvent) error {
				got++
				return nil
			}))
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM record_entries WHERE `+tc.want).Scan(&want))
			assert.Equal(t, want, got)
			assert.NotZero(t, want)
			require.NotEmpty(t, db.plans)
		})
	}

	// The counts are the estimates of ANALYZE.
	t.Run("the entries of the relay are in neither index", func(t *testing.T) {
		var entries int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT sum(reltuples)::int FROM pg_class WHERE relname IN ($1, $2)`, actors, subjects).Scan(&entries))
		assert.InDelta(t, people+people*2/3, entries, people/2)
	})
}
