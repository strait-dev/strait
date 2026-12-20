//go:build integration

package rest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
)

var errCommitReplyLost = errors.New("connection lost while committing")

// lossyDB is a pool that can lose the reply to a commit that did happen, and be
// unreachable for transactions afterwards. It holds the first transaction back
// until released, so the events emitted meanwhile are all waiting together.
type lossyDB struct {
	*pgxpool.Pool

	started chan struct{}
	release chan struct{}
	first   sync.Once

	commits atomic.Int32
	// lose is the number of the commit whose reply is lost.
	lose int32
	// downAfterwards refuses every transaction after the lost reply.
	downAfterwards bool
	down           atomic.Bool
}

func (d *lossyDB) Begin(ctx context.Context) (pgx.Tx, error) {
	d.first.Do(func() {
		close(d.started)
		<-d.release
	})
	if d.down.Load() {
		return nil, errCommitReplyLost
	}
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &lossyTx{Tx: tx, db: d}, nil
}

type lossyTx struct {
	pgx.Tx

	db *lossyDB
}

func (t *lossyTx) Commit(ctx context.Context) error {
	if err := t.Tx.Commit(ctx); err != nil {
		return err
	}
	if t.db.commits.Add(1) != t.db.lose {
		return nil
	}
	t.db.down.Store(t.db.downAfterwards)
	return errCommitReplyLost
}

func TestAuditDrainerUnknownCommitOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-audit-unknown-commit")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	withShortRetries(t)

	const emitted = 6

	// run emits the events to a server whose store loses one commit reply, and
	// returns a healthy store over the same database.
	run := func(t *testing.T, lose int32, down bool) (*store.Queries, string) {
		t.Helper()
		require.NoError(t, db.CleanTables(ctx))
		lossy := &lossyDB{
			Pool: db.Pool, lose: lose, downAfterwards: down,
			started: make(chan struct{}), release: make(chan struct{}),
		}
		key, err := store.DeriveAuditSigningKey("audit-unknown-commit-secret")
		require.NoError(t, err)
		configured := func(q *store.Queries) *store.Queries {
			q.SetSecretEncryptionKey("audit-unknown-encryption-key0000")
			q.SetAuditSigningKey(key)
			return q
		}
		healthy := configured(store.New(db.Pool))
		project := testutil.ID("audit-unknown-commit-project")
		require.NoError(t, healthy.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-unknown-commit", Name: "unknown"}))

		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:  configured(store.New(lossy)),
		})
		requestCtx := context.WithValue(ctx, ctxProjectIDKey, project)
		requestCtx = context.WithValue(requestCtx, ctxActorIDKey, "apikey:unknown")
		requestCtx = context.WithValue(requestCtx, ctxActorTypeKey, "api_key")
		emit := func(subject string) {
			srv.emitAuditEventAsync(requestCtx, domain.AuditActionJobTriggered, "job", subject, map[string]any{"run_id": "r"})
		}
		subjects := auditSubjects(emitted)
		emit(subjects[0])
		<-lossy.started
		for _, subject := range subjects[1:] {
			emit(subject)
		}
		close(lossy.release)
		srv.Close()
		require.GreaterOrEqual(t, lossy.commits.Load(), lose, "the reply was never lost")
		return healthy, project
	}
	count := func(t *testing.T, query string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, db.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	writtenOnce := func(t *testing.T, q *store.Queries, project string, want int) {
		t.Helper()
		assert.Equal(t, want, count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1`, project))
		assert.Equal(t, want, count(t, `SELECT count(DISTINCT subject_id) FROM record_entries WHERE project_id = $1`, project))
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		result, err := record.New(q).Verify(ctx, scope, false)
		require.NoError(t, err)
		assert.True(t, result.Valid, result.Error)
	}

	for _, tt := range []struct {
		name string
		lose int32
	}{
		{name: "a single event is written once", lose: 1},
		{name: "a batch is written once", lose: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q, project := run(t, tt.lose, false)
			writtenOnce(t, q, project, emitted)
			assert.Zero(t, count(t, `SELECT count(*) FROM audit_events_deadletter`))
		})
	}

	t.Run("a deadlettered event that was written is not written again", func(t *testing.T) {
		// The reply to the first commit is lost and the database cannot be
		// reached for transactions after it, so every event is deadlettered,
		// the one that was written included.
		q, project := run(t, 1, true)
		require.Equal(t, emitted, count(t, `SELECT count(*) FROM audit_events_deadletter`))
		writtenOnce(t, q, project, 1)

		_, ids, err := q.ListAuditEventsDeadletter(ctx, emitted)
		require.NoError(t, err)
		for _, id := range ids {
			replayed, ok, err := q.ReplayAuditEventDeadletter(ctx, id, project, uuid.Must(uuid.NewV7()).String())
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, 1, count(t, `SELECT count(*) FROM record_entries WHERE id = $1`, replayed.ID),
				"the replay names the entry that holds the event")
		}
		writtenOnce(t, q, project, emitted)
		assert.Zero(t, count(t, `SELECT count(*) FROM audit_events_deadletter`))
	})
}
