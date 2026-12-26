//go:build integration

package rest

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// appendLog is the store of the API server, with what each append of the drainer
// did.
type appendLog struct {
	*store.Queries

	mu      sync.Mutex
	largest int
	failed  []error
}

func (a *appendLog) AppendAuditEvents(ctx context.Context, entries ...*domain.AuditEvent) error {
	err := a.Queries.AppendAuditEvents(ctx, entries...)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.largest = max(a.largest, len(entries))
	if err != nil {
		a.failed = append(a.failed, err)
	}
	return err
}

// The API's audit drainer and the event relay both append to a project's chain.
// Run together they leave one dense chain that verifies, and neither is refused.
func TestAuditDrainerAndRelayShareAChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-audit-contention")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(t, db.CleanTables(ctx))

	queries := store.New(db.Pool)
	queries.SetSecretEncryptionKey("audit-contention-encryption-key0")
	key, err := store.DeriveAuditSigningKey("audit-contention-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)
	project := testutil.ID("audit-contention-project")
	require.NoError(t, queries.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-audit-contention", Name: "contention"}))
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)

	appends := &appendLog{Queries: queries}
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  appends,
	})
	closeServer := sync.OnceFunc(srv.Close)
	t.Cleanup(closeServer)

	var warnings lockedBuffer
	relay, err := events.NewRelay(events.Config{
		Store:     events.NewStore(queries),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		BatchSize: 500,
		Logger:    slog.New(slog.NewTextHandler(&warnings, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	require.NoError(t, err)

	const rounds, runsPerRound, burst = 20, 50, 16
	requestCtx := context.WithValue(ctx, ctxProjectIDKey, project)
	requestCtx = context.WithValue(requestCtx, ctxActorIDKey, "apikey:contention")
	requestCtx = context.WithValue(requestCtx, ctxActorTypeKey, "api_key")

	relayDone := make(chan struct{})
	var emitted int
	var relayErr error
	writers := tasks.New(t)
	writers.Go(func() {
		defer close(relayDone)
		for range rounds {
			batch := make([]events.Event, 0, runsPerRound)
			for range runsPerRound {
				run := uuid.Must(uuid.NewV7()).String()
				batch = append(batch, events.Event{
					ProjectID: project, Topic: "run.created", AggregateType: "run", AggregateID: run,
					Payload: map[string]any{"run_id": run, "project_id": project, "state": "queued", "attempt": 1},
				})
			}
			relayErr = pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error { return events.Publish(ctx, tx, batch...) })
			if relayErr == nil {
				relayErr = relay.Drain(ctx)
			}
			if relayErr != nil {
				return
			}
		}
	})
	writers.Go(func() {
		pace := time.NewTicker(time.Millisecond)
		defer pace.Stop()
		for {
			select {
			case <-relayDone:
				return
			case <-pace.C:
			}
			for range burst {
				srv.emitAuditEventAsync(requestCtx, domain.AuditActionJobTriggered, "job", "job-1", map[string]any{"run_id": "r"})
				emitted++
			}
		}
	})
	writers.Wait()
	require.NoError(t, relayErr)
	closeServer()

	count := func(query string, args ...any) (n int) {
		require.NoError(t, db.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	total := rounds*runsPerRound + emitted
	assert.Equal(t, total, count(`SELECT count(*) FROM record_entries WHERE project_id = $1`, project))
	assert.Equal(t, total, count(`SELECT count(DISTINCT seq) FROM record_entries WHERE project_id = $1`, project))
	assert.Equal(t, total, count(`SELECT max(seq) FROM record_entries WHERE project_id = $1`, project), "no gaps")
	assert.Zero(t, count(`SELECT count(*) FROM audit_events_deadletter`))
	assert.Zero(t, count(`SELECT count(*) FROM event_outbox WHERE topic = 'run.created' AND (attempts > 0 OR published_at IS NULL)`))
	assert.Empty(t, appends.failed, "the drainer never gave up on the head lock")
	assert.Empty(t, warnings.String(), "the relay never fell back or failed an event")

	// Both writers were at the chain at once, and the drainer batched.
	turns := count(`
		SELECT count(*) FROM (
			SELECT actor_type, lag(actor_type) OVER (ORDER BY seq) AS before
			FROM record_entries WHERE project_id = $1) e
		WHERE actor_type <> before`, project)
	assert.Greater(t, turns, rounds/2, "the writers must overlap for this to test anything")
	assert.Greater(t, appends.largest, 1)

	result, err := record.New(queries).Verify(ctx, scope, false)
	require.NoError(t, err)
	assert.True(t, result.Valid, result.Error)
	assert.Equal(t, total, result.EventsChecked)
	t.Logf("relay entries %d, drainer entries %d, largest drainer batch %d, writer turns %d",
		rounds*runsPerRound, emitted, appends.largest, turns)
}
