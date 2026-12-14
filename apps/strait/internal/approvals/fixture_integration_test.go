//go:build integration || crash

package approvals_test

import (
	"context"
	"errors"
	"log"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

var approvalsDB *testutil.TestDB

var errStuck = errors.New("the run cannot go on")

func TestMain(m *testing.M) {
	if url := os.Getenv(crashChildEnv); url != "" {
		runCrashChild(url)
		return
	}
	ctx := context.Background()
	var err error
	if approvalsDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "approvals"); err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	if err := prepareDatabase(ctx, approvalsDB.Pool); err != nil {
		log.Fatalf("prepare test db: %v", err)
	}
	code := m.Run()
	approvalsDB.Cleanup(ctx)
	os.Exit(code)
}

// prepareDatabase adds the table that stands for the runs of the module that
// owns them, and makes a statement with no tenant scope fail.
func prepareDatabase(ctx context.Context, db *pgxpool.Pool) error {
	if _, err := db.Exec(ctx, `
		CREATE TABLE approval_test_runs (id uuid PRIMARY KEY, project_id uuid NOT NULL, ended boolean NOT NULL DEFAULT false,
			wakes int NOT NULL DEFAULT 0, outcome text);
		GRANT ALL ON approval_test_runs TO strait_app`); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, `SELECT strait_grant_app_role('strait_app')`); err != nil {
		return err
	}
	return testutil.TripUnscopedAccess(ctx, db)
}

// appPool is a pool of the role the server runs as: row level security applies.
func appPool(ctx context.Context, url string, tracer pgx.QueryTracer) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 12
	cfg.ConnConfig.Tracer = tracer
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// testRuns is the owner of the runs: each run is a row it locks, and a wake adds
// one to the row.
type testRuns struct {
	q *store.Queries
	// lock, when set, runs before the runs are locked.
	lock func()
	// wake, when set, runs before the wake is written.
	wake func() error
	// failWakeOf is a run that cannot be woken.
	failWakeOf string
	// commit, when set, runs after everything else and before the commit.
	commit func() error
}

func (r testRuns) InTx(ctx context.Context, fn func(context.Context, approvals.Tx) error) error {
	return r.q.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		tx, _ := store.TxFromContext(ctx)
		if err := fn(ctx, testTx{runs: r, q: q, tx: tx}); err != nil {
			return err
		}
		if r.commit != nil {
			return r.commit()
		}
		return nil
	})
}

type testTx struct {
	runs testRuns
	q    *store.Queries
	tx   pgx.Tx
}

func (t testTx) Queries() *store.Queries { return t.q }

func (t testTx) LockRuns(ctx context.Context, runs []approvals.Run) ([]approvals.Run, error) {
	if t.runs.lock != nil {
		t.runs.lock()
	}
	ids := make([]string, len(runs))
	for i, run := range runs {
		ids[i] = run.RunID
	}
	rows, err := t.tx.Query(ctx, `SELECT project_id::text, id::text, ended FROM approval_test_runs
		WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return nil, err
	}
	var open []approvals.Run
	var run approvals.Run
	var ended bool
	_, err = pgx.ForEachRow(rows, []any{&run.ProjectID, &run.RunID, &ended}, func() error {
		if !ended {
			open = append(open, run)
		}
		return nil
	})
	return open, err
}

func (t testTx) Wake(ctx context.Context, outcomes []approvals.Outcome) error {
	if t.runs.wake != nil {
		if err := t.runs.wake(); err != nil {
			return err
		}
	}
	for _, outcome := range outcomes {
		if outcome.Approval.RunID == t.runs.failWakeOf {
			return errStuck
		}
		if _, err := t.tx.Exec(ctx, `UPDATE approval_test_runs SET wakes = wakes + 1, outcome = $2 WHERE id = $1`,
			outcome.Approval.RunID, outcome.Approval.State); err != nil {
			return err
		}
	}
	return nil
}

// testMembers are the people of every test project and what each may do.
var testMembers = map[string]string{
	"ana":    domain.ScopePipelinesWrite,
	"bo":     domain.ScopePipelinesWrite,
	"cy":     domain.ScopePipelinesWrite,
	"root":   domain.ScopeAll,
	"viewer": "runs:read",
}

// join gives the person a role of their own with the permission.
func (w *world) join(t *testing.T, person, permission string) (roleID string) {
	t.Helper()
	roleID = newID()
	execSQL(t, `INSERT INTO project_roles (id, project_id, name, permissions) VALUES ($1::uuid, $2, $1::uuid::text, ARRAY[$3::text])`, roleID, w.project, permission)
	execSQL(t, `INSERT INTO project_member_roles (project_id, user_id, role_id) VALUES ($1, $2, $3)
		ON CONFLICT (project_id, user_id) DO UPDATE SET role_id = EXCLUDED.role_id`, w.project, person, roleID)
	return roleID
}

func newService(q *store.Queries, runs approvals.Runs, channels ...approvals.Channel) (*approvals.Service, error) {
	if len(channels) == 0 {
		channels = []approvals.Channel{approvals.Dashboard{}, approvals.Notifications{}}
	}
	return approvals.New(approvals.Config{
		Permission: domain.ScopePipelinesWrite, Reads: q, Runs: runs, Channels: channels,
	})
}

func newQueries(pool *pgxpool.Pool) (*store.Queries, error) {
	key, err := store.DeriveAuditSigningKey("approvals-test-secret")
	if err != nil {
		return nil, err
	}
	q := store.New(store.NewScopedPool(pool, pool, false))
	q.SetAuditSigningKey(key)
	return q, nil
}

// world is one project of its own.
type world struct {
	project string
	scope   store.ProjectScope
	q       *store.Queries
	runs    testRuns
	s       *approvals.Service
}

func newWorld(t *testing.T) *world {
	t.Helper()
	return newTracedWorld(t, nil)
}

func newTracedWorld(t *testing.T, tracer pgx.QueryTracer) *world {
	t.Helper()
	pool, err := appPool(t.Context(), approvalsDB.ConnStr, tracer)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	q, err := newQueries(pool)
	require.NoError(t, err)
	w := &world{project: newID(), q: q, runs: testRuns{q: q}}
	w.scope, err = store.NewProjectScope(w.project)
	require.NoError(t, err)
	w.s, err = newService(q, w.runs)
	require.NoError(t, err)
	for person, permission := range testMembers {
		w.join(t, person, permission)
	}
	return w
}

// onRuns makes the service work on runs.
func (w *world) onRuns(t *testing.T, runs testRuns) {
	t.Helper()
	var err error
	w.runs = runs
	w.s, err = newService(w.q, runs)
	require.NoError(t, err)
}

func newID() string { return uuid.Must(uuid.NewV7()).String() }

func (w *world) ctx(t *testing.T) context.Context {
	t.Helper()
	return store.ProjectScopedContext(t.Context(), w.project)
}

func (w *world) user(id string) access.Actor {
	return access.Actor{Kind: access.KindUser, ID: id, ProjectID: w.project}
}

func (w *world) run(t *testing.T) string {
	t.Helper()
	id := newID()
	execSQL(t, `INSERT INTO approval_test_runs (id, project_id) VALUES ($1, $2)`, id, w.project)
	return id
}

func (w *world) route(t *testing.T, change func(*approvals.Route)) *approvals.Route {
	t.Helper()
	r := approvals.Route{Name: "critical", RiskTier: "critical", Approvers: []string{"ana", "bo"}, Timeout: time.Hour}
	if change != nil {
		change(&r)
	}
	saved, err := approvals.SaveRoute(w.ctx(t), w.q, w.scope, r)
	require.NoError(t, err)
	return saved
}

// action asks for the approval of a critical held action.
func (w *world) action(t *testing.T) *approvals.Approval {
	t.Helper()
	a, err := w.requestAction(t.Context(), approvals.ActionRequest{
		ActionID: newID(), RunID: w.run(t), Subject: approvals.Subject{RiskTier: "critical"},
		RequestedBy: "asker", Summary: "Send $12,400 to Acme",
	})
	require.NoError(t, err)
	return a
}

func (w *world) requestAction(ctx context.Context, r approvals.ActionRequest) (a *approvals.Approval, err error) {
	err = w.runs.InTx(store.ProjectScopedContext(ctx, w.project), func(ctx context.Context, tx approvals.Tx) error {
		a, err = w.s.RequestAction(ctx, tx.Queries(), w.scope, r)
		return err
	})
	return a, err
}

func (w *world) step(t *testing.T, change func(*approvals.StepRequest)) *approvals.Approval {
	t.Helper()
	r := approvals.StepRequest{StepRunID: newID(), RunID: w.run(t)}
	if change != nil {
		change(&r)
	}
	var a *approvals.Approval
	require.NoError(t, w.runs.InTx(w.ctx(t), func(ctx context.Context, tx approvals.Tx) error {
		asked, entry, err := w.s.RequestStep(ctx, tx.Queries(), w.scope, r)
		a = asked
		return appended(ctx, tx, err, entry)
	}))
	return a
}

// appended appends Record entries last in the transaction, as the owner of the runs does.
func appended(ctx context.Context, tx approvals.Tx, err error, entries ...*domain.AuditEvent) error {
	entries = slices.DeleteFunc(entries, func(e *domain.AuditEvent) bool { return e == nil })
	if err != nil || len(entries) == 0 {
		return err
	}
	return tx.Queries().AppendAuditEvents(ctx, entries...)
}

// inbox is what waits for the person's answer.
func (w *world) inbox(t *testing.T, person string, limit int, before string) ([]approvals.Approval, error) {
	t.Helper()
	views, err := w.s.List(t.Context(), w.scope, w.user(person), approvals.Filter{Waiting: true, Limit: limit, Before: before})
	var waiting []approvals.Approval
	for i := range views {
		assert.True(t, views[i].CanReject)
		waiting = append(waiting, views[i].Approval)
	}
	return waiting, err
}

func approve(a *approvals.Approval) approvals.Answer {
	return approvals.Answer{ApprovalID: a.ID, Verdict: approvals.VerdictApprove, ReasonCode: approvals.ReasonAsRequested}
}

func reject(a *approvals.Approval) approvals.Answer {
	return approvals.Answer{ApprovalID: a.ID, Verdict: approvals.VerdictReject, ReasonCode: approvals.ReasonTooRisky}
}

// fire does what the timer driver does with the timers of the approvals: it takes
// the ones that are due and applies them, in one transaction.
func (w *world) fire(ctx context.Context, ids ...string) error {
	var named []store.Timer
	for _, id := range ids {
		named = append(named, store.Timer{Kind: store.TimerApprovalExpiry, SubjectID: id},
			store.Timer{Kind: store.TimerApprovalEscalation, SubjectID: id})
	}
	return w.runs.InTx(store.PlatformContext(ctx, store.PlatformPipeline), func(ctx context.Context, tx approvals.Tx) error {
		taken, err := tx.Queries().TakeTimers(ctx, named)
		if err != nil {
			return err
		}
		return w.s.FireTimers(ctx, tx, taken)
	})
}

// endRun ends the run the way its owner does: the row first, then its approvals.
func (w *world) endRun(ctx context.Context, runID string) error {
	return w.runs.InTx(store.ProjectScopedContext(ctx, w.project), func(ctx context.Context, tx approvals.Tx) error {
		open, err := tx.LockRuns(ctx, []approvals.Run{{ProjectID: w.project, RunID: runID}})
		if err != nil || len(open) == 0 {
			return err
		}
		owned, _ := store.TxFromContext(ctx)
		if _, err := owned.Exec(ctx, `UPDATE approval_test_runs SET ended = true WHERE id = $1`, runID); err != nil {
			return err
		}
		entries, err := w.s.CancelRuns(ctx, tx.Queries(), w.scope, []string{runID})
		return appended(ctx, tx, err, entries...)
	})
}

// elapse moves the times of the approval and its timers back, as if d had passed.
func elapse(t *testing.T, approvalID string, d time.Duration) {
	t.Helper()
	execSQL(t, `UPDATE approvals SET expires_at = expires_at - $2::interval, escalate_at = escalate_at - $2::interval,
		escalated_at = escalated_at - $2::interval WHERE id = $1`, approvalID, d)
	execSQL(t, `UPDATE timers SET fire_at = fire_at - $2::interval WHERE subject_id = $1`, approvalID, d)
}

// channel adds an enabled notification channel to the project.
func (w *world) channel(t *testing.T, environmentID string) string {
	t.Helper()
	id := newID()
	execSQL(t, `INSERT INTO notification_channels (id, project_id, environment_id, channel_type, name, config)
		VALUES ($1::uuid, $2, NULLIF($3, '')::uuid, 'slack', $1::uuid::text, '\x00')`, id, w.project, environmentID)
	return id
}

func (w *world) environment(t *testing.T) string {
	t.Helper()
	id := newID()
	execSQL(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1::uuid, $2, $1::uuid::text, $1::uuid::text)`, id, w.project)
	return id
}

func execSQL(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := approvalsDB.Pool.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

func scan[T any](t *testing.T, sql string, args ...any) T {
	t.Helper()
	var v T
	require.NoError(t, approvalsDB.Pool.QueryRow(t.Context(), sql, args...).Scan(&v))
	return v
}

func list(t *testing.T, sql string, args ...any) []string {
	t.Helper()
	rows, err := approvalsDB.Pool.Query(t.Context(), sql, args...)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return got
}

func state(t *testing.T, a *approvals.Approval) string {
	t.Helper()
	return scan[string](t, `SELECT state FROM approvals WHERE id = $1`, a.ID)
}

func wakes(t *testing.T, a *approvals.Approval) int {
	t.Helper()
	return scan[int](t, `SELECT wakes FROM approval_test_runs WHERE id = $1`, a.RunID)
}

// recorded are the Record actions about the approval, in order.
func recorded(t *testing.T, a *approvals.Approval) []string {
	t.Helper()
	return list(t, `SELECT action FROM record_entries WHERE subject_id = $1 ORDER BY seq`, a.ID)
}

// announced are the topics of the approval's events, in order.
func announced(t *testing.T, a *approvals.Approval) []string {
	t.Helper()
	return list(t, `SELECT topic FROM event_outbox WHERE aggregate_id = $1 ORDER BY id`, a.ID)
}

func noticed(t *testing.T, a *approvals.Approval) []string {
	t.Helper()
	return list(t, `SELECT event_type FROM notification_deliveries WHERE payload->>'approval_id' = $1 ORDER BY created_at, id`, a.ID)
}

func decisions(t *testing.T, a *approvals.Approval) int {
	t.Helper()
	return scan[int](t, `SELECT count(*) FROM approval_decisions WHERE approval_id = $1`, a.ID)
}
