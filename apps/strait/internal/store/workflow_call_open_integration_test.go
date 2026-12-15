//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// callOpenFixture is a project with an HTTP workflow, its endpoint and one running run of it with a journal.
type callOpenFixture struct {
	project, endpoint, version, run string
	scope                           store.ProjectScope
}

func newCallOpenFixture(tb testing.TB, ctx context.Context, q *store.Queries, url string, steps int) callOpenFixture {
	tb.Helper()
	f := callOpenFixture{project: newID(), run: newID()}
	var err error
	f.scope, err = store.NewProjectScope(f.project)
	require.NoError(tb, err)
	hash := sha256.Sum256([]byte(url))
	reg, err := q.RegisterWorkflows(ctx, f.scope, &store.WorkflowRegistration{
		CodeVersion: "v1", Protocol: domain.WorkflowProtocolVersion, URL: url,
		SigningSecret: crypto.NewSecretString("a-signing-secret-of-at-least-32-bytes-" + f.project),
		Workflows:     []store.RegisteredDefinition{{Slug: "orders", Definition: domain.WorkflowDefinition{Name: "orders", MaxAttempts: 3}, Hash: hash}},
	})
	require.NoError(tb, err)
	f.endpoint, f.version = reg.EndpointID, reg.Workflows[0].VersionID
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload,
			priority, tags, attempt, max_attempts, ready_generation)
		VALUES ($1, $2, 'workflow', 'running', 'http', $3, $4, '{"order": 7}', 3, '{}', 1, 3, 1)`,
		f.run, f.project, reg.Workflows[0].WorkflowID, f.version)
	require.NoError(tb, err)
	_, err = testDB.Pool.Exec(ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, 1, interval '30 seconds', now())`, f.run, f.project)
	require.NoError(tb, err)
	for i := range steps {
		insertCallOpenStep(tb, ctx, f.run, f.project, fmt.Sprintf("step-%d", i))
	}
	return f
}

func insertCallOpenStep(tb testing.TB, ctx context.Context, runID, projectID, name string) {
	tb.Helper()
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state,
			result, result_size)
		VALUES ($1, $2, $3, 0, 1, '', $4, 'run', 'completed', '{"ok": true}', 12)`,
		runID, uuid.Must(uuid.NewV7()), projectID, name)
	require.NoError(tb, err)
}

// openApart is the open of a call as three reads, the way the engine made it before OpenWorkflowCall.
func openApart(ctx context.Context, q *store.Queries, runID string, maxBytes int) (*store.WorkflowCallOpen, error) {
	run, err := q.GetWorkflowCallRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	open := &store.WorkflowCallOpen{Run: run}
	open.Journal, open.JournalErr = q.ReadWorkflowJournal(ctx, scope, runID, uuid.Nil, maxBytes)
	open.Endpoint, open.EndpointErr = q.OpenWorkflowEndpoint(ctx, scope, run.EndpointID)
	return open, nil
}

// The open of a call reads in one round trip what the three reads apart read: the run, the endpoint and its
// secrets, and the first page of the journal, cut at the same bytes.
func TestOpenWorkflowCallReadsWhatTheReadsApartRead(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey("workflow-test-encryption-key-of-32-bytes")
	f := newCallOpenFixture(t, ctx, q, "https://a.example.com/strait", 5)

	for _, maxBytes := range []int{1 << 20, 20} {
		got, err := q.OpenWorkflowCall(ctx, f.run, maxBytes)
		require.NoError(t, err)
		want, err := openApart(ctx, q, f.run, maxBytes)
		require.NoError(t, err)
		assert.Equal(t, want.Run, got.Run)
		require.NoError(t, got.EndpointErr)
		assert.Equal(t, "https://a.example.com/strait", got.Endpoint.URL)
		assert.Equal(t, want.Endpoint.Current.Reveal(), got.Endpoint.Current.Reveal())
		require.NoError(t, got.JournalErr)
		assert.Equal(t, want.Journal, got.Journal, "journal page cut at %d bytes", maxBytes)
	}
	page, err := q.OpenWorkflowCall(ctx, f.run, 20)
	require.NoError(t, err)
	assert.Len(t, page.Journal.Rows, 2, "a page passes its byte limit by its last row")
	assert.Equal(t, 5, page.Journal.Total)
	assert.NotNil(t, page.Journal.Next)

	_, err = q.OpenWorkflowCall(ctx, newID(), 1<<20)
	assert.ErrorIs(t, err, store.ErrRunNotFound)
}

// The open of a call reads across projects, so each of its statements matches its rows on the project of the
// run: a journal row of another project under the run's id, and an endpoint of another project named by the
// run's version, are never read.
func TestOpenWorkflowCallReadsOnlyTheProjectOfTheRun(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey("workflow-test-encryption-key-of-32-bytes")
	mine := newCallOpenFixture(t, ctx, q, "https://mine.example.com/strait", 2)
	other := newCallOpenFixture(t, ctx, q, "https://other.example.com/strait", 1)

	// A row of the other project under the id of this run: no constraint forbids it, so the read must.
	insertCallOpenStep(t, ctx, mine.run, other.project, "foreign")
	open, err := q.OpenWorkflowCall(ctx, mine.run, 1<<20)
	require.NoError(t, err)
	require.NoError(t, open.JournalErr)
	assert.Equal(t, 2, open.Journal.Total, "only the rows of the run's own project")
	for _, row := range open.Journal.Rows {
		assert.NotEqual(t, "foreign", row.Name)
	}
	require.NoError(t, open.EndpointErr)
	assert.Equal(t, "https://mine.example.com/strait", open.Endpoint.URL)

	// The version of this run names the endpoint of the other project. A constraint forbids it, so the test
	// turns the constraints off for its update to show the read refuses it on its own.
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE workflow_versions SET endpoint_id = $2 WHERE id = $1`, mine.version, other.endpoint)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	open, err = q.OpenWorkflowCall(ctx, mine.run, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, other.endpoint, open.Run.EndpointID)
	assert.ErrorIs(t, open.EndpointErr, store.ErrWorkflowNotFound, "the endpoint of another project")
	assert.Empty(t, open.Endpoint.URL)
	assert.Empty(t, open.Endpoint.Current.Reveal())
}

// BenchmarkOpenWorkflowCall is what a call reads after its claim and before its request, for a run with a journal
// of 20 steps: three reads apart, as the engine made them, and the one batch of OpenWorkflowCall.
func BenchmarkOpenWorkflowCall(b *testing.B) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	q.SetSecretEncryptionKey("workflow-test-encryption-key-of-32-bytes")
	require.NoError(b, testDB.CleanTables(ctx))
	f := newCallOpenFixture(b, ctx, q, "https://bench.example.com/strait", 20)

	for name, open := range map[string]func(context.Context, *store.Queries, string, int) (*store.WorkflowCallOpen, error){
		"three_reads": openApart,
		"one_batch": func(ctx context.Context, q *store.Queries, runID string, maxBytes int) (*store.WorkflowCallOpen, error) {
			return q.OpenWorkflowCall(ctx, runID, maxBytes)
		},
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got, err := open(ctx, q, f.run, 4<<20)
				if err != nil {
					b.Fatal(err)
				}
				if got.JournalErr != nil || got.EndpointErr != nil || got.Journal.Total != 20 {
					b.Fatalf("open: %v %v %d", got.JournalErr, got.EndpointErr, got.Journal.Total)
				}
			}
		})
	}
}
