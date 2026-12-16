//go:build integration

package workflows_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// stepResults is a database with one project whose workflow runs save step results through the Saver, as a call
// does. Each run is recorded against specs/workflowcall: its claim, then the save of its first step.
type stepResults struct {
	pool    *pgxpool.Pool
	q       *store.Queries
	project string
	saver   *workflows.Saver
}

func newStepResults(t *testing.T) *stepResults {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "workflows-step-results")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	q := store.New(db.Pool)
	project := uuid.NewString()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-step-results", Name: "step results"}))
	return &stepResults{pool: db.Pool, q: q, project: project, saver: workflows.NewSaver(q)}
}

// claimed writes a workflow run that claim 1 of attempt 1 holds, and records it as the model's Claim. It stands
// for the claim of the queue, which internal/queue tests.
func (s *stepResults) claimed(t *testing.T, rec *wftrace.Recorder) workflows.Caller {
	t.Helper()
	run := uuid.Must(uuid.NewV7()).String()
	_, err := s.pool.Exec(t.Context(), `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, queued_at, started_at, attempt, ready_generation)
			VALUES ($1, $2, 'workflow', $3, 'running', statement_timestamp(), now(), 1, 1)
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 1, now(), interval '1 minute')`, run, s.project, uuid.NewString())
	require.NoError(t, err)
	require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running"), wftrace.Set("claim", 1), wftrace.Set("open", true)))
	return workflows.Caller{RunID: run, ProjectID: s.project, Attempt: 1, Claim: 1}
}

// save saves one completed run step with the result given.
func (s *stepResults) save(t *testing.T, caller workflows.Caller, name string, result json.RawMessage) (*workflows.SaveReply, error) {
	t.Helper()
	return s.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{{
		Name: name, Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 1, Result: result,
	}}})
}

// storedResult is the row of a step as the journal table holds it.
type storedResult struct {
	text   string
	bytes  int
	hasRef bool
	rows   int
}

func (s *stepResults) stored(t *testing.T, run string) storedResult {
	t.Helper()
	var out storedResult
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		SELECT count(*), COALESCE(max(result::text), ''), COALESCE(max(octet_length(result::text)), 0),
			COALESCE(bool_or(result_ref IS NOT NULL), false)
		FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&out.rows, &out.text, &out.bytes, &out.hasRef))
	return out
}

// resultTrace starts a recording of a run for specs/workflowcall, in the state the model starts in.
func resultTrace(t *testing.T) *wftrace.Recorder {
	t.Helper()
	rec := wftrace.New(wftrace.Vars{})
	require.NoError(t, rec.See(wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("open", false),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none")))
	return rec
}

func conformCall(t *testing.T, rec *wftrace.Recorder) {
	t.Helper()
	tracelog.Conform(t, rec.Log(), tracelog.Model{
		Spec: filepath.Join("..", "..", "specs", "workflowcall", "WorkflowCall.tla"), Hidden: 3,
	})
}

// digest names a large value in a failure message by its size and SHA-256, not by its text.
func digest(value []byte) string {
	sum := sha256.Sum256(value)
	return fmt.Sprintf("%d bytes, sha256 %x", len(value), sum)
}

// jsonString is a JSON string of exactly size bytes, quotes included.
func jsonString(size int) json.RawMessage {
	return json.RawMessage(`"` + strings.Repeat("a", size-2) + `"`)
}

func TestConform_WFL046_WFL047_StepResultsUpTo256KBAreStoredInline(t *testing.T) {
	s := newStepResults(t)

	for _, tc := range []struct {
		name string
		size int
	}{
		{"WFL-046 a result of 1 KB is stored inline as jsonb with no reference", 1 << 10},
		{"WFL-047 a result of exactly 256 KB is stored inline in Postgres", workflows.MaxInlineResult},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, 256*1024, workflows.MaxInlineResult, "256 KB is 262,144 bytes (DOM-Q10)")
			rec := resultTrace(t)
			caller := s.claimed(t, rec)
			result := jsonString(tc.size)
			require.Len(t, result, tc.size)

			reply, err := s.save(t, caller, "charge", result)
			require.NoError(t, err)
			require.Len(t, reply.Saved, 1)
			assert.True(t, reply.Saved[0].Fresh)
			assert.Equal(t, workflows.StepCompleted, reply.Saved[0].State)
			assert.Nil(t, reply.Saved[0].ResultRef, "the reply names no reference")
			require.NoError(t, rec.Record("Save", []any{1}, wftrace.Step("1", 1)))

			row := s.stored(t, caller.RunID)
			assert.Equal(t, 1, row.rows)
			assert.Equal(t, digest(result), digest([]byte(row.text)), "the jsonb column holds the value")
			assert.Equal(t, tc.size, row.bytes)
			assert.False(t, row.hasRef, "no result_ref")

			page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
			require.NoError(t, err)
			require.Len(t, page.Steps, 1)
			assert.Equal(t, digest(result), digest(page.Steps[0].Result), "a replay reads the value inline")
			assert.Nil(t, page.Steps[0].ResultRef)
			require.NoError(t, rec.See())
			conformCall(t, rec)
		})
	}

	t.Run("WFL-047 one byte past 256 KB is refused too_large and saves nothing", func(t *testing.T) {
		rec := resultTrace(t)
		caller := s.claimed(t, rec)
		_, err := s.save(t, caller, "charge", jsonString(workflows.MaxInlineResult+1))
		refusal, ok := errors.AsType[*workflows.ProtocolError](err)
		require.True(t, ok, "a refusal: %v", err)
		assert.Equal(t, workflows.CodeTooLarge, refusal.Code)
		assert.Equal(t, "steps[0].result", refusal.Field)
		assert.Equal(t, 0, s.stored(t, caller.RunID).rows, "the refused save wrote no row")
		require.NoError(t, rec.See())
		conformCall(t, rec)
	})
}
