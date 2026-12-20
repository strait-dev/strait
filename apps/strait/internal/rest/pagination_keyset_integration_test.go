//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

const keysetPageSize = 3

type keysetHarness struct {
	srv       *Server
	st        *store.Queries
	db        *testutil.TestDB
	projectID string
}

func newKeysetHarness(t *testing.T) *keysetHarness {
	t.Helper()
	db := getRunsFilterTestDB(t)
	cleanRunsFilterTables(t, context.Background())
	st := store.New(db.Pool)
	st.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	signingKey, err := store.DeriveAuditSigningKey("keyset-pagination-secret")
	require.NoError(t, err)
	st.SetAuditSigningKey(signingKey)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue:  &mockQueue{},
	})
	closeOnCleanup(t, srv)
	return &keysetHarness{srv: srv, st: st, db: db, projectID: testutil.ID("project-keyset-" + uuid.Must(uuid.NewV7()).String())}
}

// walk reads every page of a list and returns the ids in the order the pages gave them.
func (h *keysetHarness) walk(t *testing.T, path string) []string {
	t.Helper()
	return h.walkWhile(t, path, nil)
}

// walkWhile is walk with something that happens after each page that is not the last.
func (h *keysetHarness) walkWhile(t *testing.T, path string, between func()) []string {
	t.Helper()
	var ids []string
	cursor := ""
	for page := 0; ; page++ {
		require.Less(t, page, 50, "the pages of %s never end", path)

		query := url.Values{"limit": {strconv.Itoa(keysetPageSize)}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path+lo.Ternary(strings.Contains(path, "?"), "&", "?")+query.Encode(), nil)
		r.Header.Set("X-Internal-Secret", "test-secret-value")
		r.Header.Set("X-Project-Id", h.projectID)
		w := httptest.NewRecorder()
		publicidtest.Customer(h.srv).ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code, "GET %s: %s", path, w.Body.String())

		var body struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
			NextCursor *string `json:"next_cursor"`
			HasMore    bool    `json:"has_more"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		for _, item := range body.Data {
			ids = append(ids, item.ID)
		}
		if !body.HasMore {
			return ids
		}
		require.NotNil(t, body.NextCursor)
		cursor = *body.NextCursor
		if between != nil {
			between()
		}
	}
}

// shareCreatedAt gives every row of a table that matches the filter one timestamp, which is what a
// batch insert inside one transaction produces.
func (h *keysetHarness) shareCreatedAt(t *testing.T, table, column, filter string, arg any) {
	t.Helper()
	_, err := h.db.Pool.Exec(context.Background(),
		`UPDATE `+table+` SET `+column+` = $2 WHERE `+filter+` = $1`, arg, time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond))
	require.NoError(t, err)
}

func (h *keysetHarness) runs(t *testing.T, job *domain.Job, n int, mutate func(*domain.JobRun)) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for range n {
		run := &domain.JobRun{
			ID:            uuid.Must(uuid.NewV7()).String(),
			JobID:         job.ID,
			ProjectID:     job.ProjectID,
			Status:        domain.RunStateQueued,
			Attempt:       1,
			TriggeredBy:   domain.TriggerManual,
			ExecutionMode: domain.ExecutionModeHTTP,
		}
		if mutate != nil {
			mutate(run)
		}
		require.NoError(t, h.st.CreateRun(context.Background(), run))
		ids = append(ids, run.ID)
	}
	return ids
}

// assertWalkedOnce checks that the pages held every id exactly once.
func assertWalkedOnce(t *testing.T, want, got []string) {
	t.Helper()
	seen := make(map[string]int, len(got))
	for _, id := range got {
		seen[id]++
	}
	for _, id := range want {
		assert.Equal(t, 1, seen[id], "row %s appeared %d times across the pages", id, seen[id])
	}
	assert.Len(t, got, len(want))
}

func TestListPagination_RowsThatShareATimestamp(t *testing.T) {
	ctx := context.Background()
	const rows = 2*keysetPageSize + 1

	t.Run("REST-125 runs that share one created_at are each listed once", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		want := h.runs(t, job, rows, nil)
		h.shareCreatedAt(t, "runs", "created_at", "project_id", h.projectID)

		assertWalkedOnce(t, want, h.walk(t, "/v2/runs"))
	})

	t.Run("REST-125 dead letter runs that share one created_at are each listed once", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		want := h.runs(t, job, rows, func(run *domain.JobRun) {
			run.Status = domain.RunStateDeadLetter
			run.FailureReason = domain.FailureReasonJobError
		})
		h.shareCreatedAt(t, "runs", "created_at", "project_id", h.projectID)

		assertWalkedOnce(t, want, h.walk(t, "/v2/dead-letters"))
	})

	t.Run("REST-125 child runs are listed newest first, each once, past the first page", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		parent := h.runs(t, job, 1, nil)[0]
		want := h.runs(t, job, rows, func(run *domain.JobRun) { run.ParentRunID = parent })
		h.shareCreatedAt(t, "runs", "created_at", "parent_run_id", parent)

		assertWalkedOnce(t, want, h.walk(t, "/v2/runs?parent_run_id="+parent))
	})

	t.Run("REST-125 run events that share one created_at are each listed once, oldest first", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		run := h.runs(t, job, 1, nil)[0]
		// The insert of a run writes no timeline row, so these are the run's only events.
		want := make([]string, 0, rows)
		for range rows {
			event := &domain.RunEvent{RunID: run, Type: domain.EventLog, Level: "info", Message: "line"}
			require.NoError(t, h.st.InsertEvent(ctx, event))
			want = append(want, event.ID)
		}
		h.shareCreatedAt(t, "run_events", "created_at", "run_id", run)

		assertWalkedOnce(t, want, h.walk(t, "/v2/runs/"+run+"/events"))
	})

	t.Run("REST-125 jobs that share one created_at are each listed once", func(t *testing.T) {
		h := newKeysetHarness(t)
		want := make([]string, 0, rows)
		for range rows {
			want = append(want, createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP).ID)
		}
		h.shareCreatedAt(t, "jobs", "created_at", "project_id", h.projectID)

		assertWalkedOnce(t, want, h.walk(t, "/v2/jobs"))
	})

	t.Run("REST-125 a continuation chain is listed once past the first page", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		want := h.runs(t, job, 1, nil)
		for depth := 1; depth < rows; depth++ {
			want = append(want, h.runs(t, job, 1, func(run *domain.JobRun) {
				run.ContinuationOf = want[depth-1]
				run.LineageDepth = depth
			})...)
		}

		assert.Equal(t, want, h.walk(t, "/v2/runs/"+want[0]+"/lineage"))
	})

	t.Run("REST-125 checkpoints are listed newest sequence first, each once", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		run := h.runs(t, job, 1, nil)[0]
		want := make([]string, 0, rows)
		for range rows {
			checkpoint := &domain.RunCheckpoint{ID: uuid.Must(uuid.NewV7()).String(), RunID: run, Source: "sdk", State: json.RawMessage(`{}`)}
			require.NoError(t, h.st.CreateRunCheckpoint(ctx, checkpoint))
			want = append(want, checkpoint.ID)
		}
		h.shareCreatedAt(t, "run_checkpoints", "created_at", "run_id", run)

		got := h.walk(t, "/v2/runs/"+run+"/checkpoints")
		slices.Reverse(got)
		assert.Equal(t, want, got)
	})

	t.Run("REST-125 outputs are listed by key, each once", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		run := h.runs(t, job, 1, nil)[0]
		want := make([]string, rows)
		// Written in reverse key order, so the order of creation is not the order of the list.
		for i := rows - 1; i >= 0; i-- {
			output := &domain.RunOutput{ID: uuid.Must(uuid.NewV7()).String(), RunID: run, OutputKey: "k" + strconv.Itoa(i), Value: json.RawMessage(`1`)}
			require.NoError(t, h.st.UpsertRunOutput(ctx, output))
			want[i] = output.ID
		}

		assert.Equal(t, want, h.walk(t, "/v2/runs/"+run+"/outputs"))
	})

	t.Run("REST-125 job versions that share one created_at are each listed once", func(t *testing.T) {
		h := newKeysetHarness(t)
		job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
		for i := range rows - 1 {
			job.Description = "revision " + strconv.Itoa(i)
			require.NoError(t, h.st.UpdateJob(ctx, testutil.AccessProjectScope(h.projectID), job))
		}
		h.shareCreatedAt(t, "job_versions", "created_at", "job_id", job.ID)
		var total int
		require.NoError(t, h.db.Pool.QueryRow(ctx, `SELECT count(*) FROM job_versions WHERE job_id = $1`, job.ID).Scan(&total))

		got := h.walk(t, "/v2/jobs/"+job.ID+"/versions")
		assert.Len(t, got, total)
		assert.Len(t, slices.Compact(slices.Sorted(slices.Values(got))), total, "no version is listed twice")
		assert.GreaterOrEqual(t, total, rows)
	})

	t.Run("REST-125 audit events that share one created_at are each listed once", func(t *testing.T) {
		h := newKeysetHarness(t)
		// One append spaces its entries a microsecond apart, but two appends at the same
		// instant do not know of each other. A frozen clock makes every append such a pair.
		at := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		h.st.SetRecordClock(func() time.Time { return at })
		for range rows {
			require.NoError(t, h.st.AppendAuditEvents(ctx, &domain.AuditEvent{
				ProjectID: h.projectID, ActorID: "user:keyset", ActorType: "user",
				Action: domain.AuditActionJobCreated, ResourceType: "job", ResourceID: uuid.Must(uuid.NewV7()).String(),
			}))
		}
		var distinct int
		require.NoError(t, h.db.Pool.QueryRow(ctx,
			`SELECT count(DISTINCT created_at) FROM record_entries WHERE project_id = $1::uuid`, h.projectID).Scan(&distinct))
		require.Equal(t, 1, distinct)

		var want []string
		result, err := h.db.Pool.Query(ctx, `SELECT id::text FROM record_entries WHERE project_id = $1::uuid`, h.projectID)
		require.NoError(t, err)
		defer result.Close()
		for result.Next() {
			var id string
			require.NoError(t, result.Scan(&id))
			want = append(want, id)
		}
		require.NoError(t, result.Err())
		require.Len(t, want, rows)

		assertWalkedOnce(t, want, h.walk(t, "/v2/audit-events"))
	})
}

// A row that comes while the pages are walked is newer than the page the caller is on, so it moves none of the others.
func TestREST125_RowsInsertedWhileThePagesAreWalked(t *testing.T) {
	ctx := context.Background()
	const rows = 3*keysetPageSize + 1
	h := newKeysetHarness(t)
	job := createRunsFilterJob(t, ctx, h.st, h.projectID, domain.ExecutionModeHTTP)
	want := h.runs(t, job, rows, nil)
	slices.Reverse(want)

	got := h.walkWhile(t, "/v2/runs", func() { h.runs(t, job, 2, nil) })

	assert.Equal(t, want, got)
}
