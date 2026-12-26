//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// Each trigger that stored something leaves one entry in the Record, which names the person who asked, whatever the
// trigger started. A repeat that created nothing leaves none.
func TestREC001_OneEntryPerTriggerOverTheAPI(t *testing.T) {
	ctx := context.Background()
	f := newCreatorAPI(t)
	f.srv.config.MaxBulkTriggerItems = 10
	queries, ok := f.srv.store.(*store.Queries)
	require.True(t, ok)
	queries.SetSecretEncryptionKey("trigger-asked-secret-encryption-key")
	var err error
	f.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: func(context.Context, string) error { return nil }})
	require.NoError(t, err)
	project := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Asked"))).ID
	registered := f.internal(http.MethodPost, "/v2/workflows/register", project, `{"protocol":"`+domain.WorkflowProtocolVersion+`","code_version":"v1",
		"url":"https://shop.example.com/api/strait","signing_secret":"a-signing-secret-of-at-least-32-bytes","workflows":[{"slug":"order"}]}`)
	require.Equal(t, http.StatusOK, registered.Code, registered.Body.String())
	var workflow string
	require.NoError(t, f.db.Pool.QueryRow(ctx, `SELECT id::text FROM workflows WHERE project_id = $1`, project).Scan(&workflow))
	pipeline := testutil.MustCreatePipeline(t, ctx, f.admin, &testutil.PipelineOpts{ProjectID: &project})
	job := func(columns string) string {
		created := testutil.MustCreateJob(t, ctx, f.admin, &testutil.JobOpts{ProjectID: &project})
		if columns != "" {
			_, err := f.db.Pool.Exec(ctx, `UPDATE jobs SET `+columns+` WHERE id = $1`, created.ID)
			require.NoError(t, err)
		}
		return created.ID
	}
	stepJob := job("")
	testutil.MustCreatePipelineStep(t, ctx, f.admin, pipeline.ID, &testutil.PipelineStepOpts{JobID: &stepJob})
	plain, bulk, debounced, batched := job(""), job(""), job("debounce_window_secs = 60"), job("batch_window_secs = 60, batch_max_size = 2")

	relay, err := events.NewRelay(events.Config{
		Store: events.NewStore(f.admin),
		Dial:  func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
	})
	require.NoError(t, err)
	send := func(t *testing.T, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		request := sessRequest(f.issuer.signFor(t, "owner", time.Now(), ""), http.MethodPost, path, body)
		request.Header.Set("X-Project-Id", project)
		if !strings.Contains(body, "_key") {
			request.Header.Set("Idempotency-Key", "once")
		}
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, request)
		return w
	}

	type entry struct {
		Action, ActorType, ActorID string
		Details                    json.RawMessage
	}
	entriesOf := func(t *testing.T, subject string) []entry {
		t.Helper()
		require.NoError(t, relay.Drain(ctx))
		rows, err := f.db.Pool.Query(ctx, `SELECT action, actor_type, actor_id, data FROM record_entries
			WHERE project_id = $1 AND subject_id = $2 ORDER BY seq`, project, subject)
		require.NoError(t, err)
		entries, err := pgx.CollectRows(rows, pgx.RowToStructByPos[entry])
		require.NoError(t, err)
		return entries
	}

	for name, c := range map[string]struct {
		subject, path, body, action string
		// repeated sends the same request again with the same key.
		repeated bool
		entries  int
		details  map[string]any
	}{
		"job": {
			plain, "/v2/jobs/" + plain + "/trigger", `{"payload":{},"priority":3,"tags":{"team":"a"}}`, domain.AuditActionJobTriggered,
			true, 1,
			map[string]any{"priority": 3.0, "triggered_by": "manual", "tag_keys": []any{"team"}, "status": "queued"},
		},
		"bulk": {
			bulk, "/v2/jobs/" + bulk + "/bulk-trigger", `{"items":[{"payload":{}},{"payload":{}}]}`, domain.AuditActionJobBulkTriggered,
			false, 2,
			map[string]any{"total": 2.0},
		},
		"debounced": {
			debounced, "/v2/jobs/" + debounced + "/trigger", `{"payload":{},"debounce_key":"k"}`, domain.AuditActionJobTriggered,
			false, 1,
			map[string]any{"debounced": true, "triggered_by": "debounce"},
		},
		"pipeline": {
			pipeline.ID, "/v2/pipelines/" + pipeline.ID + "/trigger", `{}`, domain.AuditActionPipelineTriggered,
			false, 1,
			map[string]any{"triggered_by": "manual"},
		},
		"workflow": {
			workflow, "/v2/workflows/" + workflow + "/trigger", `{"payload":{}}`, domain.AuditActionWorkflowTriggered,
			true, 1,
			map[string]any{"created": true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			first := send(t, c.path, c.body)
			require.Less(t, first.Code, http.StatusBadRequest, first.Body.String())
			if c.repeated {
				again := send(t, c.path, c.body)
				require.Less(t, again.Code, http.StatusBadRequest, again.Body.String())
			}
			entries := entriesOf(t, c.subject)
			require.Len(t, entries, c.entries)
			for _, e := range entries {
				assert.Equal(t, []string{c.action, "user", "owner"}, []string{e.Action, e.ActorType, e.ActorID})
				var details map[string]any
				require.NoError(t, json.Unmarshal(e.Details, &details))
				for field, want := range c.details {
					assert.Equal(t, want, details[field], "%s of %s", field, e.Details)
				}
			}
		})
	}

	t.Run("batched", func(t *testing.T) {
		for range 2 {
			w := send(t, "/v2/jobs/"+batched+"/trigger", `{"payload":{},"batch_key":"k"}`)
			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		}
		entries := entriesOf(t, batched)
		require.Len(t, entries, 2, "one of each trigger, also of the one that filled the batch")
		for _, e := range entries {
			assert.Equal(t, []string{domain.AuditActionJobTriggered, "user", "owner"}, []string{e.Action, e.ActorType, e.ActorID})
		}
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, batched))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = 'run.created'
			AND subject_id IN (SELECT id::text FROM runs WHERE definition_id = $2)`, project, batched),
			"the run of the batch is one nobody asked for alone")
	})

	t.Run("a trigger that is rolled back leaves none", func(t *testing.T) {
		refused := job("enabled = false")
		w := send(t, "/v2/jobs/"+refused+"/trigger", `{"payload":{}}`)
		require.GreaterOrEqual(t, w.Code, http.StatusBadRequest, w.Body.String())
		assert.Empty(t, entriesOf(t, refused))
	})
}
