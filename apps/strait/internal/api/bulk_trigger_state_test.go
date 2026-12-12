//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestRUNS369_BulkTriggerIsOneIntake(t *testing.T) {
	t.Parallel()

	t.Run("every item goes in one call, with its result at its place", func(t *testing.T) {
		t.Parallel()
		p := newBulkParityServer(t, true)
		w := p.bulk(`{"payload":{"n":1}},{"payload":{"n":2}},{"payload":{"n":3}}`, nil)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Equal(t, 1, p.intakes)
		require.Len(t, p.enqueued, 3)
		for i, run := range p.enqueued {
			assert.JSONEq(t, []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}[i], string(run.Payload))
			assert.NotEmpty(t, run.BatchID)
		}
	})

	// The tokens guard the database from a flood of single writes. A request without keys or
	// limits never spent them, and one with them always did.
	for name, tt := range map[string]struct {
		items     string
		throttled bool
	}{
		"a plain request spends no enqueue token":              {items: `{},{}`},
		"a request with an idempotency key spends one per run": {items: `{},{"idempotency_key":"k"}`, throttled: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var got []bool
			srv := newTestServer(t, &APIStoreMock{
				GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
					return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30}, nil
				},
			}, &mockQueue{createRunsFn: func(_ context.Context, _ store.DBTX, runs []*domain.JobRun, throttled bool) ([]string, error) {
				got = append(got, throttled)
				return make([]string, len(runs)), nil
			}}, nil)
			w := (&bulkParityServer{Server: srv}).bulk(tt.items, nil)
			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			assert.Equal(t, []bool{tt.throttled}, got)
		})
	}

	t.Run("a key taken by another request while this one ran answers with that run", func(t *testing.T) {
		t.Parallel()
		taken := false
		srv := newTestServer(t, &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, TimeoutSecs: 30}, nil
			},
			GetRunByIdempotencyKeyFunc: func(context.Context, string, string) (*domain.JobRun, error) {
				if !taken {
					return nil, nil
				}
				return &domain.JobRun{ID: "run-winner", Status: domain.RunStateRunning}, nil
			},
		}, &mockQueue{createRunsFn: func(_ context.Context, _ store.DBTX, runs []*domain.JobRun, _ bool) ([]string, error) {
			taken = true
			heldBy := make([]string, len(runs))
			heldBy[1] = "run-winner"
			return heldBy, nil
		}}, nil)
		w := (&bulkParityServer{Server: srv}).bulk(`{},{"idempotency_key":"raced"},{"idempotency_key":"raced"}`, nil)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `{"id":"run-winner","status":"running","idempotency_hit":true},{"id":"run-winner","status":"running","idempotency_hit":true}`)
		assert.Contains(t, w.Body.String(), `"created":1`)
	})
}
