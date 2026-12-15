package workflows

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func deadlineRun(deadline *time.Time, attempt int, claim int64) *store.WorkflowCallRun {
	return &store.WorkflowCallRun{
		RunID: uuid.Must(uuid.NewV7()).String(), ProjectID: uuid.NewString(), Workflow: "checkout", CodeVersion: "v1",
		State: domain.RunStateRunning, Attempt: attempt, Claim: claim, IdempotencyKey: "idem-1",
		Payload: json.RawMessage(`{}`), DeadlineAt: deadline, Mode: domain.ExecutionModeHTTP,
	}
}

func callHeadersAndBody(t *testing.T, run *store.WorkflowCallRun, now time.Time) (header string, body CallBody) {
	t.Helper()
	db := &lifecycleStore{}
	engine := newLifecycleEngine(t, db)
	scope := lifecycleScope(t, run.ProjectID)
	raw, err := engine.Body(context.Background(), scope, run, DefaultHTTPBudget, DefaultHTTPTimeout)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &body))
	secrets, err := db.OpenWorkflowEndpoint(context.Background(), scope, "")
	require.NoError(t, err)
	req, err := NewCallRequest(context.Background(), secrets, raw, run, "token", now)
	require.NoError(t, err)
	return req.Header.Get(HeaderDeadline), body
}

func TestCallCarriesTheDeadlineOfTheRun(t *testing.T) { // WFL-157
	t.Parallel()
	deadline := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	header, body := callHeadersAndBody(t, deadlineRun(&deadline, 1, 1), time.Now())
	assert.Equal(t, "2026-12-15T10:00:00.000Z", header, "the absolute time, as the header has it")
	assert.Equal(t, header, body.Deadline, "the header copies the signed body")
}

func TestCallOfARunWithoutDeadline(t *testing.T) { // WFL-158
	t.Parallel()
	header, body := callHeadersAndBody(t, deadlineRun(nil, 1, 1), time.Now())
	assert.Empty(t, header, "the header is not sent")
	assert.Empty(t, body.Deadline)
}

func TestRetryCarriesTheSameDeadline(t *testing.T) { // WFL-159
	t.Parallel()
	deadline := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	first, _ := callHeadersAndBody(t, deadlineRun(&deadline, 1, 1), time.Now())
	retry, _ := callHeadersAndBody(t, deadlineRun(&deadline, 2, 5), time.Now().Add(10*time.Minute))
	assert.Equal(t, first, retry, "a retry is not given a deadline counted from its own start")
}

func TestChildDeadlineIsTheEarlierOfTwo(t *testing.T) { // WFL-160
	t.Parallel()
	now := time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC)
	parent := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		parent *time.Time
		own    time.Duration
		want   *time.Time
	}{
		{"own deadline 09:00 is sooner", &parent, time.Hour, new(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))},
		{"own deadline 11:00 is later", &parent, 3 * time.Hour, &parent},
		{"no own timeout", &parent, 0, &parent},
		{"a parent without a deadline", nil, time.Hour, new(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))},
		{"neither", nil, 0, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := ChildDeadline(tt.parent, tt.own, now)
			if tt.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.True(t, tt.want.Equal(*got), "want %s, got %s", tt.want, got)
		})
	}
	got := ChildDeadline(&parent, 3*time.Hour, now)
	*got = got.Add(time.Hour)
	assert.Equal(t, 10, parent.Hour(), "the child gets a copy, never the parent's own value")
}
