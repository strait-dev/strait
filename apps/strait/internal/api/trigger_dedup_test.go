//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestFindRecentDeduplicatedRunSkipsDisabledWindow_RUNS038(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		FindRecentRunByPayloadFunc: func(context.Context, string, json.RawMessage, time.Duration) (*domain.JobRun, error) {
			require.Fail(t,

				"FindRecentRunByPayload must not run when deduplication is disabled")
			return nil, nil
		},
	}}

	run, err := srv.findRecentDeduplicatedRun(context.Background(), &domain.Job{ID: "job-1"}, json.RawMessage(`{"ok":true}`))
	require.NoError(t, err)
	require.Nil(t, run)
}

func TestFindRecentDeduplicatedRunUsesDedupWindow(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{"ok":true}`)
	srv := &Server{store: &APIStoreMock{
		FindRecentRunByPayloadFunc: func(_ context.Context, jobID string, gotPayload json.RawMessage, window time.Duration) (*domain.JobRun, error) {
			require.Equal(t, "job-1", jobID)
			require.Equal(t, string(payload), string(gotPayload))

			require.Equal(t, time.Minute, window)

			return &domain.JobRun{ID: "run-existing", Status: domain.RunStateQueued}, nil
		},
	}}

	run, err := srv.findRecentDeduplicatedRun(context.Background(), &domain.Job{ID: "job-1", DedupWindowSecs: 60}, payload)
	require.NoError(t, err)
	require.False(t, run == nil ||
		run.ID !=
			"run-existing",
	)
}

func TestTriggerDedupOutputReturnsExistingRunShape(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		FindRecentRunByPayloadFunc: func(context.Context, string, json.RawMessage, time.Duration) (*domain.JobRun, error) {
			return &domain.JobRun{ID: "run-existing", Status: domain.RunStateRunning}, nil
		},
	}}
	state := &triggerRequestState{
		job:         &domain.Job{ID: "job-1", DedupWindowSecs: 60},
		payload:     json.RawMessage(`{"ok":true}`),
		payloadHash: "payload-hash",
	}

	out, err := srv.triggerDedupOutput(context.Background(), state)
	require.NoError(t, err)
	require.NotNil(t, out)

	body, ok := out.Body.(triggerRunResponse)
	require.True(
		t, ok)
	require.Equal(t, "run-existing",
		body.ID)
	require.Equal(t, domain.RunStateRunning,

		body.Status)
	require.Equal(t, "payload-hash",
		body.PayloadHash)
	require.False(t, body.IdempotencyHit)
}

func TestTriggerDedupOutputMapsLookupError(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		FindRecentRunByPayloadFunc: func(context.Context, string, json.RawMessage, time.Duration) (*domain.JobRun, error) {
			return nil, errors.New("database unavailable")
		},
	}}
	state := &triggerRequestState{
		job:     &domain.Job{ID: "job-1", DedupWindowSecs: 60},
		payload: json.RawMessage(`{"ok":true}`),
	}

	_, err := srv.triggerDedupOutput(context.Background(), state)
	var statusErr huma.StatusError
	require.ErrorAs(
		t, err, &statusErr)
	require.Equal(t, http.StatusInternalServerError,

		statusErr.
			GetStatus())
}
