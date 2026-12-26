package dispatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/workers"
)

func TestDeadlineOnEveryCall(t *testing.T) {
	t.Parallel()

	t.Run("DISP-079 the header is the deadline in UTC to the millisecond", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		opts := testOptions()
		opts.Deadline = time.Date(2030, 1, 2, 5, 4, 5, 678_901_000, time.FixedZone("", 2*60*60))

		_, err := Call(context.Background(), target, nil, opts)

		require.NoError(t, err)
		assert.Equal(t, "2030-01-02T03:04:05.678Z", recorder.all()[0].Get("Strait-Deadline"))
	})

	t.Run("DISP-079 a job header cannot replace the deadline", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		target.Header = map[string]string{"strait-deadline": "forged"}
		opts := testOptions()
		opts.Deadline = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

		_, err := Call(context.Background(), target, nil, opts)

		require.NoError(t, err)
		assert.Equal(t, []string{"2030-01-02T03:04:05.000Z"}, recorder.all()[0].Values(HeaderDeadline))
	})

	t.Run("DISP-082 a call with no deadline has no header, and a job header cannot add one", func(t *testing.T) {
		t.Parallel()
		recorder, target := newHeaderRecorder(t)
		target.Header = map[string]string{"strait-deadline": "forged"}

		_, err := Call(context.Background(), target, nil, testOptions())

		require.NoError(t, err)
		assert.Empty(t, recorder.all()[0].Values(HeaderDeadline))
	})

	t.Run("DISP-081 a call whose time is up is not sent to any target", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		recorder, httpTarget := newHeaderRecorder(t)
		plane := &keyRecordingWorkers{}
		fake := NewFakeTarget()

		for _, target := range []Target{
			httpTarget, fake,
			&WorkerTarget{Workers: plane, Run: &domain.JobRun{ID: "run-1"}, Job: &domain.Job{ID: "job-1"}},
		} {
			result, err := Call(ctx, target, nil, testOptions())
			require.ErrorIs(t, err, ErrCallTimedOut)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.True(t, result.NotSent)
			assert.True(t, result.AttemptExpired)
		}
		assert.Empty(t, recorder.all())
		assert.Empty(t, plane.keys)
		assert.Empty(t, fake.Calls())
	})

	t.Run("WRK-096 a worker call carries the deadline next to the key", func(t *testing.T) {
		t.Parallel()
		plane := &deadlineWorkers{}
		opts := testOptions()
		opts.Deadline = time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

		_, err := Call(context.Background(), &WorkerTarget{Workers: plane, Run: &domain.JobRun{ID: "run-1"}, Job: &domain.Job{ID: "job-1"}}, nil, opts)

		require.NoError(t, err)
		assert.Equal(t, opts.Key, plane.key)
		assert.Equal(t, opts.Deadline, plane.deadline)
	})
}

// deadlineWorkers is a worker plane that keeps what the last assignment carried.
type deadlineWorkers struct {
	key      string
	deadline time.Time
}

func (w *deadlineWorkers) WorkerDispatch(ctx context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	w.key, _ = workers.IdempotencyKeyFromContext(ctx)
	w.deadline = workers.CallDeadlineFromContext(ctx)
	return &workertask.Result{Status: workertask.StatusSuccess}, nil
}

func TestDeclaredErrorOverHTTP(t *testing.T) {
	t.Parallel()

	answer := func(t *testing.T, status int, contentType, body string, header map[string]string) *TargetRejectedError {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			for key, value := range header {
				w.Header().Set(key, value)
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		_, err := Call(context.Background(), testHTTPTarget(srv.Client(), srv.URL), nil, testOptions())
		var rejected *TargetRejectedError
		require.ErrorAs(t, err, &rejected)
		return rejected
	}

	t.Run("RUNS-115 an error declared as not retried wins over a status that is", func(t *testing.T) {
		t.Parallel()
		got := answer(t, http.StatusServiceUnavailable, DeclaredErrorContentType+"; charset=utf-8",
			`{"type":"card_declined","message":"no funds","retry":false,"data":{"code":51}}`, nil)

		require.NotNil(t, got.Declared)
		assert.False(t, got.Retryable())
		assert.Equal(t, "card_declined: no funds", got.Error())
		assert.JSONEq(t, `{"code":51}`, string(got.Declared.Data))
	})

	t.Run("RUNS-116 an error declared as retried wins over a status that is not, with its delay", func(t *testing.T) {
		t.Parallel()
		got := answer(t, http.StatusBadRequest, DeclaredErrorContentType,
			`{"type":"not_ready","retry":true,"retry_after_ms":1500}`, map[string]string{"Retry-After": "60"})

		assert.True(t, got.Retryable())
		assert.Equal(t, 1500*time.Millisecond, got.RetryAfter)
	})

	t.Run("RUNS-116 the header still counts when the error asks for no delay", func(t *testing.T) {
		t.Parallel()
		got := answer(t, http.StatusBadRequest, DeclaredErrorContentType, `{"type":"not_ready"}`, map[string]string{"Retry-After": "60"})

		assert.True(t, got.Retryable())
		assert.Equal(t, time.Minute, got.RetryAfter)
	})

	for name, tc := range map[string]struct{ contentType, body string }{
		"plain JSON that looks like one": {"application/json", `{"type":"card_declined","retry":true}`},
		"a document that is not JSON":    {DeclaredErrorContentType, `<html>`},
		"a document with no type":        {DeclaredErrorContentType, `{"retry":true}`},
		"no document":                    {DeclaredErrorContentType, ``},
	} {
		t.Run("RUNS-117 the status decides for "+name, func(t *testing.T) {
			t.Parallel()
			got := answer(t, http.StatusBadRequest, tc.contentType, tc.body, nil)

			assert.Nil(t, got.Declared)
			assert.False(t, got.Retryable())
			assert.Equal(t, "endpoint returned 400", got.Error())
		})
	}
}
