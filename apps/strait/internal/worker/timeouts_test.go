package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	orcstore "strait/internal/store"
)

// deadlineExecutorStore records the writes the run timeout makes beside the
// state moves.
type deadlineExecutorStore struct {
	*mockExecutorStore

	canceledUnder []string
	// canceledJobs are the jobs of the runs the cancel ended.
	canceledJobs []string
	late         []json.RawMessage
}

func (s *deadlineExecutorStore) CancelDescendantsOfRuns(_ context.Context, parentIDs []string, _ time.Time, _ string) (orcstore.CanceledDescendants, error) {
	s.canceledUnder = append(s.canceledUnder, parentIDs...)
	return orcstore.CanceledDescendants{Count: 1, JobIDs: s.canceledJobs}, nil
}

func (s *deadlineExecutorStore) RecordLateRunResult(_ context.Context, _ orcstore.ProjectScope, _ string, _ int, late json.RawMessage) (bool, error) {
	s.late = append(s.late, late)
	return true, nil
}

// releasingCallback records the jobs whose dependents it was asked to release.
type releasingCallback struct{ jobs []string }

func (*releasingCallback) OnJobRunTerminal(context.Context, *domain.JobRun) error { return nil }

func (c *releasingCallback) ReleaseDependents(_ context.Context, jobIDs ...string) {
	c.jobs = append(c.jobs, jobIDs...)
}

func newDeadlineExecutor(t *testing.T, store *deadlineExecutorStore, client *http.Client) *Executor {
	t.Helper()
	exec := newTargetExecutor(t, store.mockExecutorStore, client)
	exec.store = store
	return exec
}

func TestRunTimeoutDuringACall(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-127 the call is canceled and the run ends timed_out with attempts left", func(t *testing.T) {
		t.Parallel()
		canceled := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			// The server notices a dropped client only once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
				close(canceled)
			case <-time.After(10 * time.Second):
			}
		}))
		t.Cleanup(server.Close)
		job := testJob(server.URL, 3, 30)
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
		}}
		exec := newDeadlineExecutor(t, store, server.Client())
		run := testRun(1)
		deadline := time.Now().Add(time.Second)
		run.DeadlineAt = &deadline

		exec.execute(context.Background(), run)

		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateTimedOut)
		for _, update := range store.statusUpdates() {
			assert.NotEqual(t, domain.RunStateQueued, update.to, "no retry past the run timeout")
		}
		assert.Equal(t, []string{run.ID}, store.canceledUnder, "RUNS-233 the children are canceled with it")
		select {
		case <-canceled:
		case <-time.After(5 * time.Second):
			t.Fatal("the endpoint never saw the call canceled")
		}
	})

	t.Run("RUNS-233 what waits for the runs canceled below it is released", func(t *testing.T) {
		t.Parallel()
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{}, canceledJobs: []string{"job-below"}}
		exec := newDeadlineExecutor(t, store, nil)
		released := &releasingCallback{}
		exec.pipelineCallback = released

		exec.handleRunTimeout(context.Background(), testRun(1), testJob("http://localhost", 3, 30), nil)

		assert.Equal(t, []string{"job-below"}, released.jobs)
	})

	t.Run("RUNS-132 an attempt timeout inside the run timeout still retries", func(t *testing.T) {
		t.Parallel()
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{}}
		exec := newDeadlineExecutor(t, store, nil)
		job := testJob("http://localhost", 3, 30)
		run := testRun(1)
		deadline := time.Now().Add(time.Hour)
		run.DeadlineAt = &deadline

		exec.handleTimeout(context.Background(), run, job, defaultExecutionPolicy(job).forRun(run), nil)

		requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.Empty(t, store.canceledUnder)
	})
}

func TestRunAttemptTimeout(t *testing.T) {
	t.Parallel()

	// run calls an endpoint that answers after delay, for a job with an attempt timeout of
	// jobSecs and a run that asks for runSecs. A job's p95 of p95Secs feeds adaptive timeouts.
	run := func(t *testing.T, delay time.Duration, jobSecs, runSecs int, p95Secs float64) (*mockExecutorStore, *domain.Job) {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-time.After(delay):
				_, _ = w.Write([]byte(`{"ok":true}`))
			}
		}))
		t.Cleanup(server.Close)
		job := testJob(server.URL, 3, jobSecs)
		store := &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
			getJobHealthStatsFn: func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
				return &orcstore.JobHealthStats{P95DurationSecs: p95Secs}, nil
			},
		}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
		exec.adaptiveTimeoutEnabled = p95Secs > 0
		attempt := testRun(1)
		attempt.TimeoutSecsOverride = runSecs

		exec.execute(context.Background(), attempt)

		return store, job
	}

	t.Run("RUNS-131 a shorter timeout on the run ends its call and the run retries", func(t *testing.T) {
		t.Parallel()
		store, job := run(t, 3*time.Second, 30, 1, 0)

		requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.Equal(t, 30, job.TimeoutSecs, "the job keeps its own timeout")
	})

	// A trigger cannot ask for more than the job's timeout. A compensation run carries its
	// step's timeout, which may be longer.
	t.Run("RUNS-131 a longer timeout carried by the run lets a slow call finish", func(t *testing.T) {
		t.Parallel()
		store, job := run(t, 1500*time.Millisecond, 1, 10, 0)

		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateCompleted)
		assert.Equal(t, 1, job.TimeoutSecs, "the job keeps its own timeout")
	})

	t.Run("RUNS-131 adaptive timeouts do not stretch the timeout the run asked for", func(t *testing.T) {
		t.Parallel()
		store, _ := run(t, 3*time.Second, 30, 1, 20)

		requireStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
	})
}

func TestFallbackAttemptTime(t *testing.T) {
	t.Parallel()

	// run calls a job whose primary endpoint answers with primary and whose
	// fallback answers with fallback.
	run := func(t *testing.T, jobTimeoutSecs int, runTimeoutIn time.Duration, primary, fallback http.HandlerFunc) *mockExecutorStore {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// The server notices a dropped client only once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			if r.URL.Path == "/fallback" {
				fallback(w, r)
				return
			}
			primary(w, r)
		}))
		t.Cleanup(server.Close)
		job := testJob(server.URL, 3, jobTimeoutSecs)
		job.FallbackEndpointURL = server.URL + "/fallback"
		store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
			getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
		}}
		claimed := testRun(1)
		if runTimeoutIn > 0 {
			claimed.DeadlineAt = new(time.Now().Add(runTimeoutIn))
		}
		newDeadlineExecutor(t, store, server.Client()).execute(context.Background(), claimed)
		return store.mockExecutorStore
	}
	hang := func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}

	t.Run("DISP-136 DISP-165 a primary that spent its whole attempt leaves the fallback its own", func(t *testing.T) {
		t.Parallel()
		store := run(t, 1, 0, hang, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateCompleted)
	})

	t.Run("DISP-136 DISP-165 the run timeout caps the fallback too", func(t *testing.T) {
		t.Parallel()
		started := time.Now()

		store := run(t, 30, time.Second, func(w http.ResponseWriter, _ *http.Request) {
			// A 429 is an answer the fallback endpoint is tried after.
			w.WriteHeader(http.StatusTooManyRequests)
		}, hang)

		assert.Less(t, time.Since(started), 8*time.Second)
		requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateTimedOut)
	})
}

func TestAttemptContextStaysInsideTheRunTimeout(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		runTimeout time.Duration
		want       time.Duration
	}{
		"no run timeout leaves the attempt timeout":         {want: time.Minute},
		"a nearer run timeout ends the call first":          {runTimeout: 5 * time.Second, want: 5 * time.Second},
		"a run timeout far away leaves the attempt timeout": {runTimeout: time.Hour, want: time.Minute},
	} {
		t.Run("RUNS-127 "+name, func(t *testing.T) {
			t.Parallel()
			run := testRun(1)
			if tc.runTimeout > 0 {
				run.DeadlineAt = new(time.Now().Add(tc.runTimeout))
			}

			ctx, cancel := attemptContext(context.Background(), run, time.Minute)
			defer cancel()

			got, ok := ctx.Deadline()
			require.True(t, ok)
			assert.WithinDuration(t, time.Now().Add(tc.want), got, 2*time.Second)
		})
	}
}

func TestLateResults(t *testing.T) {
	t.Parallel()

	for _, state := range []domain.RunStateName{domain.RunStateCanceled, domain.RunStateTimedOut} {
		t.Run("WRK-087 a worker result for a "+string(state)+" run is recorded and ignored", func(t *testing.T) {
			t.Parallel()
			run := testRun(1)
			run.Status = state
			store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
				getRunFn: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
				getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil },
			}}
			exec := newDeadlineExecutor(t, store, nil)

			status, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)})

			require.NoError(t, err)
			assert.Equal(t, domain.WorkerTaskStatusCompleted, status, "the worker task closes")
			assert.Empty(t, store.statusUpdates(), "the run does not change")
			require.Len(t, store.late, 1)
			assert.JSONEq(t, `{"status":"completed","result":{"ok":true}}`, string(store.late[0]))
		})
	}

	for name, tc := range map[string]struct {
		takeErr error
		want    string
	}{
		"PIPE-051 a late result by reference is the run's, so an undo can read it": {want: `{"status":"completed","result_ref":%s}`},
		"PIPE-051 a late result whose value the run cannot take is kept as a failure": {
			takeErr: orcstore.ErrBlobNotFound,
			want:    `{"status":"failed","error":"dispatch: the value the result refers to cannot be used: blob not found"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := testRun(1)
			run.Status = domain.RunStateCanceled
			store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
				getRunFn: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
				getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil },
			}}
			exec := newDeadlineExecutor(t, store, nil)
			exec.terminalRetryTimeout = -1
			values := &fakeValues{takeErr: tc.takeErr}
			exec.values = values
			ref, result := resultRef(t)

			_, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), result)

			require.NoError(t, err)
			require.Len(t, store.late, 1)
			assert.JSONEq(t, strings.ReplaceAll(tc.want, "%s", string(result.Output)), string(store.late[0]))
			if tc.takeErr == nil {
				assert.Equal(t, []domain.ValueRef{ref}, values.taken)
			}
		})
	}

	for name, tc := range map[string]struct {
		writeErr error
		kept     int
	}{
		"RUNS-127 RUNS-152 an answer the run refuses is kept as a late result": {writeErr: orcstore.ErrRunConflict, kept: 1},
		"a write that failed for another reason is not a late result":          {writeErr: errors.New("connection reset")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &deadlineExecutorStore{mockExecutorStore: &mockExecutorStore{
				updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					return tc.writeErr
				},
			}}
			exec := newDeadlineExecutor(t, store, nil)
			exec.terminalRetryTimeout = -1

			require.ErrorIs(t, exec.handleSuccess(context.Background(), testRun(1), testJob("http://localhost", 3, 30), json.RawMessage(`{}`)), tc.writeErr)
			assert.Len(t, store.late, tc.kept)
		})
	}
}
