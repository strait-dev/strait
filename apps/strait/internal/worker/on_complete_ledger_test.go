//nolint:forcetypeassert // a wrong type in a test double fails the test either way
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

const ledgerProject = "0197a1b2-0000-7000-8000-000000000001"

type recordingLedger struct {
	mu       sync.Mutex
	finished []string
	err      error
}

func (l *recordingLedger) FinishRunChain(_ context.Context, scope store.TenantScope, runID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if scope.ProjectID() != ledgerProject {
		return fmt.Errorf("record of another project: %s", scope.ProjectID())
	}
	l.finished = append(l.finished, runID)
	return l.err
}

func (l *recordingLedger) ids() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.finished...)
}

func ledgerFixture(enqueueErr error) (*OnCompleteTrigger, *recordingLedger, *mockJobEnqueuer, *domain.JobRun, *domain.Job) {
	lookup := &mockJobLookup{jobs: map[string]*domain.Job{ledgerProject + "/next": {ID: "job-next", ProjectID: ledgerProject}}}
	enqueuer := &mockJobEnqueuer{err: enqueueErr}
	ledger := &recordingLedger{}
	trigger := NewOnCompleteTrigger(nil, nil, lookup, enqueuer, nil).WithLedger(ledger)
	run := &domain.JobRun{ID: "run-1", ProjectID: ledgerProject, Status: domain.RunStateCompleted}
	job := &domain.Job{ID: "job-1", ProjectID: ledgerProject, OnCompleteTriggerJob: "next"}
	return trigger, ledger, enqueuer, run, job
}

func TestOnCompleteTrigger_Ledger(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-236 a chain that started deletes the record of the run", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Len(t, enqueuer.calls, 1)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 a start that failed for a reason that may pass keeps the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, _, run, job := ledgerFixture(errors.New("database is down"))
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Empty(t, ledger.ids())

		err := trigger.TriggerOnComplete(context.Background(), run, job, json.RawMessage(`{}`))
		require.Error(t, err, "the relay needs to know the chain is not done")
	})

	t.Run("RUNS-236 a start refused for good deletes the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, _, run, job := ledgerFixture(fmt.Errorf("queued quota: %w", ErrChainRefused))
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Equal(t, []string{"run-1"}, ledger.ids())
		require.NoError(t, trigger.TriggerOnComplete(context.Background(), run, job, json.RawMessage(`{}`)))
	})

	t.Run("RUNS-236 a chained job that no longer exists deletes the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		job.OnCompleteTriggerJob = "gone"
		trigger.jobLookup = notFoundLookup{}
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Empty(t, enqueuer.calls)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 a lookup that failed keeps the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, _, run, job := ledgerFixture(nil)
		trigger.jobLookup = failingLookup{err: errors.New("connection reset")}
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Empty(t, ledger.ids())
	})

	t.Run("RUNS-236 unreadable project settings keep the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		trigger.jobLookup = boundedJobLookup{mockJobLookup: trigger.jobLookup.(*mockJobLookup), err: errors.New("settings are down")}
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Empty(t, enqueuer.calls)
		assert.Empty(t, ledger.ids(), "nothing was chained and a later try may chain it")
	})

	t.Run("RUNS-236 a chain at the depth limit deletes the record", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		trigger.jobLookup = boundedJobLookup{mockJobLookup: trigger.jobLookup.(*mockJobLookup), maxDepth: 2}
		run.LineageDepth = 2
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Empty(t, enqueuer.calls)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 a failure chain deletes the record as a success chain does", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		run.Status = domain.RunStateFailed
		job.OnCompleteTriggerJob = ""
		job.OnFailureTriggerJob = "next"
		trigger.MaybeTriggerOnFailure(context.Background(), run, job, "boom")
		assert.Len(t, enqueuer.calls, 1)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 a job that chains to nothing deletes no record, whichever way its run ended", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		job.OnCompleteTriggerJob = ""

		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		run.Status = domain.RunStateFailed
		trigger.MaybeTriggerOnFailure(context.Background(), run, job, "boom")

		assert.Empty(t, enqueuer.calls)
		assert.Empty(t, ledger.ids(), "a record a stale pin left is the chain relay's to delete")
	})

	t.Run("RUNS-236 a trigger without a ledger chains and deletes nothing", func(t *testing.T) {
		t.Parallel()
		trigger, _, enqueuer, run, job := ledgerFixture(nil)
		trigger.ledger = nil
		trigger.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		assert.Len(t, enqueuer.calls, 1)
	})
}

type notFoundLookup struct{}

func (notFoundLookup) GetJobBySlug(context.Context, store.TenantScope, string) (*domain.Job, error) {
	return nil, store.ErrJobNotFound
}

type failingLookup struct{ err error }

func (l failingLookup) GetJobBySlug(context.Context, store.TenantScope, string) (*domain.Job, error) {
	return nil, l.err
}

type chainRuns struct {
	run *domain.JobRun
	job *domain.Job
	err error
}

func (c chainRuns) GetRun(context.Context, string) (*domain.JobRun, error) { return c.run, c.err }
func (c chainRuns) GetJob(context.Context, string) (*domain.Job, error)    { return c.job, nil }
func (c chainRuns) GetJobAtVersion(context.Context, string, int) (*domain.Job, error) {
	return c.job, nil
}

func TestChainingCallback_ChainRun(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-236 the relay starts the chain of an ended run from its stored state", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		run.JobID = job.ID
		run.Result = json.RawMessage(`{"ok":true}`)
		callback := NewChainingCallback(nil, chainRuns{run: run, job: job}, trigger)

		require.NoError(t, callback.ChainRun(context.Background(), run.ID))
		require.Len(t, enqueuer.calls, 1)
		assert.JSONEq(t, `{"ok":true}`, string(enqueuer.calls[0].run.Payload))
		assert.Equal(t, "run-1", enqueuer.calls[0].run.ParentRunID)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 the relay leaves the record of a chain that could not start", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, _, run, job := ledgerFixture(errors.New("queue is down"))
		run.JobID = job.ID
		callback := NewChainingCallback(nil, chainRuns{run: run, job: job}, trigger)

		require.Error(t, callback.ChainRun(context.Background(), run.ID))
		assert.Empty(t, ledger.ids())
	})

	t.Run("RUNS-236 the relay deletes the record of a run that is not ended any more", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, enqueuer, run, job := ledgerFixture(nil)
		run.Status = domain.RunStateQueued
		callback := NewChainingCallback(nil, chainRuns{run: run, job: job}, trigger)

		require.NoError(t, callback.ChainRun(context.Background(), run.ID))
		assert.Empty(t, enqueuer.calls)
		assert.Equal(t, []string{"run-1"}, ledger.ids())
	})

	t.Run("RUNS-236 the relay keeps the record when the run cannot be read", func(t *testing.T) {
		t.Parallel()
		trigger, ledger, _, run, job := ledgerFixture(nil)
		callback := NewChainingCallback(nil, chainRuns{run: run, job: job, err: errors.New("read timed out")}, trigger)

		require.Error(t, callback.ChainRun(context.Background(), run.ID))
		assert.Empty(t, ledger.ids())
	})
}
