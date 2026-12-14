package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

// fakeValues holds values by key. The errors, when set, are returned in place of an answer.
type fakeValues struct {
	stored           map[string][]byte
	takeErr, loadErr error
	saveErr          error
	taken            []domain.ValueRef
	savedFor         []string
}

var _ RunValues = (*fakeValues)(nil)

func (f *fakeValues) TakeResult(_ context.Context, _ store.ValueOwner, ref domain.ValueRef) error {
	if f.takeErr != nil {
		return f.takeErr
	}
	f.taken = append(f.taken, ref)
	return nil
}

func (f *fakeValues) Load(_ context.Context, _ store.ValueOwner, ref domain.ValueRef) ([]byte, error) {
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	data, ok := f.stored[ref.Key]
	if !ok {
		return nil, store.ErrBlobNotFound
	}
	return data, nil
}

func (f *fakeValues) Save(_ context.Context, run store.ValueOwner, data []byte) (domain.ValueRef, error) {
	if f.saveErr != nil {
		return domain.ValueRef{}, f.saveErr
	}
	f.savedFor = append(f.savedFor, run.ID)
	ref := domain.ValueRef{Key: "values/" + run.ID + "/saved", Size: int64(len(data)), SHA256: strings.Repeat("cd", 32)}
	if f.stored == nil {
		f.stored = map[string][]byte{}
	}
	f.stored[ref.Key] = data
	return ref, nil
}

func resultRef(t *testing.T) (domain.ValueRef, workertask.Result) {
	t.Helper()
	ref := domain.ValueRef{Key: "values/owner/value", Size: 1 << 20, SHA256: strings.Repeat("ab", 32)}
	document, err := json.Marshal(ref)
	require.NoError(t, err)
	return ref, workertask.Result{AssignmentID: "answer", Status: workertask.StatusReference, Output: document}
}

func TestWorkerAnswersWithAReference(t *testing.T) {
	t.Parallel()

	answer := func(t *testing.T, values RunValues, run *domain.JobRun, job *domain.Job) (*mockExecutorStore, *fakeWorkerDispatcher) {
		t.Helper()
		_, result := resultRef(t)
		dispatcher := &fakeWorkerDispatcher{task: &result}
		ms := &mockExecutorStore{}
		exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
		exec.terminalRetryTimeout = -1
		exec.values = valuesOr(values)
		exec.executeWorkerMode(context.Background(), run, job)
		return ms, dispatcher
	}

	t.Run("PROTO-020 the run takes the value and ends with the reference", func(t *testing.T) {
		t.Parallel()
		ref, _ := resultRef(t)
		values := &fakeValues{stored: map[string][]byte{ref.Key: []byte(`{"ok":true}`)}}

		ms, dispatcher := answer(t, values, testRun(1), schemaJob())

		call := requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
		assert.Equal(t, &ref, call.fields["result_ref"])
		assert.Equal(t, []domain.ValueRef{ref}, values.taken)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, dispatcher.completeStatus)
	})

	for name, tc := range map[string]struct {
		values RunValues
		change func(*domain.JobRun)
		want   string
	}{
		"WRK-180 a value the schema rejects": {
			values: &fakeValues{stored: map[string][]byte{"values/owner/value": []byte(`{"ok":"yes"}`)}},
			want:   "result does not match the result schema",
		},
		"WFL-056 a value that is not the run's":  {values: &fakeValues{}, want: "cannot be used"},
		"WFL-052 a value with another hash":      {values: &fakeValues{loadErr: &store.BigValueIntegrityError{Key: "k"}}, want: "cannot be used"},
		"DB-080 a server without object storage": {want: "cannot be used"},
		"PIPE-051 a run that is a pipeline step": {
			values: &fakeValues{},
			change: func(r *domain.JobRun) { r.PipelineStepRunID = "step-run-1" },
			want:   domain.ErrStepResultRef.Error(),
		},
	} {
		t.Run(name+" fails the attempt", func(t *testing.T) {
			t.Parallel()
			run := testRun(1)
			if tc.change != nil {
				tc.change(run)
			}

			ms, dispatcher := answer(t, tc.values, run, schemaJob())

			call := requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateQueued)
			assert.Contains(t, call.fields["error"], tc.want)
			assert.NotContains(t, call.fields, "result_ref")
			assert.Equal(t, domain.WorkerTaskStatusFailed, dispatcher.completeStatus)
		})
	}

	t.Run("WFL-053 storage that does not answer moves nothing, and the sweep applies the answer later", func(t *testing.T) {
		t.Parallel()
		ref, result := resultRef(t)
		values := &fakeValues{loadErr: &store.BigValueUnavailableError{Key: ref.Key, Err: errors.New("timeout")}}
		run := testRun(1)

		ms, dispatcher := answer(t, values, run, schemaJob())

		assert.Empty(t, ms.statusUpdates())
		assert.Zero(t, dispatcher.completeCalls.Load(), "the answer stays with its task")

		started := time.Now().Add(-time.Second)
		run.StartedAt = &started
		values.loadErr, values.stored = nil, map[string][]byte{ref.Key: []byte(`{"ok":true}`)}
		ms.getRunFn = func(context.Context, string) (*domain.JobRun, error) { return run, nil }
		ms.getJobFn = func(context.Context, string) (*domain.Job, error) { return schemaJob(), nil }
		exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
		exec.values = values
		status, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), result)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusCompleted, status)
		call := requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
		assert.Equal(t, &ref, call.fields["result_ref"])
	})
}

func TestLargeResultsThatArriveInline(t *testing.T) {
	t.Parallel()
	atLimit, over := outputOf(domain.InlineValueLimit), outputOf(domain.InlineValueLimit+1)
	step := func(r *domain.JobRun) { r.PipelineStepRunID = "step-run-1" }
	down := &store.BigValueUnavailableError{Key: "k", Err: errors.New("timeout")}

	for name, tc := range map[string]struct {
		values *fakeValues
		run    func(*domain.JobRun)
		output []byte
		stored bool
	}{
		"PROTO-020 a result at the limit stays inline":             {values: &fakeValues{}, output: atLimit},
		"PROTO-020 a result one byte over is stored":               {values: &fakeValues{}, output: over, stored: true},
		"PROTO-020 without object storage it stays inline":         {output: over},
		"PROTO-020 storage that does not answer keeps it inline":   {values: &fakeValues{saveErr: down}, output: over},
		"PROTO-020 a value the run cannot take is left to a sweep": {values: &fakeValues{takeErr: down}, output: over},
		"PIPE-051 the result of a pipeline step stays inline":      {values: &fakeValues{}, run: step, output: over},
	} {
		for mode, end := range map[string]func(*Executor, *domain.JobRun){
			"http": func(exec *Executor, run *domain.JobRun) {
				exec.settleAnswer(context.Background(), answeredDispatch{run: run, job: workerModeJob(1)}, tc.output, nil)
			},
			"worker": func(exec *Executor, run *domain.JobRun) {
				exec.executeWorkerMode(context.Background(), run, workerModeJob(1))
			},
		} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				ms := &mockExecutorStore{}
				dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{AssignmentID: "answer", Status: workertask.StatusSuccess, Output: tc.output}}
				exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
				exec.terminalRetryTimeout = -1
				if tc.values != nil {
					values := *tc.values
					exec.values = &values
				}
				run := testRun(1)
				if tc.run != nil {
					tc.run(run)
				}

				end(exec, run)

				fields := requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted).fields
				if !tc.stored {
					result, ok := fields["result"].(json.RawMessage)
					require.True(t, ok)
					assert.JSONEq(t, string(tc.output), string(result))
					assert.NotContains(t, fields, "result_ref")
					return
				}
				assert.NotContains(t, fields, "result")
				ref, ok := fields["result_ref"].(*domain.ValueRef)
				require.True(t, ok)
				assert.Equal(t, []domain.ValueRef{*ref}, exec.values.(*fakeValues).taken)
				assert.Equal(t, tc.output, exec.values.(*fakeValues).stored[ref.Key])
			})
		}
	}
}

// outputOf is a JSON string of exactly size bytes.
func outputOf(size int) []byte {
	return []byte(`"` + strings.Repeat("x", size-2) + `"`)
}
