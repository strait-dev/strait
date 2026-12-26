package workers

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestJudge(t *testing.T) {
	t.Parallel()
	const open, done = domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatusFailed
	result := &domain.WorkerTaskResult{}
	for name, tc := range map[string]struct {
		task store.AwaitedTask
		want verdict
	}{
		"not claimed yet":            {store.AwaitedTask{Status: open}, keepWaiting},
		"running":                    {store.AwaitedTask{Status: open, Delivered: true, Age: time.Hour}, keepWaiting},
		"accepted":                   {store.AwaitedTask{Status: domain.WorkerTaskStatusAccepted, Delivered: true}, keepWaiting},
		"running at another gateway": {store.AwaitedTask{Status: open, Delivered: true, Moved: true}, keepWaiting},
		"answered":                   {store.AwaitedTask{Status: domain.WorkerTaskStatusResultReceived, Delivered: true, Result: result}, answered},
		"answered by a worker that went away after": {store.AwaitedTask{Status: domain.WorkerTaskStatusResultReceived, Delivered: true, Result: result, LeaseEnded: true}, answered},
		"declined":                      {store.AwaitedTask{Status: done, Delivered: true, Declined: true, LeaseEnded: true}, declined},
		"worker gone before the claim":  {store.AwaitedTask{Status: open, LeaseEnded: true}, takeBack},
		"worker moved before the claim": {store.AwaitedTask{Status: open, Moved: true}, takeBack},
		"gateway stuck":                 {store.AwaitedTask{Status: open, Age: claimPatience + time.Second}, takeBack},
		"worker gone after the claim":   {store.AwaitedTask{Status: open, Delivered: true, LeaseEnded: true}, lost},
		"closed by another process":     {store.AwaitedTask{Status: done, Delivered: true}, closed},
	} {
		assert.Equal(t, tc.want, judge(tc.task), name)
	}
}

// taskTable is a senderStore whose rows a test answers. Every row it writes is passed to written.
type taskTable struct {
	written func(n int, task *domain.WorkerTask) store.AwaitedTask
	batch   func() ([]bool, error)
	create  error
	// cancelErrs are the answers to the first tries to close a task.
	cancelErrs []error
	// listErrs are the answers to the first looks at the rows.
	listErrs []error
	// claimedFirst makes WithdrawWorkerTask find that a gateway claimed the task.
	claimedFirst bool

	mu        sync.Mutex
	rows      map[string]store.AwaitedTask
	sent      []domain.WorkerTask
	singles   int
	closes    []string
	withdrawn int
}

var _ senderStore = (*taskTable)(nil)

func (f *taskTable) CreateWorkerTasks(_ context.Context, _ store.SystemScope, tasks []*domain.WorkerTask) ([]bool, error) {
	if f.batch != nil {
		return f.batch()
	}
	created := make([]bool, len(tasks))
	for i, task := range tasks {
		f.write(task)
		created[i] = true
	}
	return created, nil
}

func (f *taskTable) CreateWorkerTask(_ context.Context, task *domain.WorkerTask) error {
	f.mu.Lock()
	f.singles++
	f.mu.Unlock()
	if f.create != nil {
		return f.create
	}
	f.write(task)
	return nil
}

func (f *taskTable) ListAwaitedTasks(_ context.Context, _ store.SystemScope, ids []string, _ bool) ([]store.AwaitedTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.listErrs) > 0 {
		err := f.listErrs[0]
		f.listErrs = f.listErrs[1:]
		return nil, err
	}
	var found []store.AwaitedTask
	for _, id := range ids {
		if row, ok := f.rows[id]; ok {
			found = append(found, row)
		}
	}
	return found, nil
}

func (f *taskTable) WithdrawWorkerTask(_ context.Context, _ store.ProjectScope, taskID string) (bool, error) {
	f.closeAs("withdraw")
	if !f.claimedFirst {
		return true, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows[taskID] = store.AwaitedTask{ID: taskID, Delivered: true, Result: &domain.WorkerTaskResult{Status: string(workertask.StatusSuccess)}}
	return false, nil
}

func (f *taskTable) CloseLostWorkerTask(context.Context, store.ProjectScope, string) (bool, error) {
	f.closeAs("lost")
	return true, nil
}

func (f *taskTable) CancelWorkerTask(_ context.Context, _ store.ProjectScope, taskID string) (store.CanceledTask, error) {
	f.closeAs("cancel")
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.cancelErrs) > 0 {
		err := f.cancelErrs[0]
		f.cancelErrs = f.cancelErrs[1:]
		return store.CanceledTask{}, err
	}
	row, written := f.rows[taskID]
	switch {
	case !written:
		return store.CanceledTask{}, nil
	case row.Result != nil, row.Status == domain.WorkerTaskStatusFailed:
		return store.CanceledTask{Delivered: row.Delivered && !row.Declined}, nil
	case row.Delivered:
		return store.CanceledTask{Closed: true, Delivered: true, GatewayID: "g-now"}, nil
	}
	return store.CanceledTask{Closed: true}, nil
}

func (f *taskTable) UpdateWorkerTaskStatus(_ context.Context, _ string, status domain.WorkerTaskStatus) error {
	f.closeAs(string(status))
	return nil
}

func (f *taskTable) WithdrawCall(context.Context, store.ProjectScope, string, int64, store.CallVia) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.withdrawn++
	return nil
}

func (f *taskTable) write(task *domain.WorkerTask) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[string]store.AwaitedTask{}
	}
	f.sent = append(f.sent, *task)
	row := f.written(len(f.sent), task)
	row.ID = task.ID
	f.rows[task.ID] = row
}

func (f *taskTable) closeAs(how string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes = append(f.closes, how)
}

// fixedWorkers offers its workers in order.
type fixedWorkers []Choice

func (f fixedWorkers) Select(_ context.Context, _ Route, refused map[string]bool) (Choice, error) {
	for _, c := range f {
		if !refused[c.WorkerID] {
			c.Release = func() {}
			return c, nil
		}
	}
	return Choice{}, ErrNoWorkerForQueue
}

func (fixedWorkers) Forget() {}

func TestSender(t *testing.T) {
	t.Parallel()
	run := &domain.JobRun{ID: "00000000-0000-7000-8000-000000000001", ProjectID: "00000000-0000-7000-8000-000000000002", Attempt: 2, ClaimGeneration: 7}
	job := &domain.Job{Slug: "job", Queue: "q", TimeoutSecs: 60}
	five := make(fixedWorkers, 0, 5)
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		five = append(five, Choice{WorkerID: id, GatewayID: "g-" + id})
	}
	open, failed := domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatusFailed
	success := store.AwaitedTask{Status: domain.WorkerTaskStatusResultReceived, Delivered: true, Result: &domain.WorkerTaskResult{Status: string(workertask.StatusSuccess), Output: []byte(`1`)}}
	thenSuccess := func(first store.AwaitedTask) func(int, *domain.WorkerTask) store.AwaitedTask {
		return func(n int, _ *domain.WorkerTask) store.AwaitedTask {
			if n == 1 {
				return first
			}
			return success
		}
	}
	always := func(row store.AwaitedTask) func(int, *domain.WorkerTask) store.AwaitedTask {
		return func(int, *domain.WorkerTask) store.AwaitedTask { return row }
	}

	for name, tc := range map[string]struct {
		table     *taskTable
		workers   fixedWorkers
		cancel    bool
		want      error
		to        []string
		closes    []string
		notified  []string
		withdrawn int
	}{
		"answered": {
			table: &taskTable{written: always(success)}, to: []string{"a"}, notified: []string{"g-a"},
		},
		"declined goes to the next worker": {
			table: &taskTable{written: thenSuccess(store.AwaitedTask{Status: failed, Delivered: true, Declined: true})},
			to:    []string{"a", "b"}, notified: []string{"g-a", "g-b"},
		},
		"a worker that left goes to the next worker": {
			table: &taskTable{written: thenSuccess(store.AwaitedTask{Status: open, LeaseEnded: true, Moved: true})},
			to:    []string{"a", "b"}, closes: []string{"withdraw"}, notified: []string{"g-a", "g-b"},
		},
		"a worker that moved is asked again": {
			table: &taskTable{written: thenSuccess(store.AwaitedTask{Status: open, Moved: true})},
			to:    []string{"a", "a"}, closes: []string{"withdraw"}, notified: []string{"g-a", "g-a"},
		},
		"a task claimed while it was taken back keeps its worker": {
			table: &taskTable{written: always(store.AwaitedTask{Status: open, LeaseEnded: true}), claimedFirst: true},
			to:    []string{"a"}, closes: []string{"withdraw"}, notified: []string{"g-a"},
		},
		"a sent task of a lost worker ends the attempt": {
			table: &taskTable{written: always(store.AwaitedTask{Status: open, Delivered: true, LeaseEnded: true})},
			want:  ErrWorkerLost, to: []string{"a"}, closes: []string{"lost"}, notified: []string{"g-a"},
		},
		"a task closed by another process ends the attempt": {
			table: &taskTable{written: always(store.AwaitedTask{Status: failed, Delivered: true})},
			want:  ErrWorkerLost, to: []string{"a"}, notified: []string{"g-a"},
		},
		"WRK-251 the fourth refusal costs no attempt, with no call made": {
			table: &taskTable{written: always(store.AwaitedTask{Status: failed, Declined: true})},
			want:  ErrCallNotSent, to: []string{"a", "b", "c", "d"}, notified: []string{"g-a", "g-b", "g-c", "g-d"}, withdrawn: 1,
		},
		"no worker left leaves the run queued, with no call made": {
			table:   &taskTable{written: always(store.AwaitedTask{Status: failed, Declined: true})},
			workers: five[:1], want: ErrCallNotSent, to: []string{"a"}, notified: []string{"g-a"}, withdrawn: 1,
		},
		"canceled while the worker runs it": {
			table:  &taskTable{written: always(store.AwaitedTask{Status: open, Delivered: true})},
			cancel: true, want: context.Canceled, to: []string{"a"}, closes: []string{"cancel"}, notified: []string{"g-a", "g-now"},
		},
		"canceled before the claim, with no call made": {
			table:  &taskTable{written: always(store.AwaitedTask{Status: open})},
			cancel: true, want: context.Canceled, to: []string{"a"}, closes: []string{"cancel"}, notified: []string{"g-a"}, withdrawn: 1,
		},
		"a locked batch writes the row on its own": {
			table: &taskTable{written: always(success), batch: func() ([]bool, error) { return nil, errors.New("locked") }},
			to:    []string{"a"}, notified: []string{"g-a"},
		},
		"a row that may have been written is closed": {
			table: &taskTable{batch: func() ([]bool, error) { return nil, errors.New("gone") }, create: errDuplicate},
			want:  ErrCallNotSent, closes: []string{"cancel"}, withdrawn: 1,
		},
		"WRK-251 a row that could not be written and not be closed at first costs no attempt": {
			table: &taskTable{
				batch: func() ([]bool, error) { return nil, errors.New("gone") }, create: errDuplicate, cancelErrs: []error{errors.New("gone")},
			},
			want: ErrCallNotSent, closes: []string{"cancel"}, withdrawn: 1,
		},
		"a run canceled before its row": {
			table: &taskTable{batch: func() ([]bool, error) { return []bool{false}, nil }}, want: domain.ErrRunCanceled,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			table := tc.table
			if tc.workers == nil {
				tc.workers = five
			}
			var mu sync.Mutex
			var notified []string
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			callCtx, cancelCall := context.WithCancel(ctx)
			defer cancelCall()
			s := NewSender(table, tc.workers, "engine", nil, func(channel string) {
				mu.Lock()
				defer mu.Unlock()
				notified = append(notified, channel)
				if tc.cancel {
					cancelCall()
				}
			})
			s.waiter.poll = time.Millisecond
			stop := runInBackground(ctx, s.Run)
			defer stop()

			result, err := s.WorkerDispatch(callCtx, run, job)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				assert.True(t, result.Succeeded())
				assert.Equal(t, table.sent[len(table.sent)-1].ID, result.AssignmentID)
			}
			to := make([]string, 0, len(tc.to))
			for i := range table.sent {
				task := &table.sent[i]
				to = append(to, task.WorkerID)
				assert.Equal(t, "engine", task.EngineID)
				assert.Equal(t, "g-"+task.WorkerID, task.GatewayID)
				assert.Equal(t, 2, task.Attempt)
				assert.EqualValues(t, 7, task.Call.Claim)
				assert.False(t, task.Delivered)
			}
			assert.Equal(t, strings.Join(tc.to, " "), strings.Join(to, " "))
			// A look under way when the task was claimed may ask for it back once more, which the row refuses.
			assert.Equal(t, tc.closes, slices.Compact(table.closes))
			assert.Equal(t, tc.withdrawn, table.withdrawn)
			channels := make([]string, 0, len(tc.notified))
			for _, id := range tc.notified {
				channels = append(channels, GatewayChannel(id))
			}
			assert.Equal(t, strings.Join(channels, " "), strings.Join(notified, " "))
			assert.Empty(t, s.waiter.waiting)
		})
	}
}

var errDuplicate = errors.New("duplicate key")

func runInBackground(ctx context.Context, loop func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); loop(ctx) }()
	return func() { cancel(); <-done }
}

func TestSenderCompletesATask(t *testing.T) {
	t.Parallel()
	table := &taskTable{}
	s := NewSender(table, fixedWorkers{}, "engine", nil, nil)
	ctx := context.Background()
	require.NoError(t, s.CompleteWorkerTask(ctx, nil, domain.WorkerTaskStatusCompleted))
	require.NoError(t, s.CompleteWorkerTask(ctx, &workertask.Result{}, domain.WorkerTaskStatusCompleted))
	require.Error(t, s.CompleteWorkerTask(ctx, &workertask.Result{AssignmentID: "t"}, domain.WorkerTaskStatusAccepted))
	require.NoError(t, s.CompleteWorkerTask(ctx, &workertask.Result{AssignmentID: "t"}, domain.WorkerTaskStatusCompleted))
	assert.Equal(t, []string{"completed"}, table.closes)
}

// A gateway builds an assignment from the row alone, so the row has to say that the job signs its
// calls: a secret that cannot be found must refuse the task, not send it unsigned.
func TestAssignmentSigner(t *testing.T) {
	t.Parallel()
	now := time.Now()
	task := func(change func(*store.GatewayTask)) store.GatewayTask {
		gt := store.GatewayTask{
			ID: "t", RunID: "r", ProjectID: "p", Attempt: 3, Payload: []byte(`{}`),
			Call: domain.WorkerCall{JobSlug: "job", Queue: "q", Deadline: now.Add(1500 * time.Millisecond), TokenExpiresAt: now.Add(time.Minute), IdempotencyKey: "k", Claim: 9},
		}
		change(&gt)
		return gt
	}
	signer := assignmentSigner{jwtSigningKey: "key"}

	plain, err := signer.assignment(task(func(*store.GatewayTask) {}), now)
	require.NoError(t, err)
	assert.Empty(t, plain.GetHmacSignature())
	assert.EqualValues(t, 2, plain.GetTimeoutSecs())
	assert.EqualValues(t, 1500, plain.GetTimeoutMs(), "PROTO-036 the exact time, which wins over the whole seconds")
	assert.EqualValues(t, 9, plain.GetClaimGeneration())
	assert.EqualValues(t, 3, plain.GetAttempt())
	assert.Equal(t, "k", plain.GetIdempotencyKey())

	signed, err := signer.assignment(task(func(gt *store.GatewayTask) { gt.Call.Signed, gt.SigningSecret = true, "s" }), now)
	require.NoError(t, err)
	assert.NotEmpty(t, signed.GetHmacSignature())

	_, err = signer.assignment(task(func(gt *store.GatewayTask) { gt.Call.Signed = true }), now)
	require.ErrorIs(t, err, errNoAssignmentSecret)
	_, err = assignmentSigner{}.assignment(task(func(*store.GatewayTask) {}), now)
	require.ErrorIs(t, err, errNoRunTokenKey)

	late, err := signer.assignment(task(func(gt *store.GatewayTask) { gt.Call.Deadline = now.Add(-time.Second) }), now)
	require.NoError(t, err)
	assert.EqualValues(t, 1, late.GetTimeoutSecs(), "zero would mean no timeout")
	assert.EqualValues(t, 1, late.GetTimeoutMs())
}

// failingSelector cannot read the workers.
type failingSelector struct{ fixedWorkers }

func (failingSelector) Select(context.Context, Route, map[string]bool) (Choice, error) {
	return Choice{}, errors.New("connection reset")
}

func TestSenderTellsWhetherACallWasSent(t *testing.T) {
	t.Parallel()
	run := &domain.JobRun{ID: "00000000-0000-7000-8000-000000000001", ProjectID: "00000000-0000-7000-8000-000000000002", Attempt: 1, ClaimGeneration: 7}
	job := &domain.Job{Slug: "job", Queue: "q", TimeoutSecs: 60}
	one := fixedWorkers{{WorkerID: "a", GatewayID: "g-a"}}

	t.Run("WRK-251 workers that cannot be read cost no attempt", func(t *testing.T) {
		t.Parallel()
		s := NewSender(&taskTable{}, failingSelector{}, "engine", nil, func(string) {})
		_, err := s.WorkerDispatch(t.Context(), run, job)
		require.ErrorIs(t, err, ErrCallNotSent)
		require.NotErrorIs(t, err, ErrNoWorkerForQueue)
	})

	t.Run("WRK-251 a queue without a worker is not a refusal", func(t *testing.T) {
		t.Parallel()
		s := NewSender(&taskTable{}, fixedWorkers{}, "engine", nil, func(string) {})
		_, err := s.WorkerDispatch(t.Context(), run, job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		require.NotErrorIs(t, err, ErrCallNotSent)
	})

	t.Run("WRK-251 a row that was written and claimed though its statement failed is a sent call", func(t *testing.T) {
		t.Parallel()
		table := &taskTable{written: func(int, *domain.WorkerTask) store.AwaitedTask {
			return store.AwaitedTask{Status: domain.WorkerTaskStatusAssigned, Delivered: true}
		}}
		table.batch = func() ([]bool, error) { return nil, errors.New("answer lost") }
		s := NewSender(writtenAnyway{table}, one, "engine", nil, func(string) {})
		_, err := s.WorkerDispatch(t.Context(), run, job)
		require.ErrorIs(t, err, errDuplicate)
		require.NotErrorIs(t, err, ErrCallNotSent)
		assert.Zero(t, table.withdrawn)
	})
}

// writtenAnyway writes a row and reports that it did not.
type writtenAnyway struct{ *taskTable }

func (w writtenAnyway) CreateWorkerTask(ctx context.Context, task *domain.WorkerTask) error {
	_ = w.taskTable.CreateWorkerTask(ctx, task)
	return errDuplicate
}

func TestSenderTakesAnAnswerThatIsThereWhenItsCallerStops(t *testing.T) {
	t.Parallel()
	run := &domain.JobRun{ID: "00000000-0000-7000-8000-000000000001", ProjectID: "00000000-0000-7000-8000-000000000002", Attempt: 1, ClaimGeneration: 7}
	job := &domain.Job{Slug: "job", Queue: "q", TimeoutSecs: 60}
	answered := store.AwaitedTask{
		Status: domain.WorkerTaskStatusResultReceived, Delivered: true,
		Result: &domain.WorkerTaskResult{Status: string(workertask.StatusSuccess), Output: []byte(`1`)},
	}
	for name, tc := range map[string]struct {
		row      store.AwaitedTask
		listErrs []error
		want     error
	}{
		"WRK-254 a stored answer is the result":                     {row: answered},
		"WRK-254 a look that fails once is repeated":                {row: answered, listErrs: []error{errors.New("gone")}},
		"WRK-254 a task closed without an answer is not a result":   {row: store.AwaitedTask{Status: domain.WorkerTaskStatusFailed, Delivered: true}, want: context.Canceled},
		"WRK-254 a declined task is not a result":                   {row: store.AwaitedTask{Status: domain.WorkerTaskStatusFailed, Declined: true}, want: context.Canceled},
		"WRK-254 a task that is open is closed and is not a result": {row: store.AwaitedTask{Status: domain.WorkerTaskStatusAssigned, Delivered: true}, want: context.Canceled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			table := &taskTable{listErrs: tc.listErrs, written: func(int, *domain.WorkerTask) store.AwaitedTask { return tc.row }}
			// Nothing runs the waiter, so the caller stops before the sender has seen the row.
			s := NewSender(table, fixedWorkers{{WorkerID: "a", GatewayID: "g-a"}}, "engine", nil, func(string) { cancel() })
			result, err := s.WorkerDispatch(ctx, run, job)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			assert.True(t, result.Succeeded())
			assert.Equal(t, table.sent[0].ID, result.AssignmentID)
			assert.JSONEq(t, `1`, string(result.Output))
		})
	}
}
