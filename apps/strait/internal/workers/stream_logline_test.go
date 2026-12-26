//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package workers

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// openTaskDB answers the two statements the log line and result handlers run:
// the ownership lookup and the result handoff, which closes the task.
type openTaskDB struct {
	mu      sync.Mutex
	open    map[string]string // run ID -> project and worker of the open task
	lookups int
	// away makes a lookup wait for the end of its context, as an exhausted pool does.
	away bool
}

func (d *openTaskDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "result_received_at = NOW()") {
		return scanResult{}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lookups++
	if d.away {
		<-ctx.Done()
		return scanResult{err: ctx.Err()}
	}
	workerID, _ := args[0].(string)
	projectID, _ := args[1].(string)
	runID, _ := args[2].(string)
	if d.open[runID] == projectID+"/"+workerID {
		return scanResult{}
	}
	return scanResult{err: pgx.ErrNoRows}
}

func (d *openTaskDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (d *openTaskDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, pgx.ErrNoRows
}

func (d *openTaskDB) setOpen(runID, projectID, workerID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.open == nil {
		d.open = map[string]string{}
	}
	d.open[runID] = projectID + "/" + workerID
}

func (d *openTaskDB) lookupCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lookups
}

type scanResult struct{ err error }

func (r scanResult) Scan(...any) error { return r.err }

// batchRecorder is a publisher that records every publish call as one batch.
// While gate is set, a publish waits for it to be closed.
type batchRecorder struct {
	mu      sync.Mutex
	batches [][]pubsub.PubSubMessage
	gate    chan struct{}
	entered chan struct{}
}

func (p *batchRecorder) Publish(ctx context.Context, channel string, data []byte) error {
	return p.PublishBatch(ctx, []pubsub.PubSubMessage{{Channel: channel, Data: data}})
}

func (p *batchRecorder) PublishBatch(_ context.Context, messages []pubsub.PubSubMessage) error {
	if p.entered != nil {
		p.entered <- struct{}{}
	}
	if p.gate != nil {
		<-p.gate
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.batches = append(p.batches, append([]pubsub.PubSubMessage(nil), messages...))
	return nil
}

func (p *batchRecorder) Subscribe(context.Context, string) (*pubsub.Subscription, error) {
	return nil, nil
}

func (p *batchRecorder) Close() error { return nil }

// lines returns the message of every published log line, in publish order.
func (p *batchRecorder) lines(t *testing.T) []string {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, batch := range p.batches {
		for _, msg := range batch {
			var line struct {
				Message string `json:"message"`
			}
			require.NoError(t, json.Unmarshal(msg.Data, &line))
			out = append(out, line.Message)
		}
	}
	return out
}

type logLineFixture struct {
	svc        *workerService
	dispatcher *WorkerDispatcher
	db         *openTaskDB
	pub        *batchRecorder
	sendCh     chan *workerv1.ServerMessage
}

func newLogLineFixture(t *testing.T) *logLineFixture {
	t.Helper()
	f := &logLineFixture{db: &openTaskDB{}, pub: &batchRecorder{}, sendCh: make(chan *workerv1.ServerMessage, 4)}
	registry := NewConnectionRegistry()
	registerDispatchTestWorker(t, registry, f.sendCh)
	resultChannels := NewResultChannelRegistry()
	f.svc = &workerService{
		queries:        store.New(f.db),
		pub:            f.pub,
		registry:       registry,
		resultChannels: resultChannels,
	}
	f.dispatcher = &WorkerDispatcher{
		registry:       registry,
		queries:        newFakeWorkerDispatchQueries(),
		jwtSigningKey:  "test-jwt-key",
		resultChannels: resultChannels,
	}
	return f
}

// dispatch assigns runID to the fixture's worker and returns the assignment. The
// dispatch keeps waiting for a result until the test ends or one arrives.
func (f *logLineFixture) dispatch(t *testing.T, runID string) (assignment *workerv1.TaskAssignment, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := f.dispatcher.WorkerDispatch(ctx,
			&domain.JobRun{ID: runID, ProjectID: "proj-a", JobID: "job-1", Attempt: 1},
			&domain.Job{ID: "job-1", Queue: "q", Slug: "my-job", TimeoutSecs: 60})
		done <- err
	}()
	t.Cleanup(cancel)
	select {
	case msg := <-f.sendCh:
		return msg.GetTaskAssignment(), done
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no assignment was sent")
		return nil, nil
	}
}

func (f *logLineFixture) log(t *testing.T, workerID, projectID, runID, message string) {
	t.Helper()
	require.NoError(t, f.svc.handleLogLine(context.Background(), workerID, projectID,
		&workerv1.LogLine{RunId: runID, Level: "info", Message: message}))
}

func TestHandleLogLineOwnership(t *testing.T) {
	t.Parallel()

	t.Run("WRK-061 a database that does not answer holds the receive loop for a second, not for the outage", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := newLogLineFixture(t)
			f.dispatch(t, "run-1")
			f.db.setOpen("run-2", "proj-a", "w1")
			f.db.away = true
			started := time.Now()

			for range 50 {
				f.log(t, "w1", "proj-a", "run-2", "lost")
			}
			f.log(t, "w1", "proj-a", "run-1", "known")

			assert.Equal(t, logLookupTimeout, time.Since(started))
			assert.Equal(t, 1, f.db.lookupCount())
			assert.Equal(t, []string{"known"}, f.pub.lines(t), "a run of this stream needs no lookup")

			f.db.away = false
			time.Sleep(logLookupPause)
			f.log(t, "w1", "proj-a", "run-2", "back")
			assert.Equal(t, []string{"known", "back"}, f.pub.lines(t))
		})
	})

	t.Run("WRK-061 a line of a run dispatched to this stream is published without a query", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.dispatch(t, "run-1")

		for range 3 {
			f.log(t, "w1", "proj-a", "run-1", "working")
		}

		assert.Equal(t, []string{"working", "working", "working"}, f.pub.lines(t))
		assert.Zero(t, f.db.lookupCount())
	})

	t.Run("WRK-155 a line of another worker or project for a dispatched run is dropped", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.dispatch(t, "run-1")
		require.NoError(t, f.svc.registry.Register(makeWorker("w2", "proj-a", "key-2", []string{"q"}, 1)))
		require.NoError(t, f.svc.registry.Register(makeWorker("w1", "proj-b", "key-3", []string{"q"}, 1)))

		f.log(t, "w2", "proj-a", "run-1", "forged")
		f.log(t, "w1", "proj-b", "run-1", "forged")

		assert.Empty(t, f.pub.lines(t))
	})

	t.Run("WRK-061 a run this node did not dispatch is looked up once, not per line", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.db.setOpen("run-elsewhere", "proj-a", "w1")

		for range 100 {
			f.log(t, "w1", "proj-a", "run-elsewhere", "owned")
			f.log(t, "w1", "proj-a", "run-foreign", "foreign")
		}

		assert.Len(t, f.pub.lines(t), 100)
		assert.Equal(t, 2, f.db.lookupCount())
	})

	t.Run("WRK-061 a dispatch overrides an earlier refused lookup", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.log(t, "w1", "proj-a", "run-1", "too early")
		f.dispatch(t, "run-1")

		f.log(t, "w1", "proj-a", "run-1", "assigned")

		assert.Equal(t, []string{"assigned"}, f.pub.lines(t))
	})

	t.Run("WRK-061 a reconnect under the same worker keeps its dispatched runs", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.dispatch(t, "run-1")
		require.NoError(t, f.svc.registry.Register(makeWorker("w1", "proj-a", "key-1", []string{"q"}, 4)))

		f.log(t, "w1", "proj-a", "run-1", "after reconnect")

		assert.Equal(t, []string{"after reconnect"}, f.pub.lines(t))
		assert.Zero(t, f.db.lookupCount())
	})

	t.Run("WRK-061 a line after the dispatch was canceled is dropped", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := f.dispatcher.WorkerDispatch(ctx,
				&domain.JobRun{ID: "run-1", ProjectID: "proj-a", JobID: "job-1", Attempt: 1},
				&domain.Job{ID: "job-1", Queue: "q", Slug: "my-job", TimeoutSecs: 60})
			done <- err
		}()
		<-f.sendCh
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)

		f.log(t, "w1", "proj-a", "run-1", "late")

		assert.Empty(t, f.pub.lines(t))
	})

	t.Run("WRK-061 the lines of a run are published before its result is handed off, and later ones are dropped", func(t *testing.T) {
		t.Parallel()
		f := newLogLineFixture(t)
		f.pub.gate = make(chan struct{})
		f.svc.logs = newLogPublisher(f.pub, 16)
		stop := runLogPublisher(t, f.svc.logs)
		defer stop()
		assignment, dispatched := f.dispatch(t, "run-1")
		f.log(t, "w1", "proj-a", "run-1", "last words")

		handled := make(chan error, 1)
		go func() {
			handled <- f.svc.handleTaskResult(context.Background(), "w1", "proj-a", &workerv1.TaskResult{
				RunId: "run-1", AssignmentId: assignment.GetAssignmentId(), Attempt: assignment.GetAttempt(), Status: "success",
			})
		}()
		select {
		case err := <-dispatched:
			require.FailNow(t, "the result was handed off while a log line was still queued", "dispatch error: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		close(f.pub.gate)
		require.NoError(t, <-handled)
		require.NoError(t, <-dispatched)

		f.log(t, "w1", "proj-a", "run-1", "after the result")
		f.svc.logs.drain(context.Background(), grpcWorkerLogChannel("run-1"))

		assert.Equal(t, []string{"last words"}, f.pub.lines(t))
	})
}
