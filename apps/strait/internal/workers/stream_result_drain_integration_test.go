//go:build integration

package workers

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// resultAfterSendFailureStream is a worker stream whose server-to-worker send
// fails after the registration ack, and which hands the worker's result to the
// receive loop only once that send failure has been reported. It reproduces a
// stream that the send loop ends before the receive loop reads a result that
// the worker sent ahead of closing.
type resultAfterSendFailureStream struct {
	ctx        context.Context
	registered chan struct{}
	sendFailed chan struct{}
	result     *workerv1.TaskResult
	// settle is how long the receive side waits after the send failure, so the
	// stream end reaches cleanup before the result is read.
	settle time.Duration

	mu       sync.Mutex
	sends    int
	recvs    int
	failOnce sync.Once
	regOnce  sync.Once
	reg      *workerv1.WorkerRegistration
}

func (s *resultAfterSendFailureStream) Context() context.Context { return s.ctx }

func (s *resultAfterSendFailureStream) Send(*workerv1.ServerMessage) error {
	s.mu.Lock()
	s.sends++
	first := s.sends == 1
	s.mu.Unlock()
	if first {
		s.regOnce.Do(func() { close(s.registered) })
		return nil
	}
	s.failOnce.Do(func() { close(s.sendFailed) })
	return errors.New("transport closed")
}

func (s *resultAfterSendFailureStream) Recv() (*workerv1.WorkerMessage, error) {
	s.mu.Lock()
	s.recvs++
	n := s.recvs
	s.mu.Unlock()
	switch n {
	case 1:
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: s.reg}}, nil
	case 2:
		select {
		case <-s.sendFailed:
		case <-s.ctx.Done():
			return nil, s.ctx.Err()
		}
		time.Sleep(s.settle)
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: s.result}}, nil
	default:
		return nil, io.EOF
	}
}

func (s *resultAfterSendFailureStream) SetHeader(metadata.MD) error  { return nil }
func (s *resultAfterSendFailureStream) SendHeader(metadata.MD) error { return nil }
func (s *resultAfterSendFailureStream) SetTrailer(metadata.MD)       {}
func (s *resultAfterSendFailureStream) SendMsg(any) error            { return nil }
func (s *resultAfterSendFailureStream) RecvMsg(any) error            { return nil }

// TestIntegration_StreamTasks_ResultReadAfterStreamEnd covers a worker whose
// result is still unread when the send loop reports the end of the stream.
func TestIntegration_StreamTasks_ResultReadAfterStreamEnd(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	const rawKey = "strait_resultDrainTestKey"
	projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
	workerID := "worker-" + uuid.Must(uuid.NewV7()).String()
	runID := uuid.Must(uuid.NewV7()).String()
	taskID := uuid.Must(uuid.NewV7()).String()
	seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)

	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
	executing := domain.RunStateRunning
	run := testutil.BuildRun(job, &testutil.RunOpts{ID: &runID, Status: &executing})
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx, run))
	require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{
		ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "h",
		Version: "1.0", Status: domain.WorkerStatusActive,
	}))
	require.NoError(t, q.CreateWorkerTask(ctx, &domain.WorkerTask{
		ID: taskID, WorkerID: workerID, RunID: runID, ProjectID: projectID,
		Status: domain.WorkerTaskStatusAssigned,
	}))

	svc := fallbackService(q)
	resultCh, ok := svc.resultChannels.tryRegister(runID, projectID, workerID, taskID, 1)
	require.True(t, ok)

	streamCtx, cancel := context.WithCancel(metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+rawKey)))
	defer cancel()
	stream := &resultAfterSendFailureStream{
		ctx:        streamCtx,
		registered: make(chan struct{}),
		sendFailed: make(chan struct{}),
		result:     assignedTaskResult(runID, taskID, "success"),
		settle:     150 * time.Millisecond,
		reg: &workerv1.WorkerRegistration{
			ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: "drain", Hostname: "h", SdkVersion: "1.0.0", SdkLanguage: "go",
			Queues: []string{"default"}, SlotsTotal: 1, SlotsAvailable: 1,
		},
	}

	done := make(chan error, 1)
	go func() { done <- svc.StreamTasks(stream) }()

	select {
	case <-stream.registered:
	case <-time.After(10 * time.Second):
		require.Fail(t, "the worker was not registered")
	}
	var sendCh chan<- *workerv1.ServerMessage
	require.Eventually(t, func() bool {
		for _, w := range svc.registry.Snapshot() {
			if w.WorkerID == workerID {
				sendCh = w.SendCh
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	sendCh <- &workerv1.ServerMessage{}

	select {
	case err := <-done:
		require.ErrorContains(t, err, "transport closed")
	case <-time.After(15 * time.Second):
		require.Fail(t, "StreamTasks did not return")
	}

	t.Run("DUR-045 a result still unread when the send loop ends the stream is recorded before cleanup", func(t *testing.T) {
		select {
		case got := <-resultCh:
			require.NotNil(t, got, "the dispatcher was released without the result")
			assert.Equal(t, workertask.StatusSuccess, got.status)
		default:
			require.Fail(t, "the result was dropped by stream cleanup")
		}
		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
		got, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, got.Status, "the run was requeued after its result arrived")
	})
}
