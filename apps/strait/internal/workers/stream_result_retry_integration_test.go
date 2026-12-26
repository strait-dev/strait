//go:build integration

package workers

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// refuseResultWrites makes the database fail the next writes that store a worker
// result, as it does while it restarts. It returns a function that ends that.
func refuseResultWrites(t *testing.T, ctx context.Context, env *testutil.TestEnv, writes int) func() {
	t.Helper()
	stop := func() {
		_, err := env.DB.Pool.Exec(ctx, `
			DROP TRIGGER IF EXISTS refuse_result ON worker_tasks;
			DROP FUNCTION IF EXISTS refuse_result();
			DROP SEQUENCE IF EXISTS refused_results`)
		require.NoError(t, err)
	}
	stop()
	// A sequence keeps counting when the statement it is read in fails.
	_, err := env.DB.Pool.Exec(ctx, fmt.Sprintf(`
		CREATE SEQUENCE refused_results;
		CREATE FUNCTION refuse_result() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
		BEGIN
			IF nextval('refused_results') <= %d THEN
				RAISE EXCEPTION 'the database system is shutting down' USING ERRCODE = '57P03';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER refuse_result BEFORE UPDATE ON worker_tasks FOR EACH ROW
			WHEN (NEW.result_status IS NOT NULL AND OLD.result_status IS NULL)
			EXECUTE FUNCTION refuse_result()`, writes))
	require.NoError(t, err)
	t.Cleanup(stop)
	return stop
}

// workerStream is a worker stream a test drives message by message.
type workerStream struct {
	resultAfterSendFailureStream

	ctx      context.Context //nolint:containedctx // It is the stream's context.
	toServer chan *workerv1.WorkerMessage
	toWorker chan *workerv1.ServerMessage
}

func (s *workerStream) Context() context.Context { return s.ctx }

func (s *workerStream) Send(msg *workerv1.ServerMessage) error {
	s.toWorker <- msg
	return nil
}

func (s *workerStream) Recv() (*workerv1.WorkerMessage, error) {
	select {
	case msg := <-s.toServer:
		return msg, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func TestIntegration_AResultTheDatabaseDoesNotTakeAtOnce(t *testing.T) {
	ctx := context.Background()

	t.Run("WRK-194 a waiting dispatch gets a result whose first writes failed", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		svc := fallbackService(q)
		waiting, ok := svc.resultChannels.tryRegister(runID, projectID, workerID, taskID, 1)
		require.True(t, ok)
		refuseResultWrites(t, ctx, env, 2)

		require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

		require.Len(t, waiting, 1, "the result was dropped")
		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
	})

	t.Run("WRK-195 a result no dispatch waits for is stored after its first writes failed", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		svc := &workerService{queries: q, pub: &noopPublisher{}, registry: NewConnectionRegistry()}
		refuseResultWrites(t, ctx, env, 2)

		require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))

		task, err := q.GetWorkerTask(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
	})

	t.Run("WRK-195 the sweep takes a result whose finalizer failed", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		svc := fallbackServiceWithFinalizer(q, &recordingRunFinalizer{err: errors.New("the database is away")})

		require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, assignedTaskResult(runID, taskID, "success")))
		RecoverLateResults(ctx, q, func() WorkerRunResultFinalizer { return &storeRunFinalizer{q: q} }, -time.Minute)

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, run.Status)
	})

	t.Run("WRK-196 a result that stays unstored closes the stream and is taken from the reconnect", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		const rawKey = "strait_resultRetryTestKey"
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		workerID := "worker-" + uuid.Must(uuid.NewV7()).String()
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
		running := domain.RunStateRunning
		run := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
		run.ExecutionMode = domain.ExecutionModeWorker
		run.Attempt = 1
		require.NoError(t, q.CreateRun(ctx, run))

		svc := fallbackService(q)
		svc.resultRetryWindow = 300 * time.Millisecond
		queue := job.Queue
		if queue == "" {
			queue = "default"
		}
		job.Queue = queue
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		connect := func(wg *tasks.Group, inFlight ...*workerv1.InFlightTask) (*workerStream, chan error) {
			stream := &workerStream{
				ctx:      metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+rawKey)),
				toServer: make(chan *workerv1.WorkerMessage, 4),
				toWorker: make(chan *workerv1.ServerMessage, 4),
			}
			stream.toServer <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
				ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: "retry", Hostname: "h", SdkVersion: "1.0.0", SdkLanguage: "go",
				Queues: []string{queue}, SlotsTotal: 1, SlotsAvailable: 1, InFlightTasks: inFlight,
			}}}
			closed := make(chan error, 1)
			wg.Go(func() { closed <- svc.StreamTasks(stream) })
			return stream, closed
		}
		next := func(stream *workerStream) *workerv1.ServerMessage {
			select {
			case msg := <-stream.toWorker:
				return msg
			case <-ctx.Done():
				require.FailNow(t, "the server sent nothing")
				return nil
			}
		}

		streams, dispatches := tasks.New(t), tasks.New(t)
		defer streams.Wait()
		defer cancel()
		first, firstClosed := connect(streams)
		require.NotNil(t, next(first).GetAck())
		require.NotNil(t, next(first).GetConnected())

		dispatcher := NewWorkerDispatcher(svc.registry, q, "test-jwt-key", svc.resultChannels)
		var answered supersedeOutcome
		dispatches.Go(func() { answered.result, answered.err = dispatcher.WorkerDispatch(ctx, run, job) })
		assignment := next(first).GetTaskAssignment()
		require.NotNil(t, assignment)

		accept := refuseResultWrites(t, context.Background(), env, 1_000_000)
		first.toServer <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{
			TaskResult: assignedTaskResult(run.ID, assignment.GetAssignmentId(), "success"),
		}}
		select {
		case err := <-firstClosed:
			require.ErrorIs(t, err, errTaskResultNotStored)
			assert.Equal(t, codes.Unavailable, status.Code(err), "a code the worker reconnects on")
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the stream stayed open with the result lost")
		}
		task, err := q.GetWorkerTask(ctx, assignment.GetAssignmentId())
		require.NoError(t, err)
		require.Equal(t, domain.WorkerTaskStatusAssigned, task.Status, "the assignment has to stay open for the result")

		accept()
		_, _ = connect(streams, &workerv1.InFlightTask{
			RunId: run.ID, AssignmentId: assignment.GetAssignmentId(), Attempt: 1, Status: "completed", OutputJson: []byte(`{"n":1}`),
		})
		dispatches.Wait()

		require.NoError(t, answered.err)
		assert.Equal(t, assignment.GetAssignmentId(), answered.result.AssignmentID)
		assert.JSONEq(t, `{"n":1}`, string(answered.result.Output))
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, got.Attempt, "the finished work is not run again")
	})

	t.Run("WRK-197 a result the database refuses is not tried again and leaves the stream open", func(t *testing.T) {
		env := cleanIntegrationEnv(t, ctx)
		q := store.New(env.DB.Pool)
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		result := assignedTaskResult(runID, taskID, "success")
		result.OutputJson = []byte(`{"text":"\u0000"}`)

		started := time.Now()
		require.NoError(t, fallbackService(q).handleTaskResult(ctx, workerID, projectID, result))

		assert.Less(t, time.Since(started), 5*time.Second)
	})
}

// PostgreSQL stores no NUL, neither in text nor in jsonb, and no text that is not UTF-8.
func TestIntegration_AResultPostgresCannotStoreFailsTheAttempt(t *testing.T) {
	ctx := context.Background()
	results := map[string]struct {
		status, message, output string
	}{
		"a NUL in the output":     {status: "success", output: `{"text":"\u0000"}`},
		"an output not in UTF-8":  {status: "success", output: "{\"text\":\"\xff\"}"},
		"a NUL in the error text": {status: "failed", message: "broken \x00 pipe"},
	}
	for name, sent := range results {
		t.Run("WRK-211 "+name+" fails the attempt a dispatch waits for", func(t *testing.T) {
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			svc := fallbackService(q)
			waiting, ok := svc.resultChannels.tryRegister(runID, projectID, workerID, taskID, 1)
			require.True(t, ok)
			result := assignedTaskResult(runID, taskID, sent.status)
			result.ErrorMessage, result.OutputJson = sent.message, []byte(sent.output)

			require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, result))

			require.Len(t, waiting, 1, "the run waits for its timeout")
			got := (<-waiting).result()
			assert.Equal(t, taskID, got.AssignmentID)
			assert.Equal(t, workertask.StatusFailed, got.Status)
			assert.Equal(t, unstorableWorkerResultError, got.Error)
			assert.Empty(t, got.Output)
		})

		t.Run("WRK-211 "+name+" fails the attempt no dispatch waits for", func(t *testing.T) {
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			finalizer := &recordingRunFinalizer{}
			result := assignedTaskResult(runID, taskID, sent.status)
			result.ErrorMessage, result.OutputJson = sent.message, []byte(sent.output)

			require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).handleTaskResult(ctx, workerID, projectID, result))

			requireUnstorableResult(t, ctx, q, finalizer, taskID)
		})

		t.Run("WRK-211 "+name+" fails the attempt a reconnecting worker reports", func(t *testing.T) {
			env := cleanIntegrationEnv(t, ctx)
			q := store.New(env.DB.Pool)
			projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
			finalizer := &recordingRunFinalizer{}
			status := sent.status
			if status == "success" {
				status = "completed"
			}

			require.NoError(t, fallbackServiceWithFinalizer(q, finalizer).reconcileInFlightTasks(ctx, workerID, projectID, []*workerv1.InFlightTask{{
				RunId: runID, AssignmentId: taskID, Attempt: 1, Status: status, ErrorMessage: sent.message, OutputJson: []byte(sent.output),
			}}))

			requireUnstorableResult(t, ctx, q, finalizer, taskID)
		})
	}
}

func requireUnstorableResult(t *testing.T, ctx context.Context, q *store.Queries, finalizer *recordingRunFinalizer, taskID string) {
	t.Helper()
	require.Len(t, finalizer.calls, 1, "the run waits for its timeout")
	assert.Equal(t, "failed", finalizer.calls[0].status)
	assert.Equal(t, unstorableWorkerResultError, finalizer.calls[0].errorMessage)
	assert.Empty(t, finalizer.calls[0].output)
	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t, err)
	assert.Equal(t, domain.WorkerTaskStatusFailed, task.Status)
}
