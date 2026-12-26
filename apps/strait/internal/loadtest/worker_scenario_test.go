//go:build loadtest

package loadtest_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	straitcrypto "strait/internal/crypto"
	"strait/internal/loadtest"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// Minimal in-memory gRPC server for smoke tests.

// streamResultWait bounds how long a stream waits for the results of the tasks
// it sent before it closes.
const streamResultWait = 5 * time.Second

// awaitResults waits for want results on results, for the end of ctx, or for
// streamResultWait, whichever comes first.
func awaitResults(ctx context.Context, results <-chan struct{}, want int) {
	timeout := time.NewTimer(streamResultWait)
	defer timeout.Stop()
	for range want {
		select {
		case <-results:
		case <-ctx.Done():
			return
		case <-timeout.C:
			return
		}
	}
}

// echoWorkerServer implements workerv1.WorkerServiceServer.
// It accepts a connection, sends all remaining synthetic TaskAssignments in
// batches, collects TaskResults, and closes the stream when the shared quota
// is exhausted. This lets a small number of workers process a large batch of
// tasks quickly.
type echoWorkerServer struct {
	workerv1.UnimplementedWorkerServiceServer

	totalDispatched atomic.Int64
	totalResults    atomic.Int64
	totalToDispatch int
	t               testing.TB
}

func (s *echoWorkerServer) StreamTasks(stream workerv1.WorkerService_StreamTasksServer) error {
	concWG := tasks.New(s.t)
	ctx := stream.Context()

	// 1. Receive registration.
	reg, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.Internal, "recv registration: %v", err)
	}
	if reg.GetRegistration() == nil {
		return status.Error(codes.InvalidArgument, "expected registration")
	}

	// 2. ACK registration.
	if err := stream.Send(&workerv1.ServerMessage{
		Payload: &workerv1.ServerMessage_Ack{
			Ack: &workerv1.Acknowledged{Id: reg.GetRegistration().GetWorkerId()},
		},
	}); err != nil {
		return err
	}

	// 3. Drain results in a background goroutine so we can send more assignments.
	resultCount := make(chan struct{}, 512)
	concWG.Go(func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			if msg.GetTaskResult() != nil {
				s.totalResults.Add(1)
				select {
				case resultCount <- struct{}{}:
				default:
				}
			}
		}
	})
	// Do not wait here: returning from StreamTasks closes the stream and
	// unblocks the receive loop.

	// 4. Dispatch as many tasks as the shared quota allows, then close.
	var localSent int
	for {
		n := s.totalDispatched.Add(1)
		if int(n) > s.totalToDispatch {
			// Quota exhausted. Closing the stream at once could cut off tasks
			// still on their way to the worker, so the stream closes once each
			// task sent on it has a result, or after a bound.
			awaitResults(ctx, resultCount, localSent)
			return nil
		}
		runID := testutil.ID(fmt.Sprintf("run-%d", n))
		if err := stream.Send(&workerv1.ServerMessage{
			Payload: &workerv1.ServerMessage_TaskAssignment{
				TaskAssignment: &workerv1.TaskAssignment{
					RunId:       runID,
					JobSlug:     "smoke-job",
					Queue:       "loadtest",
					TimeoutSecs: 1, // short timeout so simulated work is fast
				},
			},
		}); err != nil {
			return err
		}
		localSent++

		// Occasionally yield to let the result drain catch up (avoids unbounded
		// backlog when send is much faster than processing).
		if localSent%16 == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Millisecond):
			}
		}
	}
}

// startTestGRPCServer starts an in-process gRPC server and returns its address.
func startTestGRPCServer(t *testing.T, srv *echoWorkerServer) string {
	t.Helper()
	concWG := tasks.New(t)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gs := grpc.NewServer()
	workerv1.RegisterWorkerServiceServer(gs, srv)
	concWG.Go(func() {
		_ = gs.Serve(ln)
	})
	t.Cleanup(func() {
		gs.GracefulStop()
		concWG.Wait()
	})
	return ln.Addr().String()
}

// Smoke tests: 100 dispatches, assert throughput > 50/sec.

// TestWorkerScenario_SmokeTest spins up a tiny in-memory gRPC server, connects
// the worker scenario to it, dispatches 100 synthetic tasks, and asserts that
// throughput exceeds 50 tasks/sec on any developer machine.
//
// Run with: go test -tags=loadtest -run TestWorkerScenario_SmokeTest -timeout 30s ./internal/loadtest/...
//
//nolint:paralleltest // it measures throughput, which tests running beside it would skew
func TestWorkerScenario_SmokeTest(t *testing.T) {
	const totalDispatches = 100

	srvImpl := &echoWorkerServer{totalToDispatch: totalDispatches, t: t}
	addr := startTestGRPCServer(t, srvImpl)

	cfg := loadtest.DefaultWorkerConfig()
	cfg.GRPCAddr = addr
	cfg.WorkerCount = 10
	cfg.SlotsPerWorker = 16
	cfg.FailRate = 0.0                       // no failures in smoke test
	cfg.HeartbeatInterval = 30 * time.Second // suppress heartbeat noise
	cfg.SimWorkMaxMs = 20                    // cap simulated work at 20ms for smoke speed

	// Context with generous timeout for slow CI boxes.
	// Workers exit cleanly when the server closes each stream (quota exhausted)
	// so elapsed time reflects actual work rather than the full deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	result, err := loadtest.RunWorkerScenario(ctx, cfg)
	require.NoError(t, err)

	t.Logf("dispatched=%d succeeded=%d failed=%d errors=%d duration=%s rps=%.1f",
		result.Dispatched, result.Succeeded, result.Failed, result.Errors,
		result.Duration, result.ThroughputRPS,
	)
	t.Run("LOAD-035 connected workers take and finish the dispatched tasks", func(t *testing.T) {
		// At least half the tasks must have been processed. The server closes
		// streams when the shared quota is hit, so workers exit cleanly; any
		// shortfall means the stream closed before the worker processed its tasks.
		assert.GreaterOrEqual(t, result.Dispatched, int64(totalDispatches/2))

		// Throughput must exceed 50 tasks/sec on any dev machine.
		// Workers exit quickly (simulated work capped at SimWorkMaxMs = 20ms) and
		// the scenario returns as soon as all wg goroutines finish.
		const minRPS = 50.0
		assert.GreaterOrEqual(t, result.ThroughputRPS, minRPS)
	})
}

// HMAC verifier tests.

// signedRunID is the run of the signed requests of these tests.
const signedRunID = "run_01maexe7erevhrvak5za36jznt"

// TestVerifyStraitDispatchSignature_CoversTheRun_LOAD006 checks that the signature is judged with the
// run of the request, as the product signs it. An endpoint that left the run out refused every call, and
// each run of the load tests failed with 401.
func TestVerifyStraitDispatchSignature_CoversTheRun_LOAD006(t *testing.T) {
	t.Parallel()

	const secret = "test-secret-32-bytes-long-enough"
	body := []byte(`{"scenario": "clean_exit"}`)
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	for _, tc := range []struct {
		name, header string
		want         error
	}{
		{name: "the run of the call", header: signedRunID},
		{name: "another run", header: "run_01maexfvz3eke92mq5fenf6t0q", want: straitcrypto.ErrBadSignature},
		{name: "no run", want: straitcrypto.ErrBadSignature},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/dispatch", strings.NewReader(string(body)))
		req.Header.Set("X-Strait-Timestamp", ts)
		req.Header.Set("X-Strait-Signature", straitcrypto.SignRequest([]byte(secret), ts, signedRunID, body))
		req.Header.Set("X-Run-Id", tc.header)
		assert.ErrorIs(t, loadtest.VerifyStraitDispatchSignature(secret, body, req), tc.want, tc.name)
	}
}

// TestVerifyStraitDispatchSignature_Valid checks that a correctly signed request passes.
func TestVerifyStraitDispatchSignature_Valid(t *testing.T) {
	t.Parallel()

	secret := "test-secret-32-bytes-long-enough"
	body := []byte(`{"run_id":"abc","payload":"hello"}`)

	ts, sig := loadtest.SignStraitDispatch(secret, signedRunID, body)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/dispatch", strings.NewReader(string(body)))
	req.Header.Set("X-Strait-Timestamp", ts)
	req.Header.Set("X-Strait-Signature", sig)
	req.Header.Set("X-Run-Id", signedRunID)
	require.NoError(t, loadtest.
		VerifyStraitDispatchSignature(secret,
			body, req),
	)
}

// TestVerifyStraitDispatchSignature_WrongSecret checks that a mismatched secret fails.
func TestVerifyStraitDispatchSignature_WrongSecret(t *testing.T) {
	t.Parallel()

	body := []byte(`{"run_id":"abc"}`)
	ts, sig := loadtest.SignStraitDispatch("correct-secret", signedRunID, body)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/dispatch", strings.NewReader(string(body)))
	req.Header.Set("X-Strait-Timestamp", ts)
	req.Header.Set("X-Strait-Signature", sig)
	req.Header.Set("X-Run-Id", signedRunID)
	require.Error(t, loadtest.
		VerifyStraitDispatchSignature("wrong-secret",
			body,
			req))
}

// TestVerifyStraitDispatchSignature_Replay checks that an old timestamp is rejected.
func TestVerifyStraitDispatchSignature_Replay(t *testing.T) {
	t.Parallel()

	secret := "test-secret"
	body := []byte(`{"run_id":"old"}`)

	// Forge a signature with a timestamp 10 minutes in the past.
	oldTS := strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10)
	sig := straitcrypto.SignRequest([]byte(secret), oldTS, signedRunID, body)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/dispatch", strings.NewReader(string(body)))
	req.Header.Set("X-Strait-Timestamp", oldTS)
	req.Header.Set("X-Strait-Signature", sig)
	req.Header.Set("X-Run-Id", signedRunID)

	err := loadtest.VerifyStraitDispatchSignature(secret, body, req)
	require.ErrorIs(t, err, straitcrypto.ErrStale)
}

// TestVerifyStraitDispatchSignature_MissingHeader checks that a missing header is rejected.
func TestVerifyStraitDispatchSignature_MissingHeader(t *testing.T) {
	t.Parallel()

	body := []byte(`{"run_id":"abc"}`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/dispatch", strings.NewReader(string(body)))

	err := loadtest.VerifyStraitDispatchSignature("secret", body, req)
	require.Error(t, err)
}

// TestVerifyStraitDispatchSignature_IntegrationReceiver_SDK063 verifies end-to-end signing
// by spinning up a real HTTP server with a HMAC-verifying handler.
func TestVerifyStraitDispatchSignature_IntegrationReceiver_SDK063(t *testing.T) {
	t.Parallel()

	secret := "integration-test-secret"
	var gotBody []byte
	var handlerErr error

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			handlerErr = err
			http.Error(w, "read error", http.StatusBadRequest)
			return
		}
		if err := loadtest.VerifyStraitDispatchSignature(secret, body, r); err != nil {
			handlerErr = err
			http.Error(w, "signature error", http.StatusUnauthorized)
			return
		}
		gotBody = body
		w.WriteHeader(http.StatusOK)
	})

	ts := httptest.NewServer(handler)
	defer ts.Close()

	body := []byte(`{"run_id":"integration-run","job":"smoke-job"}`)
	tsValue, sig := loadtest.SignStraitDispatch(secret, signedRunID, body)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/dispatch", strings.NewReader(string(body)))
	require.NoError(t, err)

	req.Header.Set("X-Strait-Timestamp", tsValue)
	req.Header.Set("X-Strait-Signature", sig)
	req.Header.Set("X-Run-Id", signedRunID)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()
	require.NoError(t, handlerErr)
	assert.Equal(t, http.StatusOK,

		resp.
			StatusCode,
	)
	assert.Equal(t, string(
		body,
	), string(gotBody))

	// Now send with wrong secret; must get 401.
	badTS, badSig := loadtest.SignStraitDispatch("wrong-secret", signedRunID, body)
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/dispatch", strings.NewReader(string(body)))
	req2.Header.Set("X-Strait-Timestamp", badTS)
	req2.Header.Set("X-Strait-Signature", badSig)
	req2.Header.Set("X-Run-Id", signedRunID)
	resp2, err := http.DefaultClient.Do(req2)
	require.NoError(t, err)

	defer resp2.Body.Close()
	assert.Equal(t, http.StatusUnauthorized,

		resp2.
			StatusCode)
}

// gRPC client connectivity tests.

// TestGRPCClientConnect_Insecure verifies the gRPC client can dial the test server.
func TestGRPCClientConnect_Insecure(t *testing.T) {
	t.Parallel()

	srvImpl := &echoWorkerServer{totalToDispatch: 0, t: t}
	addr := startTestGRPCServer(t, srvImpl)

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	defer conn.Close()

	client := workerv1.NewWorkerServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.StreamTasks(ctx)
	require.NoError(t, err)

	// Send registration.
	err = stream.Send(&workerv1.WorkerMessage{
		Payload: &workerv1.WorkerMessage_Registration{
			Registration: &workerv1.WorkerRegistration{
				WorkerId:       "test-worker-connect",
				Name:           "test",
				Queues:         []string{"q1"},
				SlotsTotal:     4,
				SlotsAvailable: 4,
			},
		},
	})
	require.NoError(t, err)

	// Receive ACK.
	msg, err := stream.Recv()
	require.NoError(t, err)
	assert.NotNil(t, msg.GetAck())
}
