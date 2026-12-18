//go:build integration

package workers

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// limitedGateway is one gateway over the shared database and Redis. refresh is the pass that
// cmd/strait runs on an interval.
func limitedGateway(t *testing.T, env *testutil.TestEnv, config string) (client workerv1.WorkerServiceClient, refresh func()) {
	t.Helper()
	parsed, err := usage.ParseLimits(config)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.NewMemoryStore(), Limits: parsed, Mode: usage.ModeEnforce})
	require.NoError(t, err)
	queries := store.New(env.DB.Pool)
	limits := usage.NewGatewayLimits(svc, queries)
	srv, err := NewServer(testConfig(), queries, &noopPublisher{}, WithConnectionLimit(usage.NewConnectionLimiter(limits, env.Redis.Client)))
	require.NoError(t, err)
	stopWork := srv.startStreamWork(t.Context())
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.gs.Serve(ln)
	}()
	t.Cleanup(func() {
		srv.gs.Stop()
		<-done
		stopWork()
	})
	return dialTransport(t, ln.Addr().String()), func() { limits.Refresh(t.Context()) }
}

// openWorker opens a stream and registers it. It returns the stream once it is connected, or
// the refusal.
func openWorker(t *testing.T, client workerv1.WorkerServiceClient, rawKey, workerID string) (workerv1.WorkerService_StreamTasksClient, context.CancelFunc, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+rawKey))
	t.Cleanup(cancel)
	stream, err := client.StreamTasks(ctx)
	require.NoError(t, err)
	_ = stream.Send(registrationWithVersionFor(workerID))
	for {
		msg, err := stream.Recv()
		if err != nil {
			return stream, cancel, err
		}
		if msg.GetConnected() != nil {
			return stream, cancel, nil
		}
	}
}

func registrationWithVersionFor(workerID string) *workerv1.WorkerMessage {
	msg := registrationWithVersion(testProtocolVersion)
	msg.GetRegistration().WorkerId = workerID
	return msg
}

func requireQuota(t *testing.T, stream workerv1.WorkerService_StreamTasksClient, err error, limit string) {
	t.Helper()
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, refusalOf(t, err).GetCode())
	assert.Equal(t, []string{limit}, stream.Trailer().Get("x-ratelimit-limit"))
}

func TestIntegration_StreamLimitsFollowTheProjectSettings(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	projectID, otherID := testutil.ID("proj-limits"), testutil.ID("proj-limits-other")
	const rawKey, otherKey = "strait_streamLimitsKey", "strait_streamLimitsOtherKey"
	seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-limits"), rawKey)
	seedGRPCAPIKey(t, ctx, q, otherID, testutil.ID("key-limits-other"), otherKey)
	set := func(column string, value int) {
		_, err := env.DB.Pool.Exec(ctx, `
			INSERT INTO project_settings (project_id, `+column+`) VALUES ($1, $2)
			ON CONFLICT (project_id) DO UPDATE SET `+column+` = $2`, projectID, value)
		require.NoError(t, err)
	}
	set("max_workers", 1)
	first, refreshFirst := limitedGateway(t, env, "")
	second, refreshSecond := limitedGateway(t, env, "")

	// SDK-084: one count for the project, whichever gateway the worker reaches.
	_, closeFirst, err := openWorker(t, first, rawKey, "w1")
	require.NoError(t, err)
	refused, _, err := openWorker(t, second, rawKey, "w2")
	requireQuota(t, refused, err, "1")
	_, _, err = openWorker(t, second, otherKey, "w1")
	require.NoError(t, err, "another project has its own count")

	// SDK-084: a raised limit needs no restart.
	set("max_workers", 2)
	refreshFirst()
	refreshSecond()
	_, _, err = openWorker(t, second, rawKey, "w2")
	require.NoError(t, err)

	// SDK-084: so does a lowered one, which closes no open stream.
	set("max_workers_per_key", 1)
	refreshFirst()
	refused, _, err = openWorker(t, first, rawKey, "w3")
	requireQuota(t, refused, err, "2")
	set("max_workers", 100)
	refreshFirst()
	refused, _, err = openWorker(t, first, rawKey, "w3")
	requireQuota(t, refused, err, "1")

	// A stream that ends gives its place back.
	set("max_workers_per_key", 2)
	refreshFirst()
	closeFirst()
	require.Eventually(t, func() bool {
		_, _, err := openWorker(t, first, rawKey, "w3")
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)
}

// WRK-048: a changed message limit paces a stream that is already open, and what is not
// counted passes.
func TestIntegration_MessageLimitChangesOnAnOpenStream(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	projectID := testutil.ID("proj-message-limit")
	const rawKey = "strait_messageLimitKey"
	seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-message-limit"), rawKey)
	client, refresh := limitedGateway(t, env, "")
	stream, _, err := openWorker(t, client, rawKey, "w1")
	require.NoError(t, err)

	// An unknown payload is refused on arrival and the fifth in a minute ends the stream, so
	// sending five shows when everything before them was read.
	_, err = env.DB.Pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, worker_messages_per_second) VALUES ($1, 50)
		ON CONFLICT (project_id) DO UPDATE SET worker_messages_per_second = 50`, projectID)
	require.NoError(t, err)
	refresh()
	started := time.Now()
	for range 150 {
		require.NoError(t, stream.Send(logLineMessage("run-1")))
	}
	for range maxMalformedMessagesPerWindow {
		_ = stream.Send(&workerv1.WorkerMessage{})
	}
	// Each one before the fifth is answered on the open stream.
	answers := 0
	msg, err := stream.Recv()
	for ; err == nil; msg, err = stream.Recv() {
		answers++
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, msg.GetError().GetCode())
		assert.Equal(t, "payload", msg.GetError().GetField())
	}

	assert.Less(t, answers, maxMalformedMessagesPerWindow)
	assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, refusalOf(t, err).GetCode())
	assert.InDelta(t, time.Second, time.Since(started), float64(500*time.Millisecond), "fifty lines over a burst of a hundred")
}
