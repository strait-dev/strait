//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// connectedWorker seeds a project with one worker key, kind names them, and
// connects a worker with it.
type connectedWorker struct {
	*liveStream

	projectID string
	keyID     string
}

func connectTokenWorker(t *testing.T, ctx context.Context, q *store.Queries, svc *workerService, kind string) connectedWorker {
	t.Helper()
	projectID, keyID, rawKey := testutil.ID("proj-"+kind), testutil.ID("key-"+kind), "strait_"+kind+"Key"
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + projectID, Name: kind}))
	require.NoError(t, q.CreateAPIKey(ctx, &domain.APIKey{
		ID: keyID, ProjectID: projectID, Name: kind, KeyHash: hashGRPCAPIKey(rawKey), KeyPrefix: "strait",
		Scopes: []string{domain.PermissionWorkersConnect},
	}))
	return connectedWorker{
		liveStream: startLiveStream(t, svc, rawKey, "worker-"+kind, []string{"default"}, 1), projectID: projectID, keyID: keyID,
	}
}

func (w connectedWorker) sendRefresh(token string) {
	w.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TokenRefresh{TokenRefresh: &workerv1.TokenRefresh{Token: token}}})
}

func (w connectedWorker) token() string { return w.connected.GetConnectionToken().GetToken() }

func TestIntegration_ConnectionToken(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("WRK-001 SDK-069 a key with only the worker scope connects and gets a token", func(t *testing.T) {
		svc := newIntegrationService(q, &noopPublisher{})
		worker := connectTokenWorker(t, ctx, q, svc, "wrk001")
		defer worker.cancel()

		claims, err := straitcrypto.ParseConnectionToken(testTokenSigningKey, worker.token(), time.Now())
		require.NoError(t, err)
		assert.Equal(t, straitcrypto.ConnectionTokenClaims{
			ProjectID: worker.projectID, WorkerID: worker.workerID, APIKeyID: worker.keyID,
		}, claims)
		assert.LessOrEqual(t, time.Until(worker.connected.GetConnectionToken().GetExpiresAt().AsTime()), connectionTokenTTL)
		var events int
		require.Eventually(t, func() bool {
			require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = $2`,
				worker.projectID, domain.AuditActionWorkerConnected).Scan(&events))
			return events == 1
		}, 5*time.Second, 20*time.Millisecond, "the connect writes one audit event")
	})

	for name, tc := range map[string]struct {
		kind, stated string
		notice       bool
	}{
		"WRK-019 SDK-073 the current version connects and is recorded":                {"wrk019", "1.1", false},
		"WRK-020 SDK-073 the previous version connects with a notice and is recorded": {"wrk020", "1.0", true},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newIntegrationService(q, &noopPublisher{})
			svc.releases = mustReleases(t, "1.0", "1.1")
			projectID, rawKey := testutil.ID("proj-"+tc.kind), "strait_"+tc.kind+"Key"
			seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+tc.kind), rawKey)
			streamCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			stream := newBlockingWorkerStream(streamCtx, rawKey)
			stream.recvCh <- registrationWithVersion(tc.stated)
			done := make(chan error, 1)
			go func() { done <- svc.StreamTasks(stream) }()
			live := &liveStream{stream: stream, done: done, workerID: "worker-1", cancel: cancel}

			require.NotNil(t, live.next(t).GetAck(), "the registration answer comes first")
			connected := live.next(t).GetConnected()
			require.NotNil(t, connected)
			assert.Equal(t, "1.1", connected.GetProtocolVersion())
			assert.Equal(t, tc.notice, connected.GetUpgradeNotice() != "")
			assert.Equal(t, tc.stated, workerRowVersion(t, ctx, env, projectID, "worker-1"))
			cancel()
			live.requireEnds(t, 5*time.Second) //nolint:errcheck // Only that it ends matters here.
		})
	}

	t.Run("WRK-021 WRK-147 a refused version leaves no worker row", func(t *testing.T) {
		svc := newIntegrationService(q, &noopPublisher{})
		svc.releases = mustReleases(t, "1.0", "1.1", "1.2")
		projectID := testutil.ID("proj-wrk147")
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-wrk147"), "strait_wrk147Key")
		stream := newBlockingWorkerStream(ctx, "strait_wrk147Key")
		stream.recvCh <- registrationWithVersion("1.0")

		err := svc.StreamTasks(stream)

		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Equal(t, "1.1", refusalOf(t, err).GetMinimumVersion())
		var rows int
		require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT count(*) FROM workers WHERE project_id = $1`, projectID).Scan(&rows))
		assert.Zero(t, rows)
		assert.Empty(t, stream.sentCh)
	})

	t.Run("WRK-011 a stream refreshed through its own messages outlives its first token", func(t *testing.T) {
		svc := newIntegrationService(q, &noopPublisher{})
		svc.tokenTTL = 3 * time.Second
		refreshing := connectTokenWorker(t, ctx, q, svc, "wrk011a")
		defer refreshing.cancel()
		silent := connectTokenWorker(t, ctx, q, svc, "wrk011b")
		token := refreshing.token()
		for range 3 {
			time.Sleep(1500 * time.Millisecond)
			refreshing.sendRefresh(token)
			next := refreshing.next(t).GetConnectionToken()
			require.NotNil(t, next)
			require.NotEqual(t, token, next.GetToken())
			token = next.GetToken()
		}
		refreshing.requireOpen(t, 100*time.Millisecond)
		require.ErrorIs(t, silent.requireEnds(t, time.Second), errConnectionTokenEnded)
	})

	t.Run("WRK-012 a key revoked without a message ends the stream at its refresh", func(t *testing.T) {
		svc := newIntegrationService(q, &noopPublisher{})
		worker := connectTokenWorker(t, ctx, q, svc, "wrk012")
		require.NoError(t, q.RevokeAPIKey(ctx, mustAccessScope(t, worker.projectID), worker.keyID))

		worker.sendRefresh(worker.token())

		err := worker.requireEnds(t, 5*time.Second)
		require.ErrorIs(t, err, errAPIKeyRevoked)
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED, refusalOf(t, err).GetCode())
		assert.Empty(t, svc.registry.Snapshot())
		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, worker.projectID, worker.workerID))
	})

	t.Run("WRK-013 the token of another project ends only the stream that shows it", func(t *testing.T) {
		svc := newIntegrationService(q, &noopPublisher{})
		owner := connectTokenWorker(t, ctx, q, svc, "wrk013a")
		defer owner.cancel()
		thief := connectTokenWorker(t, ctx, q, svc, "wrk013b")

		thief.sendRefresh(owner.token())

		err := thief.requireEnds(t, 5*time.Second)
		require.ErrorIs(t, err, errConnectionTokenRefused)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		owner.requireOpen(t, 200*time.Millisecond)
		owner.sendRefresh(owner.token())
		require.NotNil(t, owner.next(t).GetConnectionToken(), "the owner's own token still works")
	})
}

func workerRowVersion(t *testing.T, ctx context.Context, env *testutil.TestEnv, projectID, workerID string) string {
	t.Helper()
	var version string
	require.NoError(t, env.DB.Pool.QueryRow(ctx,
		`SELECT protocol_version FROM workers WHERE id = $1 AND project_id = $2`, workerID, projectID).Scan(&version))
	return version
}

// An attempt of a worker whose key ended takes the same way as one whose connection
// was cut.
func TestIntegration_WRK012_InFlightAttemptFollowsTheLostWorkerRule(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	type outcome struct {
		taskStatus string
		runState   domain.RunStateName
		dispatch   string
	}
	attempt := func(kind string, end func(*workerService, connectedWorker)) outcome {
		svc := newIntegrationService(q, &noopPublisher{})
		worker := connectTokenWorker(t, ctx, q, svc, kind)
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &worker.projectID})
		job.Queue = "default"
		require.NoError(t, q.CreateJob(ctx, job))
		running := domain.RunStateRunning
		run := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
		run.ExecutionMode = domain.ExecutionModeWorker
		require.NoError(t, q.CreateRun(ctx, run))
		dispatcher := NewWorkerDispatcher(svc.registry, q, testTokenSigningKey, svc.resultChannels)
		dispatched := make(chan error, 1)
		dispatchCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		go func() {
			_, err := dispatcher.WorkerDispatch(dispatchCtx, run, job)
			dispatched <- err
		}()
		assignment := worker.next(t).GetTaskAssignment()
		require.NotNil(t, assignment)

		end(svc, worker)

		worker.requireEnds(t, 5*time.Second) //nolint:errcheck // The reason is tested above; here the attempt counts.
		var got outcome
		select {
		case err := <-dispatched:
			require.Error(t, err, "the dispatch learns that the worker is lost")
			got.dispatch = status.Code(err).String()
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the dispatch still waits for a worker that is gone")
		}
		got.taskStatus = workerTaskRowStatus(t, ctx, env, assignment.GetAssignmentId())
		row, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		got.runState = row.Status
		return got
	}

	cut := attempt("cut", func(_ *workerService, w connectedWorker) { w.cancel() })
	revoked := attempt("revoked", func(_ *workerService, w connectedWorker) {
		require.NoError(t, q.RevokeAPIKey(ctx, mustAccessScope(t, w.projectID), w.keyID))
		w.sendRefresh(w.token())
	})

	assert.Equal(t, cut, revoked)
}

// The message of the API reaches the stream through Redis, long before a refresh.
func TestIntegration_SDK071_RevocationThroughRedisClosesAtOnce(t *testing.T) {
	ctx := t.Context()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	r, err := testutil.SetupSharedTestRedis(ctx, "workers-redis")
	require.NoError(t, err)
	t.Cleanup(func() { r.Cleanup(context.Background()) })
	newPub := func() pubsub.Publisher {
		client := redis.NewClient(r.Options())
		t.Cleanup(func() { _ = client.Close() })
		pub := pubsub.NewRedisPublisher(client)
		t.Cleanup(func() { _ = pub.Close() })
		return pub
	}
	gateway, api := newPub(), newPub()
	svc := newIntegrationService(q, gateway)
	worker := connectTokenWorker(t, ctx, q, svc, "sdk071"+uuid.NewString()[:8])

	require.NoError(t, q.RevokeAPIKey(ctx, mustAccessScope(t, worker.projectID), worker.keyID))
	revokedAt := time.Now()
	require.NoError(t, api.Publish(ctx, apiKeyRevokedChannel(worker.keyID), []byte(worker.keyID)))

	err = worker.requireEnds(t, 5*time.Second)
	require.ErrorIs(t, err, errAPIKeyRevoked)
	assert.Less(t, time.Since(revokedAt), 2*time.Second)
	assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED, refusalOf(t, err).GetCode())

	// The token is still good for minutes and opens nothing: the key decides.
	again := newBlockingWorkerStream(ctx, "strait_"+worker.workerID[len("worker-"):]+"Key")
	again.recvCh <- registrationWithVersion(testProtocolVersion)
	require.ErrorIs(t, svc.StreamTasks(again), errInvalidAPIKey)
	asKey := newBlockingWorkerStream(ctx, worker.token())
	asKey.recvCh <- registrationWithVersion(testProtocolVersion)
	require.ErrorIs(t, svc.StreamTasks(asKey), errInvalidAPIKey, "a connection token is no API key")
}
