//go:build integration

package dispatch_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/projects"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestDISP157_SecretsStayOutOfLogsRunsAndEvents runs real attempts that fail in
// the ways that produce the most output, then scans everything Strait wrote.
func TestDISP157_SecretsStayOutOfLogsRunsAndEvents(t *testing.T) {
	const (
		encryptionKey = "0123456789abcdef0123456789abcdef"
		runTokenKey   = "dispatch-run-token-key-0123456789"
		signingSecret = "disp157-signing-secret"
		jobSecret     = "disp157-job-secret"
		urlSecret     = "disp157-url-token"
		redirectToken = "disp157-redirect-token"
	)
	projectID := testutil.ID("project-disp157")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	env, err := testutil.SetupSharedTestEnv(ctx, "../../migrations", "dispatch")
	require.NoError(t, err)
	require.NoError(t, env.Clean(ctx))

	logs := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	var (
		mu         sync.Mutex
		runTokens  []string
		signatures []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		runTokens = append(runTokens, r.Header.Get(dispatch.HeaderRunToken))
		signatures = append(signatures, r.Header.Get(dispatch.HeaderSignature))
		mu.Unlock()
		if r.URL.Path == "/redirect" {
			w.Header().Set("Location", "https://elsewhere.example/?token="+redirectToken)
			w.WriteHeader(http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	// The client the executor builds: redirects are answers without a Location.
	client := srv.Client()
	client.Transport = httputil.WithoutRedirectLocation(client.Transport)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	encryptor, err := straitcrypto.NewEncryptor(encryptionKey)
	require.NoError(t, err)
	sealed, err := straitcrypto.EncryptField(encryptor, signingSecret)
	require.NoError(t, err)

	st := store.New(env.DB.Pool)
	st.SetSecretEncryptionKey(encryptionKey)
	keys, err := straitcrypto.NewLocalKeyProvider(straitcrypto.NewSecretString(encryptionKey))
	require.NoError(t, err)
	st.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	q := queue.NewPgQueQueue(env.DB.Pool, queue.NewPostgresRunWriter(env.DB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "dispatch-" + uuid.Must(uuid.NewV7()).String(),
		ReceiveWindow: 100,
	})

	runIDs := make([]string, 0, 2)
	for _, path := range []string{"/fail", "/redirect"} {
		job := &domain.Job{
			ID:                    uuid.Must(uuid.NewV7()).String(),
			ProjectID:             projectID,
			Name:                  "disp157" + path,
			Slug:                  "disp157-" + uuid.Must(uuid.NewV7()).String(),
			EndpointURL:           srv.URL + path + "?token=" + urlSecret,
			EndpointSigningSecret: sealed,
			MaxAttempts:           1,
			TimeoutSecs:           5,
			Enabled:               true,
		}
		require.NoError(t, st.CreateJob(ctx, job))
		require.NoError(t, st.CreateJobSecret(ctx, scope, &domain.JobSecret{
			ProjectID:   projectID,
			JobID:       job.ID,
			Environment: "production",
			SecretKey:   "API_KEY",
			Value:       domain.NewSecretValue([]byte(jobSecret)),
		}))
		run := &domain.JobRun{ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: projectID}
		require.NoError(t, q.Enqueue(ctx, run))
		runIDs = append(runIDs, run.ID)
	}

	pool := worker.NewPool(2)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:              pool,
		Queue:             q,
		Wake:              make(chan struct{}, 1),
		Store:             st,
		TxPool:            env.DB.Pool,
		HTTPClient:        client,
		PollInterval:      50 * time.Millisecond,
		HeartbeatInterval: time.Second,
		JWTSigningKey:     runTokenKey,
		SecretDecryptor:   encryptor,
	})
	runCtx, stop := context.WithCancel(ctx)
	var wg conc.WaitGroup
	wg.Go(func() { q.RunTicker(runCtx) })
	wg.Go(func() { exec.Run(runCtx) })

	runs := make([]*domain.JobRun, len(runIDs))
	require.Eventually(t, func() bool {
		for i, id := range runIDs {
			run, err := st.GetRun(ctx, id)
			if err != nil || !run.Status.IsTerminal() {
				return false
			}
			runs[i] = run
		}
		return true
	}, time.Minute, 50*time.Millisecond, "both runs end")

	stop()
	wg.Wait()
	require.NoError(t, pool.Shutdown(context.Background()))
	exec.CloseCache()

	var written bytes.Buffer
	written.WriteString(logs.String())
	for _, run := range runs {
		encoded, err := json.Marshal(run)
		require.NoError(t, err)
		written.Write(encoded)
		events, err := st.ListEvents(ctx, run.ID, 100, nil)
		require.NoError(t, err)
		encoded, err = json.Marshal(events)
		require.NoError(t, err)
		written.Write(encoded)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, runTokens, 2, "both calls were sent")
	forbidden := append(make([]string, 0, 6+len(runTokens)+len(signatures)), signingSecret, sealed, runTokenKey, jobSecret, urlSecret, redirectToken)
	forbidden = append(forbidden, runTokens...)
	forbidden = append(forbidden, signatures...)
	for _, value := range forbidden {
		require.NotEmpty(t, value)
		assert.NotContains(t, written.String(), value)
	}
}
