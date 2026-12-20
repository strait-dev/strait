package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/goleak"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/testutil/tasks"
)

// panicOncePool panics on the read of its counters that panicOn names, and
// reports a pool whose callers wait a second for each connection.
type panicOncePool struct {
	reads   atomic.Int64
	panicOn int64
}

func (p *panicOncePool) AcquiredConns() int32 { return 0 }
func (p *panicOncePool) MaxConns() int32      { return 1 }

func (p *panicOncePool) EmptyAcquireCount() int64 {
	n := p.reads.Add(1)
	if n == p.panicOn {
		panic("pool statistics panicked")
	}
	return n
}

func (p *panicOncePool) EmptyAcquireWaitTime() time.Duration {
	return time.Duration(p.reads.Load()) * time.Second
}

// samplerChild marks the child process of TestDUR397_APoolSamplerPanic and holds
// the read that panics.
const samplerChild = "STRAIT_TEST_POOL_SAMPLER_CHILD"

// A panic the loop does not recover ends the process, so the loop runs in a
// child process and its exit code is part of the proof.
func TestDUR397_APoolSamplerPanic(t *testing.T) {
	t.Parallel()
	if read := os.Getenv(samplerChild); read != "" {
		pool := &panicOncePool{panicOn: int64(len(read))}
		sampler := newPoolBackpressureSampler(pool, time.Millisecond, time.Millisecond)
		sampler.Start(t.Context())
		require.Eventually(t, func() bool { return pool.reads.Load() > pool.panicOn+1 && sampler.Shedding() },
			5*time.Second, time.Millisecond, "the sampler judges the pool again after the read that panicked")
		sampler.Stop()
		return
	}

	for name, read := range map[string]string{
		"DUR-397 a panic in the first read ends neither the sampler nor the process": "1",
		"DUR-397 a panic in a later read ends neither the sampler nor the process":   "111",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDUR397_APoolSamplerPanic$", "-test.v")
			cmd.Env = append(os.Environ(), samplerChild+"="+read)
			out, err := cmd.CombinedOutput()
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			require.NoError(t, err, strings.Join(lines[max(0, len(lines)-40):], "\n"))
		})
	}
}

func TestDUR397_ASampleThatPanickedAdmitsRequests(t *testing.T) {
	t.Parallel()
	// DUR-397: the last verdict would stand for as long as the pool cannot be
	// read, and refuse requests on no evidence.
	sampler := newPoolBackpressureSampler(&panicOncePool{panicOn: 1}, time.Hour, time.Millisecond)
	sampler.shedding.Store(true)

	assert.False(t, sampler.runPass(sampler.sampleOnce))

	assert.False(t, sampler.Shedding())
}

//nolint:paralleltest // looks for the goroutines of the whole process
func TestDUR398_AStoppedLoopLeavesNoGoroutine(t *testing.T) {
	t.Run("DUR-398 the pool sampler", func(t *testing.T) {
		before := goleak.IgnoreCurrent()
		sampler := newPoolBackpressureSampler(&panicOncePool{}, time.Millisecond, time.Second)
		sampler.Start(t.Context())
		sampler.Stop()
		goleak.VerifyNone(t, before)
	})

	t.Run("DUR-398 the pool sampler, stopped without a start and twice", func(t *testing.T) {
		sampler := newPoolBackpressureSampler(&panicOncePool{}, time.Millisecond, time.Second)
		sampler.Stop()
		sampler.Start(t.Context())
		sampler.Stop()
		sampler.Stop()
	})

	t.Run("DUR-398 the background pool, which runs what is queued and then refuses", func(t *testing.T) {
		before := goleak.IgnoreCurrent()
		srv := NewServer(ServerDeps{
			Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
			Store:  &APIStoreMock{},
			Queue:  &mockQueue{},
		})
		release := make(chan struct{})
		var ran atomic.Int64
		const queued = 10 * backgroundWorkers
		for range queued {
			srv.runInBackground("test", func() {
				<-release
				ran.Add(1)
			})
		}
		assert.LessOrEqual(t, srv.bgPool.Stats().Running, backgroundWorkers)
		closed, closing := make(chan struct{}), tasks.New(t)
		closing.Go(func() {
			srv.Close()
			close(closed)
		})
		select {
		case <-closed:
			t.Error("the server closed before its background tasks ended")
		case <-time.After(50 * time.Millisecond):
		}
		close(release)
		closing.Wait()
		assert.Equal(t, int64(queued), ran.Load())

		srv.runInBackground("test", func() { ran.Add(1) })
		srv.Close()

		assert.Equal(t, int64(queued), ran.Load(), "a closed server starts nothing")
		goleak.VerifyNone(t, before, goleak.IgnoreAnyFunction("github.com/maypok86/otter/v2.periodicCleanUp[...]"))
	})

	t.Run("DUR-398 the audit writer, which commits what is queued before it ends", func(t *testing.T) {
		before := goleak.IgnoreCurrent()
		var written atomic.Int64
		srv := &Server{store: &APIStoreMock{AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error {
			written.Add(1)
			return nil
		})}}
		srv.startAuditAsyncDrain()
		for range 3 {
			srv.auditAsyncCh <- &domain.AuditEvent{ID: "ev", ProjectID: "proj-1", Action: "job.created"}
		}

		srv.stopAuditAsyncDrain()

		assert.Equal(t, int64(3), written.Load())
		goleak.VerifyNone(t, before)
	})
}

func TestBackgroundPoolQueueIsBounded(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
	})
	release := make(chan struct{})
	started := make(chan struct{}, backgroundWorkers)
	for range backgroundWorkers {
		srv.runInBackground("test", func() {
			started <- struct{}{}
			<-release
		})
	}
	for range backgroundWorkers {
		<-started
	}
	for range backgroundQueueSize + 10 {
		srv.runInBackground("test", func() { <-release })
	}
	assert.LessOrEqual(t, srv.bgPool.Stats().Queued, backgroundQueueSize)
	close(release)
	srv.Close()
}

// countingCounter counts what it is given and panics on the first Add if told to.
type countingCounter struct {
	metric.Int64Counter

	adds   atomic.Int64
	panics bool
}

func (c *countingCounter) Add(context.Context, int64, ...metric.AddOption) {
	if c.adds.Add(1) == 1 && c.panics {
		panic("counter panicked")
	}
}

func TestDUR395_AnAuditBatchThatPanicsEndsNeitherTheWriterNorItsStop(t *testing.T) {
	t.Parallel()
	var written atomic.Int64
	dropped := &countingCounter{}
	srv := &Server{
		store: &APIStoreMock{AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error {
			written.Add(1)
			return nil
		})},
		metrics:          &telemetry.Metrics{AuditEventsEmitted: &countingCounter{panics: true}, AuditEventsDropped: dropped},
		auditAsyncLinger: 50 * time.Millisecond,
	}
	srv.startAuditAsyncDrain()
	send := func(n int) {
		for range n {
			srv.auditAsyncCh <- &domain.AuditEvent{ID: "ev", ProjectID: "proj-1", Action: "job.created"}
		}
	}
	// Two events make a batch, whose count of written events panics.
	send(2)
	require.Eventually(t, func() bool { return dropped.adds.Load() == 1 }, 5*time.Second, time.Millisecond)
	send(1)

	srv.stopAuditAsyncDrain()
	srv.stopAuditAsyncDrain()

	assert.Equal(t, int64(3), written.Load(), "the writer goes on after the batch that panicked")
}

func TestOBS109_TheServerReportsItsTasksToTheHook(t *testing.T) {
	t.Parallel()
	var panicked atomic.Pointer[tick.PanicError]
	srv := &Server{taskHook: &tick.Hook{Panicked: func(_ context.Context, err *tick.PanicError) { panicked.Store(err) }}}
	scope := tick.Open(srv.taskContext(), 1)
	scope.Go("broken", func(context.Context) (tick.None, error) { panic("boom") })

	require.Error(t, scope.Close(t.Context()))

	require.NotNil(t, panicked.Load())
	assert.Equal(t, "broken", panicked.Load().Task)
}

// panicOnceActorSyncer panics on its first write.
type panicOnceActorSyncer struct{ writes atomic.Int64 }

func (p *panicOnceActorSyncer) UpsertKnownActor(context.Context, string, string, string) error {
	if p.writes.Add(1) == 1 {
		panic("actor write panicked")
	}
	return nil
}

// The pool puts the panic of a task in the Task it returns, which a request does
// not read, so a background write that panicked left no trace.
//
//nolint:paralleltest // changes the default logger
func TestDUR399_ABackgroundTaskPanicIsLogged(t *testing.T) {
	t.Run("DUR-399 the write of a known actor, which the next request tries again", func(t *testing.T) {
		logs := captureRunsLogs(t)
		syncer := &panicOnceActorSyncer{}
		srv := newTestServerWithActorSyncer(t, &APIStoreMock{}, nil, nil, syncer)

		srv.syncKnownActor(t.Context(), "user_1", "a@example.com", "Alice")
		require.Eventually(t, func() bool { return strings.Contains(logs.String(), "actor write panicked") },
			2*time.Second, time.Millisecond)

		assert.Contains(t, logs.String(), "background_panic_test.go", "the stack names where the panic began")
		require.Eventually(t, func() bool {
			srv.syncKnownActor(t.Context(), "user_1", "a@example.com", "Alice")
			return syncer.writes.Load() >= 2
		}, 2*time.Second, time.Millisecond)
	})

	t.Run("DUR-399 the last use of an API key, which does not fail the request", func(t *testing.T) {
		logs := captureRunsLogs(t)
		var touches atomic.Int64
		ms := &APIStoreMock{
			GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.PermissionStatsRead}}, nil
			},
			TouchAPIKeyLastUsedFunc: func(context.Context, string) error {
				touches.Add(1)
				panic("key touch panicked")
			},
			QueueStatsFunc: func(context.Context) (*store.QueueStats, error) { return &store.QueueStats{}, nil },
		}
		srv := newTestServer(t, ms, nil, nil)
		for range 2 {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/stats", http.NoBody)
			r.Header.Set("Authorization", "Bearer strait_test_key")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		}

		require.Eventually(t, func() bool { return strings.Count(logs.String(), "background task panicked") == 2 },
			2*time.Second, time.Millisecond)
		assert.Equal(t, int64(2), touches.Load(), "the pool runs the task after the one that panicked")
		assert.Contains(t, logs.String(), "api key last use")
	})
}
