package api

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func newCommitterServer(t *testing.T, ms *APIStoreMock, h *backpressureMetricsHarness) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config:               &config.Config{InternalSecret: "test", JWTSigningKey: testJWTSigningKey},
		Store:                ms,
		Metrics:              h.metrics,
		AuditAsyncBufferSize: minAuditAsyncBufferSize,
	})
	closeOnCleanup(t, srv)
	return srv
}

func emitSubject(ctx context.Context, srv *Server, subject string) {
	srv.emitAuditEventAsync(ctx, domain.AuditActionJobTriggered, "job", subject, map[string]any{"run_id": "r"})
}

// withBackpressureWait sets how long a saturated emit waits for its write. Only
// for tests that do not run in parallel.
func withBackpressureWait(t *testing.T, wait time.Duration) {
	t.Helper()
	orig := auditBackpressureWait
	auditBackpressureWait = wait
	t.Cleanup(func() { auditBackpressureWait = orig })
}

// saturationPoint is the queue depth from which an emit waits for its write.
const saturationPoint = minAuditAsyncBufferSize * 3 / 4

// heldCommitter is a server whose committer holds the first event, with queued
// more behind it, all emitted without waiting.
func heldCommitter(t *testing.T, queued int) (*Server, *gatedAuditStore, *backpressureMetricsHarness, func()) {
	t.Helper()
	g := newGatedAuditStore()
	h := newBackpressureMetricsHarness(t)
	srv := newCommitterServer(t, &APIStoreMock{AppendAuditEventsFunc: g.append}, h)
	release := sync.OnceFunc(func() { close(g.release) })
	t.Cleanup(release)
	subjects := auditSubjects(1 + queued)
	emitSubject(auditShutdownContext(), srv, subjects[0])
	<-g.started
	for _, subject := range subjects[1:] {
		emitSubject(auditShutdownContext(), srv, subject)
	}
	require.Zero(t, h.total(t, "strait_audit_events_backpressure_total"))
	return srv, g, h, release
}

func TestDUR390_AuditBackpressureWaitsForTheCommitter(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		full bool
	}{
		{name: "a saturated queue"},
		{name: "a full queue", full: true},
	} {
		t.Run("DUR-390 "+tt.name+" makes the emitter wait for the committer to write its event", func(t *testing.T) {
			t.Parallel()
			srv, g, h, release := heldCommitter(t, saturationPoint)
			emitted := 1 + saturationPoint
			var wg conc.WaitGroup
			if tt.full {
				// Saturated emits, each waiting, until the queue has no room.
				for range minAuditAsyncBufferSize - saturationPoint {
					wg.Go(func() { emitSubject(auditShutdownContext(), srv, "waiting") })
					emitted++
				}
				require.Eventually(t, func() bool { return srv.AuditDrainerQueueDepth() == minAuditAsyncBufferSize },
					5*time.Second, time.Millisecond)
			}

			var returned atomic.Bool
			var writtenAtReturn atomic.Bool
			wg.Go(func() {
				emitSubject(auditShutdownContext(), srv, "last")
				g.mu.Lock()
				writtenAtReturn.Store(slices.Contains(slices.Concat(g.appends...), "last"))
				g.mu.Unlock()
				returned.Store(true)
			})
			emitted++
			waiting := int64(emitted - 1 - saturationPoint)
			require.Eventually(t, func() bool { return h.total(t, "strait_audit_events_backpressure_total") == waiting },
				5*time.Second, time.Millisecond)

			assert.False(t, returned.Load(), "the emitter waits")
			g.mu.Lock()
			assert.Len(t, g.appends, 1, "the emitter writes nothing itself")
			g.mu.Unlock()

			release()
			wg.Wait()
			assert.True(t, writtenAtReturn.Load(), "the entry is written when the emitter goes on")
			srv.Close()

			assert.Len(t, slices.Concat(g.appends...), emitted, "every event is appended once")
			assert.Less(t, len(g.appends), 5, "the backlog is appended in batches")
			assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
		})
	}
}

//nolint:paralleltest // overrides the package variable auditBackpressureWait.
func TestDUR394_AuditBackpressureWaitIsBounded(t *testing.T) {
	withBackpressureWait(t, 10*time.Millisecond)

	t.Run("DUR-394 an emitter stops waiting after the bound and its event stays queued", func(t *testing.T) {
		srv, g, h, release := heldCommitter(t, saturationPoint)

		emitSubject(auditShutdownContext(), srv, "late")
		assert.EqualValues(t, 1, h.total(t, "strait_audit_events_backpressure_total"))
		assert.EqualValues(t, saturationPoint+1, srv.AuditDrainerQueueDepth())

		release()
		srv.Close()
		appended := slices.Concat(g.appends...)
		assert.Equal(t, "late", appended[len(appended)-1])
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}

func TestDUR391_AuditHandoffWaitsForTheRequestTransaction(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		end  func(*txCompletionHooks)
	}{
		{name: "commit", end: func(h *txCompletionHooks) { h.runCommit(context.Background()) }},
		{name: "rollback", end: func(h *txCompletionHooks) { h.runRollback(context.Background()) }},
	} {
		t.Run("DUR-391 an event emitted in a request transaction is handed over after its "+tt.name, func(t *testing.T) {
			t.Parallel()
			recorded := &recordingAuditStore{}
			srv := newCommitterServer(t, &APIStoreMock{AppendAuditEventsFunc: recorded.append}, newBackpressureMetricsHarness(t))
			// The committer is stopped, so a handoff is a write before it returns.
			srv.Close()

			hooks := &txCompletionHooks{}
			ctx := context.WithValue(auditShutdownContext(), ctxTxCompletionHooksKey, hooks)
			emitSubject(ctx, srv, "during")
			assert.Empty(t, recorded.snapshot(), "nothing is written while the transaction is held")

			tt.end(hooks)
			assert.Equal(t, [][]string{{"during"}}, recorded.snapshot())

			emitSubject(ctx, srv, "after")
			assert.Equal(t, [][]string{{"during"}, {"after"}}, recorded.snapshot(),
				"an emit after the transaction ended is not left waiting for it")
		})
	}
}

// hungRecord is a Record that answers no append until its context ends.
func hungRecord(started *sync.Once, reached chan struct{}) func(context.Context, ...*domain.AuditEvent) error {
	return func(ctx context.Context, _ ...*domain.AuditEvent) error {
		started.Do(func() { close(reached) })
		<-ctx.Done()
		return ctx.Err()
	}
}

//nolint:paralleltest // overrides the package variables auditAsyncShutdownTimeout and auditBackpressureWait.
func TestDUR392_AuditShutdownKeepsWhatTheRecordDidNotTake(t *testing.T) {
	withShortDrainBudget(t)
	withBackpressureWait(t, time.Millisecond)

	t.Run("DUR-392 queued and waiting events go to the deadletter table when Close runs out of time", func(t *testing.T) {
		var once sync.Once
		reached := make(chan struct{})
		var mu sync.Mutex
		var dead []string
		h := newBackpressureMetricsHarness(t)
		srv := newCommitterServer(t, &APIStoreMock{
			AppendAuditEventsFunc: hungRecord(&once, reached),
			CreateAuditEventDeadletterFunc: func(ctx context.Context, ev *domain.AuditEvent, _ string, _ int) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				dead = append(dead, ev.ResourceID)
				return nil
			},
		}, h)

		subjects := auditSubjects(1 + minAuditAsyncBufferSize + 1)
		emitSubject(auditShutdownContext(), srv, subjects[0])
		<-reached
		var wg conc.WaitGroup
		wg.Go(func() {
			for _, subject := range subjects[1:] {
				emitSubject(auditShutdownContext(), srv, subject)
			}
		})
		// The saturated emits and the one the full queue holds back.
		waiting := int64(minAuditAsyncBufferSize - saturationPoint + 1)
		require.Eventually(t, func() bool { return h.total(t, "strait_audit_events_backpressure_total") == waiting },
			10*time.Second, time.Millisecond)

		srv.Close()
		wg.Wait()

		mu.Lock()
		defer mu.Unlock()
		assert.ElementsMatch(t, subjects, dead)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}

//nolint:paralleltest // overrides the package variable auditRetryDelays.
func TestOBS095_AuditDroppedCountsOnlyLostEvents(t *testing.T) {
	withShortRetries(t)

	for _, tt := range []struct {
		name         string
		deadletter   error
		dropped      int64
		deadlettered int64
	}{
		{name: "an event the deadletter table keeps is not dropped", deadlettered: 1},
		{name: "an event neither table takes is dropped", deadletter: errors.New("down"), dropped: 1},
	} {
		t.Run("OBS-095 "+tt.name, func(t *testing.T) {
			h := newBackpressureMetricsHarness(t)
			srv := newCommitterServer(t, &APIStoreMock{
				AppendAuditEventsFunc: func(context.Context, ...*domain.AuditEvent) error { return errFakeAuditStore },
				CreateAuditEventDeadletterFunc: func(context.Context, *domain.AuditEvent, string, int) error {
					return tt.deadletter
				},
			}, h)

			emitSubject(auditShutdownContext(), srv, "j1")
			srv.Close()

			assert.Equal(t, tt.dropped, h.total(t, "strait_audit_events_dropped_total"))
			assert.Equal(t, tt.deadlettered, h.total(t, "strait_audit_events_deadlettered_total"))
			assert.Zero(t, h.total(t, "strait_audit_events_backpressure_total"))
		})
	}
}
