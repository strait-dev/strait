package rest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func queuedAuditEvents(n int) chan *domain.AuditEvent {
	ch := make(chan *domain.AuditEvent, n+8)
	for i := range n {
		ch <- &domain.AuditEvent{ResourceID: auditSubjects(n)[i]}
	}
	return ch
}

func subjectsOf(events []*domain.AuditEvent) []string {
	out := make([]string, len(events))
	for i, ev := range events {
		out[i] = ev.ResourceID
	}
	return out
}

func TestLingerForAuditEventsWithoutLingerWaitsForNothing(t *testing.T) {
	t.Parallel()
	ch := make(chan *domain.AuditEvent, 4)
	batch := []*domain.AuditEvent{{ResourceID: "a"}}
	started := time.Now()
	got := lingerForAuditEvents(batch, ch, 0)
	assert.Equal(t, []string{"a"}, subjectsOf(got))
	assert.Less(t, time.Since(started), 50*time.Millisecond)
}

func TestLingerForAuditEventsCollectsEventsThatArriveWithinTheWindowInOrder(t *testing.T) {
	t.Parallel()
	ch := make(chan *domain.AuditEvent, 8)
	go func() {
		for _, id := range []string{"b", "c", "d"} {
			time.Sleep(5 * time.Millisecond)
			ch <- &domain.AuditEvent{ResourceID: id}
		}
	}()
	got := lingerForAuditEvents([]*domain.AuditEvent{{ResourceID: "a"}}, ch, 500*time.Millisecond)
	// The window ends at its deadline, so everything sent inside it is in the batch.
	assert.Equal(t, []string{"a", "b", "c", "d"}, subjectsOf(got))
}

func TestLingerForAuditEventsStopsAtTheDeadline(t *testing.T) {
	t.Parallel()
	ch := make(chan *domain.AuditEvent, 1)
	started := time.Now()
	got := lingerForAuditEvents([]*domain.AuditEvent{{ResourceID: "a"}}, ch, 40*time.Millisecond)
	elapsed := time.Since(started)
	assert.Equal(t, []string{"a"}, subjectsOf(got))
	assert.GreaterOrEqual(t, elapsed, 40*time.Millisecond)
	assert.Less(t, elapsed, 2*time.Second)
}

func TestLingerForAuditEventsEndsAtOnceWhenTheChannelCloses(t *testing.T) {
	t.Parallel()
	ch := make(chan *domain.AuditEvent, 2)
	go func() {
		time.Sleep(10 * time.Millisecond)
		ch <- &domain.AuditEvent{ResourceID: "b"}
		close(ch)
	}()
	started := time.Now()
	got := lingerForAuditEvents([]*domain.AuditEvent{{ResourceID: "a"}}, ch, 10*time.Second)
	assert.Equal(t, []string{"a", "b"}, subjectsOf(got))
	assert.Less(t, time.Since(started), 5*time.Second, "a shutdown does not wait out the window")
}

func TestLingerForAuditEventsDoesNotWaitOnceTheBatchIsLarge(t *testing.T) {
	t.Parallel()
	batch := make([]*domain.AuditEvent, auditAsyncLingerBelow)
	for i := range batch {
		batch[i] = &domain.AuditEvent{ResourceID: "x"}
	}
	started := time.Now()
	got := lingerForAuditEvents(batch, make(chan *domain.AuditEvent), 10*time.Second)
	assert.Len(t, got, auditAsyncLingerBelow)
	assert.Less(t, time.Since(started), time.Second, "a backlog is appended without waiting")
}

func TestLingerForAuditEventsTakesWhatQueuedWhileItWaitedUpToTheBatchCapacity(t *testing.T) {
	t.Parallel()
	ch := queuedAuditEvents(auditAsyncBatchSize + 10)
	batch := make([]*domain.AuditEvent, 1, auditAsyncBatchSize)
	batch[0] = &domain.AuditEvent{ResourceID: "first"}
	got := lingerForAuditEvents(batch, ch, 50*time.Millisecond)
	assert.Len(t, got, auditAsyncBatchSize)
	assert.Equal(t, "first", got[0].ResourceID)
}

// recordingAuditStore keeps each append as one entry, so a test sees how the
// drainer grouped the events.
type recordingAuditStore struct {
	mu      sync.Mutex
	appends [][]string
}

func (r *recordingAuditStore) append(_ context.Context, events ...*domain.AuditEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.appends = append(r.appends, subjectsOf(events))
	return nil
}

func (r *recordingAuditStore) snapshot() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.appends))
	copy(out, r.appends)
	return out
}

func newLingerServer(t *testing.T, store *recordingAuditStore, linger time.Duration) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:            &APIStoreMock{AppendAuditEventsFunc: store.append},
		AuditAsyncLinger: linger,
	})
	t.Cleanup(srv.Close)
	return srv
}

func emitJobTriggered(srv *Server, subjects []string) {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "actor-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	for _, subject := range subjects {
		srv.emitAuditEventAsync(ctx, domain.AuditActionJobTriggered, "job", subject, map[string]any{"run_id": "r"})
	}
}

func TestAuditDrainerAppendsEventsEmittedWithinTheLingerTogether(t *testing.T) {
	t.Parallel()
	store := &recordingAuditStore{}
	srv := newLingerServer(t, store, 400*time.Millisecond)
	subjects := auditSubjects(12)
	emitJobTriggered(srv, subjects)
	srv.Close()
	assert.Equal(t, [][]string{subjects}, store.snapshot(), "one append, in emit order")
}

func TestAuditDrainerWithoutLingerAppendsEachEventAsItArrives(t *testing.T) {
	t.Parallel()
	store := &recordingAuditStore{}
	srv := newLingerServer(t, store, -1)
	subjects := auditSubjects(3)
	for _, subject := range subjects {
		emitJobTriggered(srv, []string{subject})
		require.Eventually(t, func() bool {
			n := 0
			for _, a := range store.snapshot() {
				n += len(a)
			}
			return n > 0
		}, 5*time.Second, time.Millisecond)
		time.Sleep(20 * time.Millisecond)
	}
	srv.Close()
	var flat []string
	for _, a := range store.snapshot() {
		flat = append(flat, a...)
	}
	assert.Equal(t, subjects, flat)
}

func TestAuditDrainerShutdownDoesNotWaitOutTheLinger(t *testing.T) {
	t.Parallel()
	store := &recordingAuditStore{}
	srv := newLingerServer(t, store, time.Minute)
	emitJobTriggered(srv, auditSubjects(2))
	started := time.Now()
	srv.Close()
	assert.Less(t, time.Since(started), 10*time.Second)
	assert.Equal(t, [][]string{auditSubjects(2)}, store.snapshot(), "events queued at shutdown are appended, not dropped")
}
