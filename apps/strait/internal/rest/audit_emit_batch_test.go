package rest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
)

// gatedAuditStore records the subjects of every append and holds the first one
// until released, so the events emitted meanwhile are all waiting together.
type gatedAuditStore struct {
	started chan struct{}
	release chan struct{}

	mu      sync.Mutex
	appends [][]string
	refused string
	// dead are the subjects written to the deadletter table.
	dead []string
}

func newGatedAuditStore() *gatedAuditStore {
	return &gatedAuditStore{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gatedAuditStore) append(_ context.Context, events ...*domain.AuditEvent) error {
	g.mu.Lock()
	subjects := make([]string, 0, len(events))
	for _, ev := range events {
		subjects = append(subjects, ev.ResourceID)
	}
	first := len(g.appends) == 0
	g.appends = append(g.appends, subjects)
	refused := g.refused != "" && slices.Contains(subjects, g.refused)
	g.mu.Unlock()

	if first {
		close(g.started)
		<-g.release
	}
	if refused {
		return errFakeAuditStore
	}
	return nil
}

// emitBehindGate emits one event, waits for the drainer to take it, emits the
// rest and then lets the drainer go on.
func emitBehindGate(
	t *testing.T,
	g *gatedAuditStore,
	appendFn func(context.Context, ...*domain.AuditEvent) error,
	subjects []string,
) {
	t.Helper()
	srv := newTestServer(t, &APIStoreMock{
		AppendAuditEventsFunc: appendFn,
		CreateAuditEventDeadletterFunc: func(_ context.Context, ev *domain.AuditEvent, _ string, _ int) error {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.dead = append(g.dead, ev.ResourceID)
			return nil
		},
	}, nil, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "actor-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	emit := func(subject string) {
		srv.emitAuditEventAsync(ctx, domain.AuditActionJobTriggered, "job", subject, map[string]any{"run_id": "r"})
	}
	emit(subjects[0])
	<-g.started
	for _, subject := range subjects[1:] {
		emit(subject)
	}
	close(g.release)
	srv.Close()
}

func auditSubjects(n int) []string {
	subjects := make([]string, n)
	for i := range subjects {
		subjects[i] = "job-" + strconv.Itoa(i)
	}
	return subjects
}

// unsureAuditStore keeps what it appends, and answers its first append with an
// error although it wrote it, as a commit whose reply is lost does.
type unsureAuditStore struct {
	*gatedAuditStore

	written map[string]int
	calls   int
	lose    int
}

func (u *unsureAuditStore) append(ctx context.Context, events ...*domain.AuditEvent) error {
	if err := u.gatedAuditStore.append(ctx, events...); err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.calls++
	for _, ev := range events {
		if _, ok := u.written[ev.ID]; ok {
			return fmt.Errorf("insert: %w", record.ErrEntryExists)
		}
	}
	for _, ev := range events {
		u.written[ev.ID]++
	}
	if u.calls == u.lose {
		return errFakeAuditStore
	}
	return nil
}

func TestAuditDrainerUnknownOutcome(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		lose int
	}{
		{name: "a single event is written once", lose: 1},
		{name: "a batch is written once", lose: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			g := &unsureAuditStore{gatedAuditStore: newGatedAuditStore(), written: map[string]int{}, lose: tt.lose}
			emitBehindGate(t, g.gatedAuditStore, g.append, auditSubjects(5))

			assert.Len(t, g.written, 5, "every event has an id before its first write and keeps it")
			assert.NotContains(t, g.written, "")
			assert.Empty(t, g.dead, "an entry that is already there is not a failure")
		})
	}
}

func TestAuditDrainerBatches(t *testing.T) {
	t.Parallel()

	t.Run("waiting events are one append, in emit order and up to the cap", func(t *testing.T) {
		t.Parallel()
		g := newGatedAuditStore()
		subjects := auditSubjects(1 + auditAsyncBatchSize + 5)

		emitBehindGate(t, g, g.append, subjects)

		require.Len(t, g.appends, 3)
		assert.Equal(t, subjects[:1], g.appends[0])
		assert.Equal(t, subjects[1:1+auditAsyncBatchSize], g.appends[1])
		assert.Equal(t, subjects[1+auditAsyncBatchSize:], g.appends[2])
		assert.Empty(t, g.dead)
	})

	t.Run("a refused event is deadlettered and the others are written", func(t *testing.T) {
		t.Parallel()
		g := newGatedAuditStore()
		g.refused = "job-2"
		subjects := auditSubjects(4)

		emitBehindGate(t, g, g.append, subjects)

		require.GreaterOrEqual(t, len(g.appends), 3)
		assert.Equal(t, subjects[1:], g.appends[1], "tried together first")
		written := slices.DeleteFunc(slices.Concat(g.appends[2:]...), func(s string) bool { return s == g.refused })
		assert.Equal(t, []string{"job-1", "job-3"}, written, "then one at a time, in order")
		assert.Equal(t, []string{g.refused}, g.dead)
	})
}
