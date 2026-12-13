package workers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// recordingAppender stands in for the store: a call holds for delay, then records its events as
// committed. A call that returns an error records nothing, as store.AppendAuditEvents does.
type recordingAppender struct {
	mu        sync.Mutex
	delay     time.Duration
	gate      chan struct{} // when set, every call waits for it to be closed first
	calls     [][]string
	committed map[string]int
	inCall    atomic.Int32
	maxInCall atomic.Int32
	failIf    func(events []*domain.AuditEvent) error
}

func newRecordingAppender() *recordingAppender {
	return &recordingAppender{committed: make(map[string]int)}
}

func (a *recordingAppender) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	if n := a.inCall.Add(1); n > a.maxInCall.Load() {
		a.maxInCall.Store(n)
	}
	defer a.inCall.Add(-1)
	if a.gate != nil {
		select {
		case <-a.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if a.delay > 0 {
		time.Sleep(a.delay)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.failIf != nil {
		if err := a.failIf(events); err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	ids := make([]string, len(events))
	for i, ev := range events {
		ids[i] = ev.ResourceID
		a.committed[ev.ResourceID]++
	}
	a.calls = append(a.calls, ids)
	return nil
}

func (a *recordingAppender) hasCommitted(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.committed[id] > 0
}

func (a *recordingAppender) snapshot() (calls [][]string, committed map[string]int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	committed = make(map[string]int, len(a.committed))
	maps.Copy(committed, a.committed)
	return append([][]string(nil), a.calls...), committed
}

func lifecycleEvent(project, id string) *domain.AuditEvent {
	return &domain.AuditEvent{
		ProjectID: project, ActorID: "worker:" + id, ActorType: "worker",
		Action: domain.AuditActionWorkerConnected, ResourceType: "worker", ResourceID: id,
	}
}

func startAuditGroup(t *testing.T, appender auditAppender) (g *auditGroup, stop func()) {
	t.Helper()
	group := newAuditGroup(appender)
	group.retryDelays = []time.Duration{time.Millisecond, 2 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); group.run(ctx) }()
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.running
	}, 5*time.Second, time.Millisecond)
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	t.Cleanup(stop)
	return group, stop
}

// A caller is released only after the transaction holding its entry has committed.
func TestAuditGroup_SubmitReturnsOnlyAfterTheCommit(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.delay = 2 * time.Millisecond
	g, _ := startAuditGroup(t, appender)

	var wg sync.WaitGroup
	var released atomic.Int32
	for i := range 200 {
		wg.Go(func() {
			id := fmt.Sprintf("w%d", i)
			require.NoError(t, g.submit(context.Background(), lifecycleEvent(fmt.Sprintf("p%d", i%3), id)))
			assert.True(t, appender.hasCommitted(id), "%s was released before its commit", id)
			released.Add(1)
		})
	}
	wg.Wait()
	assert.EqualValues(t, 200, released.Load())
}

// Events that arrive while a commit runs go out together, so a storm costs far fewer appends than
// streams, and no append carries more than a batch.
func TestAuditGroup_ConcurrentEventsShareCommits(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.delay = 5 * time.Millisecond
	g, _ := startAuditGroup(t, appender)
	g.maxBatch = 64

	var wg sync.WaitGroup
	for i := range 500 {
		wg.Go(func() {
			require.NoError(t, g.submit(context.Background(), lifecycleEvent("p", fmt.Sprintf("w%d", i))))
		})
	}
	wg.Wait()

	calls, committed := appender.snapshot()
	assert.Len(t, committed, 500, "every event is stored")
	for id, n := range committed {
		assert.Equal(t, 1, n, "%s stored once", id)
	}
	assert.Less(t, len(calls), 60, "500 events took %d appends", len(calls))
	for _, call := range calls {
		assert.LessOrEqual(t, len(call), 64, "a batch is bounded")
	}
	assert.EqualValues(t, 1, appender.maxInCall.Load(), "one committer, one transaction at a time")
}

// An event that finds the committer idle is committed at once: nothing waits to fill a batch.
func TestAuditGroup_ALoneEventCommitsAtOnce(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	g, _ := startAuditGroup(t, appender)

	start := time.Now()
	require.NoError(t, g.submit(context.Background(), lifecycleEvent("p", "w1")))
	assert.Less(t, time.Since(start), 500*time.Millisecond)
	calls, _ := appender.snapshot()
	assert.Equal(t, [][]string{{"w1"}}, calls)
}

// Events of one project are appended in the order they joined the queue, across batches and
// beside events of other projects.
func TestAuditGroup_KeepsTheOrderEventsJoinedTheQueue(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.gate = make(chan struct{})
	g, _ := startAuditGroup(t, appender)
	g.maxBatch = 7

	// Queue events directly, so their order is the order of the slice and not a scheduler race.
	var want []string
	reqs := make([]*auditRequest, 0, 50)
	g.mu.Lock()
	for i := range 50 {
		project := []string{"a", "b", "c"}[i%3]
		id := fmt.Sprintf("%s-%02d", project, i)
		if project == "b" {
			want = append(want, id)
		}
		req := &auditRequest{event: lifecycleEvent(project, id), done: make(chan error, 1), queuedAt: time.Now()}
		reqs = append(reqs, req)
		g.queue = append(g.queue, req)
	}
	g.mu.Unlock()
	g.wake <- struct{}{}
	close(appender.gate)
	for _, req := range reqs {
		require.NoError(t, <-req.done)
	}

	calls, _ := appender.snapshot()
	var got []string
	for _, call := range calls {
		for _, id := range call {
			if id[0] == 'b' {
				got = append(got, id)
			}
		}
	}
	assert.Equal(t, want, got, "project b keeps its queue order")
	for _, call := range calls {
		assert.LessOrEqual(t, len(call), 7)
	}
}

// One event the store refuses fails alone: the others in its batch are stored and released.
func TestAuditGroup_ARefusedEventFailsAlone(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.gate = make(chan struct{})
	appender.failIf = func(events []*domain.AuditEvent) error {
		for _, ev := range events {
			if ev.ResourceID == "bad" {
				return errors.New("entry refused")
			}
		}
		return nil
	}
	g, _ := startAuditGroup(t, appender)

	// Hold the committer inside a commit of one event, so the five below queue up together.
	warm := make(chan error, 1)
	go func() { warm <- g.submit(context.Background(), lifecycleEvent("p0", "warmup")) }()
	require.Eventually(t, func() bool { return appender.inCall.Load() == 1 }, 5*time.Second, time.Millisecond)

	results := make(map[string]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	ids := []string{"w1", "w2", "bad", "w3", "w4"}
	for _, id := range ids {
		project := "p1"
		if id == "w3" || id == "w4" {
			project = "p2"
		}
		wg.Go(func() {
			err := g.submit(context.Background(), lifecycleEvent(project, id))
			mu.Lock()
			results[id] = err
			mu.Unlock()
		})
	}
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return len(g.queue) == len(ids)
	}, 5*time.Second, time.Millisecond)
	close(appender.gate)
	wg.Wait()
	require.NoError(t, <-warm)

	for _, id := range ids {
		if id == "bad" {
			require.Error(t, results[id])
			continue
		}
		require.NoError(t, results[id], id)
	}
	_, committed := appender.snapshot()
	assert.Equal(t, map[string]int{"warmup": 1, "w1": 1, "w2": 1, "w3": 1, "w4": 1}, committed, "the refused event stored nothing and the others once")
}

// A panic in the store is an error for the callers of the batch, and the committer goes on.
func TestAuditGroup_APanicInTheStoreDoesNotEndTheCommitter(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.failIf = func(events []*domain.AuditEvent) error {
		for _, ev := range events {
			if ev.ResourceID == "boom" {
				panic("store exploded")
			}
		}
		return nil
	}
	g, _ := startAuditGroup(t, appender)

	require.Error(t, g.submit(context.Background(), lifecycleEvent("p", "boom")))
	require.NoError(t, g.submit(context.Background(), lifecycleEvent("p", "after")))
	assert.True(t, appender.hasCommitted("after"))
}

// A caller whose context ends while it waits returns at once; its event is still stored once.
func TestAuditGroup_ACallerThatLeavesStillHasItsEntryStoredOnce(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.gate = make(chan struct{})
	g, _ := startAuditGroup(t, appender)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- g.submit(ctx, lifecycleEvent("p", "leaver")) }()
	require.Eventually(t, func() bool { return appender.inCall.Load() == 1 }, 5*time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("a caller whose context ended kept waiting for the commit")
	}

	close(appender.gate)
	require.Eventually(t, func() bool { return appender.hasCommitted("leaver") }, 5*time.Second, time.Millisecond)
	_, committed := appender.snapshot()
	assert.Equal(t, 1, committed["leaver"])
}

// On shutdown everything queued is committed before the committer stops, and an event submitted
// after it stopped is appended on its own.
func TestAuditGroup_ShutdownCommitsWhatIsQueuedThenAppendsDirectly(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.gate = make(chan struct{})
	g := newAuditGroup(appender)
	g.maxBatch = 1 // the first commit holds one event, so the other 19 wait in the queue
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); g.run(ctx) }()
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.running
	}, 5*time.Second, time.Millisecond)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() { assert.NoError(t, g.submit(context.Background(), lifecycleEvent("p", fmt.Sprintf("w%d", i)))) })
	}
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return len(g.queue) == 19 && appender.inCall.Load() == 1
	}, 5*time.Second, time.Millisecond)

	cancel()
	close(appender.gate)
	wg.Wait()
	<-done

	_, committed := appender.snapshot()
	assert.Len(t, committed, 20, "all queued events committed before the committer stopped")

	require.NoError(t, g.submit(context.Background(), lifecycleEvent("p", "late")))
	assert.True(t, appender.hasCommitted("late"), "a submit after the stop appends on its own")
}

// When the budget of a shutdown runs out, the events left fail instead of holding it.
func TestAuditGroup_ShutdownBudgetEndsAStuckDatabase(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	appender.gate = make(chan struct{}) // never closed: the database does not answer
	g := newAuditGroup(appender)
	g.shutdownBudget = 50 * time.Millisecond
	g.commitTimeout = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); g.run(ctx) }()
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.running
	}, 5*time.Second, time.Millisecond)

	errCh := make(chan error, 1)
	go func() { errCh <- g.submit(context.Background(), lifecycleEvent("p", "w1")) }()
	require.Eventually(t, func() bool { return appender.inCall.Load() == 1 }, 5*time.Second, time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the shutdown budget did not release the waiting caller")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the committer did not stop")
	}
}

// Without a running committer an event is appended by its caller, as before the group commit.
func TestAuditGroup_WithoutACommitterTheCallerAppends(t *testing.T) {
	t.Parallel()
	appender := newRecordingAppender()
	g := newAuditGroup(appender)
	require.NoError(t, g.submit(context.Background(), lifecycleEvent("p", "solo")))
	assert.True(t, appender.hasCommitted("solo"))
}
