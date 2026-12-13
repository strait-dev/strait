package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

// outageAppender is a Record in a database that can be away. A subject that starts with "refused" is
// one the Record never takes.
type outageAppender struct {
	mu sync.Mutex
	// away is the error of every append while the database is away.
	away error
	// loseAnswer makes the next append store its events and then report a lost connection.
	loseAnswer bool
	awayTries  int
	written    []string
	ids        map[string]struct{}
}

func newOutageAppender(away error) *outageAppender {
	return &outageAppender{away: away, ids: map[string]struct{}{}}
}

func (o *outageAppender) AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.away != nil {
		o.awayTries++
		return o.away
	}
	for _, ev := range events {
		if strings.HasPrefix(ev.ResourceID, "refused") {
			return &pgconn.PgError{Code: "22P05", Message: "untranslatable character"}
		}
		if _, ok := o.ids[ev.ID]; ok && ev.ID != "" {
			return fmt.Errorf("insert: %w", store.ErrRecordEntryExists)
		}
	}
	for _, ev := range events {
		o.ids[ev.ID] = struct{}{}
		o.written = append(o.written, ev.ResourceID)
	}
	if o.loseAnswer {
		o.loseAnswer = false
		return fmt.Errorf("commit: %w", io.ErrUnexpectedEOF)
	}
	return nil
}

func (o *outageAppender) setAway(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.away = err
}

func (o *outageAppender) tries() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.awayTries
}

func (o *outageAppender) stored() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string{}, o.written...)
}

// outlast waits until the outage is longer than any number of tries made without a wait for the database.
func (o *outageAppender) outlast(t *testing.T) {
	t.Helper()
	from := o.tries()
	require.Eventually(t, func() bool { return o.tries() > from+4 }, 10*time.Second, time.Millisecond,
		"the committer gave up during the outage")
}

func lostWorkerAuditEvents(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var total int64
	for _, point := range collectWorkerPlaneSum(t, reader, "strait_audit_events_dropped_total").DataPoints {
		total += point.Value
	}
	return total
}

// submitInTime submits an event of one stream and fails the test when that holds up the stream.
func submitInTime(t *testing.T, g *auditGroup, project, id string) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- g.submit(context.Background(), lifecycleEvent(project, id)) }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("the stream of %s waits for the database", id)
		return nil
	}
}

//nolint:paralleltest // replaces the worker plane's metrics.
func TestAuditGroup_EventsOutliveAnOutage_WRK256(t *testing.T) {
	for _, tt := range []struct {
		name string
		away error
	}{
		{name: "a lost connection", away: fmt.Errorf("insert: %w", io.ErrUnexpectedEOF)},
		{name: "a pool with no connection to give", away: fmt.Errorf("begin: %w", store.ErrPoolTimeout)},
		{name: "a starting server", away: &pgconn.PgError{Code: "57P03"}},
		{name: "a read-only server", away: &pgconn.PgError{Code: "25006"}},
		{name: "a chain that another writer holds", away: &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"}},
		{name: "a statement that runs too long", away: &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}},
		{name: "a server that does not answer", away: fmt.Errorf("insert: %w", context.DeadlineExceeded)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := setupWorkerPlaneMetricsReader(t)
			appender := newOutageAppender(tt.away)
			g, stop := startAuditGroup(t, appender)

			var want []string
			for i := range 20 {
				id := fmt.Sprintf("w%02d", i)
				want = append(want, id)
				require.ErrorIs(t, submitInTime(t, g, "p"+id[2:], id), errAuditHeld, "%s is not stored yet", id)
			}
			appender.outlast(t)
			appender.setAway(nil)
			require.Eventually(t, func() bool { return len(appender.stored()) == len(want) }, 10*time.Second, time.Millisecond,
				"the events of the outage are not stored")
			require.NoError(t, submitInTime(t, g, "p", "after"), "a stream waits for its entry again")
			stop()

			assert.Equal(t, append(want, "after"), appender.stored(), "stored once, in order")
			assert.Zero(t, lostWorkerAuditEvents(t, reader))
		})
	}
}

// The transaction commits and the connection breaks before the answer arrives.
//
//nolint:paralleltest // replaces the worker plane's metrics.
func TestAuditGroup_ALostAnswerStoresAnEventOnce_WRK256(t *testing.T) {
	reader := setupWorkerPlaneMetricsReader(t)
	appender := newOutageAppender(nil)
	appender.loseAnswer = true
	g, _ := startAuditGroup(t, appender)

	require.ErrorIs(t, submitInTime(t, g, "p", "w1"), errAuditHeld)
	require.Eventually(t, func() bool { return submitInTime(t, g, "p", "w2") == nil }, 5*time.Second, time.Millisecond)
	require.Greater(t, len(appender.stored()), 1)
	assert.Equal(t, "w1", appender.stored()[0])
	assert.NotContains(t, appender.stored()[1:], "w1")
	assert.Zero(t, lostWorkerAuditEvents(t, reader))
}

// lostInLog reads, in order, the subjects of the events the log reports as lost, each whole.
func lostInLog(t *testing.T, logs *bytes.Buffer) []string {
	t.Helper()
	subjects := []string{}
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		msg, _ := entry["msg"].(string)
		if !strings.HasSuffix(msg, "event lost") {
			continue
		}
		for _, key := range []string{"action", "resource_type", "project_id", "actor_id", "details", "primary_error"} {
			assert.NotEmpty(t, entry[key], key)
		}
		subject, _ := entry["resource_id"].(string)
		subjects = append(subjects, subject)
	}
	return subjects
}

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	logs := &bytes.Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return logs
}

func detailedEvent(id string) *domain.AuditEvent {
	ev := lifecycleEvent("p", id)
	ev.Details = json.RawMessage(`{"worker_id":"` + id + `"}`)
	return ev
}

//nolint:paralleltest // replaces the worker plane's metrics and the default logger.
func TestAuditGroup_ShutdownInAnOutageKeepsItsBudgetAndLogsWhatItLoses_WRK257(t *testing.T) {
	reader := setupWorkerPlaneMetricsReader(t)
	logs := captureLog(t)
	appender := newOutageAppender(io.ErrUnexpectedEOF)
	g, stop := startAuditGroup(t, appender)
	g.shutdownBudget = 200 * time.Millisecond

	want := make([]string, 0, 11)
	for i := range 10 {
		id := fmt.Sprintf("w%d", i)
		want = append(want, id)
		require.Error(t, g.submit(context.Background(), detailedEvent(id)))
	}
	start := time.Now()
	stop()
	assert.Less(t, time.Since(start), 5*time.Second)
	require.Error(t, g.submit(context.Background(), detailedEvent("late")), "a submit after the stop makes one try")

	assert.Empty(t, appender.stored())
	assert.Equal(t, append(want, "late"), lostInLog(t, logs))
	assert.EqualValues(t, len(want)+1, lostWorkerAuditEvents(t, reader))
}

//nolint:paralleltest // replaces the worker plane's metrics and the default logger.
func TestAuditGroup_ShutdownStoresWhatItHoldsWhenTheDatabaseIsBackInTime_WRK257(t *testing.T) {
	reader := setupWorkerPlaneMetricsReader(t)
	appender := newOutageAppender(io.ErrUnexpectedEOF)
	g, stop := startAuditGroup(t, appender)
	for _, id := range []string{"w1", "w2", "w3"} {
		require.ErrorIs(t, submitInTime(t, g, "p", id), errAuditHeld)
	}
	back := time.AfterFunc(50*time.Millisecond, func() { appender.setAway(nil) })
	t.Cleanup(func() { back.Stop() })
	stop()

	assert.Equal(t, []string{"w1", "w2", "w3"}, appender.stored())
	assert.Zero(t, lostWorkerAuditEvents(t, reader))
}

// An event the Record refuses is lost as before, but whole in the log and counted.
//
//nolint:paralleltest // replaces the worker plane's metrics and the default logger.
func TestAuditGroup_ARefusedEventIsLoggedAndCounted_WRK258(t *testing.T) {
	reader := setupWorkerPlaneMetricsReader(t)
	logs := captureLog(t)
	g, stop := startAuditGroup(t, newOutageAppender(nil))

	var refused *pgconn.PgError
	err := g.submit(context.Background(), detailedEvent("refused"))
	require.ErrorAs(t, err, &refused)
	stop()
	assert.Equal(t, []string{"refused"}, lostInLog(t, logs))
	assert.EqualValues(t, 1, lostWorkerAuditEvents(t, reader))
}

// The queue does not grow without end: in an outage an event that finds it full is lost at once, and
// with a database that is only slow its stream waits for room.
//
//nolint:paralleltest // replaces the worker plane's metrics and the default logger.
func TestAuditGroup_TheQueueIsBounded_WRK258(t *testing.T) {
	t.Run("in an outage", func(t *testing.T) {
		reader := setupWorkerPlaneMetricsReader(t)
		logs := captureLog(t)
		appender := newOutageAppender(io.ErrUnexpectedEOF)
		g, stop := startAuditGroup(t, appender)
		g.maxQueue = 3
		// The committer holds the first event, so the next three fill the queue.
		require.ErrorIs(t, submitInTime(t, g, "p", "w0"), errAuditHeld)
		for _, id := range []string{"w1", "w2", "w3"} {
			require.ErrorIs(t, submitInTime(t, g, "p", id), errAuditHeld)
		}
		require.ErrorIs(t, g.submit(context.Background(), detailedEvent("w4")), errAuditQueueFull)
		appender.setAway(nil)
		stop()

		assert.Equal(t, []string{"w0", "w1", "w2", "w3"}, appender.stored())
		assert.Equal(t, []string{"w4"}, lostInLog(t, logs))
		assert.EqualValues(t, 1, lostWorkerAuditEvents(t, reader))
	})

	t.Run("with a slow database", func(t *testing.T) {
		reader := setupWorkerPlaneMetricsReader(t)
		appender := newRecordingAppender()
		appender.gate = make(chan struct{})
		g, _ := startAuditGroup(t, appender)
		g.maxQueue, g.maxBatch = 2, 1
		var wg sync.WaitGroup
		for i := range 10 {
			wg.Go(func() {
				assert.NoError(t, g.submit(context.Background(), lifecycleEvent("p", fmt.Sprintf("w%d", i))))
			})
		}
		require.Eventually(t, func() bool {
			g.mu.Lock()
			defer g.mu.Unlock()
			return len(g.queue) == 2 && appender.inCall.Load() == 1
		}, 5*time.Second, time.Millisecond)
		close(appender.gate)
		wg.Wait()

		_, committed := appender.snapshot()
		assert.Len(t, committed, 10)
		assert.Zero(t, lostWorkerAuditEvents(t, reader))
	})
}
