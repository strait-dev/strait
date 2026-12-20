package rest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// outageAuditStore is a Record and a deadletter table in one database, which
// can be away from both. A subject that starts with "refused" is one the Record
// never takes.
type outageAuditStore struct {
	mu sync.Mutex
	// away is the error of every write while the database is away.
	away error
	// spillAway is the error of the deadletter writes while the Record answers again.
	spillAway error
	// awayTries counts the Record writes that met the outage.
	awayTries int
	// beforeSpill runs before each deadletter write, with mu held.
	beforeSpill func()
	// afterWrite runs after each successful Record write, with mu held, and
	// writes counts them.
	afterWrite func()
	writes     int
	written    []string
	ids        map[string]struct{}
	dead       []string
}

func newOutageAuditStore(away error) *outageAuditStore {
	return &outageAuditStore{away: away, ids: map[string]struct{}{}}
}

func (o *outageAuditStore) append(ctx context.Context, events ...*domain.AuditEvent) error {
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
		if _, ok := o.ids[ev.ID]; ok {
			return fmt.Errorf("insert: %w", record.ErrEntryExists)
		}
	}
	for _, ev := range events {
		o.ids[ev.ID] = struct{}{}
		o.written = append(o.written, ev.ResourceID)
	}
	o.writes++
	if o.afterWrite != nil {
		o.afterWrite()
	}
	return nil
}

func (o *outageAuditStore) spill(_ context.Context, ev *domain.AuditEvent, _ string, _ int) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.beforeSpill != nil {
		o.beforeSpill()
	}
	if err := cmp.Or(o.away, o.spillAway); err != nil {
		return err
	}
	o.dead = append(o.dead, ev.ResourceID)
	return nil
}

func (o *outageAuditStore) setAway(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.away = err
}

func (o *outageAuditStore) tries() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.awayTries
}

func (o *outageAuditStore) snapshot() (written, dead []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.written), slices.Clone(o.dead)
}

func (o *outageAuditStore) server(t *testing.T) (*Server, *backpressureMetricsHarness) {
	t.Helper()
	h := newBackpressureMetricsHarness(t)
	return newCommitterServer(t, &APIStoreMock{
		AppendAuditEventsFunc:          o.append,
		CreateAuditEventDeadletterFunc: o.spill,
	}, h), h
}

// outlast waits until the Record was tried more often than the retries of one
// event would, so an outage is longer than they last.
func (o *outageAuditStore) outlast(t *testing.T) {
	t.Helper()
	from := o.tries()
	require.Eventually(t, func() bool { return o.tries() > from+3*(len(auditRetryDelays)+1) },
		10*time.Second, time.Millisecond, "the committer gave up during the outage")
}

//nolint:paralleltest // overrides the package variable auditRetryDelays.
func TestDUR445_AuditEventsOutliveAnOutage(t *testing.T) {
	withShortRetries(t)

	for _, tt := range []struct {
		name string
		away error
	}{
		{name: "refused connections", away: refusedConnectError(context.Background(), t)},
		{name: "a lost connection", away: fmt.Errorf("insert: %w", io.ErrUnexpectedEOF)},
		{name: "a pool with no connection to give", away: fmt.Errorf("begin: %w", store.ErrPoolTimeout)},
		{name: "a starting server", away: &pgconn.PgError{Code: "57P03"}},
		{name: "a server shutting down", away: &pgconn.PgError{Code: "57P01"}},
		{name: "a read-only server", away: &pgconn.PgError{Code: "25006"}},
		{name: "a server that does not answer", away: fmt.Errorf("insert: %w", context.DeadlineExceeded)},
	} {
		t.Run("DUR-445 events queued through "+tt.name+" are written once, in order, when the database is back", func(t *testing.T) {
			o := newOutageAuditStore(tt.away)
			// A write with no answer counts as a try, so the database could be back just before the deadletter write
			// that follows the last one. That write stays away here, and the Record is tried again.
			o.spillAway = tt.away
			srv, h := o.server(t)
			subjects := auditSubjects(10)
			emitSubject(auditShutdownContext(), srv, subjects[0])
			o.outlast(t)
			for _, subject := range subjects[1:] {
				emitSubject(auditShutdownContext(), srv, subject)
			}
			o.outlast(t)

			o.setAway(nil)
			require.Eventually(t, func() bool { written, _ := o.snapshot(); return len(written) == len(subjects) },
				10*time.Second, time.Millisecond)
			srv.Close()

			written, dead := o.snapshot()
			assert.Equal(t, subjects, written)
			assert.Empty(t, dead)
			assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
			assert.Zero(t, h.total(t, "strait_audit_events_deadlettered_total"))
		})
	}

	t.Run("DUR-445 a batch that meets an outage is written once, in order and together", func(t *testing.T) {
		o := newOutageAuditStore(io.ErrUnexpectedEOF)
		o.afterWrite = func() {
			if o.writes == 1 {
				o.away = io.ErrUnexpectedEOF
			}
		}
		srv, h := o.server(t)
		subjects := auditSubjects(20)
		emitSubject(auditShutdownContext(), srv, subjects[0])
		o.outlast(t)
		for _, subject := range subjects[1:] {
			emitSubject(auditShutdownContext(), srv, subject)
		}
		o.setAway(nil)
		// The first event is written, and the database leaves again before the rest.
		o.outlast(t)
		o.setAway(nil)
		srv.Close()

		written, dead := o.snapshot()
		assert.Equal(t, subjects, written)
		assert.Equal(t, 2, o.writes, "the outage does not break the batch up")
		assert.Empty(t, dead)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}

//nolint:paralleltest // overrides the package variables auditRetryDelays and auditBackpressureWait.
func TestDUR448_AuditQueueIsBoundedInAnOutage(t *testing.T) {
	withShortRetries(t)
	withBackpressureWait(t, time.Millisecond)

	t.Run("DUR-448 a full queue holds a request back until the database is back, and loses nothing", func(t *testing.T) {
		o := newOutageAuditStore(io.ErrUnexpectedEOF)
		srv, h := o.server(t)
		subjects := auditSubjects(1 + minAuditAsyncBufferSize + 1)
		emitSubject(auditShutdownContext(), srv, subjects[0])
		o.outlast(t)
		// The committer holds the first event, so these fill the queue.
		for _, subject := range subjects[1 : len(subjects)-1] {
			emitSubject(auditShutdownContext(), srv, subject)
		}
		require.EqualValues(t, minAuditAsyncBufferSize, srv.AuditDrainerQueueDepth())
		before := h.total(t, "strait_audit_events_backpressure_total")

		wg := tasks.New(t)
		var returned atomic.Bool
		wg.Go(func() {
			emitSubject(auditShutdownContext(), srv, subjects[len(subjects)-1])
			returned.Store(true)
		})
		require.Eventually(t, func() bool { return h.total(t, "strait_audit_events_backpressure_total") == before+1 },
			5*time.Second, time.Millisecond)
		o.outlast(t)
		assert.False(t, returned.Load(), "the request waits for room")
		assert.EqualValues(t, minAuditAsyncBufferSize, srv.AuditDrainerQueueDepth())

		o.setAway(nil)
		wg.Wait()
		srv.Close()
		written, dead := o.snapshot()
		assert.Equal(t, subjects, written)
		assert.Empty(t, dead)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}

//nolint:paralleltest // overrides the package variable auditRetryDelays.
func TestDUR446_RefusedAuditEventHoldsUpNoOther(t *testing.T) {
	withShortRetries(t)

	t.Run("DUR-446 a refused event goes to the deadletter table and the others are written", func(t *testing.T) {
		o := newOutageAuditStore(nil)
		srv, h := o.server(t)
		for _, subject := range []string{"a", "refused", "b", "c"} {
			emitSubject(auditShutdownContext(), srv, subject)
		}
		srv.Close()

		written, dead := o.snapshot()
		assert.Equal(t, []string{"a", "b", "c"}, written)
		assert.Equal(t, []string{"refused"}, dead)
		assert.EqualValues(t, 1, h.total(t, "strait_audit_events_deadlettered_total"))
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})

	t.Run("DUR-446 a refused event whose deadletter write meets an outage is kept until it is stored", func(t *testing.T) {
		o := newOutageAuditStore(nil)
		var spills int
		o.beforeSpill = func() {
			spills++
			if spills == 1 {
				o.away = io.ErrUnexpectedEOF
			}
		}
		srv, h := o.server(t)
		emitSubject(auditShutdownContext(), srv, "refused")
		emitSubject(auditShutdownContext(), srv, "after")
		o.outlast(t)
		o.setAway(nil)
		srv.Close()

		written, dead := o.snapshot()
		assert.Equal(t, []string{"after"}, written)
		assert.Equal(t, []string{"refused"}, dead)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})

	t.Run("DUR-446 an event the deadletter table already holds is not counted as lost", func(t *testing.T) {
		h := newBackpressureMetricsHarness(t)
		var spills int
		srv := newCommitterServer(t, &APIStoreMock{
			AppendAuditEventsFunc: func(context.Context, ...*domain.AuditEvent) error { return errFakeAuditStore },
			// The first write commits and its answer is lost, so the second finds the row.
			CreateAuditEventDeadletterFunc: func(context.Context, *domain.AuditEvent, string, int) error {
				spills++
				if spills == 1 {
					return io.ErrUnexpectedEOF
				}
				return &pgconn.PgError{Code: "23505", ConstraintName: "audit_events_deadletter_pkey"}
			},
		}, h)
		emitSubject(auditShutdownContext(), srv, "job")
		srv.Close()

		assert.Equal(t, 2, spills)
		assert.EqualValues(t, 1, h.total(t, "strait_audit_events_deadlettered_total"))
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}

// lostAuditSubjects reads, in order, the subjects of the events the log reports
// as lost, each with its project, actor and details.
func lostAuditSubjects(t *testing.T, logs *bytes.Buffer) []string {
	t.Helper()
	var subjects []string
	for line := range strings.Lines(logs.String()) {
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry))
		if entry["msg"] != "audit event deadletter write ALSO failed, event lost" {
			continue
		}
		for _, key := range []string{"action", "resource_type", "project_id", "actor_id", "details"} {
			assert.NotEmpty(t, entry[key], key)
		}
		subject, _ := entry["resource_id"].(string)
		subjects = append(subjects, subject)
	}
	return subjects
}

//nolint:paralleltest // overrides package variables and the default logger.
func TestDUR447_AuditShutdownDuringAnOutage(t *testing.T) {
	withShortRetries(t)
	withShortDrainBudget(t)

	t.Run("DUR-447 a shutdown in an outage keeps its budget and logs every event it cannot write", func(t *testing.T) {
		var logs bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
		t.Cleanup(func() { slog.SetDefault(prev) })
		o := newOutageAuditStore(io.ErrUnexpectedEOF)
		srv, h := o.server(t)
		subjects := auditSubjects(10)
		for _, subject := range subjects {
			emitSubject(auditShutdownContext(), srv, subject)
		}
		o.outlast(t)

		start := time.Now()
		srv.Close()
		assert.Less(t, time.Since(start), auditAsyncShutdownTimeout+auditShutdownSpillTimeout)

		written, dead := o.snapshot()
		assert.Empty(t, written)
		assert.Empty(t, dead)
		assert.EqualValues(t, len(subjects), h.total(t, "strait_audit_events_dropped_total"))
		assert.Equal(t, subjects, lostAuditSubjects(t, &logs), "the log holds each event, in order")
	})

	t.Run("DUR-447 a shutdown does not wait for a deadletter write that hangs", func(t *testing.T) {
		h := newBackpressureMetricsHarness(t)
		reached := make(chan struct{})
		var once sync.Once
		srv := newCommitterServer(t, &APIStoreMock{
			AppendAuditEventsFunc: func(context.Context, ...*domain.AuditEvent) error { return errFakeAuditStore },
			CreateAuditEventDeadletterFunc: func(ctx context.Context, _ *domain.AuditEvent, _ string, _ int) error {
				once.Do(func() { close(reached) })
				<-ctx.Done()
				return ctx.Err()
			},
		}, h)
		emitSubject(auditShutdownContext(), srv, "job")
		<-reached

		start := time.Now()
		srv.Close()
		assert.Less(t, time.Since(start), auditAsyncShutdownTimeout+auditShutdownSpillTimeout+time.Second)
		assert.EqualValues(t, 1, h.total(t, "strait_audit_events_dropped_total"))
	})

	t.Run("DUR-447 a shutdown writes what it holds when the database is back within its budget", func(t *testing.T) {
		orig := auditAsyncShutdownTimeout
		auditAsyncShutdownTimeout = 10 * time.Second
		t.Cleanup(func() { auditAsyncShutdownTimeout = orig })
		o := newOutageAuditStore(io.ErrUnexpectedEOF)
		srv, h := o.server(t)
		subjects := auditSubjects(10)
		for _, subject := range subjects {
			emitSubject(auditShutdownContext(), srv, subject)
		}
		back := time.AfterFunc(50*time.Millisecond, func() { o.setAway(nil) })
		t.Cleanup(func() { back.Stop() })
		srv.Close()

		written, _ := o.snapshot()
		assert.Equal(t, subjects, written)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})

	t.Run("DUR-447 an event emitted after the shutdown waits out a short outage", func(t *testing.T) {
		o := newOutageAuditStore(nil)
		srv, h := o.server(t)
		srv.Close()
		o.setAway(io.ErrUnexpectedEOF)
		back := time.AfterFunc(50*time.Millisecond, func() { o.setAway(nil) })
		t.Cleanup(func() { back.Stop() })
		emitSubject(auditShutdownContext(), srv, "late")

		written, dead := o.snapshot()
		assert.Equal(t, []string{"late"}, written)
		assert.Empty(t, dead)
		assert.Zero(t, h.total(t, "strait_audit_events_dropped_total"))
	})
}
