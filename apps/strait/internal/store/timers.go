package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/wake"
)

// TimerKind says what a timer is about and what firing it does.
type TimerKind string

const (
	// TimerSleep ends a sleep. The subject is the sleep's event trigger.
	TimerSleep TimerKind = "sleep"
	// TimerEventTimeout times out an event wait. The subject is its event trigger.
	TimerEventTimeout TimerKind = "event_timeout"
	// TimerEventDelivery wakes the open waits on the key of an event, a block of them at a time.
	// The subject is the event.
	TimerEventDelivery TimerKind = "event_delivery"
	// TimerEventMatch looks for an event that one wait may take. The subject is its event trigger.
	TimerEventMatch TimerKind = "event_match"
	// TimerRunDeadline ends a run whose run timeout passed. The subject is the run.
	TimerRunDeadline TimerKind = "run_deadline"
	// TimerPipelineTimeout ends a pipeline run whose timeout passed. The subject
	// is the pipeline run.
	TimerPipelineTimeout TimerKind = "pipeline_timeout"
	// TimerStepAdvance runs a step's transition again after it failed or was
	// lost. The subject is the step run.
	TimerStepAdvance TimerKind = "step_advance"
	// TimerUndo moves the undo of a final pipeline run on. The subject is the
	// pipeline run.
	TimerUndo TimerKind = "undo"
)

// Timer is one row of the timers table.
type Timer struct {
	Kind      TimerKind
	SubjectID string
	ProjectID string
	FireAt    time.Time
	Attempts  int
	// Lag is how long after FireAt the row was taken, on the database's clock.
	Lag time.Duration
}

const (
	// timerChannel is notified, after the commit, when a timer was written that
	// is due before the leader would next look for one. A trigger on timers
	// raises it with a horizon of twice TimerIdleInterval, which also covers a
	// writer whose transaction commits late.
	timerChannel = wake.Timers
	// TimerLeaderLockID is the session advisory lock that makes one process fire
	// timers. It is in the registry of scheduler.Singletons.
	TimerLeaderLockID int64 = 900_100_060
	// DueRunLeaderLockID is the session advisory lock that makes one process release
	// the runs that come due: scheduled runs, retries and snoozes. It is in the same
	// registry.
	DueRunLeaderLockID int64 = 900_100_062

	// TimerIdleInterval is the longest the leader sleeps without looking for the
	// next due timer. A timer due later than the notify horizon is found by that
	// look, so only a timer due within it has to wake the leader.
	TimerIdleInterval = time.Second

	timerDialTimeout = 10 * time.Second
	timerDrainWindow = time.Millisecond
)

// timerInsert is the data-modifying CTE body that creates the timers of the rows
// a statement writes. selection yields kind, subject_id, project_id,
// environment_id and fire_at.
func timerInsert(selection string) string {
	return "INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)\n\t" + selection + "\n\t" +
		"ON CONFLICT (kind, subject_id) DO UPDATE SET fire_at = EXCLUDED.fire_at, attempts = 0, last_error = NULL"
}

const timerColumns = `kind, subject_id, project_id::text, fire_at, attempts,
	GREATEST(extract(epoch FROM clock_timestamp() - fire_at), 0)::float8`

func scanTimer(row pgx.CollectableRow) (Timer, error) {
	var timer Timer
	var lag float64
	if err := row.Scan(&timer.Kind, &timer.SubjectID, &timer.ProjectID, &timer.FireAt, &timer.Attempts, &lag); err != nil {
		return Timer{}, err
	}
	timer.Lag = time.Duration(lag * float64(time.Second))
	return timer, nil
}

// TakeDueTimers deletes up to limit due timers of the given kinds, the longest
// overdue first, and returns them. Call it in the transaction that applies their
// effects: a rollback leaves every row in place.
func (q *Queries) TakeDueTimers(ctx context.Context, kinds []TimerKind, limit int) ([]Timer, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeDueTimers")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		DELETE FROM timers
		WHERE (kind, subject_id) IN (
			SELECT kind, subject_id FROM timers
			WHERE fire_at <= now() AND kind = ANY($2::text[])
			ORDER BY fire_at
			LIMIT $1
			FOR UPDATE
		)
		RETURNING `+timerColumns, limit, kinds)
	if err != nil {
		return nil, fmt.Errorf("take due timers: %w", err)
	}
	timers, err := pgx.CollectRows(rows, scanTimer)
	if err != nil {
		return nil, fmt.Errorf("take due timers: %w", err)
	}
	return timers, nil
}

// TakeTimers is TakeDueTimers for named timers. It leaves out those that are gone
// or no longer due.
func (q *Queries) TakeTimers(ctx context.Context, timers []Timer) ([]Timer, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeTimers")
	defer span.End()

	kinds, subjects := make([]string, len(timers)), make([]string, len(timers))
	for i := range timers {
		kinds[i], subjects[i] = string(timers[i].Kind), timers[i].SubjectID
	}
	rows, err := q.db.Query(ctx, `
		DELETE FROM timers
		WHERE (kind, subject_id) IN (
			SELECT t.kind, t.subject_id FROM timers t
			JOIN unnest($1::text[], $2::text[]) AS named(kind, subject_id) USING (kind, subject_id)
			WHERE t.fire_at <= now()
			ORDER BY t.fire_at
			FOR UPDATE OF t
		)
		RETURNING `+timerColumns, kinds, subjects)
	if err != nil {
		return nil, fmt.Errorf("take timers: %w", err)
	}
	taken, err := pgx.CollectRows(rows, scanTimer)
	if err != nil {
		return nil, fmt.Errorf("take timers: %w", err)
	}
	return taken, nil
}

// UnhandledTimers are the due timers of one kind that nothing fires.
type UnhandledTimers struct {
	Kind  string
	Count int64
	// Oldest is how long the longest overdue one waits.
	Oldest time.Duration
}

// ListUnhandledTimers returns, by kind, the due timers of every kind but the given ones.
func (q *Queries) ListUnhandledTimers(ctx context.Context, handled []TimerKind) ([]UnhandledTimers, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUnhandledTimers")
	defer span.End()

	rows, err := q.db.Query(ctx, `
		SELECT kind, count(*), extract(epoch FROM now() - min(fire_at))::float8
		  FROM timers
		 WHERE fire_at <= now() AND kind <> ALL($1::text[])
		 GROUP BY kind
		 ORDER BY kind`, handled)
	if err != nil {
		return nil, fmt.Errorf("list unhandled timers: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UnhandledTimers, error) {
		var timers UnhandledTimers
		var oldest float64
		err := row.Scan(&timers.Kind, &timers.Count, &oldest)
		timers.Oldest = time.Duration(oldest * float64(time.Second))
		return timers, err
	})
	if err != nil {
		return nil, fmt.Errorf("list unhandled timers: %w", err)
	}
	return found, nil
}

// NextTimerDelay returns how long until the next timer of the given kinds is due,
// zero or less when one is due now. It reports false when there is none.
func (q *Queries) NextTimerDelay(ctx context.Context, kinds []TimerKind) (time.Duration, bool, error) {
	var seconds float64
	err := q.db.QueryRow(ctx, `
		SELECT extract(epoch FROM fire_at - clock_timestamp())::float8
		  FROM timers WHERE kind = ANY($1::text[]) ORDER BY fire_at LIMIT 1`, kinds).Scan(&seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("next timer: %w", err)
	}
	return time.Duration(seconds * float64(time.Second)), true, nil
}

// DelayTimer records a failed firing: failures more attempts used, and not
// before delay.
func (q *Queries) DelayTimer(ctx context.Context, kind TimerKind, subjectID string, failures int, cause string, delay time.Duration) error {
	_, err := q.db.Exec(ctx, `
		UPDATE timers SET attempts = attempts + $3, last_error = $4, fire_at = now() + $5::interval
		WHERE kind = $1 AND subject_id = $2`, kind, subjectID, failures, cause, delay)
	if err != nil {
		return fmt.Errorf("delay timer: %w", err)
	}
	return nil
}

// TimerSession is the own server session of a leader of timed work: the one that
// fires the timers, or the one that releases due runs. It holds the leader lock
// and receives the wake notifications, both of which end with the session,
// so it must reach PostgreSQL directly and never through a transaction-mode
// pooler.
//
// The session follows DefaultLockSessionLiveness like every other leader lock:
// the server ends a session that stays quiet for Lease, which frees the lock,
// and the leader pings every PingInterval and stops leading when a ping fails or
// takes longer than PingTimeout. A notification does not count as the session
// sending something, so a leader that is busy calls Keepalive.
type TimerSession struct {
	conn *pgx.Conn
	live LockSessionLiveness
	// lastSent is when the session last made a round trip.
	lastSent time.Time
	lockID   int64
	// leading is set while the session holds the leader lock.
	leading bool
}

// LeadTimers dials databaseURL and takes the leader lock of the timers with that
// session. It reports false when another session holds the lock.
func LeadTimers(ctx context.Context, databaseURL string) (*TimerSession, bool, error) {
	return leadTimedWork(ctx, databaseURL, TimerLeaderLockID, timerChannel, "strait-timers")
}

// LeadDueRuns is LeadTimers for the leader that releases due runs. The trigger on
// runs wakes it with the same horizon.
func LeadDueRuns(ctx context.Context, databaseURL string) (*TimerSession, bool, error) {
	return leadTimedWork(ctx, databaseURL, DueRunLeaderLockID, wake.DueRuns, "strait-due-runs")
}

func leadTimedWork(ctx context.Context, databaseURL string, lockID int64, channel, application string) (*TimerSession, bool, error) {
	leaders.asks(lockID)
	live := DefaultLockSessionLiveness
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, false, fmt.Errorf("parse timer session url: %w", err)
	}
	cfg.ConnectTimeout = timerDialTimeout
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["application_name"] = application
	// A leader that stops running keeps its lock only until the server ends the
	// quiet session.
	cfg.RuntimeParams["idle_session_timeout"] = strconv.FormatInt(max(live.Lease.Milliseconds(), 1), 10)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, false, fmt.Errorf("connect timer session: %w", err)
	}
	session := &TimerSession{conn: conn, live: live, lockID: lockID, lastSent: time.Now()}
	var leader bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&leader); err != nil {
		return nil, false, errors.Join(fmt.Errorf("take timer leader lock: %w", err), session.Close(ctx))
	}
	session.lastSent = time.Now()
	leaders.answered(lockID, leader)
	if !leader {
		return nil, false, session.Close(ctx)
	}
	session.leading = true
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return nil, false, errors.Join(fmt.Errorf("listen for timers: %w", err), session.Close(ctx))
	}
	session.lastSent = time.Now()
	return session, true, nil
}

// Wait returns when a timer wake arrives or timeout passes. An error means the
// session is no longer usable, and the leader lock with it.
func (s *TimerSession) Wait(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		woken, err := s.waitForNotification(ctx, min(time.Until(deadline), s.live.PingInterval)) //nolint:nilaway // the session is set whenever LeadTimers reports leadership
		if err != nil {
			return err
		}
		if woken {
			return s.Keepalive(ctx)
		}
		if err := s.Keepalive(ctx); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return nil
		}
	}
}

// Keepalive makes a round trip when the session has been quiet for a while, so
// the server does not end it as idle and a session that died without the socket
// noticing is found. An error means the session is gone, and the leader lock
// with it.
func (s *TimerSession) Keepalive(ctx context.Context) error {
	if time.Since(s.lastSent) < s.live.PingInterval {
		return nil
	}
	pingCtx, cancel := context.WithTimeout(ctx, s.live.PingTimeout)
	defer cancel()
	if err := s.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping timer session: %w", err)
	}
	s.lastSent = time.Now() //nolint:nilaway // the session is set whenever LeadTimers reports leadership
	return nil
}

// Close ends the session, which releases the leader lock.
func (s *TimerSession) Close(ctx context.Context) error {
	if s.leading {
		s.leading = false
		leaders.gaveUp(s.lockID, s.conn.IsClosed())
	}
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timerDialTimeout)
	defer cancel()
	//nolint:nilaway // the session is set whenever LeadTimers reports leadership
	if err := s.conn.Close(closeCtx); err != nil {
		return fmt.Errorf("close timer session: %w", err)
	}
	return nil
}

// waitForNotification waits up to timeout and reports whether a wake arrived.
func (s *TimerSession) waitForNotification(ctx context.Context, timeout time.Duration) (bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := s.conn.WaitForNotification(waitCtx)
	switch {
	case err == nil:
		s.drain(ctx)
		return true, nil
	case ctx.Err() != nil:
		return false, ctx.Err()
	case waitCtx.Err() != nil && !s.conn.IsClosed():
		// A deadline leaves the session usable.
		return false, nil
	default:
		return false, fmt.Errorf("wait for timer wake: %w", err)
	}
}

// drain takes the wakes already received, so a burst of inserts costs one look
// at the table. One deadline covers it: inserts that keep arriving cannot hold
// off the firing they ask for.
func (s *TimerSession) drain(ctx context.Context) {
	drainCtx, cancel := context.WithTimeout(ctx, timerDrainWindow)
	defer cancel()
	for {
		// The deadline ends the drain; a broken session fails the next wait.
		if _, err := s.conn.WaitForNotification(drainCtx); err != nil {
			return
		}
	}
}

// LockRunsOfEventWaits locks the job runs held by the given event waits, in id
// order. A run that leaves its wait takes its own row before it closes the wait,
// so an expiry that does the same cannot deadlock with it.
func (q *Queries) LockRunsOfEventWaits(ctx context.Context, triggerIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockRunsOfEventWaits")
	defer span.End()

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	if _, err := q.db.Exec(ctx, `
		SELECT r.id FROM runs r
		 WHERE r.id IN (SELECT job_run_id FROM run_waits WHERE id = ANY($1) AND job_run_id IS NOT NULL)
		 ORDER BY r.id
		   FOR NO KEY UPDATE`, triggerIDs); err != nil {
		return fmt.Errorf("lock runs of event waits: %w", err)
	}
	return nil
}
