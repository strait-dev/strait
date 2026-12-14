// Package wake tells listeners that a committed transaction left work for them,
// without that transaction paying for it.
//
// NOTIFY inside a write transaction makes its commit take one lock that is
// database-wide and held until the commit is on disk, so writers queue behind
// each other. A trigger that finds work therefore only raises a notice to its
// own session. A hook on every pooled connection records it, and once the
// transaction has committed the Waker sends one NOTIFY of its own, folding the
// commits of a few milliseconds together. The notification is a hint: every
// listener polls as well.
package wake

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/multitracer"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The channels a Waker notifies.
const (
	// Outbox wakes the outbox relay.
	Outbox = "strait_outbox"
	// RunQueue wakes idle executors.
	RunQueue = "strait_queue_wake"
	// WebhookQueue wakes webhook delivery workers.
	WebhookQueue = "strait_webhook_wake"
	// LogDrainQueue wakes log drain workers.
	LogDrainQueue = "strait_log_drain_wake"
	// NotificationQueue wakes notification workers.
	NotificationQueue = "strait_notification_wake"
	// Timers wakes the timer leader for a timer due before its next look.
	Timers = "strait_timers"
	// DueRuns wakes the leader that releases scheduled runs, retries and snoozes, for
	// one due before its next look.
	DueRuns = "strait_due_runs"
)

const (
	// noticeCode is the SQLSTATE of the notice by which a trigger says that its
	// transaction owes a wake. The message names the channel.
	noticeCode = "SW001"

	// window is the least time between two notifications of one node that has been quiet.
	window = 5 * time.Millisecond
	// maxWindow is the most that window widens to while commits keep arriving. Every
	// notification wakes every session that listens in the database, and each of those commits
	// a transaction of its own, so a node that notifies for each of a stream of commits costs the
	// database many times what the writes did. Widening folds the stream into fewer
	// notifications, and costs a wake at most maxWindow of latency, which the listeners'
	// own poll gaps (40 ms for an executor) already exceed.
	maxWindow = 40 * time.Millisecond
	// sendTimeout bounds one notification. One given up on is sent again.
	sendTimeout = time.Second
	// firstRetry and maxRetry are the pauses after a notification that failed. The pause
	// doubles from one to the other, so a database that is down gets one try a second.
	firstRetry = 50 * time.Millisecond
	maxRetry   = time.Second

	// notifySQL commits without waiting for the disk: the transaction holds
	// nothing but the notification, and losing it in a database crash costs the
	// listeners one poll interval.
	notifySQL = `SELECT set_config('synchronous_commit', 'off', true), pg_notify(channel, '')
		FROM unnest($1::text[]) AS channel`
)

// channels is a set of the channels.
type channels uint32

const (
	outboxBit channels = 1 << iota
	runQueueBit
	webhookQueueBit
	logDrainQueueBit
	timersBit
	notificationQueueBit
	dueRunsBit
)

var byBit = [...]struct {
	bit  channels
	name string
}{
	{bit: outboxBit, name: Outbox},
	{bit: runQueueBit, name: RunQueue},
	{bit: webhookQueueBit, name: WebhookQueue},
	{bit: logDrainQueueBit, name: LogDrainQueue},
	{bit: timersBit, name: Timers},
	{bit: notificationQueueBit, name: NotificationQueue},
	{bit: dueRunsBit, name: DueRuns},
}

func bitOf(name string) channels {
	for _, c := range byBit {
		if c.name == name {
			return c.bit
		}
	}
	return 0
}

func (set channels) names() []string {
	names := make([]string, 0, len(byBit))
	for _, c := range byBit {
		if set&c.bit != 0 {
			names = append(names, c.name)
		}
	}
	return names
}

// Execer sends one statement. A pool is one.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Waker is the wake sender of one node. Instrument every pool that writes, then
// call Run once.
type Waker struct {
	logger *slog.Logger
	// owed is the set of channels a committed transaction asked to be woken
	// since the last send.
	owed atomic.Uint32
	// pending holds one token while owed may be non-empty.
	pending chan struct{}
}

// New returns a Waker. It sends nothing until Run is called.
func New(logger *slog.Logger) *Waker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Waker{logger: logger, pending: make(chan struct{}, 1)}
}

// Instrument makes the pool's connections report the wakes their committed
// transactions owe. Call it after the pool's own tracer and notice handler are
// set, which it keeps.
func (w *Waker) Instrument(cfg *pgxpool.Config) {
	previous := cfg.ConnConfig.OnNotice
	cfg.ConnConfig.OnNotice = func(conn *pgconn.PgConn, notice *pgconn.Notice) {
		if notice.Code == noticeCode {
			record(conn, notice.Message)
			return
		}
		if previous != nil {
			previous(conn, notice)
		}
	}
	if cfg.ConnConfig.Tracer == nil {
		cfg.ConnConfig.Tracer = hook{waker: w}
		return
	}
	cfg.ConnConfig.Tracer = multitracer.New(cfg.ConnConfig.Tracer, hook{waker: w})
}

// Run sends what is owed, at once when the node has been quiet and otherwise no
// sooner than a pause after the last send, until ctx ends; then it sends what is
// still owed and returns. The pause is window while commits arrive less often than
// once a window, and doubles up to maxWindow for as long as each pause ends with a
// commit already owed. What a failed send was for stays owed and is sent again after
// a pause that doubles from firstRetry to maxRetry.
func (w *Waker) Run(ctx context.Context, db Execer) {
	gap := window
	var retry time.Duration
	pause := time.NewTimer(gap)
	defer pause.Stop()
	for {
		select {
		case <-ctx.Done():
			w.send(ctx, db, retry > 0)
			return
		case <-w.pending:
		}
		if w.send(ctx, db, retry > 0) {
			retry = min(max(retry*2, firstRetry), maxRetry)
			pause.Reset(retry)
		} else {
			retry = 0
			pause.Reset(gap)
		}
		select {
		case <-ctx.Done():
			w.send(ctx, db, retry > 0)
			return
		case <-pause.C:
		}
		switch {
		case retry > 0:
			w.signal()
		case w.owed.Load() != 0:
			gap = min(gap*2, maxWindow)
		default:
			gap = window
		}
	}
}

// owe records that the listeners of set are to be woken. It never blocks.
func (w *Waker) owe(set channels) {
	recordCommit(set)
	w.owed.Or(uint32(set))
	w.signal()
}

// signal tells Run that something may be owed.
func (w *Waker) signal() {
	select {
	case w.pending <- struct{}{}:
	default:
	}
}

// send notifies the channels owed and reports whether sending is failing. The
// owed set is taken before the statement runs, so a commit recorded while it
// runs is sent again rather than lost. A send that fails owes its channels again.
func (w *Waker) send(ctx context.Context, db Execer, failing bool) bool {
	owed := channels(w.owed.Swap(0))
	if owed == 0 {
		return failing
	}
	// Shutdown must not cut off a notification that is on its way.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer cancel()
	if _, err := db.Exec(ctx, notifySQL, owed.names()); err != nil {
		w.owed.Or(uint32(owed))
		recordFailure(ctx)
		// One line per outage: this runs every few milliseconds under load.
		if !failing {
			w.logger.Warn("wake notification failed, sending it again until it succeeds",
				"channels", owed.names(), "error", err)
		}
		return true
	}
	recordSent(ctx, owed)
	return false
}
