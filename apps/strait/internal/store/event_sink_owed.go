package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// OwedSinkEvent is a published event whose rows one sink has not taken.
type OwedSinkEvent struct {
	EventID       string
	Sink          string
	ProjectID     string
	AggregateType string
	AggregateID   string
	Seq           int64
	// Attempts counts the tries that say something about the event, not about an
	// outage of the sink.
	Attempts      int
	NextAttemptAt time.Time
	// TriedAt is the last try, and nil when the event only joined the queue.
	TriedAt *time.Time
	Error   string
	// Failed is set when the relay gives up on the event for this sink.
	Failed bool
	// Event is filled by ListOwedSinkEvents, and nil when the event is gone.
	Event *OutboxEvent
}

const (
	sinkWriteLockTimeout      = "1s"
	sinkWriteStatementTimeout = "5s"

	limitSinkWritesSQL = "SELECT set_config('lock_timeout', '" + sinkWriteLockTimeout +
		"', true), set_config('statement_timeout', '" + sinkWriteStatementTimeout + "', true)"
)

// LimitSinkWrites shortens, until the transaction ends, how long a statement may
// wait and run. A sink that is known to have trouble is tried under it, so that it
// does not hold up the others for the pool's timeouts.
func (q *Queries) LimitSinkWrites(ctx context.Context) error {
	if _, err := q.db.Exec(ctx, limitSinkWritesSQL); err != nil {
		return fmt.Errorf("limit sink writes: %w", err)
	}
	return nil
}

// NoteOwedSinks writes down what sinks did not get, as of now. It belongs in the
// transaction that marks the events published. An event an operator sent again may
// have an old note, which the new one replaces.
func (q *Queries) NoteOwedSinks(ctx context.Context, system SystemScope, owed []OwedSinkEvent, now time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.NoteOwedSinks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("note owed sinks: %w", err)
	}
	if len(owed) == 0 {
		return nil
	}
	var (
		ids      = make([]string, len(owed))
		sinks    = make([]string, len(owed))
		projects = make([]string, len(owed))
		kinds    = make([]string, len(owed))
		objects  = make([]string, len(owed))
		seqs     = make([]int64, len(owed))
	)
	for i := range owed {
		o := &owed[i]
		ids[i], sinks[i], projects[i] = o.EventID, o.Sink, o.ProjectID
		kinds[i], objects[i], seqs[i] = o.AggregateType, o.AggregateID, o.Seq
	}
	tries := owedTries(owed)
	const query = `
		INSERT INTO event_sink_owed (event_id, sink, project_id, aggregate_type, aggregate_id, seq,
			attempts, next_attempt_at, tried_at, last_error, failed_at, created_at)
		SELECT n.event_id, n.sink, n.project_id, n.aggregate_type, n.aggregate_id, n.seq,
		       n.attempts, n.next_attempt_at, n.tried_at, n.last_error, CASE WHEN n.failed THEN $12::timestamptz END, $12
		FROM unnest($1::uuid[], $2::text[], $3::uuid[], $4::text[], $5::text[], $6::bigint[],
		            $7::int[], $8::timestamptz[], $9::timestamptz[], $10::text[], $11::bool[])
		     AS n(event_id, sink, project_id, aggregate_type, aggregate_id, seq,
		          attempts, next_attempt_at, tried_at, last_error, failed)
		ON CONFLICT (event_id, sink) DO UPDATE
		SET attempts = EXCLUDED.attempts, next_attempt_at = EXCLUDED.next_attempt_at, tried_at = EXCLUDED.tried_at,
		    last_error = EXCLUDED.last_error, failed_at = EXCLUDED.failed_at, created_at = EXCLUDED.created_at`
	if _, err := q.db.Exec(ctx, query, ids, sinks, projects, kinds, objects, seqs,
		tries.attempts, tries.next, tries.tried, tries.errs, tries.failed, now); err != nil {
		return fmt.Errorf("note owed sinks: %w", err)
	}
	return nil
}

// owedTryColumns are the columns a try changes, as array parameters.
type owedTryColumns struct {
	attempts []int
	next     []time.Time
	tried    []*time.Time
	errs     []*string
	failed   []bool
}

func owedTries(owed []OwedSinkEvent) owedTryColumns {
	c := owedTryColumns{
		attempts: make([]int, len(owed)),
		next:     make([]time.Time, len(owed)),
		tried:    make([]*time.Time, len(owed)),
		errs:     make([]*string, len(owed)),
		failed:   make([]bool, len(owed)),
	}
	for i := range owed {
		o := &owed[i]
		c.attempts[i], c.next[i], c.tried[i] = o.Attempts, o.NextAttemptAt, o.TriedAt
		c.errs[i], c.failed[i] = outboxNullable(o.Error), o.Failed
	}
	return c
}

// ListOwedSinkEvents returns events the sink is owed and that are due at now, the
// one that has waited longest since its last try first. Only the first owed event
// of each aggregate is returned, so a sink gets the events of one object in order.
//
//nolint:maintidx // One query and one destination per column, then the events of its rows.
func (q *Queries) ListOwedSinkEvents(ctx context.Context, system SystemScope, sink string, now time.Time, limit int) ([]OwedSinkEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOwedSinkEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list owed sink events: %w", err)
	}
	const query = `
		SELECT w.event_id::text, w.sink, w.project_id::text, w.aggregate_type, w.aggregate_id, w.seq,
		       w.attempts, w.next_attempt_at, w.tried_at, COALESCE(w.last_error, '')
		FROM event_sink_owed w
		WHERE w.sink = $1
		  AND w.failed_at IS NULL
		  AND w.next_attempt_at <= $2
		  AND NOT EXISTS (
		      SELECT 1 FROM event_sink_owed earlier
		      WHERE earlier.project_id = w.project_id
		        AND earlier.aggregate_type = w.aggregate_type
		        AND earlier.aggregate_id = w.aggregate_id
		        AND earlier.sink = w.sink
		        AND earlier.failed_at IS NULL
		        AND earlier.seq < w.seq)
		ORDER BY w.next_attempt_at, w.seq
		LIMIT $3`
	rows, err := q.db.Query(ctx, query, sink, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list owed sink events: %w", err)
	}
	owed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OwedSinkEvent, error) {
		var o OwedSinkEvent
		err := row.Scan(&o.EventID, &o.Sink, &o.ProjectID, &o.AggregateType, &o.AggregateID, &o.Seq,
			&o.Attempts, &o.NextAttemptAt, &o.TriedAt, &o.Error)
		return o, err
	})
	if err != nil {
		return nil, fmt.Errorf("list owed sink events: %w", err)
	}
	if len(owed) == 0 {
		return nil, nil
	}

	ids := make([]string, len(owed))
	for i := range owed {
		ids[i] = owed[i].EventID
	}
	events, err := q.queryOutbox(ctx, `SELECT `+outboxColumns+` FROM event_outbox WHERE id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*OutboxEvent, len(events))
	for i := range events {
		byID[events[i].ID] = &events[i]
	}
	for i := range owed {
		owed[i].Event = byID[owed[i].EventID]
	}
	return owed, nil
}

// SettleOwedSinkEvents clears the notes of the events in done and records the
// failed tries. It belongs in the transaction that wrote the rows.
func (q *Queries) SettleOwedSinkEvents(ctx context.Context, system SystemScope, sink string, done []string, failed []OwedSinkEvent, now time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SettleOwedSinkEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("settle owed sink events: %w", err)
	}
	if len(done) > 0 {
		if _, err := q.db.Exec(ctx, `DELETE FROM event_sink_owed WHERE sink = $1 AND event_id = ANY($2::uuid[])`, sink, done); err != nil {
			return fmt.Errorf("clear owed sink events: %w", err)
		}
	}
	if len(failed) == 0 {
		return nil
	}
	ids := make([]string, len(failed))
	for i := range failed {
		ids[i] = failed[i].EventID
	}
	tries := owedTries(failed)
	const query = `
		UPDATE event_sink_owed w
		SET attempts = t.attempts, next_attempt_at = t.next_attempt_at, tried_at = t.tried_at,
		    last_error = t.last_error, failed_at = CASE WHEN t.failed THEN $8::timestamptz END
		FROM unnest($2::uuid[], $3::int[], $4::timestamptz[], $5::timestamptz[], $6::text[], $7::bool[])
		     AS t(event_id, attempts, next_attempt_at, tried_at, last_error, failed)
		WHERE w.sink = $1 AND w.event_id = t.event_id`
	if _, err := q.db.Exec(ctx, query, sink, ids,
		tries.attempts, tries.next, tries.tried, tries.errs, tries.failed, now); err != nil {
		return fmt.Errorf("record failed sink tries: %w", err)
	}
	return nil
}

// OldestOwedSinkEvents returns since when each of the sinks is owed its oldest
// event. A sink that is owed nothing has no entry. It reads one index entry for
// each sink, however many events are owed.
func (q *Queries) OldestOwedSinkEvents(ctx context.Context, system SystemScope, sinks []string) (map[string]time.Time, error) {
	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("read oldest owed sink events: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT s.sink, oldest.created_at
		FROM unnest($1::text[]) AS s(sink)
		CROSS JOIN LATERAL (
			SELECT w.created_at FROM event_sink_owed w
			WHERE w.sink = s.sink AND w.failed_at IS NULL
			ORDER BY w.seq LIMIT 1) oldest`, sinks)
	if err != nil {
		return nil, fmt.Errorf("read oldest owed sink events: %w", err)
	}
	oldest := make(map[string]time.Time)
	var (
		sink  string
		since time.Time
	)
	if _, err := pgx.ForEachRow(rows, []any{&sink, &since}, func() error {
		oldest[sink] = since
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read oldest owed sink events: %w", err)
	}
	return oldest, nil
}
