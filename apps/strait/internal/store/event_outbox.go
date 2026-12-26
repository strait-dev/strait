package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// OutboxTx is the transaction an event is published in.
type OutboxTx = pgx.Tx

type outboxExecutor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// OutboxEvent is one row of event_outbox.
type OutboxEvent struct {
	Seq           int64
	ID            string
	ProjectID     string
	EnvironmentID string
	Topic         string
	AggregateType string
	AggregateID   string
	Payload       json.RawMessage
	TraceContext  string
	CreatedAt     time.Time
	Attempts      int
	// Version is the shape of Payload. It is read only: an insert leaves it to the column's default.
	Version int
	// OwedSinks are the sinks that are owed an earlier event of the same aggregate.
	// Only ListPendingOutboxEvents fills it.
	OwedSinks []string
}

// OutboxOutcome is what one relay pass did with one event. An event with no
// error is published. One with an error is retried at NextAttemptAt, or given up
// on when Failed is set.
type OutboxOutcome struct {
	ID            string
	Attempts      int
	Error         string
	NextAttemptAt *time.Time
	Failed        bool
	// ExportDone marks a published event exported in the same write: the analytics
	// export has nothing to write for it.
	ExportDone bool
}

// OutboxBacklog describes what the relay has not delivered.
type OutboxBacklog struct {
	Pending   int64
	OldestAge time.Duration
	// Failed counts the events given up on, and the ones given up on for one sink.
	Failed int64
	// OldestUnexportedAge is the age of the oldest published event the analytics
	// export is not done with, and zero when there is none.
	OldestUnexportedAge time.Duration
}

// OutboxRunDetail holds the parts of a run that its events do not carry.
type OutboxRunDetail struct {
	ProjectID    string
	TriggeredBy  string
	JobVersionID string
	// EnvironmentID is empty for a run of the whole project.
	EnvironmentID string
	CreatedAt     time.Time
	Result        json.RawMessage
	ResultRef     *domain.ValueRef
	Error         string
	Tags          json.RawMessage
	// ComputeCostMicroUSD is what the run was charged for and ReportedCostMicroUSD
	// what it said it spent itself. Both are read only when asked for.
	ComputeCostMicroUSD  int64
	ReportedCostMicroUSD int64
}

// outboxRunIDs keeps the ids that can name a run. The ids come out of event
// payloads, and one that is not a uuid would fail the statement for the whole
// batch.
func outboxRunIDs(ids []string) []string {
	return lo.Filter(ids, func(id string, _ int) bool {
		return len(id) == len(uuid.Nil.String()) && uuid.Validate(id) == nil
	})
}

// outboxNullable turns "" into NULL inside an array parameter.
func outboxNullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// SQLState returns the PostgreSQL error code inside err, or "". It describes a
// failure without repeating the values the failed statement held.
func SQLState(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

// OutboxScope returns the project the transaction is scoped to, or "" when it is
// not scoped to one.
func OutboxScope(ctx context.Context, tx OutboxTx) (string, error) {
	var scope string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(current_setting('app.current_project_id', true), '')`).Scan(&scope); err != nil {
		return "", fmt.Errorf("read transaction project: %w", err)
	}
	return scope, nil
}

// InsertOutboxEvents appends events in the given order. An event whose id is
// already there is left as it is.
//
// The insert names no conflict target and returns nothing: either one would make
// PostgreSQL apply the read policy to the new row, which a writer that is not
// scoped to a project does not pass.
func InsertOutboxEvents(ctx context.Context, tx OutboxTx, events []OutboxEvent) error {
	return insertOutboxEvents(ctx, tx, events)
}

// insertOutboxEvents is InsertOutboxEvents for the store's own writes, which
// hold a connection that is a transaction but not typed as one.
func insertOutboxEvents(ctx context.Context, tx outboxExecutor, events []OutboxEvent) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InsertOutboxEvents")
	defer span.End()

	if len(events) == 0 {
		return nil
	}
	insert := outboxInsert(events)
	return insert.check(tx.Exec(ctx, insert.SQL, insert.Args...))
}

// outboxInsert is the statement that writes events, at least one.
func outboxInsert(events []OutboxEvent) Deferred {
	var (
		ids            = make([]string, len(events))
		projects       = make([]string, len(events))
		environments   = make([]*string, len(events))
		topics         = make([]string, len(events))
		aggregateTypes = make([]string, len(events))
		aggregateIDs   = make([]string, len(events))
		payloads       = make([]string, len(events))
		traces         = make([]*string, len(events))
	)
	for i := range events {
		e := &events[i]
		ids[i] = e.ID
		projects[i] = e.ProjectID
		environments[i] = outboxNullable(e.EnvironmentID)
		topics[i] = e.Topic
		aggregateTypes[i] = e.AggregateType
		aggregateIDs[i] = e.AggregateID
		payloads[i] = string(e.Payload)
		traces[i] = outboxNullable(e.TraceContext)
	}

	const query = `
		INSERT INTO event_outbox (id, project_id, environment_id, topic, aggregate_type, aggregate_id, payload, trace_context)
		SELECT e.id, e.project_id, e.environment_id, e.topic, e.aggregate_type, e.aggregate_id, e.payload::jsonb, e.trace_context
		FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
		     WITH ORDINALITY AS e(id, project_id, environment_id, topic, aggregate_type, aggregate_id, payload, trace_context, position)
		ORDER BY e.position
		ON CONFLICT DO NOTHING`
	return Deferred{
		SQL:    query,
		Args:   []any{ids, projects, environments, topics, aggregateTypes, aggregateIDs, payloads, traces},
		Failed: func(err error) error { return fmt.Errorf("insert outbox events: %w", err) },
	}
}

// AcquireOutboxFence raises the relay fence and returns the new value. It waits
// for a pass in progress to finish.
func (q *Queries) AcquireOutboxFence(ctx context.Context, system SystemScope) (int64, error) {
	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("acquire outbox fence: %w", err)
	}
	var fence int64
	if err := q.db.QueryRow(ctx, `UPDATE event_outbox_relay SET fence = fence + 1 WHERE id RETURNING fence`).Scan(&fence); err != nil {
		return 0, fmt.Errorf("acquire outbox fence: %w", err)
	}
	return fence, nil
}

// ErrOutboxFenceLost reports that another relay raised the fence.
var ErrOutboxFenceLost = errors.New("outbox relay fence is stale")

// HoldOutboxFence holds the fence until the transaction ends, so that no other
// relay can take over in the middle of a pass. It is ErrOutboxFenceLost when fence
// is not the current one, from here or, in a transaction that keeps statements
// back, from the next statement. That transaction can then only roll back.
func (q *Queries) HoldOutboxFence(ctx context.Context, system SystemScope, fence int64) error {
	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("hold outbox fence: %w", err)
	}
	return Defer(ctx, q.db, Deferred{
		SQL:  `SELECT 1 FROM event_outbox_relay WHERE id AND fence = $1 FOR SHARE`,
		Args: []any{fence},
		Rows: 1,
		Failed: func(err error) error {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrOutboxFenceLost
			}
			return fmt.Errorf("hold outbox fence: %w", err)
		},
	})
}

const outboxColumns = `seq, id::text, project_id::text, COALESCE(environment_id::text, ''), topic,
	aggregate_type, aggregate_id, payload, COALESCE(trace_context, ''), created_at, attempts, version`

// ListPendingOutboxEvents returns the events due for publishing, oldest first.
// An event waits while an earlier one of the same aggregate is backing off, so
// consumers see one aggregate's events in order.
//
// The scan is by publication state and not by a stored position: sequence values
// are taken before commit, so a lower one can become visible after a higher one.
func (q *Queries) ListPendingOutboxEvents(ctx context.Context, system SystemScope, limit int) ([]OutboxEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPendingOutboxEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	// The subquery for the owed sinks runs only while a sink is owed something.
	query := `
		SELECT ` + outboxColumns + `,
		       CASE WHEN EXISTS (SELECT 1 FROM event_sink_owed WHERE failed_at IS NULL) THEN ARRAY(
		           SELECT DISTINCT w.sink FROM event_sink_owed w
		           WHERE w.project_id = o.project_id
		             AND w.aggregate_type = o.aggregate_type
		             AND w.aggregate_id = o.aggregate_id
		             AND w.failed_at IS NULL) END
		FROM event_outbox o
		WHERE o.published_at IS NULL
		  AND o.failed_at IS NULL
		  AND (o.next_attempt_at IS NULL OR o.next_attempt_at <= now())
		  AND NOT EXISTS (
		      SELECT 1 FROM event_outbox earlier
		      WHERE earlier.project_id = o.project_id
		        AND earlier.aggregate_type = o.aggregate_type
		        AND earlier.aggregate_id = o.aggregate_id
		        AND earlier.published_at IS NULL
		        AND earlier.failed_at IS NULL
		        AND earlier.next_attempt_at > now()
		        AND earlier.seq < o.seq)
		ORDER BY o.seq
		LIMIT $1`
	rows, err := q.db.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OutboxEvent, error) {
		var e OutboxEvent
		err := row.Scan(append(e.columns(), &e.OwedSinks)...)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	return events, nil
}

// columns are where the values of outboxColumns go.
func (e *OutboxEvent) columns() []any {
	return []any{
		&e.Seq, &e.ID, &e.ProjectID, &e.EnvironmentID, &e.Topic,
		&e.AggregateType, &e.AggregateID, &e.Payload, &e.TraceContext, &e.CreatedAt, &e.Attempts, &e.Version,
	}
}

// outboxAwaitsExport matches a published event the analytics export is not done
// with. The export's list, its lag, the stop of retention and the prune of the
// outbox all read this one test, so none of them can call an event exported that
// another still waits for. idx_event_outbox_unexported has the same condition.
const outboxAwaitsExport = `published_at IS NOT NULL AND exported_at IS NULL`

func (q *Queries) queryOutbox(ctx context.Context, query string, args ...any) ([]OutboxEvent, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	defer rows.Close()

	var events []OutboxEvent
	for rows.Next() {
		var e OutboxEvent
		if err := rows.Scan(e.columns()...); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list outbox events: %w", err)
	}
	return events, nil
}

// MarkOutboxEvents records the outcome of a pass in one statement. With
// exportDone, a published event needs no analytics export.
func (q *Queries) MarkOutboxEvents(ctx context.Context, system SystemScope, outcomes []OutboxOutcome, exportDone bool) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkOutboxEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("mark outbox events: %w", err)
	}
	if len(outcomes) == 0 {
		return nil
	}
	var (
		ids      = make([]string, len(outcomes))
		attempts = make([]int, len(outcomes))
		errs     = make([]*string, len(outcomes))
		next     = make([]*time.Time, len(outcomes))
		failed   = make([]bool, len(outcomes))
		exported = make([]bool, len(outcomes))
	)
	for i, o := range outcomes {
		ids[i] = o.ID
		attempts[i] = o.Attempts
		errs[i] = outboxNullable(o.Error)
		next[i] = o.NextAttemptAt
		failed[i] = o.Failed
		exported[i] = o.ExportDone
	}

	const query = `
		UPDATE event_outbox o
		SET published_at = CASE WHEN m.error IS NULL THEN now() END,
		    exported_at = CASE WHEN m.error IS NULL AND ($6 OR m.export_done) THEN now() END,
		    attempts = m.attempts,
		    last_error = COALESCE(m.error, o.last_error),
		    next_attempt_at = m.next_attempt_at,
		    failed_at = CASE WHEN m.failed THEN now() END
		FROM unnest($1::uuid[], $2::int[], $3::text[], $4::timestamptz[], $5::bool[], $7::bool[])
		     AS m(id, attempts, error, next_attempt_at, failed, export_done)
		WHERE o.id = m.id`
	if _, err := q.db.Exec(ctx, query, ids, attempts, errs, next, failed, exportDone, exported); err != nil {
		return fmt.Errorf("mark outbox events: %w", err)
	}
	return nil
}

// MarkOutboxExported records that the analytics export is done with the events.
func (q *Queries) MarkOutboxExported(ctx context.Context, system SystemScope, ids []string) error {
	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("mark outbox events exported: %w", err)
	}
	if len(ids) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, `UPDATE event_outbox SET exported_at = now() WHERE id = ANY($1::uuid[])`, ids); err != nil {
		return fmt.Errorf("mark outbox events exported: %w", err)
	}
	return nil
}

// RecordDeadExport keeps an event whose analytics row was refused.
func (q *Queries) RecordDeadExport(ctx context.Context, scope ProjectScope, e OutboxEvent, reason string) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("record dead export: %w", err)
	}
	const query = `
		INSERT INTO event_export_dead (event_id, project_id, environment_id, topic, payload, error)
		VALUES ($1, $2, NULLIF($6::text, '')::uuid, $3, $4::jsonb, $5)
		ON CONFLICT (event_id) DO NOTHING`
	if _, err := q.db.Exec(ctx, query, e.ID, projectID, e.Topic, string(e.Payload), reason,
		e.EnvironmentID); err != nil {
		return fmt.Errorf("record dead export: %w", err)
	}
	return nil
}

// ReadOutboxBacklog reports the events waiting to be published, the ones the
// relay gave up on, and how far the analytics export is behind. The export can be
// behind by millions of events, so its backlog is not counted: only its oldest
// event is read, from the index.
func (q *Queries) ReadOutboxBacklog(ctx context.Context, system SystemScope) (OutboxBacklog, error) {
	if err := bindSystemScope(system); err != nil {
		return OutboxBacklog{}, fmt.Errorf("read outbox backlog: %w", err)
	}
	const query = `
		SELECT pending.count, pending.age,
		       failed.count + (SELECT count(*) FROM event_sink_owed WHERE failed_at IS NOT NULL),
		       COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - (
		           SELECT created_at FROM event_outbox WHERE ` + outboxAwaitsExport + ` ORDER BY seq LIMIT 1)), 0), 0)::float8
		FROM (
			SELECT count(*) AS count, COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS age
			FROM event_outbox
			WHERE published_at IS NULL AND failed_at IS NULL
		) pending,
		(SELECT count(*) AS count FROM event_outbox WHERE failed_at IS NOT NULL) failed`
	var (
		backlog             OutboxBacklog
		seconds, unexported float64
	)
	if err := q.db.QueryRow(ctx, query).Scan(&backlog.Pending, &seconds, &backlog.Failed, &unexported); err != nil {
		return OutboxBacklog{}, fmt.Errorf("read outbox backlog: %w", err)
	}
	backlog.OldestAge = time.Duration(seconds * float64(time.Second))
	backlog.OldestUnexportedAge = time.Duration(unexported * float64(time.Second))
	return backlog, nil
}

const outboxRunDetailColumns = `r.id::text, r.project_id::text, r.triggered_by, COALESCE(r.version_id::text, ''), r.created_at,
	       CASE WHEN r.id = ANY($2::uuid[]) THEN r.result END, COALESCE(r.error, ''), r.tags,
	       COALESCE(r.environment_id::text, ''), r.result_ref`

// run-kinds: all. The events name the runs, and the columns mean the same for each kind.
const outboxRunDetailsSQL = `SELECT ` + outboxRunDetailColumns + `
	FROM runs r WHERE r.id = ANY($1::uuid[])`

// The costs are joined only when they are asked for: planning the join costs the
// publish pass, which wants none, more than it costs the export. A run's costs
// are those its own project recorded for it.
//
// run-kinds: all. The events name the runs, and the columns mean the same for each kind.
const outboxRunCostDetailsSQL = `SELECT ` + outboxRunDetailColumns + `,
	       COALESCE(c.compute, 0), COALESCE(c.reported, 0)
	FROM runs r
	LEFT JOIN LATERAL (
		SELECT LEAST(SUM(b.compute_cost_microusd) FILTER (WHERE b.dispatch_mode <> $3), 9223372036854775807)::bigint AS compute,
		       LEAST(SUM(b.compute_cost_microusd) FILTER (WHERE b.dispatch_mode = $3), 9223372036854775807)::bigint AS reported
		FROM billing_cost_events b
		WHERE b.project_id = r.project_id AND b.run_id = r.id
	) c ON true
	WHERE r.id = ANY($1::uuid[])`

// ListOutboxRunDetails returns what the sinks need about each run, from the live
// table or the history table. A run that is gone, or an id that is not a uuid,
// has no entry. A result can be large, so it is read only for the runs named in
// withResult.
func (q *Queries) ListOutboxRunDetails(ctx context.Context, system SystemScope, runIDs, withResult []string, withCosts bool) (map[string]OutboxRunDetail, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxRunDetails")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox run details: %w", err)
	}
	runIDs = outboxRunIDs(runIDs)
	details := make(map[string]OutboxRunDetail, len(runIDs))
	if len(runIDs) == 0 {
		return details, nil
	}
	query, args := outboxRunDetailsSQL, []any{runIDs, outboxRunIDs(withResult)}
	if withCosts {
		query, args = outboxRunCostDetailsSQL, append(args, domain.CostExecutionModeReported)
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list outbox run details: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id     string
			d      OutboxRunDetail
			result []byte
			tags   []byte
		)
		dest := []any{&id, &d.ProjectID, &d.TriggeredBy, &d.JobVersionID, &d.CreatedAt, &result, &d.Error, &tags, &d.EnvironmentID, &d.ResultRef}
		if withCosts {
			dest = append(dest, &d.ComputeCostMicroUSD, &d.ReportedCostMicroUSD)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scan outbox run detail: %w", err)
		}
		d.Result = result
		d.Tags = tags
		details[id] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list outbox run details: %w", err)
	}
	return details, nil
}

// OutboxStepRun is what the event of a pipeline step run does not carry: the
// project and environment of its pipeline run, and what the step failed with.
type OutboxStepRun struct {
	ProjectID string
	// EnvironmentID is empty for a run of the whole project.
	EnvironmentID string
	Error         string
}

// ListOutboxStepRuns returns what is stored about each pipeline step run.
// A step run that is gone, or an id that is not a uuid, has no entry.
func (q *Queries) ListOutboxStepRuns(ctx context.Context, system SystemScope, stepRunIDs []string) (map[string]OutboxStepRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxStepRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox step runs: %w", err)
	}
	stepRunIDs = outboxRunIDs(stepRunIDs)
	steps := make(map[string]OutboxStepRun, len(stepRunIDs))
	if len(stepRunIDs) == 0 {
		return steps, nil
	}
	const query = `
		SELECT s.id::text, w.project_id::text, COALESCE(w.environment_id::text, ''), COALESCE(s.error, '')
		FROM pipeline_step_runs s
		JOIN runs w ON w.id = s.pipeline_run_id AND w.kind = 'pipeline'
		WHERE s.id = ANY($1::uuid[])`
	rows, err := q.db.Query(ctx, query, stepRunIDs)
	if err != nil {
		return nil, fmt.Errorf("list outbox step runs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id string
			e  OutboxStepRun
		)
		if err := rows.Scan(&id, &e.ProjectID, &e.EnvironmentID, &e.Error); err != nil {
			return nil, fmt.Errorf("scan outbox step run: %w", err)
		}
		steps[id] = e
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list outbox step runs: %w", err)
	}
	return steps, nil
}

// OutboxRunEvent is one timeline row as the analytics export takes it. The row's
// data is not read, and its message only for an error, which analytics groups
// failures by.
type OutboxRunEvent struct {
	ID        string
	RunID     string
	Type      string
	Level     string
	Message   string
	CreatedAt time.Time
}

// ListOutboxRunEvents returns up to limit timeline rows of the runs, ordered by
// run, time and id, starting after the row after. The zero after starts at the
// beginning. The caller passes only run ids it has checked against their project.
func (q *Queries) ListOutboxRunEvents(ctx context.Context, system SystemScope, runIDs []string, after OutboxRunEvent, limit int) ([]OutboxRunEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOutboxRunEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	runIDs = outboxRunIDs(runIDs)
	if len(runIDs) == 0 {
		return nil, nil
	}
	if after.RunID == "" {
		after.RunID, after.ID = uuid.Nil.String(), uuid.Nil.String()
	}
	const query = `
		SELECT ` + outboxRunEventColumns + `
		FROM run_events
		WHERE run_id = ANY($1::uuid[]) AND (run_id, created_at, id) > ($2::uuid, $3::timestamptz, $4::uuid)
		ORDER BY run_id, created_at, id
		LIMIT $5`
	rows, err := q.db.Query(ctx, query, runIDs, after.RunID, after.CreatedAt, after.ID, limit)
	if err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[OutboxRunEvent])
	if err != nil {
		return nil, fmt.Errorf("list outbox run events: %w", err)
	}
	return events, nil
}

const outboxPartitionPrefix = "event_outbox_p"

// outboxDay returns the start of the UTC day that t is in.
func outboxDay(t time.Time) time.Time {
	return t.UTC().Truncate(24 * time.Hour) //nolint:mnd // A day.
}

// EnsureOutboxPartitions creates the day partitions from the day of from through
// days more. A day whose rows already sit in the default partition is skipped:
// PostgreSQL cannot attach a partition over them.
func (q *Queries) EnsureOutboxPartitions(ctx context.Context, system SystemScope, from time.Time, days int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EnsureOutboxPartitions")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create outbox partitions: %w", err)
	}
	return q.ensureDayPartitions(ctx, outboxDays, from, days)
}

// dayPartitions names a table partitioned by UTC day of a uuidv7 key: the prefix of its day partitions, the query
// that says whether its default partition holds a row of a key range, the function that adds a day, and a name for
// errors.
type dayPartitions struct {
	prefix, defaultHasRows, addDay, what string
}

var outboxDays = dayPartitions{
	prefix:         outboxPartitionPrefix,
	defaultHasRows: `SELECT EXISTS (SELECT 1 FROM event_outbox_default WHERE id >= $1 AND id < $2)`,
	addDay:         `SELECT event_outbox_add_partition($1::date, $2::uuid, $3::uuid)`,
	what:           "outbox",
}

// ensureDayPartitions creates the day partitions of t from the day of from through days more. A day whose rows
// already sit in the default partition is skipped: PostgreSQL cannot attach a partition over them.
//
// CREATE TABLE ... PARTITION OF takes an ACCESS EXCLUSIVE lock on the parent, and every write to the table queues
// behind a lock that is waited for. The create waits at most partitionCreateLockWait, so writes stall no longer
// than that behind it; a day whose lock is not had in time is left for the next pass, which runs well before the
// day is needed.
func (q *Queries) ensureDayPartitions(ctx context.Context, t dayPartitions, from time.Time, days int) error {
	for i := range days + 1 {
		day := outboxDay(from).AddDate(0, 0, i)
		name := t.prefix + day.Format("20060102")
		exists, err := q.PartitionExists(ctx, name)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		lower := domain.RetentionCutoffID(day).String()
		upper := domain.RetentionCutoffID(day.AddDate(0, 0, 1)).String()

		var blocked bool
		if err := q.db.QueryRow(ctx, t.defaultHasRows, lower, upper).Scan(&blocked); err != nil {
			return fmt.Errorf("check default %s partition: %w", t.what, err)
		}
		if blocked {
			continue
		}
		if err := q.addDayPartition(ctx, t, day, lower, upper); err != nil {
			return fmt.Errorf("create %s partition %s: %w", t.what, name, err)
		}
	}
	return nil
}

// addDayPartition creates one day partition of t, waiting at most partitionCreateLockWait for the lock of the
// parent. A lock not had in time is not an error: the day is left for the next pass.
func (q *Queries) addDayPartition(ctx context.Context, t dayPartitions, day time.Time, lower, upper string) error {
	err := q.withTx(ctx, func(tx *Queries) error {
		if _, err := tx.db.Exec(ctx, "SET LOCAL lock_timeout = '"+partitionCreateLockWait+"'"); err != nil {
			return fmt.Errorf("set lock timeout: %w", err)
		}
		_, err := tx.db.Exec(ctx, t.addDay, day.Format(time.DateOnly), lower, upper)
		return err
	})
	if isLockTimeout(err) {
		return nil
	}
	return err
}

// partitionCreateLockWait is the longest a partition create waits for the lock of its parent; writes to the parent
// wait behind it that long.
const partitionCreateLockWait = "1s"

// outboxKeeps matches a row that must not be removed yet: one still to publish or
// export, one a sink is owed, or one given up on after the cutoff. The caller has
// removed the notes of the sinks given up on before it.
const outboxKeeps = `(published_at IS NULL AND failed_at IS NULL)
	OR (` + outboxAwaitsExport + `)
	OR failed_at >= $1
	OR id IN (SELECT event_id FROM event_sink_owed)`

// outboxPruneBatch bounds one delete from the default partition, which holds every
// event of a day whose partition could not be made.
const outboxPruneBatch = 5000

// PruneOutbox removes the day partitions that ended before doneBefore and hold
// no row that must be kept, and clears the same rows out of the default
// partition. Events given up on are kept until failedBefore passes them. It
// returns the number of partitions dropped.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One partition at a time under its lock: check, then drop.
func (q *Queries) PruneOutbox(ctx context.Context, system SystemScope, doneBefore, failedBefore time.Time) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PruneOutbox")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("prune outbox: %w", err)
	}
	if err := q.asPlatform(ctx, func(tx *Queries) error {
		_, err := tx.db.Exec(ctx, `DELETE FROM event_sink_owed WHERE failed_at < $1`, failedBefore)
		return err
	}); err != nil {
		return 0, fmt.Errorf("prune given up sinks: %w", err)
	}
	names, err := q.listOutboxPartitions(ctx)
	if err != nil {
		return 0, err
	}
	dropped := 0
	for _, name := range names {
		day, err := time.Parse("20060102", strings.TrimPrefix(name, outboxPartitionPrefix))
		if err != nil || day.AddDate(0, 0, 1).After(doneBefore) {
			continue
		}
		table := pgx.Identifier{name}.Sanitize()
		err = q.asPlatform(ctx, func(tx *Queries) error {
			if _, err := tx.db.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
				return fmt.Errorf("lock outbox partition: %w", err)
			}
			var keep bool
			if err := tx.db.QueryRow(ctx,
				"SELECT EXISTS (SELECT 1 FROM "+table+" WHERE "+outboxKeeps+")", failedBefore,
			).Scan(&keep); err != nil {
				return fmt.Errorf("check outbox partition: %w", err)
			}
			if keep {
				return nil
			}
			if _, err := tx.db.Exec(ctx, `SELECT outbox_drop_partition($1)`, name); err != nil {
				return fmt.Errorf("drop outbox partition: %w", err)
			}
			dropped++
			return nil
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			return dropped, fmt.Errorf("prune outbox partition %s: %w", name, err)
		}
	}

	if err := q.pruneDefaultOutbox(ctx, doneBefore, failedBefore, outboxPruneBatch); err != nil {
		return dropped, err
	}
	return dropped, nil
}

// pruneDefaultOutbox deletes the rows of the default partition that may go, at most
// batch in a transaction. The delete tests the row itself again, so one that an
// operator sends again while the statement waits for it stays.
func (q *Queries) pruneDefaultOutbox(ctx context.Context, doneBefore, failedBefore time.Time, batch int) error {
	const done = `created_at < $2 AND NOT COALESCE(` + outboxKeeps + `, FALSE)`
	for {
		var deleted int64
		if err := q.asPlatform(ctx, func(tx *Queries) error {
			tag, err := tx.db.Exec(ctx, `
				DELETE FROM event_outbox_default
				WHERE `+done+` AND id = ANY(ARRAY(
					SELECT id FROM event_outbox_default WHERE `+done+` LIMIT $3))`,
				failedBefore, doneBefore, batch)
			deleted = tag.RowsAffected()
			return err
		}); err != nil {
			return fmt.Errorf("prune default outbox partition: %w", err)
		}
		if deleted < int64(batch) {
			return nil
		}
	}
}

// asPlatform runs fn in a transaction that sees every project's rows. The prune
// must not depend on the scope of its session: row level security would hide the
// notes of what sinks are owed, and their events would be deleted.
func (q *Queries) asPlatform(ctx context.Context, fn func(tx *Queries) error) error {
	return q.withTx(ctx, func(tx *Queries) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		return fn(tx)
	})
}

func (q *Queries) listOutboxPartitions(ctx context.Context) ([]string, error) {
	rows, err := q.db.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'event_outbox'::regclass AND c.relname LIKE 'event\_outbox\_p%'
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("list outbox partitions: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list outbox partitions: %w", err)
	}
	return names, nil
}
