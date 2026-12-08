package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// A batch of moves is one statement on the core every set move shares (moveRunsSQL), so it costs
// one round trip and one commit however many runs it holds. Each row is fenced on its own: a row
// whose run left the state or claim its mover saw is left out of the statement and answered alone.

// RunMove is one compare-and-set move of a batch.
type RunMove struct {
	RunID string
	From  domain.RunStateName
	To    domain.RunStateName
	// Fields is what the move writes besides the state, under the names UpdateRunStatus takes.
	// A batch writes the ones in runMoveFields only.
	Fields map[string]any
	// Claim is the claim generation the mover holds on the run, or 0 for a mover that holds none.
	Claim int64
	// Silence, when set, makes the move act on the silence of the run's holder.
	Silence *RunSilence
	// Deliveries are the webhook delivery rows that commit with the move.
	Deliveries []RunDelivery
	// ClosedCircuit is the endpoint key whose circuit the move closes, or empty.
	ClosedCircuit string
	// DeadLetterLimits, on a move into dead_letter, hides the oldest dead letters past the limits
	// in the transaction of the move. A batch trims to the first limits one of its moves carries.
	DeadLetterLimits DLQLimits
}

// RunSilence is the last heartbeat a mover saw before it decided the holder was gone. The move
// is refused once a newer one has arrived, so a holder that was only slow keeps its claim.
type RunSilence struct {
	LastBeat *time.Time
}

// RunDelivery is a webhook delivery of a run's move.
type RunDelivery struct {
	Delivery domain.WebhookDelivery
	// EventType is set on the job's own webhook delivery. A subscription delivery carries its
	// type in the payload.
	EventType string
}

// RunClaim returns the claim generation ctx holds on the run, or 0.
func RunClaim(ctx context.Context, runID string) int64 {
	generation, _ := runClaimGeneration(ctx, runID)
	return generation
}

// runMoveFields maps a field a batch can write to its bit in the row's mask. A zero bit is a
// field that needs none: the failure reason is written by every move, and the heartbeat belongs
// to the attempt.
var runMoveFields = map[string]int32{
	"attempt":         1,
	"result":          2,
	"error":           4,
	"started_at":      8,
	"finished_at":     16,
	"next_retry_at":   32,
	"execution_trace": 64,
	"failure_reason":  0,
	"heartbeat_at":    0,
}

// MoveRuns applies a batch of moves and returns one result per move, in order: nil for a move
// that happened now or had already happened under the mover's claim, ErrRunConflict for a run
// that left the state, claim or silence the mover saw, ErrRunNotFound for a run that does not
// exist, and a validation error for a move that is not allowed. The side rows of a move exist
// exactly when its result is nil.
//
// The second return is a failure of the batch itself. Some of its moves may have committed, and
// applying the batch again is safe.
func (q *Queries) MoveRuns(ctx context.Context, moves []RunMove) ([]error, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MoveRuns")
	defer span.End()
	span.SetAttributes(attribute.Int("moves", len(moves)))

	results := make([]error, len(moves))
	rows := make([]runMoveRow, 0, len(moves))
	for i := range moves {
		row, err := encodeRunMove(&moves[i])
		if err != nil {
			results[i] = err
			continue
		}
		row.index = i
		rows = append(rows, row)
	}

	// One statement updates a run once, so a second move of the same run waits for the next one
	// and is judged against what the first left.
	for len(rows) > 0 {
		seen := make(map[string]bool, len(rows))
		var round, later []runMoveRow
		for _, row := range rows {
			if id := row.move.RunID; seen[id] {
				later = append(later, row)
			} else {
				seen[id] = true
				round = append(round, row)
			}
		}
		if err := q.moveRunRound(ctx, round, results); err != nil {
			span.RecordError(err)
			return nil, err
		}
		rows = later
	}
	return results, nil
}

type runMoveRow struct {
	index         int
	move          *RunMove
	mask          int32
	attempt       *int32
	result        []byte
	errorText     *string
	failureReason *string
	startedAt     *time.Time
	finishedAt    *time.Time
	nextRetryAt   *time.Time
	trace         []byte
}

// encodeRunMove checks a move before it joins a statement, so a bad one fails alone.
func encodeRunMove(move *RunMove) (runMoveRow, error) {
	row := runMoveRow{move: move}
	if err := uuid.Validate(move.RunID); err != nil {
		return row, fmt.Errorf("%w: %q", ErrRunNotFound, move.RunID)
	}
	if err := checkRunStatusMove(move.From, move.To, move.Fields); err != nil {
		return row, err
	}
	reason, _ := move.Fields["failure_reason"].(domain.FailureReason)
	row.failureReason = lo.EmptyableToPtr(string(reason))

	keys := lo.Keys(move.Fields)
	slices.Sort(keys)
	for _, key := range keys {
		bit, ok := runMoveFields[key]
		if !ok {
			return row, &domain.FieldError{Field: key}
		}
		row.mask |= bit
		if err := row.set(key, move.Fields[key]); err != nil {
			return row, err
		}
	}
	return row, nil
}

func (row *runMoveRow) set(key string, value any) error {
	var err error
	switch key {
	case "attempt":
		attempt, ok := value.(int)
		if !ok {
			return fmt.Errorf("move field %s: want int, got %T", key, value)
		}
		row.attempt = new(int32(attempt))
	case "result":
		switch typed := value.(type) {
		case nil:
		case json.RawMessage:
			row.result = nilIfEmptyBytes(typed)
		case []byte:
			row.result = nilIfEmptyBytes(typed)
		default:
			return fmt.Errorf("move field %s: want JSON, got %T", key, value)
		}
	case "error":
		text, ok := value.(string)
		if !ok {
			return fmt.Errorf("move field %s: want string, got %T", key, value)
		}
		row.errorText = lo.EmptyableToPtr(text)
	case "started_at":
		row.startedAt, err = runMoveTime(key, value)
	case "finished_at":
		row.finishedAt, err = runMoveTime(key, value)
	case "next_retry_at":
		row.nextRetryAt, err = runMoveTime(key, value)
	case "execution_trace":
		switch typed := value.(type) {
		case nil:
		case *domain.ExecutionTrace:
			if typed != nil {
				row.trace, err = json.Marshal(typed)
			}
		case domain.ExecutionTrace:
			row.trace, err = json.Marshal(typed)
		default:
			return fmt.Errorf("move field %s: want a trace, got %T", key, value)
		}
		if err != nil {
			return fmt.Errorf("marshal %s: %w", key, err)
		}
	}
	return err
}

func nilIfEmptyBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

func runMoveTime(key string, value any) (*time.Time, error) {
	switch typed := value.(type) {
	case nil:
		return nil, nil
	case time.Time:
		return &typed, nil
	case *time.Time:
		return typed, nil
	default:
		return nil, fmt.Errorf("move field %s: want a time, got %T", key, value)
	}
}

const (
	runBatchInput = `input AS (
	SELECT * FROM unnest(
		$1::int[], $2::uuid[], $3::text[], $4::text[], $5::bigint[], $6::boolean[], $7::timestamptz[],
		$8::int[], $9::int[], $10::jsonb[], $11::text[], $12::text[], $13::timestamptz[],
		$14::timestamptz[], $15::timestamptz[], $16::jsonb[], $17::boolean[], $18::boolean[],
		$19::boolean[], $20::boolean[], $21::text[]
	) AS i(ord, run_id, from_state, to_state, claim, check_silence, last_beat, mask, attempt, result,
	       error, failure_reason, started_at, finished_at, next_retry_at, execution_trace, to_final,
	       to_running, to_queued, releases, circuit)
)`

	runBatchCandidates = `SELECT r.id, i.* FROM runs r
	JOIN input i ON i.run_id = r.id
	WHERE r.state = i.from_state
	  AND (i.claim = 0 OR r.ready_generation = i.claim)
	ORDER BY r.id
	FOR UPDATE OF r`

	// A silent row moves only while its open attempt still holds the heartbeat the mover saw. The
	// attempt lock orders the move after a heartbeat in flight.
	runBatchSilence = `(NOT c.check_silence OR EXISTS (
		SELECT 1 FROM attempt_locks a WHERE a.run_id = c.id AND a.heartbeat_at IS NOT DISTINCT FROM c.last_beat))`

	// The SET list says for a row of values what runStatusSets says for one move.
	runBatchSet = `state = c.to_state,
	failure_reason = c.failure_reason,
	attempt = CASE WHEN c.mask & 1 <> 0 THEN c.attempt ELSE r.attempt END,
	result = CASE WHEN c.mask & 2 <> 0 THEN c.result ELSE r.result END,
	error = CASE WHEN c.mask & 4 <> 0 THEN c.error ELSE r.error END,
	started_at = CASE WHEN c.to_running THEN COALESCE(c.started_at, r.started_at, now())
	                  WHEN c.mask & 8 <> 0 THEN c.started_at ELSE r.started_at END,
	finished_at = CASE WHEN c.to_final THEN COALESCE(c.finished_at, r.finished_at, now())
	                   WHEN c.mask & 16 <> 0 THEN c.finished_at ELSE r.finished_at END,
	next_retry_at = CASE WHEN c.mask & 32 <> 0 THEN c.next_retry_at
	                     WHEN c.to_final THEN NULL ELSE r.next_retry_at END,
	execution_trace = CASE WHEN c.mask & 64 <> 0 THEN c.execution_trace ELSE r.execution_trace END,
	ready_generation = r.ready_generation + c.releases::int,
	queued_at = CASE WHEN c.to_queued THEN now() ELSE r.queued_at END`
)

// runDeliveryInsert inserts the deliveries in the arrays that start at parameter first, for the
// rows source joins them to. source names the run as m.
func runDeliveryInsert(first int, source string) string {
	p := func(n int) string { return fmt.Sprintf("$%d", first+n) }
	return `run_deliveries AS (
	INSERT INTO webhook_deliveries (
		id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
		next_retry_at, subscription_id, webhook_secret, payload, payload_size_bytes, event_type, project_id)
	SELECT d.id, m.id, d.job_id, d.url, d.retry_policy, d.status, 0, d.max_attempts,
	       COALESCE(d.next_retry_at, now()), d.subscription_id, d.secret, d.payload,
	       COALESCE(octet_length(d.payload::text), 0), d.event_type, m.project_id
	FROM unnest(` + p(0) + `::int[], ` + p(1) + `::uuid[], ` + p(2) + `::uuid[], ` + p(3) + `::text[], ` +
		p(4) + `::text[], ` + p(5) + `::text[], ` + p(6) + `::int[], ` + p(7) + `::timestamptz[], ` +
		p(8) + `::uuid[], ` + p(9) + `::text[], ` + p(10) + `::jsonb[], ` + p(11) + `::text[]
	) AS d(ord, id, job_id, url, retry_policy, status, max_attempts, next_retry_at, subscription_id,
	       secret, payload, event_type)
	` + source + `
)`
}

// The circuit rows are written in key order so that concurrent batches cannot deadlock on them.
func runCircuitClose(source string) string {
	return `run_circuits AS (
	INSERT INTO endpoint_circuit_state (endpoint_url, state, consecutive_failures, opened_at, half_open_until)
	SELECT DISTINCT i.circuit, 'closed', 0, NULL::timestamptz, NULL::timestamptz
	` + source + `
	ORDER BY 1
	ON CONFLICT (endpoint_url) DO UPDATE SET
		state = 'closed', consecutive_failures = 0, opened_at = NULL, half_open_until = NULL, updated_at = NOW()
)`
}

var runBatchStatement = fencedMoveRunsSQL(
	runBatchCandidates,
	runBatchSilence,
	runBatchSet,
	",\n"+runDeliveryInsert(22, "JOIN candidates c ON c.ord = d.ord\n\tJOIN moved m ON m.id = c.id")+
		",\n"+runCircuitClose("FROM candidates i JOIN moved m ON m.id = i.id WHERE i.circuit <> ''")+
		"\nSELECT c.ord FROM candidates c JOIN moved m ON m.id = c.id",
	runBatchInput,
)

// runRepeatStatement writes the side rows of moves that had already happened. A delivery that is
// there, from the first report of the move or from the outbox relay, is not written again.
var runRepeatStatement = "WITH input AS (\n\tSELECT * FROM unnest($1::int[], $2::uuid[], $3::text[]) AS i(ord, run_id, circuit)\n),\n" +
	runDeliveryInsert(4, `JOIN input i ON i.ord = d.ord
	JOIN runs m ON m.id = i.run_id
	WHERE NOT EXISTS (
		SELECT 1 FROM webhook_deliveries w
		WHERE w.run_id = m.id AND w.subscription_id IS NOT DISTINCT FROM d.subscription_id
		  AND COALESCE(w.event_type, w.payload->>'type') = COALESCE(d.event_type, d.payload->>'type'))`) +
	",\n" + runCircuitClose("FROM input i WHERE i.circuit <> ''") +
	"\nSELECT 1"

// runDeliveryArrays are the arguments of runDeliveryInsert.
type runDeliveryArrays struct {
	ords          []int32
	ids           []string
	jobs          []*string
	urls          []string
	retryPolicies []*string
	statuses      []string
	maxAttempts   []int32
	nextRetries   []*time.Time
	subscriptions []*string
	secrets       []*string
	payloads      [][]byte
	eventTypes    []*string
}

func (a *runDeliveryArrays) add(ord int32, deliveries []RunDelivery) {
	for i := range deliveries {
		d := &deliveries[i].Delivery
		id := d.ID
		if id == "" {
			id = uuid.Must(uuid.NewV7()).String()
		}
		a.ords = append(a.ords, ord)
		a.ids = append(a.ids, id)
		a.jobs = append(a.jobs, lo.EmptyableToPtr(d.JobID))
		a.urls = append(a.urls, d.WebhookURL)
		a.retryPolicies = append(a.retryPolicies, lo.EmptyableToPtr(d.RetryPolicy))
		a.statuses = append(a.statuses, d.Status)
		a.maxAttempts = append(a.maxAttempts, int32(d.MaxAttempts))
		a.nextRetries = append(a.nextRetries, d.NextRetryAt)
		a.subscriptions = append(a.subscriptions, lo.EmptyableToPtr(d.SubscriptionID))
		a.secrets = append(a.secrets, lo.EmptyableToPtr(d.WebhookSecret))
		a.payloads = append(a.payloads, nilIfEmptyBytes(d.Payload))
		a.eventTypes = append(a.eventTypes, lo.EmptyableToPtr(deliveries[i].EventType))
	}
}

func (a *runDeliveryArrays) args() []any {
	return []any{
		a.ords, a.ids, a.jobs, a.urls, a.retryPolicies, a.statuses, a.maxAttempts, a.nextRetries,
		a.subscriptions, a.secrets, a.payloads, a.eventTypes,
	}
}

// moveRunRound moves rows that each name another run, and sets the result of the refused ones.
func (q *Queries) moveRunRound(ctx context.Context, rows []runMoveRow, results []error) error {
	n := len(rows)
	var (
		ords                       = make([]int32, n)
		ids, froms, tos, circuits  = make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		claims                     = make([]int64, n)
		silences                   = make([]bool, n)
		finals, runnings, queueds  = make([]bool, n), make([]bool, n), make([]bool, n)
		releases                   = make([]bool, n)
		lastBeats, startedAts      = make([]*time.Time, n), make([]*time.Time, n)
		finishedAts, nextRetryAts  = make([]*time.Time, n), make([]*time.Time, n)
		masks                      = make([]int32, n)
		attempts                   = make([]*int32, n)
		resultValues, traces       = make([][]byte, n), make([][]byte, n)
		errorTexts, failureReasons = make([]*string, n), make([]*string, n)
		deliveries                 runDeliveryArrays
	)
	for i := range rows {
		row, move := &rows[i], rows[i].move
		ords[i] = int32(i)
		ids[i], froms[i], tos[i], circuits[i] = move.RunID, string(move.From), string(move.To), move.ClosedCircuit
		claims[i] = move.Claim
		if move.Silence != nil {
			silences[i], lastBeats[i] = true, move.Silence.LastBeat
		}
		finals[i], runnings[i] = move.To.IsFinal(), move.To == domain.RunStateRunning
		queueds[i], releases[i] = move.To == domain.RunStateQueued, releasesRunClaim(move.To)
		masks[i], attempts[i] = row.mask, row.attempt
		resultValues[i], traces[i] = row.result, row.trace
		errorTexts[i], failureReasons[i] = row.errorText, row.failureReason
		startedAts[i], finishedAts[i], nextRetryAts[i] = row.startedAt, row.finishedAt, row.nextRetryAt
		deliveries.add(ords[i], move.Deliveries)
	}

	args := append([]any{
		ords, ids, froms, tos, claims, silences, lastBeats, masks, attempts, resultValues, errorTexts,
		failureReasons, startedAts, finishedAts, nextRetryAts, traces, finals, runnings, queueds,
		releases, circuits,
	}, deliveries.args()...)
	moved := make([]bool, n)
	var count int
	if letters, limits := deadLetterEntrants(rows); len(letters) > 0 {
		var err error
		if count, err = q.moveRunsAndTrim(ctx, args, letters, limits, moved); err != nil {
			return err
		}
	} else {
		cursor, err := q.db.Query(ctx, runBatchStatement, args...)
		if err != nil {
			return fmt.Errorf("move runs: %w", err)
		}
		if count, err = readMovedRows(cursor, moved); err != nil {
			return err
		}
	}
	if count == n {
		return nil
	}

	refused := make([]runMoveRow, 0, n-count)
	for i := range rows {
		if !moved[i] {
			refused = append(refused, rows[i])
		}
	}
	return q.answerRefusedMoves(ctx, refused, results)
}

// readMovedRows marks the rows the batch statement returns and closes cursor.
func readMovedRows(cursor pgx.Rows, moved []bool) (int, error) {
	defer cursor.Close()
	count := 0
	for cursor.Next() {
		var ord int
		if err := cursor.Scan(&ord); err != nil {
			return 0, fmt.Errorf("move runs: scan: %w", err)
		}
		moved[ord] = true
		count++
	}
	if err := cursor.Err(); err != nil {
		return 0, fmt.Errorf("move runs: %w", err)
	}
	return count, nil
}

type runPosition struct {
	state      domain.RunStateName
	attempt    int
	generation int64
}

// answerRefusedMoves tells a repeat of a move that happened from a move that lost its run.
func (q *Queries) answerRefusedMoves(ctx context.Context, refused []runMoveRow, results []error) error {
	ids := lo.Map(refused, func(row runMoveRow, _ int) string { return row.move.RunID })
	cursor, err := q.db.Query(ctx,
		`SELECT id, state, attempt, ready_generation FROM runs WHERE id = ANY($1::uuid[])`, ids)
	if err != nil {
		return fmt.Errorf("move runs: read refused: %w", err)
	}
	defer cursor.Close()
	current := make(map[string]runPosition, len(refused))
	for cursor.Next() {
		var id string
		var at runPosition
		if err := cursor.Scan(&id, &at.state, &at.attempt, &at.generation); err != nil {
			return fmt.Errorf("move runs: scan refused: %w", err)
		}
		current[id] = at
	}
	if err := cursor.Err(); err != nil {
		return fmt.Errorf("move runs: read refused: %w", err)
	}

	var (
		ords               []int32
		repeated, circuits []string
		deliveries         runDeliveryArrays
	)
	for _, row := range refused {
		move := row.move
		at, found := current[uuid.MustParse(move.RunID).String()]
		switch {
		case !found:
			results[row.index] = fmt.Errorf("%w: %s", ErrRunNotFound, move.RunID)
		case !runAlreadyMoved(move.Claim, at.state, move.To, move.Fields, at.attempt, at.generation):
			results[row.index] = fmt.Errorf("%w: id %s from %s", ErrRunConflict, move.RunID, move.From)
		case len(move.Deliveries) > 0 || move.ClosedCircuit != "":
			ord := int32(len(ords))
			ords = append(ords, ord)
			repeated = append(repeated, move.RunID)
			circuits = append(circuits, move.ClosedCircuit)
			deliveries.add(ord, move.Deliveries)
		}
	}
	if len(ords) == 0 {
		return nil
	}
	if _, err := q.db.Exec(ctx, runRepeatStatement, append([]any{ords, repeated, circuits}, deliveries.args()...)...); err != nil {
		return fmt.Errorf("move runs: write rows of repeated moves: %w", err)
	}
	return nil
}
