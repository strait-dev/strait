package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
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
	// Charge, when set, is told what a move that ended the run left to be done about its cost.
	// The cost itself needs no asking (runChargeEffect).
	Charge *RunCharge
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
// field that needs none: the failure reason is written by every move, a declared error by every
// move that writes the error it belongs to, and the heartbeat belongs to the attempt.
var runMoveFields = map[string]int32{
	fieldAttempt:       1,
	fieldResult:        2,
	fieldError:         4,
	fieldStartedAt:     8,
	fieldFinishedAt:    16,
	fieldNextRetryAt:   32,
	fieldDispatchTrace: 64,
	fieldRetryingSince: 128,
	fieldResultRef:     256,
	fieldDeclaredError: 0,
	fieldFailureReason: 0,
	"heartbeat_at":     0,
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
		for i := range rows {
			if id := rows[i].move.RunID; seen[id] {
				later = append(later, rows[i])
			} else {
				seen[id] = true
				round = append(round, rows[i])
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
	index   int
	move    *RunMove
	mask    int32
	attempt *int32
	// result is the result, or with the bit of fieldResultRef the reference to it.
	result        []byte
	errorText     *string
	failureReason *string
	startedAt     *time.Time
	finishedAt    *time.Time
	nextRetryIn   *float64
	trace         []byte
	retryingSince *time.Time
	declaredError []byte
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
	reason, _ := move.Fields[fieldFailureReason].(domain.FailureReason)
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
	case fieldAttempt:
		return row.setAttempt(key, value)
	case fieldResult:
		return row.setResult(key, value)
	case fieldResultRef:
		return row.setResultRef(key, value)
	case fieldError:
		return row.setError(key, value)
	case fieldStartedAt:
		row.startedAt, err = runMoveTime(key, value)
	case fieldFinishedAt:
		row.finishedAt, err = runMoveTime(key, value)
	case fieldNextRetryAt:
		var due *time.Time
		if due, err = runMoveTime(key, value); due != nil {
			row.nextRetryIn = new(dueIn(*due).Seconds())
		}
	case fieldDispatchTrace:
		return row.setTrace(key, value)
	case fieldRetryingSince:
		row.retryingSince, err = runMoveTime(key, value)
	case fieldDeclaredError:
		return row.setDeclaredError(key, value)
	}
	return err
}

func (row *runMoveRow) setError(key string, value any) error {
	text, ok := value.(string)
	if !ok {
		return fmt.Errorf("move field %s: want string, got %T", key, value)
	}
	row.errorText = lo.EmptyableToPtr(text)
	return nil
}

func (row *runMoveRow) setAttempt(key string, value any) error {
	attempt, ok := value.(int)
	if !ok {
		return fmt.Errorf("move field %s: want int, got %T", key, value)
	}
	row.attempt = new(int32(attempt)) //nolint:gosec // An attempt number is within the run's attempt budget.
	return nil
}

func (row *runMoveRow) setDeclaredError(key string, value any) error {
	declared, ok := value.(*domain.DeclaredError)
	if !ok && value != nil {
		return fmt.Errorf("move field %s: want a declared error, got %T", key, value)
	}
	if declared == nil {
		return nil
	}
	encoded, err := json.Marshal(declared)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", key, err)
	}
	row.declaredError = encoded
	return nil
}

// setResultRef puts the reference where the result goes: a run has one of the two, and the mask
// says which, so a batch without a reference carries nothing more.
func (row *runMoveRow) setResultRef(key string, value any) error {
	ref, ok := value.(*domain.ValueRef)
	if !ok || ref == nil || row.mask&runMoveFields[fieldResult] != 0 {
		return fmt.Errorf("move field %s: want a reference and no result, got %T", key, value)
	}
	encoded, err := json.Marshal(ref)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", key, err)
	}
	row.result = encoded
	return nil
}

func (row *runMoveRow) setResult(key string, value any) error {
	switch typed := value.(type) {
	case nil:
	case json.RawMessage:
		row.result = nilIfEmptyBytes(typed)
	case []byte:
		row.result = nilIfEmptyBytes(typed)
	default:
		return fmt.Errorf("move field %s: want JSON, got %T", key, value)
	}
	// The statement embeds the value in its own JSON, so a bad one is refused here, alone.
	if row.result != nil && !json.Valid(row.result) {
		return fmt.Errorf("move field %s: not valid JSON", key)
	}
	return nil
}

func (row *runMoveRow) setTrace(key string, value any) error {
	var err error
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
	return nil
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
		return nil, nil //nolint:nilnil // A nil time clears the column.
	case time.Time:
		return &typed, nil
	case *time.Time:
		return typed, nil
	default:
		return nil, fmt.Errorf("move field %s: want a time, got %T", key, value)
	}
}

const (
	// The moves arrive as one JSON array, so that a statement carries two parameters whatever it
	// holds: encoding a parameter per column cost more than the statement did. A column a move
	// leaves out is NULL.
	//
	// Every ord is in the range the WHERE names, which is there for the planner alone. It takes a
	// JSON array for 100 rows whatever it holds, and for 100 runs it reads all of a small table
	// instead of looking each run up. Postgres keeps the plan of a prepared statement until the
	// table is analyzed again, so a plan made on a new database went on reading every run while the
	// table grew. A range over an unknown column is taken for one row.
	runBatchInput = `input AS (
	SELECT * FROM jsonb_to_recordset($1::jsonb) AS i(
		ord int, run_id uuid, from_state text, to_state text, claim bigint, check_silence boolean,
		last_beat timestamptz, mask int, attempt int, result jsonb, error text, failure_reason text,
		started_at timestamptz, finished_at timestamptz, next_retry_in double precision, dispatch_trace jsonb,
		retrying_since timestamptz, declared_error jsonb,
		to_final boolean, to_running boolean, to_queued boolean, releases boolean, circuit text)
	WHERE i.ord BETWEEN 0 AND 2147483647
)`

	// state-ok: each input row names its run by id.
	//
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
	result_ref = CASE WHEN c.mask & 256 <> 0 THEN c.result ELSE r.result_ref END,
	error = CASE WHEN c.mask & 4 <> 0 THEN c.error ELSE r.error END,
	started_at = CASE WHEN c.to_running THEN COALESCE(c.started_at, r.started_at, now())
	                  WHEN c.mask & 8 <> 0 THEN c.started_at ELSE r.started_at END,
	finished_at = CASE WHEN c.to_final THEN COALESCE(c.finished_at, r.finished_at, now())
	                   WHEN c.mask & 16 <> 0 THEN c.finished_at ELSE r.finished_at END,
	next_retry_at = CASE WHEN c.mask & 32 <> 0 THEN now() + make_interval(secs => c.next_retry_in)
	                     WHEN c.to_final THEN NULL ELSE r.next_retry_at END,
	dispatch_trace = CASE WHEN c.mask & 64 <> 0 THEN c.dispatch_trace ELSE r.dispatch_trace END,
	retrying_since = CASE WHEN c.mask & 128 <> 0 THEN c.retrying_since ELSE r.retrying_since END,
	declared_error = CASE WHEN c.mask & 4 <> 0 THEN c.declared_error ELSE r.declared_error END,
	ready_generation = r.ready_generation + c.releases::int,
	queued_at = CASE WHEN c.to_queued THEN now() ELSE r.queued_at END`
)

// runDeliveryInsert inserts the deliveries in the JSON array of parameter number, for the rows
// source joins them to. source names the run as m.
func runDeliveryInsert(number int, source string) string {
	return `run_deliveries AS (
	INSERT INTO webhook_deliveries (
		id, run_id, job_id, webhook_url, webhook_retry_policy, status, attempts, max_attempts,
		next_retry_at, subscription_id, webhook_secret, payload, payload_size_bytes, event_type, project_id, environment_id)
	SELECT d.id, m.id, d.job_id, d.url, d.retry_policy, d.status, 0, d.max_attempts,
	       COALESCE(d.next_retry_at, now()), d.subscription_id, d.secret, d.payload,
	       COALESCE(octet_length(d.payload::text), 0), d.event_type, m.project_id, m.environment_id
	FROM jsonb_to_recordset($` + strconv.Itoa(number) + `::jsonb) AS d(
		ord int, id uuid, job_id uuid, url text, retry_policy text, status text, max_attempts int,
		next_retry_at timestamptz, subscription_id uuid, secret text, payload jsonb, event_type text)
	` + source + `
)`
}

// A success closes its endpoint's circuit, and only a circuit that is not already closed has
// anything to close: a missing row reads as closed everywhere, and rewriting a closed row on every
// success made all the finishes of one endpoint queue on its single row. The rows to close are
// locked in key order, so that concurrent batches cannot deadlock on them.
func runCircuitClose(source string) string {
	return `run_circuits AS (
	UPDATE endpoint_circuit_state c
	SET state = 'closed', consecutive_failures = 0, opened_at = NULL, half_open_until = NULL, updated_at = NOW()
	WHERE c.endpoint_url IN (
		SELECT e.endpoint_url FROM endpoint_circuit_state e
		WHERE e.endpoint_url IN (SELECT i.circuit ` + source + `)
		  AND (e.state <> 'closed' OR e.consecutive_failures <> 0 OR e.opened_at IS NOT NULL OR e.half_open_until IS NOT NULL)
		ORDER BY e.endpoint_url
		FOR UPDATE
	)
)`
}

// The side effects of a batch of moves are as many tables as the moves can touch, and each one
// the statement names costs it the setup of that table and the statement triggers on it, whether
// or not a row is written. A batch says which effects it can have: a delivery, a closed circuit,
// a run that ends, which is charged, a move into running, and a move without a fence, which can
// meet a claim it does not know (runLateClaimEffect). The statement of its shape names only those,
// so a batch of finishes, each under its claim, does not look for late claims.
const (
	runBatchDeliveries = 1 << iota
	runBatchCircuits
	runBatchEndings
	runBatchIntoRunning
	runBatchUnfenced
	runBatchShapes // How many shapes the bits above make.
)

var runBatchStatements = func() (statements [runBatchShapes]string) {
	for shape := range statements {
		var effects strings.Builder
		if shape&runBatchDeliveries != 0 {
			effects.WriteString(",\n" + runDeliveryInsert(2, "JOIN candidates c ON c.ord = d.ord\n\tJOIN moved m ON m.id = c.id"))
		}
		owed := "false"
		if shape&runBatchEndings != 0 {
			effects.WriteString(",\n" + runChargeEffect("moved m JOIN candidates c ON c.id = m.id"))
			owed = "EXISTS (SELECT 1 FROM run_owed o WHERE o.run_id = m.id)"
		}
		if shape&runBatchCircuits != 0 {
			effects.WriteString(",\n" + runCircuitClose("FROM candidates i JOIN moved m ON m.id = i.id WHERE i.circuit <> ''"))
		}
		if shape&runBatchUnfenced != 0 {
			effects.WriteString(runLateClaimEffect)
		}
		statements[shape] = buildMoveRunsSQLWith(
			runMoveEffects(RunNoLease, shape&runBatchIntoRunning != 0), true,
			runBatchCandidates, runBatchSilence, runBatchSet,
			"", effects.String()+"\nSELECT c.ord, "+owed+" FROM candidates c JOIN moved m ON m.id = c.id",
			runBatchInput)
	}
	return statements
}()

// runBatchShape is the statement a batch needs: which of its effects some move of it can have.
func runBatchShape(rows []runMoveRow, deliveries runDeliveryRows) int {
	shape := 0
	if len(deliveries) > 0 {
		shape |= runBatchDeliveries
	}
	for i := range rows {
		move := rows[i].move
		if move.ClosedCircuit != "" {
			shape |= runBatchCircuits
		}
		if move.To.IsFinal() {
			shape |= runBatchEndings
		}
		if move.To == domain.RunStateRunning {
			shape |= runBatchIntoRunning
		} else if !runMoveIsFenced(move.Claim, move.Silence != nil) {
			shape |= runBatchUnfenced
		}
	}
	return shape
}

// runRepeatStatement writes the side rows of moves that had already happened. A delivery that is
// there, from the first report of the move or from the outbox relay, is not written again.
var runRepeatStatement = "WITH input AS (\n\tSELECT * FROM unnest($1::int[], $2::uuid[], $3::text[]) AS i(ord, run_id, circuit)\n),\n" +
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	runDeliveryInsert(4, `JOIN input i ON i.ord = d.ord
	JOIN runs m ON m.id = i.run_id
	WHERE NOT EXISTS (
		SELECT 1 FROM webhook_deliveries w
		WHERE w.run_id = m.id AND w.subscription_id IS NOT DISTINCT FROM d.subscription_id
		  AND COALESCE(w.event_type, w.payload->>'type') = COALESCE(d.event_type, d.payload->>'type'))`) +
	",\n" + runCircuitClose("FROM input i WHERE i.circuit <> ''") +
	"\nSELECT 1"

// runDeliveryRows are the delivery rows of runDeliveryInsert, as the JSON array it reads.
type runDeliveryRows []runDeliveryRow

type runDeliveryRow struct {
	Ord            int32           `json:"ord"`
	ID             string          `json:"id"`
	JobID          string          `json:"job_id,omitempty"`
	URL            string          `json:"url"`
	RetryPolicy    string          `json:"retry_policy,omitempty"`
	Status         string          `json:"status"`
	MaxAttempts    int32           `json:"max_attempts"`
	NextRetryAt    *time.Time      `json:"next_retry_at,omitempty"`
	SubscriptionID string          `json:"subscription_id,omitempty"`
	Secret         string          `json:"secret,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	EventType      string          `json:"event_type,omitempty"`
}

func (r *runDeliveryRows) add(ord int32, deliveries []RunDelivery) {
	for i := range deliveries {
		d := &deliveries[i].Delivery
		id := d.ID
		if id == "" {
			id = uuid.Must(uuid.NewV7()).String()
		}
		*r = append(*r, runDeliveryRow{ //nolint:nilaway // a nil slice variable is addressable, so the pointer receiver is never nil
			Ord: ord, ID: id, JobID: d.JobID, URL: d.WebhookURL, RetryPolicy: d.RetryPolicy,
			Status: d.Status, MaxAttempts: int32(d.MaxAttempts), NextRetryAt: d.NextRetryAt, //nolint:gosec // A delivery retry budget is small.
			SubscriptionID: d.SubscriptionID, Secret: d.WebhookSecret, Payload: d.Payload,
			EventType: deliveries[i].EventType,
		})
	}
}

// encode returns the array, which is [] and not null when there are no rows.
func (r *runDeliveryRows) encode() ([]byte, error) {
	if *r == nil {
		return []byte("[]"), nil
	}
	out, err := json.Marshal(*r) //nolint:gosec,nilaway // G117, and a nil slice variable is addressable so r is never nil: the rows are a database parameter and the secret is one of their columns.
	if err != nil {
		return nil, fmt.Errorf("encode deliveries: %w", err)
	}
	return out, nil
}

// runMoveJSON is a row of runBatchInput.
type runMoveJSON struct {
	Ord           int32           `json:"ord"`
	RunID         string          `json:"run_id"`
	From          string          `json:"from_state"`
	To            string          `json:"to_state"`
	Claim         int64           `json:"claim"`
	CheckSilence  bool            `json:"check_silence"`
	LastBeat      *time.Time      `json:"last_beat,omitempty"`
	Mask          int32           `json:"mask"`
	Attempt       *int32          `json:"attempt,omitempty"`
	Result        json.RawMessage `json:"result,omitempty"`
	Error         *string         `json:"error,omitempty"`
	FailureReason *string         `json:"failure_reason,omitempty"`
	StartedAt     *time.Time      `json:"started_at,omitempty"`
	FinishedAt    *time.Time      `json:"finished_at,omitempty"`
	NextRetryIn   *float64        `json:"next_retry_in,omitempty"`
	Trace         json.RawMessage `json:"dispatch_trace,omitempty"`
	RetryingSince *time.Time      `json:"retrying_since,omitempty"`
	DeclaredError json.RawMessage `json:"declared_error,omitempty"`
	ToFinal       bool            `json:"to_final"`
	ToRunning     bool            `json:"to_running"`
	ToQueued      bool            `json:"to_queued"`
	Releases      bool            `json:"releases"`
	Circuit       string          `json:"circuit,omitempty"`
}

// moveRunRound moves rows that each name another run, and sets the result of the refused ones.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One batched move; the refused rows are answered from the same results.
func (q *Queries) moveRunRound(ctx context.Context, rows []runMoveRow, results []error) error {
	n := len(rows)
	input := make([]runMoveJSON, n)
	var deliveries runDeliveryRows
	for i := range rows {
		row, move := &rows[i], rows[i].move
		input[i] = runMoveJSON{
			Ord: int32(i), RunID: move.RunID, From: string(move.From), To: string(move.To), Claim: move.Claim,
			Mask: row.mask, Attempt: row.attempt, Result: row.result, Error: row.errorText,
			FailureReason: row.failureReason, StartedAt: row.startedAt, FinishedAt: row.finishedAt,
			NextRetryIn: row.nextRetryIn, Trace: row.trace,
			RetryingSince: row.retryingSince, DeclaredError: row.declaredError,
			ToFinal: move.To.IsFinal(), ToRunning: move.To == domain.RunStateRunning,
			ToQueued: move.To == domain.RunStateQueued, Releases: releasesRunClaim(move.To),
			Circuit: move.ClosedCircuit,
		}
		if move.Silence != nil {
			input[i].CheckSilence, input[i].LastBeat = true, move.Silence.LastBeat
		}
		deliveries.add(int32(i), move.Deliveries)
	}
	moves, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("move runs: encode moves: %w", err)
	}
	encoded, err := deliveries.encode()
	if err != nil {
		return fmt.Errorf("move runs: %w", err)
	}
	shape := runBatchShape(rows, deliveries)
	statement := runBatchStatements[shape]
	// The deliveries are the second parameter, which only a statement that writes them names.
	args := []any{moves}
	if shape&runBatchDeliveries != 0 {
		args = append(args, encoded)
	}
	outcomes := newMoveOutcomes(n)
	var count int
	if letters, limits := deadLetterEntrants(rows); len(letters) > 0 {
		if count, err = q.moveRunsAndTrim(ctx, statement, args, letters, limits, outcomes); err != nil {
			return err
		}
	} else {
		cursor, err := q.db.Query(ctx, statement, args...)
		if err != nil {
			return fmt.Errorf("move runs: %w", err)
		}
		if count, err = readMovedRows(cursor, outcomes); err != nil {
			return err
		}
	}
	for i := range rows {
		if charge := rows[i].move.Charge; charge != nil && outcomes.moved[i] {
			charge.Settled = !outcomes.owed[i]
		}
	}
	if count == n {
		return nil
	}

	refused := make([]runMoveRow, 0, n-count)
	for i := range rows {
		if !outcomes.moved[i] {
			refused = append(refused, rows[i])
		}
	}
	return q.answerRefusedMoves(ctx, refused, results)
}

// moveOutcomes says, for each row of a batch, whether the statement moved it and whether it
// left the run's cost owed.
type moveOutcomes struct {
	moved, owed []bool
}

func newMoveOutcomes(n int) *moveOutcomes {
	return &moveOutcomes{moved: make([]bool, n), owed: make([]bool, n)}
}

// readMovedRows marks the rows the batch statement returns and closes cursor.
func readMovedRows(cursor pgx.Rows, out *moveOutcomes) (int, error) {
	defer cursor.Close()
	count := 0
	for cursor.Next() {
		var ord int
		var owed bool
		if err := cursor.Scan(&ord, &owed); err != nil {
			return 0, fmt.Errorf("move runs: scan: %w", err)
		}
		out.moved[ord] = true
		out.owed[ord] = owed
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
//
//nolint:cyclop,gocyclo,maintidx // One read that classifies every refused row of the batch.
func (q *Queries) answerRefusedMoves(ctx context.Context, refused []runMoveRow, results []error) error {
	ids := lo.Map(refused, func(row runMoveRow, _ int) string { return row.move.RunID })
	cursor, err := q.db.Query(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
		deliveries         runDeliveryRows
	)
	for i := range refused {
		row := &refused[i]
		move := row.move
		at, found := current[uuid.MustParse(move.RunID).String()]
		switch {
		case !found:
			results[row.index] = fmt.Errorf("%w: %s", ErrRunNotFound, move.RunID)
		case !runAlreadyMoved(move.Claim, at.state, move.To, move.Fields, at.attempt, at.generation):
			results[row.index] = fmt.Errorf("%w: id %s from %s", ErrRunConflict, move.RunID, move.From)
		case len(move.Deliveries) > 0 || move.ClosedCircuit != "":
			ord := int32(len(ords)) //nolint:gosec // At most one per move of a batch.
			ords = append(ords, ord)
			repeated = append(repeated, move.RunID)
			circuits = append(circuits, move.ClosedCircuit)
			deliveries.add(ord, move.Deliveries)
		}
	}
	if len(ords) == 0 {
		return nil
	}
	encoded, err := deliveries.encode()
	if err != nil {
		return fmt.Errorf("move runs: %w", err)
	}
	if _, err := q.db.Exec(ctx, runRepeatStatement, ords, repeated, circuits, encoded); err != nil {
		return fmt.Errorf("move runs: write rows of repeated moves: %w", err)
	}
	return nil
}
